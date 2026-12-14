package xtdb.segment

import xtdb.segment.PageSelection.PageClass.*
import xtdb.segment.Segment.PageMeta
import xtdb.util.TemporalBounds
import xtdb.util.TemporalDimension
import xtdb.util.intersects
import xtdb.util.intersectsSystemTime
import xtdb.util.mayHoldErase

/**
 * Which of a set of pages a query reads: each page's [PageClass], then which of the [MAY_AFFECT] pages do affect the [EMIT] pages beside them.
 *
 * @param projectsTemporalCols whether the query reads `_valid_from`, `_valid_to`, `_system_from` or `_system_to`
 * @param clampValidTime whether the query clamps valid time to its bounds
 */
class PageSelection(
    private val queryBounds: TemporalBounds,
    private val projectsTemporalCols: Boolean,
    private val clampValidTime: Boolean,
) {
    // Only these show a query where an emit row's polygon ends; under a valid-time clamp, not even they do.
    private val seesPolygonBounds = projectsTemporalCols && !clampValidTime

    /**
     * What a page can do to a query's result, judged from the page and the query alone.
     * Which [MAY_AFFECT] pages a query reads depends on the [EMIT] pages beside them - see [select].
     */
    internal enum class PageClass {
        /**
         * Rows in this page can appear in the output.
         * Temporal bounds and recency match the query, and so does the content predicate ([PageMeta.testMetadata]).
         */
        EMIT,

        /**
         * Rows here may affect an emit row, though none of them appear in the output:
         * - temporal bounds and recency match the query, but the content predicate doesn't - they may supersede an emit row;
         * - the page overlaps the query in system time, and the query sees where an emit row's polygon ends - they may bound it;
         * - or it may hold an erase, which removes an emit row whatever its bounds (#6358).
         */
        MAY_AFFECT,

        /**
         * Nothing in this page can affect the result.
         */
        IRRELEVANT
    }

    internal fun classify(page: PageMeta<*>): PageClass {
        val tm = page.temporalMetadata
        val minQueryRecency = minOf(queryBounds.validTime.lower, queryBounds.systemTime.lower)

        return when {
            // No part of a row's polygon lies past its recency in both dimensions at once,
            // so a page at or below the smaller of the query's lower bounds has no row inside them.
            tm.intersects(queryBounds) && minQueryRecency < page.recency ->
                if (page.testMetadata()) EMIT else MAY_AFFECT

            tm.mayHoldErase -> MAY_AFFECT
            seesPolygonBounds && tm.intersectsSystemTime(queryBounds) -> MAY_AFFECT

            else -> IRRELEVANT
        }
    }

    /**
     * The [EMIT] pages, then the [MAY_AFFECT] pages that can affect them, each in their given order.
     * Empty if no page is an emit page.
     *
     * A row affects an emit row only where it was written no earlier and overlaps it in valid time:
     * it then supersedes the emit row, or bounds its polygon.
     * An erase is the exception, removing the emit row whatever its valid time (#6358).
     */
    fun <P : PageMeta<*>> select(pages: List<P>): List<P> {
        val emitPages = mutableListOf<P>()
        val mayAffectPages = mutableListOf<P>()
        var smallestValidFrom = Long.MAX_VALUE
        var smallestSystemFrom = Long.MAX_VALUE

        for (page in pages) {
            when (classify(page)) {
                EMIT -> {
                    val tm = page.temporalMetadata
                    emitPages += page
                    smallestValidFrom = minOf(smallestValidFrom, tm.minValidFrom)
                    smallestSystemFrom = minOf(smallestSystemFrom, tm.minSystemFrom)
                }

                MAY_AFFECT -> mayAffectPages += page

                IRRELEVANT -> Unit
            }
        }

        if (emitPages.isEmpty()) return emptyList()

        return buildList {
            addAll(emitPages)

            mayAffectPages.filterTo(this) { page ->
                val tm = page.temporalMetadata

                // Every row here was written before every emit row, so affects none of them - an erase included.
                if (smallestSystemFrom > tm.maxSystemFrom) return@filterTo false
                if (tm.mayHoldErase) return@filterTo true

                // Every emit row starts at or after both smallest froms, and no part of a row's polygon lies past its recency in both at once.
                if (page.recency < smallestValidFrom && page.recency < smallestSystemFrom) return@filterTo false

                // Per emit page rather than against the smallest froms: the emit pages together can span a gap that none of them does.
                val pageVt = TemporalDimension(tm.minValidFrom, tm.maxValidTo)

                emitPages.any {
                    val emitTm = it.temporalMetadata
                    emitTm.minSystemFrom <= tm.maxSystemFrom && pageVt.intersects(emitTm.minValidFrom, emitTm.maxValidTo)
                }
            }
        }
    }
}
