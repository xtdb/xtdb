package xtdb.segment

import xtdb.log.proto.TemporalMetadata
import xtdb.segment.PageSelection.PageClass.*
import xtdb.trie.RecencyMicros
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
     * What a page can do to a query's result, judged from the page and the query alone; null where nothing in it can affect the result.
     * Which [MAY_AFFECT] pages a query reads depends on the [EMIT] pages beside them - see [select].
     */
    enum class PageClass {
        /**
         * Rows in this page can appear in the output: temporal bounds and recency match the query, and so does its content.
         */
        EMIT,

        /**
         * Rows here may affect an emit row, though none of them appear in the output:
         * - temporal bounds and recency match the query, but the content doesn't - they may supersede an emit row;
         * - the page overlaps the query in system time, and the query sees where an emit row's polygon ends - they may bound it;
         * - or it may hold an erase, which removes an emit row whatever its bounds (#6358).
         */
        MAY_AFFECT,
    }

    /**
     * @param matchesContent whether the page may hold rows satisfying the query's content predicate
     */
    fun classify(tm: TemporalMetadata, recency: RecencyMicros, matchesContent: Boolean): PageClass? {
        val minQueryRecency = minOf(queryBounds.validTime.lower, queryBounds.systemTime.lower)

        return when {
            // No part of a row's polygon lies past its recency in both dimensions at once,
            // so a page at or below the smaller of the query's lower bounds has no row inside them.
            tm.intersects(queryBounds) && minQueryRecency < recency ->
                if (matchesContent) EMIT else MAY_AFFECT

            tm.mayHoldErase -> MAY_AFFECT
            seesPolygonBounds && tm.intersectsSystemTime(queryBounds) -> MAY_AFFECT

            else -> null
        }
    }

    /**
     * The indices into [pages] of the [EMIT] pages, then of the [MAY_AFFECT] pages that can affect them, each in their given order.
     * Empty if no page is an emit page.
     *
     * A row affects an emit row only where it was written no earlier and overlaps it in valid time:
     * it then supersedes the emit row, or bounds its polygon.
     * An erase is the exception, removing the emit row whatever its valid time (#6358).
     */
    fun select(pages: List<Segment.Page>): IntArray = select(pages) { it.classification }

    /**
     * [select] over whole trie files, which carry no content metadata, so a file the query's bounds match is an [EMIT] file.
     */
    fun <F : PageBounds> selectFiles(files: List<F>): List<F> =
        select(files) { classify(it.temporalMetadata, it.recency, matchesContent = true) }.map { files[it] }

    private inline fun <P : PageBounds> select(pages: List<P>, classOf: (P) -> PageClass?): IntArray {
        val emitIdxs = mutableListOf<Int>()
        val mayAffectIdxs = mutableListOf<Int>()
        var smallestValidFrom = Long.MAX_VALUE
        var smallestSystemFrom = Long.MAX_VALUE

        pages.forEachIndexed { idx, page ->
            when (classOf(page)) {
                EMIT -> {
                    val tm = page.temporalMetadata
                    emitIdxs += idx
                    smallestValidFrom = minOf(smallestValidFrom, tm.minValidFrom)
                    smallestSystemFrom = minOf(smallestSystemFrom, tm.minSystemFrom)
                }

                MAY_AFFECT -> mayAffectIdxs += idx

                null -> Unit
            }
        }

        if (emitIdxs.isEmpty()) return IntArray(0)

        return buildList {
            addAll(emitIdxs)

            mayAffectIdxs.filterTo(this) { idx ->
                val page = pages[idx]
                val tm = page.temporalMetadata

                // Every row here was written before every emit row, so affects none of them - an erase included.
                if (smallestSystemFrom > tm.maxSystemFrom) return@filterTo false
                if (tm.mayHoldErase) return@filterTo true

                // Every emit row starts at or after both smallest froms, and no part of a row's polygon lies past its recency in both at once.
                if (page.recency < smallestValidFrom && page.recency < smallestSystemFrom) return@filterTo false

                // Per emit page rather than against the smallest froms: the emit pages together can span a gap that none of them does.
                val pageVt = TemporalDimension(tm.minValidFrom, tm.maxValidTo)

                emitIdxs.any {
                    val emitTm = pages[it].temporalMetadata
                    emitTm.minSystemFrom <= tm.maxSystemFrom && pageVt.intersects(emitTm.minValidFrom, emitTm.maxValidTo)
                }
            }
        }.toIntArray()
    }
}
