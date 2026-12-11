package xtdb.segment

import xtdb.log.proto.TemporalMetadata
import xtdb.segment.Segment.PageMeta
import xtdb.util.TemporalBounds
import xtdb.util.TemporalDimension
import xtdb.util.intersects
import xtdb.util.intersectsSystemTime

/**
 * Which of a set of pages a query reads, by what each can do to its result:
 *
 * - **emit** - rows in this page can appear in the output.
 *   Temporal bounds match the query, and so does the content predicate ([PageMeta.testMetadata]).
 * - **supersede** - rows here can affect an emit row's multiplicity - whether it's duplicated (U-shaped) or filtered out.
 *   Temporal bounds match the query; the content predicate need not.
 * - **constrain** - rows here can affect the bounds of the resulting polygons.
 *   Temporal bounds disjoint from the query, but overlapping an emit page in valid time and no older than it in system time.
 *   Taken only where the query observes their contribution: it projects the temporal columns, unclamped.
 * - **erase** - may hold an erase, which removes an emit row whatever the query's system-time bounds (#6358).
 *   Erases span all valid time, so only a page spanning all valid time can hold one.
 *
 * @param projectsTemporalCols whether the query reads `_valid_from`, `_valid_to`, `_system_from` or `_system_to`
 * @param clampValidTime whether the query clamps valid time to its bounds
 */
class PageSelection(
    private val queryBounds: TemporalBounds,
    private val projectsTemporalCols: Boolean,
    private val clampValidTime: Boolean,
) {
    private val minQueryRecency = minOf(queryBounds.validTime.lower, queryBounds.systemTime.lower)

    private fun temporalIntersects(page: PageMeta<*>) =
        page.temporalMetadata.intersects(queryBounds) && minQueryRecency < page.recency

    private val TemporalMetadata.mayHoldErase
        get() = minValidFrom <= Long.MIN_VALUE && maxValidTo >= Long.MAX_VALUE

    /**
     * The emit pages, in their given order, then the other pages that may affect them, in theirs.
     * Empty if no page is an emit page.
     */
    fun <P : PageMeta<*>> select(pages: List<P>): List<P> {
        val emitPages = mutableListOf<P>()
        val candidates = mutableListOf<P>()
        var smallestValidFrom = Long.MAX_VALUE
        var smallestSystemFrom = Long.MAX_VALUE

        for (page in pages) {
            val tm = page.temporalMetadata
            if (temporalIntersects(page) && page.testMetadata()) {
                emitPages += page
                smallestValidFrom = minOf(smallestValidFrom, tm.minValidFrom)
                smallestSystemFrom = minOf(smallestSystemFrom, tm.minSystemFrom)
            } else if (tm.intersectsSystemTime(queryBounds) || tm.mayHoldErase) {
                candidates += page
            }
        }

        if (emitPages.isEmpty()) return emptyList()

        fun mayAffectAnEmitPage(tm: TemporalMetadata): Boolean {
            val pageVt = TemporalDimension(tm.minValidFrom, tm.maxValidTo)
            return emitPages.any {
                val emitTm = it.temporalMetadata
                emitTm.minSystemFrom <= tm.maxSystemFrom && pageVt.intersects(emitTm.minValidFrom, emitTm.maxValidTo)
            }
        }

        return emitPages + candidates.filter { page ->
            val tm = page.temporalMetadata

            smallestSystemFrom <= tm.maxSystemFrom
                    && (tm.mayHoldErase
                    || if (projectsTemporalCols && !clampValidTime)
                        (page.recency >= smallestValidFrom || page.recency >= smallestSystemFrom) && mayAffectAnEmitPage(tm)
                    else
                        temporalIntersects(page))
        }
    }
}
