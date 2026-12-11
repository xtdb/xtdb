package xtdb.segment

import xtdb.log.proto.TemporalMetadata
import xtdb.segment.PageClass.*
import xtdb.segment.Segment.PageMeta
import xtdb.util.TemporalBounds
import xtdb.util.TemporalDimension
import xtdb.util.mayHoldErase

/**
 * Which of a set of pages a query reads: each page's [PageClass], then which of the non-[EMIT] pages may affect the [EMIT] pages beside them.
 *
 * @param projectsTemporalCols whether the query reads `_valid_from`, `_valid_to`, `_system_from` or `_system_to`
 * @param clampValidTime whether the query clamps valid time to its bounds
 */
class PageSelection(
    private val queryBounds: TemporalBounds,
    private val projectsTemporalCols: Boolean,
    private val clampValidTime: Boolean,
) {
    /**
     * The emit pages, in their given order, then the other pages that may affect them, in theirs.
     * Empty if no page is an emit page.
     */
    fun <P : PageMeta<*>> select(pages: List<P>): List<P> = select(pages) { it }

    /**
     * As [select], over pages that each carry a [PageMeta].
     */
    fun <P> select(pages: List<P>, metaOf: (P) -> PageMeta<*>): List<P> {
        val emitPages = mutableListOf<P>()
        val candidates = mutableListOf<Pair<P, PageClass>>()
        var smallestValidFrom = Long.MAX_VALUE
        var smallestSystemFrom = Long.MAX_VALUE

        for (page in pages) {
            val meta = metaOf(page)

            when (val pageClass = PageClass.classify(meta, queryBounds)) {
                EMIT -> {
                    val tm = meta.temporalMetadata
                    emitPages += page
                    smallestValidFrom = minOf(smallestValidFrom, tm.minValidFrom)
                    smallestSystemFrom = minOf(smallestSystemFrom, tm.minSystemFrom)
                }

                SUPERSEDE, CONSTRAIN -> candidates += page to pageClass

                DEAD -> Unit
            }
        }

        if (emitPages.isEmpty()) return emptyList()

        fun mayAffectAnEmitPage(tm: TemporalMetadata): Boolean {
            val pageVt = TemporalDimension(tm.minValidFrom, tm.maxValidTo)
            return emitPages.any {
                val emitTm = metaOf(it).temporalMetadata
                emitTm.minSystemFrom <= tm.maxSystemFrom && pageVt.intersects(emitTm.minValidFrom, emitTm.maxValidTo)
            }
        }

        return emitPages + candidates.mapNotNull { (page, pageClass) ->
            val meta = metaOf(page)
            val tm = meta.temporalMetadata

            page.takeIf {
                smallestSystemFrom <= tm.maxSystemFrom
                        && (tm.mayHoldErase
                        || if (projectsTemporalCols && !clampValidTime)
                            (meta.recency >= smallestValidFrom || meta.recency >= smallestSystemFrom) && mayAffectAnEmitPage(tm)
                        else
                            pageClass == SUPERSEDE)
            }
        }
    }
}
