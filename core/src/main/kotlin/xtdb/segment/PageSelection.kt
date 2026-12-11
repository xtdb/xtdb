package xtdb.segment

import xtdb.segment.PageClass.*
import xtdb.util.TemporalBounds
import xtdb.util.TemporalDimension
import java.util.function.BooleanSupplier
import java.util.function.Predicate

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
     * The page's [PageClass] against the query.
     *
     * @param matchesContent the page's content predicate - asked only where its temporal bounds match the query.
     */
    fun classify(page: PageBounds, matchesContent: BooleanSupplier): PageClass =
        PageClass.classify(page, queryBounds, matchesContent)

    /**
     * As the other [select], classifying each page as it goes.
     */
    fun <P : PageBounds> select(pages: List<P>, matchesContent: Predicate<P>): List<P> =
        select(pages, { it }) { page -> classify(page) { matchesContent.test(page) } }

    /**
     * The emit pages, in their given order, then the other pages that may affect them, in theirs.
     * Empty if no page is an emit page.
     *
     * @param classOf each page's [PageClass] against this selection's query.
     */
    fun <P> select(pages: List<P>, boundsOf: (P) -> PageBounds, classOf: (P) -> PageClass): List<P> {
        val emitPages = mutableListOf<P>()
        val candidates = mutableListOf<Pair<P, PageClass>>()
        var smallestValidFrom = Long.MAX_VALUE
        var smallestSystemFrom = Long.MAX_VALUE

        for (page in pages) {
            when (val pageClass = classOf(page)) {
                EMIT -> {
                    val bounds = boundsOf(page)
                    emitPages += page
                    smallestValidFrom = minOf(smallestValidFrom, bounds.minValidFrom)
                    smallestSystemFrom = minOf(smallestSystemFrom, bounds.minSystemFrom)
                }

                SUPERSEDE, CONSTRAIN -> candidates += page to pageClass

                DEAD -> Unit
            }
        }

        if (emitPages.isEmpty()) return emptyList()

        fun mayAffectAnEmitPage(bounds: PageBounds): Boolean {
            val pageVt = TemporalDimension(bounds.minValidFrom, bounds.maxValidTo)
            return emitPages.any {
                val emitBounds = boundsOf(it)
                emitBounds.minSystemFrom <= bounds.maxSystemFrom && pageVt.intersects(emitBounds.minValidFrom, emitBounds.maxValidTo)
            }
        }

        return emitPages + candidates.mapNotNull { (page, pageClass) ->
            val bounds = boundsOf(page)

            page.takeIf {
                smallestSystemFrom <= bounds.maxSystemFrom
                        && (bounds.mayHoldErase
                        || if (projectsTemporalCols && !clampValidTime)
                            (bounds.recency >= smallestValidFrom || bounds.recency >= smallestSystemFrom) && mayAffectAnEmitPage(bounds)
                        else
                            pageClass == SUPERSEDE)
            }
        }
    }
}
