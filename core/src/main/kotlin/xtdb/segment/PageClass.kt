package xtdb.segment

import xtdb.util.TemporalBounds
import java.util.function.BooleanSupplier

/**
 * What a page can do to a query's result, judged from the page and the query's bounds alone.
 * Which of the non-[EMIT] pages a query reads depends on the [EMIT] pages beside them - see [PageSelection].
 */
enum class PageClass {
    /**
     * Rows in this page can appear in the output.
     * Temporal bounds and recency match the query, and so does the content predicate.
     */
    EMIT,

    /**
     * Rows here can affect an emit row's multiplicity - whether it's duplicated (U-shaped) or filtered out.
     * Temporal bounds and recency match the query; the content predicate doesn't.
     */
    SUPERSEDE,

    /**
     * Temporal bounds don't match the query, or recency isn't above the query's earliest lower bound,
     * but rows here may still affect an emit row:
     * - it overlaps the query in system time, so may affect the bounds of an emit row's polygon;
     * - or it may hold an erase, which removes an emit row whatever the query's system-time bounds (#6358).
     */
    CONSTRAIN,

    /**
     * Nothing in this page can affect the result.
     */
    DEAD;

    companion object {
        /**
         * @param matchesContent the page's content predicate - asked only where its temporal bounds match the query.
         */
        @JvmStatic
        fun classify(page: PageBounds, queryBounds: TemporalBounds, matchesContent: BooleanSupplier): PageClass {
            val minQueryRecency = minOf(queryBounds.validTime.lower, queryBounds.systemTime.lower)

            return when {
                page.intersects(queryBounds) && minQueryRecency < page.recency ->
                    if (matchesContent.asBoolean) EMIT else SUPERSEDE

                page.intersectsSystemTime(queryBounds) || page.mayHoldErase -> CONSTRAIN

                else -> DEAD
            }
        }
    }
}
