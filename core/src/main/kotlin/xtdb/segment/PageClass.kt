package xtdb.segment

import xtdb.segment.Segment.PageMeta
import xtdb.util.TemporalBounds
import xtdb.util.intersects
import xtdb.util.intersectsSystemTime
import xtdb.util.mayHoldErase

/**
 * What a page can do to a query's result, judged from the page and the query's bounds alone.
 * Which of the non-[EMIT] pages a query reads depends on the [EMIT] pages beside them - see [PageSelection].
 */
enum class PageClass {
    /**
     * Rows in this page can appear in the output.
     * Temporal bounds and recency match the query, and so does the content predicate ([PageMeta.testMetadata]).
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
         * Asks the page's content predicate only where its temporal bounds match the query.
         */
        @JvmStatic
        fun classify(page: PageMeta<*>, queryBounds: TemporalBounds): PageClass {
            val tm = page.temporalMetadata
            val minQueryRecency = minOf(queryBounds.validTime.lower, queryBounds.systemTime.lower)

            return when {
                tm.intersects(queryBounds) && minQueryRecency < page.recency ->
                    if (page.testMetadata()) EMIT else SUPERSEDE

                tm.intersectsSystemTime(queryBounds) || tm.mayHoldErase -> CONSTRAIN

                else -> DEAD
            }
        }
    }
}
