package xtdb.segment

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import xtdb.log.proto.TemporalMetadata
import xtdb.segment.PageClass.*
import xtdb.util.TemporalBounds
import xtdb.util.TemporalDimension

class PageClassTest {

    private class TestPage(
        minValidFrom: Long, maxValidTo: Long, minSystemFrom: Long,
        override val recency: Long = Long.MAX_VALUE,
        private val contentMatches: () -> Boolean = { true },
    ) : Segment.PageMeta<Unit> {
        override val page get() = error("no data page")

        override val temporalMetadata: TemporalMetadata =
            TemporalMetadata.newBuilder()
                .setMinValidFrom(minValidFrom).setMaxValidTo(maxValidTo)
                .setMinSystemFrom(minSystemFrom).setMaxSystemFrom(minSystemFrom)
                .build()

        override fun testMetadata() = contentMatches()
    }

    private val query = TemporalBounds(TemporalDimension(10, 20), TemporalDimension(10, 20))

    private fun classify(page: TestPage) = PageClass.classify(page, query)

    @Test
    fun `a temporally live page whose content matches is emitted`() {
        assertEquals(EMIT, classify(TestPage(0, 30, 0)))
    }

    @Test
    fun `a temporally live page whose content fails can supersede`() {
        assertEquals(SUPERSEDE, classify(TestPage(0, 30, 0, contentMatches = { false })))
    }

    @Test
    fun `the content predicate isn't evaluated on a temporally disjoint page`() {
        assertEquals(CONSTRAIN, classify(TestPage(25, 30, 0, contentMatches = { error("content predicate evaluated") })))
    }

    @Test
    fun `a page no newer than the query's earliest bound isn't temporally live`() {
        assertEquals(CONSTRAIN, classify(TestPage(0, Long.MAX_VALUE, 0, recency = 10)))
        assertEquals(EMIT, classify(TestPage(0, Long.MAX_VALUE, 0, recency = 11)))
    }

    @Test
    fun `a page disjoint in valid time but overlapping in system time can constrain`() {
        assertEquals(CONSTRAIN, classify(TestPage(25, 30, 15)))
    }

    @Test
    fun `a page after the query in system time can constrain only if it spans all valid time`() {
        assertEquals(CONSTRAIN, classify(TestPage(Long.MIN_VALUE, Long.MAX_VALUE, 20)))
        assertEquals(DEAD, classify(TestPage(0, 30, 20)))
    }
}
