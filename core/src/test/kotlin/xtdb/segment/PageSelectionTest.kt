package xtdb.segment

import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import xtdb.log.proto.TemporalMetadata
import xtdb.segment.PageSelection.PageClass.*
import xtdb.time.InstantUtil.asMicros
import xtdb.util.TemporalBounds
import xtdb.util.TemporalDimension
import java.time.Instant

class PageSelectionTest {

    private class TestPage(
        val id: Int,
        val contentMatches: Boolean,
        minValidFrom: Long, maxValidTo: Long,
        minSystemFrom: Long = minValidFrom, maxSystemFrom: Long = minSystemFrom,
        val recency: Long = Long.MAX_VALUE,
    ) {
        val temporalMetadata: TemporalMetadata =
            TemporalMetadata.newBuilder()
                .setMinValidFrom(minValidFrom).setMaxValidTo(maxValidTo)
                .setMinSystemFrom(minSystemFrom).setMaxSystemFrom(maxSystemFrom)
                .build()

        fun classifyBy(selection: PageSelection) = selection.classify(temporalMetadata, recency, contentMatches)
    }

    private class ClassifiedPage(val page: TestPage, override val classification: PageSelection.PageClass) : Segment.Page {
        override val path get() = error("path")
        override val sameSystemTimeResolved get() = error("sameSystemTimeResolved")
        override val temporalMetadata get() = page.temporalMetadata
        override val recency get() = page.recency
        override suspend fun loadDataPage(al: BufferAllocator) = error("loadDataPage")
        override fun close() = Unit
    }

    private fun bounds(vfMin: Long, vtMax: Long, sfMin: Long = vfMin, stMax: Long = Long.MAX_VALUE) =
        TemporalBounds(TemporalDimension(vfMin, vtMax), TemporalDimension(sfMin, stMax))

    private fun select(
        pages: List<TestPage>, queryBounds: TemporalBounds,
        projectsTemporalCols: Boolean, clampValidTime: Boolean = false,
    ): List<Int> {
        val selection = PageSelection(queryBounds, projectsTemporalCols, clampValidTime)
        val classified = pages.mapNotNull { page -> page.classifyBy(selection)?.let { ClassifiedPage(page, it) } }
        return selection.select(classified).map { classified[it].page.id }
    }

    private val sf1 = 20200L
    private val sf2 = 20210L
    private val sf3 = 20220L

    private val vt0 = 20200L
    private val vt1 = 20210L
    private val vt2 = 20220L
    private val vt3 = 20230L

    private val unboundedQuery = bounds(vt0, Long.MAX_VALUE, sf1)

    @Test
    fun `selection gives the index of each page it keeps, emit pages first`() {
        val selection = PageSelection(unboundedQuery, projectsTemporalCols = true, clampValidTime = false)
        val pages = listOf(
            TestPage(0, false, vt0, vt1 + 1, sf1, sf2),
            TestPage(1, false, vt0, vt1, sf1, sf2 - 1),
            TestPage(2, true, vt1, vt2, sf2, sf2),
            TestPage(3, true, vt2, vt3, sf2, sf2),
        ).map { ClassifiedPage(it, it.classifyBy(selection)!!) }

        assertEquals(listOf(2, 3, 0), selection.select(pages).toList())
    }

    @Test
    fun `an older non-matching page is taken only where it overlaps the emit page`() {
        assertEquals(
            setOf(1),
            select(
                listOf(TestPage(0, false, vt0, vt3, sf1, sf2 - 1), TestPage(1, true, vt1, vt2, sf2, sf2)),
                unboundedQuery, projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 0 system from strictly before page 1."
        )

        assertEquals(
            setOf(0, 1),
            select(
                listOf(TestPage(0, false, vt0, vt1 + 1, sf1, sf2), TestPage(1, true, vt1, vt2, sf2, sf2)),
                unboundedQuery, projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 0 system from overlaps."
        )

        assertEquals(
            setOf(1),
            select(
                listOf(TestPage(0, false, vt0, vt1, sf1, sf2 + 1), TestPage(1, true, vt1, vt2, sf2, sf2)),
                unboundedQuery, projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 0 valid-time strictly before page 1."
        )

        assertEquals(
            setOf(0, 1),
            select(
                listOf(TestPage(0, false, vt0, vt1 + 1, sf1, sf2 + 1), TestPage(1, true, vt1, vt2, sf2, sf2)),
                unboundedQuery, projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 0 valid-time overlaps."
        )
    }

    @Test
    fun `an older page overlapping the emit page is taken even where the query's bounds don't touch it`() {
        assertEquals(
            setOf(0, 1),
            select(
                listOf(TestPage(0, false, vt0, vt2, sf1, sf2), TestPage(1, true, vt1, vt2, sf2, sf2)),
                bounds(vt0, Long.MAX_VALUE, sf2 + 1), projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 0 system from overlaps. Query system-time bounds don't touch page 0"
        )

        assertEquals(
            setOf(0, 1),
            select(
                listOf(TestPage(0, false, vt0, vt1, sf1, sf2 + 1), TestPage(1, true, vt1 - 1, vt2, sf2, sf2)),
                bounds(vt1 + 1, Long.MAX_VALUE, sf1), projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 0 valid-time overlaps. Query valid-time bounds don't touch page 0"
        )
    }

    @Test
    fun `a newer non-matching page is taken where it overlaps the emit page and the query doesn't bound system time`() {
        assertEquals(
            setOf(1),
            select(
                listOf(TestPage(1, true, vt1, vt2, sf2, sf2), TestPage(2, false, vt2, vt3, sf3, sf3)),
                unboundedQuery, projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 2 doesn't overlap in valid-time"
        )

        assertEquals(
            setOf(1, 2),
            select(
                listOf(TestPage(1, true, vt1, vt2 + 1, sf2, sf2), TestPage(2, false, vt2, vt3, sf3, sf3)),
                unboundedQuery, projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 2 overlaps in valid-time"
        )

        assertEquals(
            setOf(1, 2),
            select(
                listOf(TestPage(1, true, vt1, vt2 + 1, sf2, sf2), TestPage(2, false, vt2, vt3 + 1, sf3, sf3)),
                unboundedQuery, projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 2 can bound page 1 and we can't filter newer pages (no constraints on query system-time)."
        )
    }

    @Test
    fun `a newer non-matching page is dropped by the query's bounds or by what it projects`() {
        assertEquals(
            setOf(1, 2),
            select(
                listOf(TestPage(1, true, vt1, vt2 + 1, sf2, sf2), TestPage(2, false, vt2, vt3, sf3, sf3)),
                bounds(vt1, vt2 - 1, sf1), projectsTemporalCols = true
            ).toSet(),
            "Take page 1 and page 2. Page 2 is outside the query, kept because the query projects temporal cols."
        )

        assertEquals(
            setOf(1),
            select(
                listOf(TestPage(1, true, vt1, vt2 + 1, sf2, sf2), TestPage(2, false, vt2, vt3, sf3, sf3)),
                bounds(vt1, vt2 - 1, sf1), projectsTemporalCols = false
            ).toSet(),
            "Take page 1 only. Page 2 is outside the query, dropped because the query projects no temporal col."
        )

        assertEquals(
            setOf(1),
            select(
                listOf(TestPage(1, true, vt1, vt2 + 1, sf2, sf3), TestPage(2, false, vt2, vt3 + 1, sf3, sf3)),
                bounds(vt0, Long.MAX_VALUE, sf1, sf3), projectsTemporalCols = true
            ).toSet(),
            "Take page 1. Page 2 can bound page 1 and we can filter newer pages because of query system-time constraints."
        )
    }

    @Test
    fun `every page is taken where later pages bound the emit page's valid time`() {
        assertEquals(
            setOf(0, 1, 2),
            select(
                listOf(
                    TestPage(0, true, vt0, Long.MAX_VALUE, sf1, sf1),
                    TestPage(1, false, vt1, vt2, sf2, sf2),
                    TestPage(2, false, vt2, vt3, sf3, sf3),
                ),
                TemporalBounds(), projectsTemporalCols = true
            ).toSet()
        )
    }

    @Test
    fun `a non-matching page that can't affect an emit page is dropped whatever the query projects`() {
        val pages = listOf(
            TestPage(0, false, vt3, vt3 + 10, sf3),
            TestPage(1, true, vt1, vt2, sf2),
            TestPage(2, false, vt1, vt2, sf3),
        )

        for (projectsTemporalCols in listOf(false, true)) {
            assertEquals(
                setOf(1, 2),
                select(pages, unboundedQuery, projectsTemporalCols).toSet(),
                "page 0 is live in the query but disjoint in valid time from the emit page (projectsTemporalCols = $projectsTemporalCols)"
            )
        }
    }

    private fun micros(date: String) = Instant.parse("${date}T00:00:00Z").asMicros

    private val micros2018 = micros("2018-01-01")
    private val micros2019 = micros("2019-01-01")
    private val micros2020 = micros("2020-01-01")
    private val micros2021 = micros("2021-01-01")
    private val micros2022 = micros("2022-01-01")
    private val micros2023 = micros("2023-01-01")

    private fun selectByValidTime(validTimes: List<Pair<Long, Long>>, queryBounds: TemporalBounds) =
        select(
            validTimes.mapIndexed { id, (minVf, maxVt) -> TestPage(id, true, minVf, maxVt) },
            queryBounds, projectsTemporalCols = true
        )

    @Test
    fun `pages disjoint in valid time are selected by the query's valid time`() {
        val pages = listOf(
            2018L to micros2019,
            micros2019 to micros2020,
            micros2020 to micros2021,
            micros2021 to micros2022,
            micros2022 to Long.MAX_VALUE,
        )

        assertEquals(listOf(2), selectByValidTime(pages, bounds(micros2020, micros2021, micros2020, micros2020 + 1)), "only 2020")

        assertEquals(
            listOf(1, 2), selectByValidTime(pages, bounds(micros2020 - 1, micros2021, micros2020, micros2020 + 1)),
            "end of 2019 + 2020"
        )

        assertEquals(
            listOf(2), selectByValidTime(pages, bounds(micros2020, micros2021 + 1, micros2020, micros2020 + 1)),
            "2020 + start of 2021 + system time bounds"
        )

        assertEquals(
            listOf(1, 2, 3),
            selectByValidTime(pages, TemporalBounds(TemporalDimension(micros2020 - 1, micros2021 + 1), TemporalDimension())),
            "end of 2019 + 2020 + start of 2021 + no system time bounds"
        )

        assertEquals(listOf(0, 1, 2, 3, 4), selectByValidTime(pages, TemporalBounds()), "no bounds")
    }

    @Test
    fun `a retrospective update to the current page is selected with it`() {
        val pages = listOf(
            micros2018 to micros2019,
            micros2019 to micros2020,
            micros2020 to micros2021,
            micros2021 to micros2022,
            micros2020 to Long.MAX_VALUE,
        )

        assertEquals(listOf(2, 4), selectByValidTime(pages, bounds(micros2020, micros2021, micros2020, micros2020 + 1)), "only 2020")

        assertEquals(
            listOf(1, 2, 4), selectByValidTime(pages, bounds(micros2020 - 1, micros2021, micros2020, micros2020 + 1)),
            "end of 2019 + 2020"
        )

        assertEquals(
            listOf(1, 2, 3, 4),
            selectByValidTime(pages, TemporalBounds(TemporalDimension(micros2020 - 1, micros2021 + 1), TemporalDimension())),
            "end of 2019 + 2020 + start of 2021 + no system time bounds"
        )

        assertEquals(
            listOf(2, 4), selectByValidTime(pages, bounds(micros2020, micros2021 + 1, micros2020, micros2020 + 1)),
            "2020 + start of 2021 + system time bounds"
        )

        assertEquals(listOf(0, 1, 2, 3, 4), selectByValidTime(pages, TemporalBounds()), "no bounds")
    }

    @Test
    fun `an emit page unbounded in valid time is selected with every later page that can bound it`() {
        val pages = listOf(
            micros2018 to micros2019,
            micros2019 to micros2020,
            micros2020 to Long.MAX_VALUE,
            micros2021 to micros2022,
            micros2022 to Long.MAX_VALUE,
        )

        assertEquals(
            listOf(2, 3, 4), selectByValidTime(pages, bounds(micros2020, micros2021, micros2023, micros2023 + 1)),
            "2020, but page 3 and 4 can bound page 2"
        )
    }

    @Test
    fun `an emit page is selected with only the later pages that can bound it`() {
        val pages = listOf(
            micros2018 to micros2019,
            micros2019 to micros2020,
            micros2020 to micros2022,
            micros2021 to micros2022,
            micros2022 to Long.MAX_VALUE,
        )

        assertEquals(
            listOf(2, 3), selectByValidTime(pages, bounds(micros2020, micros2021, micros2023, micros2023 + 1)),
            "2020, but only 3 can bound page 2 in 2020"
        )
    }

    @Test
    fun `a page is filtered by its recency`() {
        assertEquals(
            listOf(1),
            select(
                listOf(
                    TestPage(1, true, 20251205, Long.MAX_VALUE),
                    TestPage(2, false, 20250706, Long.MAX_VALUE, 20250707, 20251208, recency = 20250707),
                ),
                bounds(20251212, Long.MAX_VALUE), projectsTemporalCols = true
            )
        )
    }

    @Test
    fun `a page no newer than the query's earliest bound isn't emitted`() {
        assertEquals(
            emptyList<Int>(),
            select(
                listOf(TestPage(0, true, 20200101, Long.MAX_VALUE, recency = 20250101)),
                bounds(20260101, 20260101 + 1, 20260101, 20260101 + 1), projectsTemporalCols = true
            ),
            "page recency 20250101 fails `min(query.lower) < page.recency` (20260101 ≮ 20250101)"
        )
    }

    @Test
    fun `a page outside the query is taken only where the query projects the temporal columns, unclamped`() {
        val pages = listOf(
            TestPage(0, true, 0, 30, 0, 0),
            TestPage(1, false, 0, 30, 0, 0),
            TestPage(2, true, 15, 25, 0, 0),
        )
        val queryBounds = bounds(0, 10)

        assertEquals(
            setOf(0, 1, 2), select(pages, queryBounds, projectsTemporalCols = true).toSet(),
            "projecting the temporal cols: emit, non-matching, and outside-the-query pages all kept"
        )

        assertEquals(
            setOf(0, 1), select(pages, queryBounds, projectsTemporalCols = false).toSet(),
            "projecting no temporal col: emit and non-matching kept; outside-the-query dropped"
        )

        assertEquals(
            setOf(0, 1), select(pages, queryBounds, projectsTemporalCols = true, clampValidTime = true).toSet(),
            "clamping valid time: outside-the-query dropped even though temporal cols are projected — its only contribution would be clamped away"
        )
    }

    @Test
    fun `candidates are kept only for an emit page they can affect`() {
        val kept = select(
            listOf(
                TestPage(0, true, 0, 10, 0, 0),
                TestPage(1, true, 20, 30, 10, 10),
                TestPage(2, false, 10, 20, 5, 5),
                TestPage(3, false, 25, 40, 15, 15),
                TestPage(4, false, 22, 24, 5, 5),
                TestPage(5, false, Long.MIN_VALUE, Long.MAX_VALUE, 25, 25),
            ),
            bounds(0, 30, 0, 20), projectsTemporalCols = true
        ).toSet()

        assertFalse(2 in kept, "page 2 lies within the emit pages' envelope, but only touches each emit page")
        assertTrue(3 in kept, "page 3 overlaps emit page 1 and is newer")
        assertFalse(4 in kept, "page 4 overlaps emit page 1 but is older than it")
        assertTrue(5 in kept, "page 5 may hold an erase, after the query's system-time window")
    }

    private val classifyQuery = TemporalBounds(TemporalDimension(10, 20), TemporalDimension(10, 20))

    private fun classify(page: TestPage, projectsTemporalCols: Boolean = false, clampValidTime: Boolean = false) =
        page.classifyBy(PageSelection(classifyQuery, projectsTemporalCols, clampValidTime))

    @Test
    fun `a temporally live page whose content matches is emitted`() {
        assertEquals(EMIT, classify(TestPage(0, true, 0, 30, 0)))
    }

    @Test
    fun `a temporally live page whose content fails may affect an emit row`() {
        assertEquals(MAY_AFFECT, classify(TestPage(0, false, 0, 30, 0)))
    }

    @Test
    fun `a temporally disjoint page is classed the same whatever its content`() {
        for (contentMatches in listOf(true, false)) {
            val page = TestPage(0, contentMatches, 25, 30, 0)
            assertEquals(MAY_AFFECT, classify(page, projectsTemporalCols = true))
            assertNull(classify(page, projectsTemporalCols = false))
        }
    }

    @Test
    fun `a page no newer than the query's earliest bound isn't classed as emit`() {
        assertEquals(MAY_AFFECT, classify(TestPage(0, true, 0, Long.MAX_VALUE, 0, recency = 10), projectsTemporalCols = true))
        assertEquals(EMIT, classify(TestPage(0, true, 0, Long.MAX_VALUE, 0, recency = 11), projectsTemporalCols = true))
        assertNull(classify(TestPage(0, true, 0, Long.MAX_VALUE, 0, recency = 10), projectsTemporalCols = false))
    }

    @Test
    fun `a page that may hold an erase may affect an emit row whatever the query projects`() {
        val page = TestPage(0, true, Long.MIN_VALUE, Long.MAX_VALUE, 0, recency = 10)
        for ((projectsTemporalCols, clampValidTime) in listOf(false to false, true to false, true to true)) {
            assertEquals(MAY_AFFECT, classify(page, projectsTemporalCols, clampValidTime))
        }
    }

    @Test
    fun `a page outside the query overlapping it in system time matters only where the query sees polygon bounds`() {
        for (page in listOf(TestPage(0, true, 25, 30, 0), TestPage(0, true, 25, 30, 15))) {
            assertEquals(MAY_AFFECT, classify(page, projectsTemporalCols = true))
            assertNull(classify(page, projectsTemporalCols = true, clampValidTime = true))
            assertNull(classify(page, projectsTemporalCols = false))
        }
    }

    @Test
    fun `a page after the query in system time may affect an emit row only if it spans all valid time`() {
        for ((projectsTemporalCols, clampValidTime) in listOf(false to false, true to false, true to true)) {
            assertEquals(
                MAY_AFFECT, classify(TestPage(0, true, Long.MIN_VALUE, Long.MAX_VALUE, 20), projectsTemporalCols, clampValidTime)
            )
            assertNull(classify(TestPage(0, true, 0, 30, 20), projectsTemporalCols, clampValidTime))
        }
    }
}
