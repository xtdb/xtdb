package xtdb.segment

import com.carrotsearch.hppc.ByteArrayList
import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import xtdb.segment.MergePlannerTest.RenderedMergeTask.Companion.page
import xtdb.segment.MergePlannerTest.RenderedMergeTask.Companion.path
import xtdb.segment.MergePlannerTest.RenderedMergeTask.Companion.render
import xtdb.segment.TestSegment.Companion.seg
import xtdb.segment.TestTrie.Companion.b
import xtdb.segment.TestTrie.Companion.l
import xtdb.util.closeAll

class MergePlannerTest {

    data class RenderedMergeTask(val part: ByteArrayList, val pages: List<Page>) {
        data class Page(val segName: String, val pageIdx: Int) {
            override fun toString() = """"$segName" page $pageIdx"""
        }

        fun pages(vararg pages: Page) = copy(pages = pages.toList())

        companion object {
            fun path(vararg path: Byte) = RenderedMergeTask(ByteArrayList.from(*path), emptyList())
            infix fun String.page(pageIdx: Int) = Page(this, pageIdx)

            fun List<MergeTask>.render(): List<RenderedMergeTask> = filterIsInstance<MergeTask.Merge>().map { task ->
                RenderedMergeTask(
                    ByteArrayList.from(*task.path),
                    task.pages.map { page -> (page as TestSegment.Page).let { Page(it.name, it.pageIdx) } }
                )
            }
        }

        override fun toString() = "path(${part.toArray().joinToString()}).pages(${pages.joinToString()})"
    }

    @Test
    fun `test merge plan with null nodes #2700`() = runTest {
        withClue("part 1") {
            val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)))
            val log = seg("log", l(0))
            val log2 = seg("log2", b(null, null, l(0), l(1)))

            MergePlanner.plan(listOf(t1, log, log2), null).render()
                .shouldBe(
                    listOf(
                        path(0, 0).pages("log" page 0),
                        path(0, 1).pages("t1" page 0, "log" page 0),
                        path(0, 2).pages("log" page 0),
                        path(0, 3).pages("t1" page 1, "log" page 0),
                        path(1).pages("t1" page 2, "log" page 0),
                        path(2).pages("log" page 0, "log2" page 0),
                        path(3).pages("t1" page 3, "log" page 0, "log2" page 1)
                    )
                )
        }

        withClue("part 2") {
            val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)))
            val t2 = seg(
                "t2",
                b(
                    b(l(0), l(1), null, b(null, l(2), null, l(3))),
                    null, null,
                    b(null, l(4), null, l(5))
                )
            )

            MergePlanner.plan(listOf(t1, t2), null).render()
                .shouldBe(
                    listOf(
                        path(0, 0).pages("t2" page 0),
                        path(0, 1).pages("t1" page 0, "t2" page 1),
                        path(0, 3, 0).pages("t1" page 1),
                        path(0, 3, 1).pages("t1" page 1, "t2" page 2),
                        path(0, 3, 2).pages("t1" page 1),
                        path(0, 3, 3).pages("t1" page 1, "t2" page 3),
                        path(1).pages("t1" page 2),
                        path(3, 0).pages("t1" page 3),
                        path(3, 1).pages("t1" page 3, "t2" page 4),
                        path(3, 2).pages("t1" page 3),
                        path(3, 3).pages("t1" page 3, "t2" page 5)
                    )
                )
        }
    }

    private fun List<MergeTask>.renderWithYields(closeLog: MutableList<TestSegment.Page>) = map { task ->
        when (task) {
            is MergeTask.Merge -> ByteArrayList.from(*task.path)
            is MergeTask.Yield -> {
                closeLog.clear()
                task.pages.closeAll()
                closeLog.map { RenderedMergeTask.Page(it.name, it.pageIdx) }
            }
        }
    }

    @Test
    fun `each merged page is yielded once the plan leaves its leaf's range`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)), closeLog)
        val log = seg("log", l(0), closeLog)

        MergePlanner.plan(listOf(t1, log), null).renderWithYields(closeLog)
            .shouldBe(
                listOf(
                    ByteArrayList.from(0, 0),
                    ByteArrayList.from(0, 1),
                    listOf("t1" page 0),
                    ByteArrayList.from(0, 2),
                    ByteArrayList.from(0, 3),
                    listOf("t1" page 1),
                    ByteArrayList.from(1),
                    listOf("t1" page 2),
                    ByteArrayList.from(2),
                    ByteArrayList.from(3),
                    listOf("t1" page 3),
                    listOf("log" page 0),
                )
            )
    }

    @Test
    fun `a page is yielded at its range's end even when later merges in the range drop it`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1", b(l(0), null, null, l(1)), closeLog)
        val t2 = seg("t2", b(b(l(0), l(1), l(2), l(3)), null, null, null), closeLog)

        val dropT1Page0AfterT2Page0 = MergePlanner.PagesFilter { pages ->
            pages.filterNot { page ->
                page is TestSegment.Page && page.name == "t1" && page.pageIdx == 0
                    && pages.none { it is TestSegment.Page && it.name == "t2" && it.pageIdx == 0 }
            }
        }

        MergePlanner.plan(listOf(t1, t2), null, dropT1Page0AfterT2Page0).renderWithYields(closeLog)
            .shouldBe(
                listOf(
                    ByteArrayList.from(0, 0),
                    listOf("t2" page 0),
                    ByteArrayList.from(0, 1),
                    listOf("t2" page 1),
                    ByteArrayList.from(0, 2),
                    listOf("t2" page 2),
                    ByteArrayList.from(0, 3),
                    listOf("t2" page 3),
                    listOf("t1" page 0),
                    ByteArrayList.from(3),
                    listOf("t1" page 1),
                )
            )
    }

    @Test
    fun `a page no merge includes is never yielded`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1", b(l(0), null, null, l(1)), closeLog)
        val log = seg("log", l(0), closeLog)

        val dropLog = MergePlanner.PagesFilter { pages ->
            pages.filterNot { it is TestSegment.Page && it.name == "log" }
        }

        MergePlanner.plan(listOf(t1, log), null, dropLog).renderWithYields(closeLog)
            .shouldBe(
                listOf(
                    ByteArrayList.from(0),
                    listOf("t1" page 0),
                    ByteArrayList.from(3),
                    listOf("t1" page 1),
                )
            )
    }

    @Test
    fun `a plan with no merges is empty`() = runTest {
        MergePlanner.plan(emptyList(), null).shouldBe(emptyList())
        MergePlanner.plan(listOf(seg("t1", b(l(0), l(1), null, null))), { it.isEmpty() }).shouldBe(emptyList())
    }
}
