package xtdb.segment

import com.carrotsearch.hppc.ByteArrayList
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import xtdb.api.error.Fault
import xtdb.segment.MergePlannerTest.RenderedMergeTask.Companion.page
import xtdb.segment.MergePlannerTest.RenderedMergeTask.Companion.path
import xtdb.segment.MergePlannerTest.RenderedMergeTask.Companion.render
import xtdb.segment.TestSegment.Companion.seg
import xtdb.segment.TestTrie.Companion.Builder
import xtdb.segment.TestTrie.Companion.b
import xtdb.segment.TestTrie.Companion.l
import xtdb.segment.TestTrie.Companion.r
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.util.closeAll
import java.util.function.Predicate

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

            MergePlanner.plan(listOf(t1, log, log2), null, classifier = null).render()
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

            MergePlanner.plan(listOf(t1, t2), null, classifier = null).render()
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
    fun `a shallower leaf joins a merge at each path another segment splits beneath it`() = runTest {
        val a = seg("a", b(null, l(0), null, null))
        val b = seg("b", b(null, b(null, null, b(null, null, null, l(0)), null), null, null))

        MergePlanner.plan(listOf(a, b), null, classifier = null).render()
            .shouldBe(
                listOf(
                    path(1, 0).pages("a" page 0),
                    path(1, 1).pages("a" page 0),
                    path(1, 2, 0).pages("a" page 0),
                    path(1, 2, 1).pages("a" page 0),
                    path(1, 2, 2).pages("a" page 0),
                    path(1, 2, 3).pages("a" page 0, "b" page 0),
                    path(1, 3).pages("a" page 0),
                )
            )
    }

    private fun partSeg(name: String, part: List<Byte>, subtree: Builder) =
        TestSegment(
            name,
            TestTrie(part.indices.reversed().fold(subtree) { child, depth ->
                b(*Array(DEFAULT_LEVEL_WIDTH) { if (it == part[depth].toInt()) child else null })
            }.build()),
            part = part.toByteArray()
        )

    private fun Segment.Page<*>.render() = (this as TestSegment.Page).let { "${it.name}/${it.pageIdx}" }

    private fun List<MergeTask>.renderWithYields() = map { task ->
        when (task) {
            is MergeTask.Merge -> "merge ${task.path.toList()} ${task.pages.map { it.render() }}"
            is MergeTask.Yield -> "yield ${task.pages.map { it.render() }}"
        }
    }

    @Test
    fun `leaves in overlapping recency buckets each join the merges they cover, ordered by segment then trie`() = runTest {
        val a = seg("a", r(b(l(0), l(1), null, null), l(2)))
        val root = seg("root", l(0))

        MergePlanner.plan(listOf(a, root), null, classifier = null).render()
            .shouldBe(
                listOf(
                    path(0).pages("a" page 0, "a" page 2, "root" page 0),
                    path(1).pages("a" page 1, "a" page 2, "root" page 0),
                    path(2).pages("a" page 2, "root" page 0),
                    path(3).pages("a" page 2, "root" page 0),
                )
            )
    }

    @Test
    fun `a part segment's leaves split the merges above its part`() = runTest {
        val root = seg("root", l(0))
        val part = partSeg("part", listOf(1, 2), b(null, null, null, l(0)))

        MergePlanner.plan(listOf(root, part), null, classifier = null).render()
            .shouldBe(
                listOf(
                    path(0).pages("root" page 0),
                    path(1, 0).pages("root" page 0),
                    path(1, 1).pages("root" page 0),
                    path(1, 2, 0).pages("root" page 0),
                    path(1, 2, 1).pages("root" page 0),
                    path(1, 2, 2).pages("root" page 0),
                    path(1, 2, 3).pages("root" page 0, "part" page 0),
                    path(1, 3).pages("root" page 0),
                    path(2).pages("root" page 0),
                    path(3).pages("root" page 0),
                )
            )
    }

    @Test
    fun `the path predicate is never asked about a path beneath one it rejected`() = runTest {
        val root = seg("root", l(0))
        val t1 = seg("t1", b(l(0), null, b(l(1), l(2), null, null), null))
        val asked = mutableListOf<List<Byte>>()

        MergePlanner.plan(listOf(root, t1), { path -> asked += path.toList(); path.firstOrNull() != 2.toByte() }, classifier = null).render()
            .shouldBe(
                listOf(
                    path(0).pages("root" page 0, "t1" page 0),
                    path(1).pages("root" page 0),
                    path(3).pages("root" page 0),
                )
            )

        asked.filter { it.size > 1 && it[0] == 2.toByte() } shouldBe emptyList()
    }

    @Test
    fun `under an IID-set predicate, one merge spans the paths a rejected subtree would have split`() = runTest {
        val root = seg("root", l(0))
        val t1 = seg("t1", b(null, null, b(l(0), l(1), null, null), null))
        val iids = listOf(byteArrayOf(0, 1, 2, 3, 0, 1, 2, 3), byteArrayOf(1, 3, 2, 1, 0, 0, 3, 2))
        val pathPred = Predicate<ByteArray> { path -> iids.any { it.size >= path.size && path.indices.all { i -> it[i] == path[i] } } }

        MergePlanner.plan(listOf(root, t1), pathPred, classifier = null).render()
            .shouldBe(listOf(path().pages("root" page 0)))
    }

    @Test
    fun `under an IID-set predicate, accepted leaves merge at their own paths, and a run split only by a rejected leaf merges once`() = runTest {
        val root = seg("root", l(0))
        val t1 = seg("t1", b(b(l(0), l(1), null, null), null, b(l(2), null, null, null), null))
        val t2 = seg("t2", b(b(b(null, null, null, l(0)), null, null, null), null, null, null))
        val iids = listOf(byteArrayOf(0, 0, 0, 1, 2, 3, 0, 1), byteArrayOf(0, 0, 1, 3, 2, 1, 0, 0), byteArrayOf(0, 1, 2, 0, 3, 3, 1, 2))
        val pathPred = Predicate<ByteArray> { path -> iids.any { it.size >= path.size && path.indices.all { i -> it[i] == path[i] } } }
        val filterCalls = mutableListOf<List<String>>()

        MergePlanner.plan(listOf(root, t1, t2), pathPred, classifier = null) { pages -> filterCalls += pages.map { it.render() }; pages }.render()
            .shouldBe(
                listOf(
                    path(0, 0).pages("root" page 0, "t1" page 0),
                    path(0, 1).pages("root" page 0, "t1" page 1),
                )
            )

        filterCalls shouldBe listOf(listOf("root/0", "t1/0"), listOf("root/0", "t1/1"))
    }

    @Test
    fun `part segments at nested parts each split the merges above their part`() = runTest {
        val root = seg("root", l(0))
        val outer = partSeg("outer", listOf(1), b(null, null, null, b(null, null, null, l(0))))
        val inner = partSeg("inner", listOf(1, 2), b(l(0), b(l(1), null, null, null), null, null))

        MergePlanner.plan(listOf(root, outer, inner), null, classifier = null).renderWithYields()
            .shouldBe(
                listOf(
                    "merge [0] [root/0]",
                    "merge [1, 0] [root/0]",
                    "merge [1, 1] [root/0]",
                    "merge [1, 2, 0] [root/0, inner/0]",
                    "yield [inner/0]",
                    "merge [1, 2, 1, 0] [root/0, inner/1]",
                    "yield [inner/1]",
                    "merge [1, 2, 1, 1] [root/0]",
                    "merge [1, 2, 1, 2] [root/0]",
                    "merge [1, 2, 1, 3] [root/0]",
                    "merge [1, 2, 2] [root/0]",
                    "merge [1, 2, 3] [root/0]",
                    "merge [1, 3, 0] [root/0]",
                    "merge [1, 3, 1] [root/0]",
                    "merge [1, 3, 2] [root/0]",
                    "merge [1, 3, 3] [root/0, outer/0]",
                    "yield [outer/0]",
                    "merge [2] [root/0]",
                    "merge [3] [root/0]",
                    "yield [root/0]",
                )
            )
    }

    private fun partPred(vararg part: Byte) = Predicate<ByteArray> { path ->
        val len = minOf(path.size, part.size)
        (0..<len).all { path[it] == part[it] }
    }

    @Test
    fun `under a part's predicate, a subtree off the part leaves one merge above the part`() = runTest {
        val root = seg("root", l(0))
        val off = seg("off", b(b(l(0), null, null, null), null, null, null))

        MergePlanner.plan(listOf(root, off), partPred(1, 2), classifier = null).render()
            .shouldBe(listOf(path().pages("root" page 0)))
    }

    @Test
    fun `under a part's predicate, merges beneath the part sit at their exact paths`() = runTest {
        val root = seg("root", l(0))
        val off = seg("off", b(b(l(0), null, null, null), null, null, null))
        val part = partSeg("part", listOf(1, 2), b(null, l(0), null, null))

        MergePlanner.plan(listOf(root, off, part), partPred(1, 2), classifier = null).render()
            .shouldBe(
                listOf(
                    path(1, 2, 0).pages("root" page 0),
                    path(1, 2, 1).pages("root" page 0, "part" page 0),
                    path(1, 2, 2).pages("root" page 0),
                    path(1, 2, 3).pages("root" page 0),
                )
            )
    }

    @Test
    fun `a merge the page filter leaves empty is dropped, and pages are yielded after the merges that kept them`() = runTest {
        val t1 = seg("t1", b(l(0), l(1), l(2), null))
        val log = seg("log", l(0))
        val filterCalls = mutableListOf<List<String>>()

        MergePlanner.plan(listOf(t1, log), null, classifier = null) { pages ->
            val rendered = pages.map { it.render() }
            filterCalls += rendered
            when {
                "t1/0" in rendered -> null
                "t1/1" in rendered -> pages.filter { it.render() != "log/0" }
                "t1/2" in rendered -> emptyList()
                else -> pages
            }
        }.renderWithYields()
            .shouldBe(
                listOf(
                    "merge [1] [t1/1]",
                    "yield [t1/1]",
                    "merge [3] [log/0]",
                    "yield [log/0]",
                )
            )

        filterCalls shouldBe listOf(listOf("t1/0", "log/0"), listOf("t1/1", "log/0"), listOf("t1/2", "log/0"), listOf("log/0"))
    }

    @Test
    fun `each merged page is yielded once the plan leaves its leaf's range`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1", b(b(null, l(0), null, l(1)), l(2), null, l(3)), closeLog)
        val log = seg("log", l(0), closeLog)

        MergePlanner.plan(listOf(t1, log), null, classifier = null).renderWithYields(closeLog)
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

        MergePlanner.plan(listOf(t1, t2), null, classifier = null, filterPages = dropT1Page0AfterT2Page0).renderWithYields(closeLog)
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

        MergePlanner.plan(listOf(t1, log), null, classifier = null, filterPages = dropLog).renderWithYields(closeLog)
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
        MergePlanner.plan(emptyList(), null, classifier = null).shouldBe(emptyList())
        MergePlanner.plan(listOf(seg("t1", b(l(0), l(1), null, null))), { it.isEmpty() }, classifier = null).shouldBe(emptyList())
    }

    @Test
    fun `a leaf past the last bucket fails the plan rather than joining no merge`() = runTest {
        val outOfRange = seg("t1", b(b(null, null, null, l(0), l(1)), l(2)))

        shouldThrow<Fault> { MergePlanner.plan(listOf(outOfRange), null, classifier = null) }
    }
}
