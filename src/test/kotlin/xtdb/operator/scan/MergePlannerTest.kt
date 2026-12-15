package xtdb.operator.scan

import com.carrotsearch.hppc.ByteArrayList
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import xtdb.api.error.Fault
import xtdb.operator.scan.MergePlannerTest.RenderedMergeTask.Companion.page
import xtdb.operator.scan.MergePlannerTest.RenderedMergeTask.Companion.render
import xtdb.segment.PageSelection.PageClass
import xtdb.operator.scan.TestSegment.Companion.scanClassifier
import xtdb.operator.scan.TestSegment.Companion.seg
import xtdb.operator.scan.TestSegment.Companion.tm
import xtdb.segment.Segment
import xtdb.operator.scan.TestTrie.Companion.b
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.util.closeAll
import java.util.function.Predicate

class MergePlannerTest {

    private fun plan(segments: List<Segment>, pathPred: Predicate<ByteArray>?, classifier: ScanPageClassifier) =
        MergePlanner.plan(segments, pathPred, classifier).asSequence().toList()

    private val emit = TestSegment.PageMeta(PageClass.EMIT, tm(0, 10, 1))
    private val emitElsewhen = TestSegment.PageMeta(PageClass.EMIT, tm(20, 30, 1))
    private val mayAffect = TestSegment.PageMeta(PageClass.MAY_AFFECT, tm(0, 10, 2))
    private val mayAffectElsewhen = TestSegment.PageMeta(PageClass.MAY_AFFECT, tm(20, 30, 2))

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
            val t1 = seg("t1",
                b(b(null, TestTrie.l(0), null, TestTrie.l(1)), TestTrie.l(2), null, TestTrie.l(3))
            )
            val log = seg("log", TestTrie.l(0))
            val log2 = seg("log2", b(null, null, TestTrie.l(0), TestTrie.l(1)))

            plan(listOf(t1, log, log2), null, scanClassifier()).render()
                .shouldBe(
                    listOf(
                        RenderedMergeTask.path(0, 0).pages("log" page 0),
                        RenderedMergeTask.path(0, 1).pages("t1" page 0, "log" page 0),
                        RenderedMergeTask.path(0, 2).pages("log" page 0),
                        RenderedMergeTask.path(0, 3).pages("t1" page 1, "log" page 0),
                        RenderedMergeTask.path(1).pages("t1" page 2, "log" page 0),
                        RenderedMergeTask.path(2).pages("log" page 0, "log2" page 0),
                        RenderedMergeTask.path(3).pages("t1" page 3, "log" page 0, "log2" page 1)
                    )
                )
        }

        withClue("part 2") {
            val t1 = seg("t1",
                b(b(null, TestTrie.l(0), null, TestTrie.l(1)), TestTrie.l(2), null, TestTrie.l(3))
            )
            val t2 = seg(
                "t2",
                b(
                    b(
                        TestTrie.l(0),
                        TestTrie.l(1),
                        null,
                        b(null, TestTrie.l(2), null, TestTrie.l(3))
                    ),
                    null, null,
                    b(null, TestTrie.l(4), null, TestTrie.l(5))
                )
            )

            plan(listOf(t1, t2), null, scanClassifier()).render()
                .shouldBe(
                    listOf(
                        RenderedMergeTask.path(0, 0).pages("t2" page 0),
                        RenderedMergeTask.path(0, 1).pages("t1" page 0, "t2" page 1),
                        RenderedMergeTask.path(0, 3, 0).pages("t1" page 1),
                        RenderedMergeTask.path(0, 3, 1).pages("t1" page 1, "t2" page 2),
                        RenderedMergeTask.path(0, 3, 2).pages("t1" page 1),
                        RenderedMergeTask.path(0, 3, 3).pages("t1" page 1, "t2" page 3),
                        RenderedMergeTask.path(1).pages("t1" page 2),
                        RenderedMergeTask.path(3, 0).pages("t1" page 3),
                        RenderedMergeTask.path(3, 1).pages("t1" page 3, "t2" page 4),
                        RenderedMergeTask.path(3, 2).pages("t1" page 3),
                        RenderedMergeTask.path(3, 3).pages("t1" page 3, "t2" page 5)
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
        val a = seg("a", b(null, TestTrie.l(0), null, null))
        val b = seg("b",
            b(null, b(null, null, b(null, null, null, TestTrie.l(0)), null), null, null)
        )

        plan(listOf(a, b), null, scanClassifier()).render()
            .shouldBe(
                listOf(
                    RenderedMergeTask.path(1, 0).pages("a" page 0),
                    RenderedMergeTask.path(1, 1).pages("a" page 0),
                    RenderedMergeTask.path(1, 2, 0).pages("a" page 0),
                    RenderedMergeTask.path(1, 2, 1).pages("a" page 0),
                    RenderedMergeTask.path(1, 2, 2).pages("a" page 0),
                    RenderedMergeTask.path(1, 2, 3).pages("a" page 0, "b" page 0),
                    RenderedMergeTask.path(1, 3).pages("a" page 0),
                )
            )
    }

    private fun partSeg(name: String, part: List<Byte>, subtree: TestTrie.Companion.Builder, metadataLog: MutableList<String>? = null) =
        TestSegment(
            name,
            TestTrie(part.indices.reversed().fold(subtree) { child, depth ->
                b(*Array(DEFAULT_LEVEL_WIDTH) { if (it == part[depth].toInt()) child else null })
            }.build()),
            part = part.toByteArray(),
            metadataLog = metadataLog,
        )

    private fun Segment.Page.render() = (this as TestSegment.Page).let { "${it.name}/${it.pageIdx}" }

    private fun List<MergeTask>.renderWithYields() = map { task ->
        when (task) {
            is MergeTask.Merge -> "merge ${task.path.toList()} ${task.pages.map { it.render() }}"
            is MergeTask.Yield -> "yield ${task.pages.map { it.render() }}"
        }
    }

    @Test
    fun `leaves in overlapping recency buckets each join the merges they cover, ordered by segment then trie`() = runTest {
        val a = seg("a", TestTrie.r(b(TestTrie.l(0), TestTrie.l(1), null, null), TestTrie.l(2)))
        val root = seg("root", TestTrie.l(0))

        plan(listOf(a, root), null, scanClassifier()).render()
            .shouldBe(
                listOf(
                    RenderedMergeTask.path(0).pages("a" page 0, "a" page 2, "root" page 0),
                    RenderedMergeTask.path(1).pages("a" page 1, "a" page 2, "root" page 0),
                    RenderedMergeTask.path(2).pages("a" page 2, "root" page 0),
                    RenderedMergeTask.path(3).pages("a" page 2, "root" page 0),
                )
            )
    }

    @Test
    fun `a part segment's leaves split the merges above its part`() = runTest {
        val root = seg("root", TestTrie.l(0))
        val part = partSeg("part", listOf(1, 2), b(null, null, null, TestTrie.l(0)))

        plan(listOf(root, part), null, scanClassifier()).render()
            .shouldBe(
                listOf(
                    RenderedMergeTask.path(0).pages("root" page 0),
                    RenderedMergeTask.path(1, 0).pages("root" page 0),
                    RenderedMergeTask.path(1, 1).pages("root" page 0),
                    RenderedMergeTask.path(1, 2, 0).pages("root" page 0),
                    RenderedMergeTask.path(1, 2, 1).pages("root" page 0),
                    RenderedMergeTask.path(1, 2, 2).pages("root" page 0),
                    RenderedMergeTask.path(1, 2, 3).pages("root" page 0, "part" page 0),
                    RenderedMergeTask.path(1, 3).pages("root" page 0),
                    RenderedMergeTask.path(2).pages("root" page 0),
                    RenderedMergeTask.path(3).pages("root" page 0),
                )
            )
    }

    @Test
    fun `the path predicate is never asked about a path beneath one it rejected`() = runTest {
        val root = seg("root", TestTrie.l(0))
        val t1 = seg("t1", b(TestTrie.l(0), null, b(TestTrie.l(1), TestTrie.l(2), null, null), null))
        val asked = mutableListOf<List<Byte>>()

        plan(listOf(root, t1), { path -> asked += path.toList(); path.firstOrNull() != 2.toByte() }, scanClassifier()).render()
            .shouldBe(
                listOf(
                    RenderedMergeTask.path(0).pages("root" page 0, "t1" page 0),
                    RenderedMergeTask.path(1).pages("root" page 0),
                    RenderedMergeTask.path(3).pages("root" page 0),
                )
            )

        asked.filter { it.size > 1 && it[0] == 2.toByte() } shouldBe emptyList()
    }

    @Test
    fun `under an IID-set predicate, one merge spans the paths a rejected subtree would have split`() = runTest {
        val root = seg("root", TestTrie.l(0))
        val t1 = seg("t1", b(null, null, b(TestTrie.l(0), TestTrie.l(1), null, null), null))
        val iids = listOf(byteArrayOf(0, 1, 2, 3, 0, 1, 2, 3), byteArrayOf(1, 3, 2, 1, 0, 0, 3, 2))
        val pathPred = Predicate<ByteArray> { path -> iids.any { it.size >= path.size && path.indices.all { i -> it[i] == path[i] } } }

        plan(listOf(root, t1), pathPred, scanClassifier()).render()
            .shouldBe(listOf(RenderedMergeTask.path().pages("root" page 0)))
    }

    @Test
    fun `under an IID-set predicate, accepted leaves merge at their own paths, and a run split only by a rejected leaf merges once`() = runTest {
        val root = seg("root", TestTrie.l(0))
        val t1 = seg("t1",
            b(
                b(TestTrie.l(0), TestTrie.l(1), null, null),
                null,
                b(TestTrie.l(2), null, null, null),
                null
            )
        )
        val t2 = seg("t2",
            b(b(b(null, null, null, TestTrie.l(0)), null, null, null), null, null, null)
        )
        val iids = listOf(byteArrayOf(0, 0, 0, 1, 2, 3, 0, 1), byteArrayOf(0, 0, 1, 3, 2, 1, 0, 0), byteArrayOf(0, 1, 2, 0, 3, 3, 1, 2))
        val pathPred = Predicate<ByteArray> { path -> iids.any { it.size >= path.size && path.indices.all { i -> it[i] == path[i] } } }
        val metrics = ScanMetrics("xtdb", "test")

        plan(listOf(root, t1, t2), pathPred, scanClassifier(metrics)).render()
            .shouldBe(
                listOf(
                    RenderedMergeTask.path(0, 0).pages("root" page 0, "t1" page 0),
                    RenderedMergeTask.path(0, 1).pages("root" page 0, "t1" page 1),
                )
            )

        (metrics.pagesPruned to metrics.pagesUsed) shouldBe (0L to 3L)
    }

    @Test
    fun `part segments at nested parts each split the merges above their part`() = runTest {
        val root = seg("root", TestTrie.l(0))
        val outer = partSeg("outer", listOf(1),
            b(null, null, null, b(null, null, null, TestTrie.l(0)))
        )
        val inner = partSeg("inner", listOf(1, 2),
            b(TestTrie.l(0), b(TestTrie.l(1), null, null, null), null, null)
        )

        plan(listOf(root, outer, inner), null, scanClassifier()).renderWithYields()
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

    @Test
    fun `a merge with no emit page is dropped, and pages are yielded after the merges that kept them`() = runTest {
        val t1 = seg("t1",
            b(TestTrie.l(0), TestTrie.l(1), TestTrie.l(2), null), pageMetas = mapOf(0 to mayAffect, 1 to emit, 2 to mayAffect))
        val log = seg("log", TestTrie.l(0), pageMetas = mapOf(0 to mayAffect))
        val metrics = ScanMetrics("xtdb", "test")

        plan(listOf(t1, log), null, scanClassifier(metrics)).renderWithYields()
            .shouldBe(
                listOf(
                    "merge [1] [t1/1, log/0]",
                    "yield [t1/1]",
                    "yield [log/0]",
                )
            )

        (metrics.pagesPruned to metrics.pagesUsed) shouldBe (2L to 2L)
    }

    @Test
    fun `a page in several merges counts once, as used if any of them kept it`() = runTest {
        val root = seg("root", TestTrie.l(0), pageMetas = mapOf(0 to mayAffect))
        val t1 = seg("t1", b(TestTrie.l(0), null, null, TestTrie.l(1)), pageMetas = mapOf(0 to emit, 1 to emitElsewhen))
        val metrics = ScanMetrics("xtdb", "test")

        plan(listOf(root, t1), null, scanClassifier(metrics)).render()
            .shouldBe(
                listOf(
                    RenderedMergeTask.path(0).pages("t1" page 0, "root" page 0),
                    RenderedMergeTask.path(3).pages("t1" page 1),
                )
            )

        (metrics.pagesPruned to metrics.pagesUsed) shouldBe (0L to 3L)
    }

    @Test
    fun `each merged page is yielded once the plan leaves its leaf's range`() = runTest {
        val closeLog = mutableListOf<TestSegment.Page>()
        val t1 = seg("t1",
            b(b(null, TestTrie.l(0), null, TestTrie.l(1)), TestTrie.l(2), null, TestTrie.l(3)), closeLog)
        val log = seg("log", TestTrie.l(0), closeLog)

        plan(listOf(t1, log), null, scanClassifier()).renderWithYields(closeLog)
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
        val t1 = seg("t1", b(TestTrie.l(0), null, null, TestTrie.l(1)), closeLog, pageMetas = mapOf(0 to mayAffect))
        val t2 = seg("t2",
            b(b(TestTrie.l(0), TestTrie.l(1), TestTrie.l(2), TestTrie.l(3)), null, null, null), closeLog, pageMetas = mapOf(1 to emitElsewhen, 2 to emitElsewhen, 3 to emitElsewhen))

        plan(listOf(t1, t2), null, scanClassifier()).renderWithYields(closeLog)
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
        val t1 = seg("t1",
            b(TestTrie.l(0), null, null, TestTrie.l(1)), closeLog, pageMetas = mapOf(0 to emit, 1 to emit))
        val log = seg("log", TestTrie.l(0), closeLog, pageMetas = mapOf(0 to mayAffectElsewhen))

        plan(listOf(t1, log), null, scanClassifier()).renderWithYields(closeLog)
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
        plan(emptyList(), null, scanClassifier()).shouldBe(emptyList())
        plan(listOf(seg("t1", b(TestTrie.l(0), TestTrie.l(1), null, null))), { it.isEmpty() }, scanClassifier()).shouldBe(emptyList())
    }

    @Test
    fun `a leaf past the last bucket fails the plan rather than joining no merge`() = runTest {
        val outOfRange = seg("t1",
            b(b(null, null, null, TestTrie.l(0), TestTrie.l(1)), TestTrie.l(2))
        )

        shouldThrow<Fault> { plan(listOf(outOfRange), null, scanClassifier()) }
    }
    @Test
    fun `a segment's metadata opens only once the plan is pulled as far as its part, and closes before the plan goes on`() {
        val log = mutableListOf<String>()
        val root = TestSegment("root", TestTrie(TestTrie.l(0).build()), metadataLog = log)
        val early = partSeg("early", listOf(0), TestTrie.l(0), log)
        val late = partSeg("late", listOf(3), TestTrie.l(0), log)

        val tasks = MergePlanner.plan(listOf(root, early, late), null, scanClassifier())
        log shouldBe emptyList()

        val first = tasks.next() as MergeTask.Merge
        first.path.toList() shouldBe listOf<Byte>(0)
        log shouldBe listOf("open root", "close root", "open early", "close early")

        tasks.asSequence().toList()
        log shouldBe listOf("open root", "close root", "open early", "close early", "open late", "close late")
    }

    @Test
    fun `a segment whose part the path predicate rejects is never opened`() {
        val log = mutableListOf<String>()
        val root = TestSegment("root", TestTrie(TestTrie.l(0).build()), metadataLog = log)
        val rejected = partSeg("rejected", listOf(2), TestTrie.l(0), log)

        plan(listOf(root, rejected), { path -> path.firstOrNull() != 2.toByte() }, scanClassifier()).render()
            .shouldBe(listOf(RenderedMergeTask.path().pages("root" page 0)))

        log shouldBe listOf("open root", "close root")
    }

    @Test
    fun `a leaf above its segment's part merges as though it sat at the part`() {
        val root = seg("root", TestTrie.l(0))
        val part = TestSegment("part", TestTrie(TestTrie.l(0).build()), part = byteArrayOf(1, 2))

        plan(listOf(root, part), null, scanClassifier()).renderWithYields()
            .shouldBe(
                listOf(
                    "merge [0] [root/0]",
                    "merge [1, 0] [root/0]",
                    "merge [1, 1] [root/0]",
                    "merge [1, 2] [root/0, part/0]",
                    "yield [part/0]",
                    "merge [1, 3] [root/0]",
                    "merge [2] [root/0]",
                    "merge [3] [root/0]",
                    "yield [root/0]",
                )
            )
    }

    @Test
    fun `a leaf outside its segment's part fails the plan`() {
        val misplaced = TestSegment("misplaced", TestTrie(b(TestTrie.l(0), null, null, null).build()), part = byteArrayOf(1))

        shouldThrow<Fault> { plan(listOf(misplaced), null, scanClassifier()) }
    }
    @Test
    fun `a part the walk reaches splits the merges above it, even where it holds no page under the path predicate`() {
        val root = seg("root", TestTrie.l(0))
        val part = partSeg("part", listOf(2), b(TestTrie.l(0), null, null, null))

        plan(listOf(root, part), { path -> path.size < 2 || path[1] != 0.toByte() }, scanClassifier()).render()
            .shouldBe(
                listOf(
                    RenderedMergeTask.path(0).pages("root" page 0),
                    RenderedMergeTask.path(1).pages("root" page 0),
                    RenderedMergeTask.path(2).pages("root" page 0),
                    RenderedMergeTask.path(3).pages("root" page 0),
                )
            )
    }
}
