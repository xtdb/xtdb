package xtdb.operator.scan

import io.kotest.assertions.withClue
import io.kotest.matchers.shouldBe
import io.kotest.property.arbitrary.arbitrary
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Test
import xtdb.operator.scan.MergeTask.Merge
import xtdb.operator.scan.MergeTask.Yield
import xtdb.segment.PageSelection.PageClass
import xtdb.operator.scan.TestSegment.Companion.scanClassifier
import xtdb.operator.scan.TestSegment.Companion.tm
import xtdb.segment.PageSelection
import xtdb.segment.Segment
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.util.TemporalBounds
import java.util.Arrays
import java.util.Objects
import java.util.function.Predicate
import kotlin.random.Random

private fun TestTrie.Companion.Builder.render(): String = when (this) {
    is TestTrie.Companion.Builder.Branch -> children.joinToString(", ", "b(", ")") { it?.render() ?: "_" }
    is TestTrie.Companion.Builder.Recency -> buckets.joinToString(", ", "r(", ")") { it.render() }
    is TestTrie.Companion.Builder.Leaf -> "l($pageIdx)"
}

private fun List<Byte>.isPrefixOf(other: List<Byte>) = size <= other.size && other.subList(0, size) == this
private fun List<Byte>.isStrictPrefixOf(other: List<Byte>) = size < other.size && isPrefixOf(other)
private fun List<Byte>.overlaps(other: List<Byte>) = isPrefixOf(other) || other.isPrefixOf(this)
private fun List<Byte>.endsBefore(other: List<Byte>) = !overlaps(other) && Arrays.compare(toByteArray(), other.toByteArray()) < 0

private fun Segment.Page.id() = (this as TestSegment.Page).let { "${it.name}/${it.pageIdx}" }

class MergePlannerPropertyTest {

    private class Leaf(val segIdx: Int, val id: String, val pageIdx: Int, val path: List<Byte>)

    private class SegSpec(val name: String, val part: List<Byte>?, val trie: TestTrie.Companion.Builder) {
        fun leaves(segIdx: Int): List<Leaf> = buildList {
            fun walk(node: TestTrie.Companion.Builder, path: List<Byte>) {
                when (node) {
                    is TestTrie.Companion.Builder.Branch -> node.children.forEachIndexed { idx, child -> child?.let { walk(it, path + idx.toByte()) } }
                    is TestTrie.Companion.Builder.Recency -> node.buckets.forEach { walk(it, path) }
                    is TestTrie.Companion.Builder.Leaf -> add(Leaf(segIdx, "$name/${node.pageIdx}", node.pageIdx, path))
                }
            }

            walk(trie, emptyList())
        }

        fun segment(pageClasses: PageClassSpec, metadataLog: MutableList<String>? = null) =
            TestSegment(
                name, TestTrie(trie.build()), part = part?.toByteArray(),
                pageMetas = leaves(0).associate { it.pageIdx to pageClasses.meta(it.id) },
                metadataLog = metadataLog,
            )

        override fun toString() = "$name${part?.let { " at $it" } ?: ""}: ${trie.render()}"
    }

    private sealed interface PathPredSpec {
        val pred: Predicate<ByteArray>?

        object Unpruned : PathPredSpec {
            override val pred = null
            override fun toString() = "no path predicate"
        }

        class Iids(val iids: List<List<Byte>>) : PathPredSpec {
            override val pred = Predicate<ByteArray> { path ->
                iids.any { iid -> path.size <= iid.size && path.indices.all { path[it] == iid[it] } }
            }

            override fun toString() = "IIDs $iids"
        }
    }

    private class PageClassSpec(val seed: Int?) {
        fun meta(id: String): TestSegment.PageMeta {
            seed ?: return TestSegment.EMIT_ALL_TIME
            val hash = Objects.hash(seed, id)
            val validFrom = Math.floorMod(hash, 4) * 10L
            val systemFrom = Math.floorMod(hash / 4, 3).toLong()
            val pageClass = if (Math.floorMod(hash / 12, 3) == 0) PageClass.EMIT else PageClass.MAY_AFFECT
            return TestSegment.PageMeta(pageClass, tm(validFrom, validFrom + 15, systemFrom))
        }

        fun select(leaves: List<Leaf>): List<Leaf> {
            val pages = leaves.map { leaf ->
                val meta = meta(leaf.id)
                Segment.Page.page(leaf.path.toByteArray(), true, meta.temporalMetadata, Long.MAX_VALUE, meta.classification) { error("load") }
            }
            return selection.select(pages).map { leaves[it] }
        }

        override fun toString() = seed?.let { "page classes $it" } ?: "every page EMIT"

        companion object {
            private val selection =
                PageSelection(TemporalBounds(), projectsTemporalCols = false, clampValidTime = false)
        }
    }

    private class Case(val segs: List<SegSpec>, val pathPred: PathPredSpec, val pageClasses: PageClassSpec) {
        val leaves = segs.flatMapIndexed { segIdx, seg -> seg.leaves(segIdx) }

        val accepted = leaves.filter { pathPred.pred?.test(it.path.toByteArray()) ?: true }

        val acceptedParts = segs.mapNotNull { it.part }.filter { pathPred.pred?.test(it.toByteArray()) ?: true }

        override fun toString() = (segs.map { it.toString() } + pathPred.toString() + pageClasses.toString()).joinToString("\n", "\n")
    }

    companion object {
        private const val ITERATIONS = 500
        private const val MAX_DEPTH = 5

        private fun Random.node(depth: Int, nextPageIdx: () -> Int, recencyAllowed: Boolean = true): TestTrie.Companion.Builder = when {
            depth >= MAX_DEPTH || nextInt(3) == 0 -> TestTrie.l(nextPageIdx())

            recencyAllowed && nextInt(6) == 0 ->
                TestTrie.r(*Array(1 + nextInt(2)) { node(depth, nextPageIdx, recencyAllowed = false) })

            else -> {
                val forced = nextInt(DEFAULT_LEVEL_WIDTH)
                TestTrie.b(*Array(DEFAULT_LEVEL_WIDTH) {
                    if (it == forced || nextBoolean()) node(
                        depth + 1,
                        nextPageIdx
                    ) else null
                })
            }
        }

        private fun Random.part() = List(1 + nextInt(3)) { (1 + nextInt(2)).toByte() }

        private fun Random.segSpec(idx: Int): SegSpec {
            var pageIdx = 0
            val part = if (nextBoolean()) null else part()
            val subtree = node(part?.size ?: 0, { pageIdx++ })

            return SegSpec(
                "s$idx", part,
                part?.indices?.reversed()?.fold(subtree) { child, depth ->
                    TestTrie.b(*Array(DEFAULT_LEVEL_WIDTH) { if (it == part[depth].toInt()) child else null })
                } ?: subtree
            )
        }

        private fun Random.pathPred(): PathPredSpec = when (nextInt(2)) {
            0 -> PathPredSpec.Unpruned
            else -> PathPredSpec.Iids(List(1 + nextInt(3)) { List(8) { nextInt(DEFAULT_LEVEL_WIDTH).toByte() } })
        }

        private val cases = arbitrary { rs ->
            val rnd = rs.random
            Case(
                List(1 + rnd.nextInt(4)) { rnd.segSpec(it) },
                rnd.pathPred(),
                PageClassSpec(if (rnd.nextBoolean()) null else rnd.nextInt())
            )
        }
    }

    private fun Case.plan(metrics: ScanMetrics = ScanMetrics("xtdb", "test"), metadataLog: MutableList<String>? = null): List<MergeTask> =
        MergePlanner.plan(segs.map { it.segment(pageClasses, metadataLog) }, pathPred.pred, scanClassifier(metrics)).asSequence().toList()

    private fun List<MergeTask>.merges() = withIndex().mapNotNull { (idx, task) -> (task as? Merge)?.let { IndexedValue(idx, it) } }

    @Test
    fun `merges are in IID order, overlap no other merge, and sit no deeper than another leaf or segment part forces`() = runTest {
        checkAll(ITERATIONS, cases) { case ->
            val merges = case.plan().merges()

            merges.zipWithNext().forEach { (a, b) ->
                withClue("merge ${a.index} at ${a.value.path.toList()}, then ${b.index} at ${b.value.path.toList()}") {
                    a.value.path.toList().endsBefore(b.value.path.toList()) shouldBe true
                }
            }

            for ((idx, merge) in merges) {
                val path = merge.path.toList()
                withClue("merge $idx at $path") {
                    (case.pathPred.pred?.test(merge.path) ?: true) shouldBe true

                    if (path.isNotEmpty()) {
                        val parent = path.dropLast(1)
                        (case.accepted.any { parent.isStrictPrefixOf(it.path) } || case.acceptedParts.any { parent.isStrictPrefixOf(it) }) shouldBe true
                    }
                }
            }
        }
    }

    @Test
    fun `each merge holds every leaf under the path predicate that overlaps its path, as the page selection keeps them`() = runTest {
        checkAll(ITERATIONS, cases) { case ->
            val merges = case.plan().merges()

            for ((idx, merge) in merges) {
                val path = merge.path.toList()
                val overlapping = case.accepted
                    .filter { it.path.overlaps(path) }
                    .sortedWith(compareBy({ it.segIdx }, { it.pageIdx }))

                withClue("merge $idx at $path") {
                    merge.pages.isNotEmpty() shouldBe true
                    merge.pages.map { it.id() } shouldBe case.pageClasses.select(overlapping).map { it.id }
                }
            }

            if (case.pageClasses.seed == null) {
                val merged = merges.flatMap { it.value.pages }.map { it.id() }.toSet()
                case.accepted.map { it.id }.filterNot { it in merged } shouldBe emptyList()
            }
        }
    }

    @Test
    fun `each merged page is yielded once, after every merge that includes it and before the first merge past its leaf`() = runTest {
        checkAll(ITERATIONS, cases) { case ->
            val tasks = case.plan()
            val merges = tasks.merges()
            val leaves = case.leaves.associateBy { it.id }

            val yieldedAt = tasks.withIndex()
                .flatMap { (idx, task) -> (task as? Yield)?.pages.orEmpty().map { it.id() to idx } }

            yieldedAt.map { it.first }.sorted() shouldBe merges.flatMap { it.value.pages }.map { it.id() }.distinct().sorted()

            for ((id, yieldIdx) in yieldedAt) {
                val leafPath = leaves.getValue(id).path
                withClue("$id, yielded at $yieldIdx") {
                    merges.filter { (_, merge) -> merge.pages.any { it.id() == id } }
                        .filter { it.index > yieldIdx }
                        .map { it.index } shouldBe emptyList()

                    merges.firstOrNull { leafPath.endsBefore(it.value.path.toList()) }
                        ?.let { (it.index > yieldIdx) shouldBe true }
                }
            }
        }
    }
    @Test
    fun `each leaf under the path predicate is counted once, as used exactly where a merge kept it`() = runTest {
        checkAll(ITERATIONS, cases) { case ->
            val metrics = ScanMetrics("xtdb", "test")
            val merged = case.plan(metrics).merges().flatMap { it.value.pages }.map { it.id() }.toSet()

            (metrics.pagesUsed to metrics.pagesPruned) shouldBe (merged.size.toLong() to (case.accepted.size - merged.size).toLong())
        }
    }

    @Test
    fun `each segment whose part the path predicate accepts is opened once, in part order, and closed before the next opens`() = runTest {
        checkAll(ITERATIONS, cases) { case ->
            val log = mutableListOf<String>()
            case.plan(metadataLog = log)

            log shouldBe case.segs
                .filter { seg -> seg.part?.let { it in case.acceptedParts } ?: true }
                .sortedWith { a, b -> Arrays.compare((a.part ?: emptyList()).toByteArray(), (b.part ?: emptyList()).toByteArray()) }
                .flatMap { listOf("open ${it.name}", "close ${it.name}") }
        }
    }
}
