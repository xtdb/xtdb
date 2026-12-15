package xtdb.segment

import kotlinx.coroutines.runBlocking
import xtdb.api.error.Fault
import xtdb.segment.MergePlanner.RangeRelation.AFTER
import xtdb.segment.MergePlanner.RangeRelation.BEFORE
import xtdb.segment.MergePlanner.RangeRelation.CONTAINS
import xtdb.segment.MergeTask.Merge
import xtdb.segment.MergeTask.Yield
import xtdb.segment.Segment.PageMeta
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.trie.HashTrie
import xtdb.util.safeMap
import xtdb.util.useAll
import java.util.Arrays
import java.util.Collections
import java.util.IdentityHashMap
import java.util.function.Predicate
import kotlin.math.max

object MergePlanner {
    private const val LAST_BUCKET = (DEFAULT_LEVEL_WIDTH - 1).toByte()

    private class Leaf<L>(val path: ByteArray, val segIdx: Int, val trieOrder: Int, val segMeta: Segment.Metadata<L>, val leaf: L) {
        val pageMeta get() = segMeta.page(leaf)
    }

    private fun <L> Segment.Metadata<L>.leaves(segIdx: Int, pathPred: Predicate<ByteArray>?): List<Leaf<L>> {
        val leaves = mutableListOf<Leaf<L>>()

        fun visit(node: HashTrie.Node<L>) {
            if (node !is HashTrie.RecencyBranch && pathPred != null && !pathPred.test(node.path)) return

            when (node) {
                is HashTrie.IidBranch -> node.hashChildren.forEach { child -> child?.let { visit(it) } }
                is HashTrie.RecencyBranch -> node.buckets.forEach { visit(it.node) }
                is HashTrie.Leaf ->
                    @Suppress("UNCHECKED_CAST")
                    leaves += Leaf(node.path, segIdx, leaves.size, this, node as L)
            }
        }

        trie.rootNode?.let { visit(it) }
        return leaves
    }

    private enum class RangeRelation {
        /** The range ends at or before the point. */
        BEFORE,
        CONTAINS,
        /** The range starts after the point. */
        AFTER,
    }

    /**
     * [point] reads as zeros past its end.
     */
    private fun ByteArray.rangeRelationTo(point: ByteArray): RangeRelation {
        for (i in indices) {
            val cmp = this[i].compareTo(point.getOrElse(i) { 0 })
            if (cmp < 0) return BEFORE
            if (cmp > 0) return AFTER
        }
        return CONTAINS
    }

    /**
     * Where this range ends - null at the end of the IID space.
     */
    private fun ByteArray.end(): ByteArray? {
        var len = size
        while (len > 0 && this[len - 1] == LAST_BUCKET) len--
        if (len == 0) return null
        return copyOf(len).also { it[len - 1]++ }
    }

    private fun ByteArray.isStrictPrefixOf(other: ByteArray) =
        size < other.size && Arrays.equals(this, 0, size, other, 0, size)

    /**
     * Chooses which of a merge's pages it reads; a merge left with none, or given null, is dropped.
     * MUST depend only on the pages it is given: under a path predicate, one call stands for every merge the planner would otherwise split those pages into.
     */
    @FunctionalInterface
    fun interface PagesFilter {
        fun filterPages(pages: List<PageMeta<*>>): List<PageMeta<*>>?
    }

    @JvmStatic
    fun planSync(
        segments: List<Segment<*>>,
        pathPred: Predicate<ByteArray>?,
        filterPages: PagesFilter = PagesFilter { it }
    ) = runBlocking { plan(segments, pathPred, filterPages) }

    /**
     * The merges of the segments' pages in IID order, with a [Yield] of each merged page once the sweep passes its leaf's range.
     * A merge holds every leaf covering its path, which is the shallowest path at or below all of them with no other leaf strictly beneath it.
     *
     * @param pathPred MUST reject every path beneath one it rejects, and accept a child of every path it accepts.
     *   It drops the leaves and merges at the paths it rejects, so a merge's path may be shallower than if those leaves were there - its pages are the same.
     */
    suspend fun plan(
        segments: List<Segment<*>>,
        pathPred: Predicate<ByteArray>?,
        filterPages: PagesFilter = PagesFilter { it }
    ): List<MergeTask> =
        segments
            .filter {
                val part = it.part
                if (part == null || pathPred == null) true
                else pathPred.test(part)
            }
            .safeMap { it.openMetadata(pathPred) }.useAll { segMetas ->
                val leaves = segMetas
                    .flatMapIndexed { segIdx, segMeta -> segMeta.leaves(segIdx, pathPred) }
                    .sortedWith { a, b -> Arrays.compare(a.path, b.path) }

                val tasks = mutableListOf<MergeTask>()
                val mergedPages = Collections.newSetFromMap(IdentityHashMap<Segment.Page<*>, Boolean>())
                val covering = mutableListOf<Leaf<*>>()
                var nextIdx = 0
                var point: ByteArray? = ByteArray(0)

                fun yieldMerged(passed: List<Leaf<*>>) {
                    passed.groupBy { it.path.toList() }.entries
                        .sortedByDescending { it.key.size }
                        .forEach { (_, atPath) ->
                            atPath.map { it.pageMeta.page }
                                .filter { it in mergedPages }
                                .takeIf { it.isNotEmpty() }
                                ?.let { tasks += Yield(it) }
                        }
                }

                while (true) {
                    val pos = point ?: break
                    val passed = covering.filter { it.path.rangeRelationTo(pos) == BEFORE }
                    covering -= passed.toSet()
                    yieldMerged(passed)

                    while (nextIdx < leaves.size) {
                        val leaf = leaves[nextIdx]
                        when (leaf.path.rangeRelationTo(pos)) {
                            BEFORE -> throw Fault(
                                "leaf ${leaf.path.toList()} ends before the sweep's position ${pos.toList()}",
                                "xtdb.segment/leaf-behind-sweep"
                            )
                            CONTAINS -> covering += leaves[nextIdx++]
                            AFTER -> break
                        }
                    }

                    val upcoming = leaves.getOrNull(nextIdx)

                    if (covering.isEmpty()) {
                        point = upcoming?.path ?: break
                        continue
                    }

                    var path = pos.copyOf(max(covering.maxOf { it.path.size }, pos.indexOfLast { it != 0.toByte() } + 1))
                    while (upcoming != null && path.isStrictPrefixOf(upcoming.path)) path += 0

                    if (pathPred == null || pathPred.test(path)) {
                        filterPages.filterPages(covering.sortedWith(compareBy({ it.segIdx }, { it.trieOrder })).map { it.pageMeta })
                            ?.takeIf { it.isNotEmpty() }
                            ?.map { it.page }
                            ?.let { pages ->
                                tasks += Merge(path, pages)
                                mergedPages += pages
                            }
                    }

                    point = path.end()
                }

                yieldMerged(covering)
                tasks
            }
}
