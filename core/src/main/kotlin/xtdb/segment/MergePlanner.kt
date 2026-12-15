package xtdb.segment

import kotlinx.coroutines.runBlocking
import xtdb.segment.MergeTask.Merge
import xtdb.segment.MergeTask.Yield
import xtdb.segment.Segment.PageMeta
import xtdb.trie.DEFAULT_LEVEL_WIDTH
import xtdb.trie.HashTrie
import xtdb.trie.conjPath
import xtdb.util.safeMap
import xtdb.util.useAll
import java.util.Collections
import java.util.IdentityHashMap
import java.util.function.Predicate

object MergePlanner {
    private sealed interface SegmentNode<L> {
        val segMeta: Segment.Metadata<L>

        class Branch<L>(override val segMeta: Segment.Metadata<L>, val node: HashTrie.IidBranch<L>) : SegmentNode<L> {
            val children: List<List<SegmentNode<L>>>
                get() = node.hashChildren.map { child -> child?.let { segNodes(segMeta, it) }.orEmpty() }
        }

        class Leaf<L>(override val segMeta: Segment.Metadata<L>, val node: HashTrie.Leaf<L>) : SegmentNode<L> {
            @Suppress("UNCHECKED_CAST")
            val page get() = segMeta.page(node as L)
        }
    }

    private fun <L> segNodes(segMeta: Segment.Metadata<L>, node: HashTrie.Node<L>): List<SegmentNode<L>> =
        when (node) {
            is HashTrie.IidBranch -> listOf(SegmentNode.Branch(segMeta, node))
            is HashTrie.RecencyBranch -> node.buckets.flatMap { segNodes(segMeta, it.node) }
            is HashTrie.Leaf -> listOf(SegmentNode.Leaf(segMeta, node))
        }

    private fun <L> Segment.Metadata<L>.toSegmentNodes() = trie.rootNode?.let { segNodes(this, it) }.orEmpty()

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
                val tasks = mutableListOf<MergeTask>()
                val mergedPages = Collections.newSetFromMap(IdentityHashMap<Segment.Page<*>, Boolean>())

                fun yieldMerged(nodes: List<SegmentNode<*>>) {
                    nodes.filterIsInstance<SegmentNode.Leaf<*>>()
                        .map { it.page.page }
                        .filter { it in mergedPages }
                        .takeIf { it.isNotEmpty() }
                        ?.let { tasks += Yield(it) }
                }

                fun planPath(segNodes: List<SegmentNode<*>>, path: ByteArray) {
                    if (pathPred != null && !pathPred.test(path)) return

                    val leaves = segNodes.filterIsInstance<SegmentNode.Leaf<*>>()
                    if (leaves.size == segNodes.size) {
                        filterPages.filterPages(leaves.map { it.page })
                            ?.takeIf { it.isNotEmpty() }
                            ?.map { it.page }
                            ?.let { pages ->
                                tasks += Merge(path, pages)
                                mergedPages += pages
                            }
                        return
                    }

                    val nodeChildren = segNodes.map { segNode ->
                        when (segNode) {
                            is SegmentNode.Branch -> segNode.children
                            is SegmentNode.Leaf -> null
                        }
                    }

                    for (bucketIdx in 0..<DEFAULT_LEVEL_WIDTH) {
                        val bucketChildren = nodeChildren.map { it?.get(bucketIdx) }
                        val newSegNodes = segNodes.zip(bucketChildren).flatMap { (segNode, children) ->
                            children ?: listOf(segNode)
                        }

                        if (newSegNodes.isNotEmpty()) {
                            planPath(newSegNodes, conjPath(path, bucketIdx.toByte()))
                            yieldMerged(bucketChildren.flatMap { it.orEmpty() })
                        }
                    }
                }

                val initialSegNodes = segMetas.flatMap { it.toSegmentNodes() }
                if (initialSegNodes.isNotEmpty()) {
                    planPath(initialSegNodes, ByteArray(0))
                    yieldMerged(initialSegNodes)
                }

                tasks
            }
}
