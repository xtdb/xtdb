package xtdb.segment

import kotlinx.coroutines.runBlocking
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

    private sealed interface PlannedNode {
        class Branch(val children: List<PlannedNode>) : PlannedNode
        class Task(val pages: List<Segment.Page<*>>, val path: ByteArray) : PlannedNode
    }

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
    ): MergePlan? {
        segments
            .filter {
                val part = it.part
                if (part == null || pathPred == null) true
                else pathPred.test(part)
            }
            .safeMap { it.openMetadata(pathPred) }.useAll { segMetas ->
                fun planPath(segNodes: List<SegmentNode<*>>, path: ByteArray): PlannedNode? {
                    if (pathPred != null && !pathPred.test(path)) return null

                    val leaves = segNodes.filterIsInstance<SegmentNode.Leaf<*>>()
                    if (leaves.size == segNodes.size)
                        return filterPages.filterPages(leaves.map { it.page })
                            ?.takeIf { it.isNotEmpty() }
                            ?.let { filteredPages -> PlannedNode.Task(filteredPages.map { it.page }, path) }

                    val nodeChildren = segNodes.map { segNode ->
                        when (segNode) {
                            is SegmentNode.Branch -> segNode.children
                            is SegmentNode.Leaf -> null
                        }
                    }

                    return (0..<DEFAULT_LEVEL_WIDTH)
                        .mapNotNull { bucketIdx ->
                            val newSegNodes = segNodes.zip(nodeChildren).flatMap { (segNode, children) ->
                                children?.get(bucketIdx) ?: listOf(segNode)
                            }

                            if (newSegNodes.isEmpty()) null
                            else planPath(newSegNodes, conjPath(path, bucketIdx.toByte()))
                        }
                        .takeIf { it.isNotEmpty() }
                        ?.let { PlannedNode.Branch(it) }
                }

                val initialSegNodes = segMetas.flatMap { it.toSegmentNodes() }
                if (initialSegNodes.isEmpty()) return null

                val laterPages = Collections.newSetFromMap(IdentityHashMap<Segment.Page<*>, Boolean>())

                fun PlannedNode.toMergePlan(): MergePlan = when (this) {
                    is PlannedNode.Branch -> MergePlan.Branch(children.asReversed().map { it.toMergePlan() }.asReversed())
                    is PlannedNode.Task -> MergeTask(pages, path, lastUsedPages = pages.filter { laterPages.add(it) })
                }

                return planPath(initialSegNodes, ByteArray(0))?.toMergePlan()
            }
    }
}
