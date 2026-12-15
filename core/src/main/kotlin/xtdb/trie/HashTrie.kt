package xtdb.trie

import xtdb.trie.HashTrie.Node
import java.util.function.Predicate
import java.util.stream.Stream

internal fun conjPath(path: ByteArray, idx: Byte): ByteArray {
    val currentPathLength = path.size
    val childPath = ByteArray(currentPathLength + 1)
    System.arraycopy(path, 0, childPath, 0, currentPathLength)
    childPath[currentPathLength] = idx
    return childPath
}


@Suppress("UNCHECKED_CAST")
private fun <L> Node<L>.leafStream(): Stream<L> =
    when (this) {
        is HashTrie.IidBranch -> hashChildren.stream().flatMap { child -> child?.leafStream() }
        is HashTrie.RecencyBranch -> buckets.stream().flatMap { bucket -> bucket.node.leafStream() }
        is HashTrie.Leaf -> Stream.of(this as L)
    }


interface HashTrie<L> {
    val rootNode: Node<L>?

    val leaves get() = rootNode?.leaves ?: emptyList()

    /**
     * The leaves under the paths [pathPred] accepts, one run per recency cell - the root, and each recency bucket - none of them empty.
     * Each run is in IID path order, and the runs are in the order their cells appear depth-first, recency buckets in order.
     *
     * @param pathPred a node it rejects is left out, and all beneath it; null accepts every path.
     */
    fun leafRuns(pathPred: Predicate<ByteArray>?): List<List<L>> {
        val runs = mutableListOf<MutableList<L>>()
        fun newRun() = mutableListOf<L>().also { runs += it }

        @Suppress("UNCHECKED_CAST")
        fun visit(node: Node<L>, run: MutableList<L>) {
            if (node !is RecencyBranch && pathPred != null && !pathPred.test(node.path)) return

            when (node) {
                is IidBranch -> node.hashChildren.forEach { child -> child?.let { visit(it, run) } }
                is RecencyBranch -> node.buckets.forEach { bucket -> visit(bucket.node, newRun()) }
                is Leaf -> run += node as L
            }
        }

        rootNode?.let { visit(it, newRun()) }
        return runs.filter { it.isNotEmpty() }
    }

    sealed interface Node<L> {
        val path: ByteArray

        val leaves: List<L> get() = leafStream().toList()
    }

    interface IidBranch<L> : Node<L> {
        val hashChildren: List<Node<L>?>
    }

    /**
     * Every bucket's node sits at this branch's own IID [path].
     */
    interface RecencyBranch<L> : Node<L> {
        /**
         * @property maxRecency the inclusive upper bound of the recency of every row under [node]
         */
        class Bucket<L>(val maxRecency: RecencyMicros, val node: Node<L>)

        /**
         * in ascending order of [Bucket.maxRecency]
         */
        val buckets: List<Bucket<L>>
    }

    interface Leaf<L> : Node<L>
}
