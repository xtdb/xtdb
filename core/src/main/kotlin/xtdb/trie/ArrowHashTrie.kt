package xtdb.trie

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.StructVector
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorReader
import xtdb.util.closeOnCatch
import xtdb.util.safeMap

private const val NIL = "nil"
private const val BRANCH_IID = "branch-iid"
private const val BRANCH_RECENCY = "branch-recency"
private const val LEAF = "leaf"
private const val DATA_PAGE_IDX = "data-page-idx"
private const val MAX_RECENCY = "max-recency"
private const val IDX = "idx"

class ArrowHashTrie @JvmOverloads constructor(
    private val nodesVec: Vector, private val closeNodesVec: Boolean = false
) : HashTrie<ArrowHashTrie.Leaf>, AutoCloseable {

    private val iidBranchVec = nodesVec.legFor(BRANCH_IID).vector
    private val iidBranchElVec = iidBranchVec.listElements

    private val recencyBranchVec = nodesVec.legForOrNull(BRANCH_RECENCY)?.vector

    private val dataPageIdxVec = nodesVec.legFor(LEAF).vector.fieldVector(DATA_PAGE_IDX)

    sealed interface Node : HashTrie.Node<Leaf>

    inner class IidBranch(override val path: ByteArray, branchVecIdx: Int, private val recencyCell: Int) : Node, HashTrie.IidBranch<Leaf> {
        private val startIdx = iidBranchVec.getListStartIndex(branchVecIdx)
        private val count = iidBranchVec.getListCount(branchVecIdx)

        override val hashChildren: List<Node?>
            get() = List(count) { childBucket ->
                val childIdx = childBucket + startIdx
                if (iidBranchElVec.isNull(childIdx))
                    null
                else
                    forIndex(conjPath(path, childBucket.toByte()), iidBranchElVec.getInt(childIdx), recencyCell)
            }
    }

    inner class RecencyBranch(
        override val path: ByteArray, recencyBranchVec: VectorReader, branchVecIdx: Int
    ) : Node, HashTrie.RecencyBranch<Leaf> {
        private val startIdx = recencyBranchVec.getListStartIndex(branchVecIdx)
        private val count = recencyBranchVec.getListCount(branchVecIdx)
        private val maxRecencyVec = recencyBranchVec.listElements.fieldVector(MAX_RECENCY)
        private val childIdxVec = recencyBranchVec.listElements.fieldVector(IDX)

        override val buckets: List<HashTrie.RecencyBranch.Bucket<Leaf>>
            get() = List(count) { bucket ->
                val elIdx = startIdx + bucket
                val childIdx = childIdxVec.getInt(elIdx)
                HashTrie.RecencyBranch.Bucket(maxRecencyVec.getLong(elIdx), forIndex(path, childIdx, recencyCell = childIdx)!!)
            }
    }

    /**
     * @property recencyCell the node index of the root of the recency cell this leaf sits in:
     * the trie's root, or the nearest recency bucket above it.
     * The leaves of one cell don't overlap.
     */
    class Leaf(override val path: ByteArray, val dataPageIndex: Int, val recencyCell: Int) : Node, HashTrie.Leaf<Leaf>

    private fun forIndex(path: ByteArray, idx: Int, recencyCell: Int): Node? =
        when (nodesVec.getLeg(idx)) {
            NIL -> null
            BRANCH_IID -> IidBranch(path, nodesVec.getLegOffset(idx), recencyCell)
            BRANCH_RECENCY -> RecencyBranch(path, recencyBranchVec!!, nodesVec.getLegOffset(idx))
            LEAF -> Leaf(path, dataPageIdxVec.getInt(nodesVec.getLegOffset(idx)), recencyCell)
            else -> error("unknown leg: ${nodesVec.getLeg(idx)}")
        }

    override val rootNode
        get() =
            if (nodesVec.valueCount == 0) null
            else (nodesVec.valueCount - 1).let { rootIdx -> forIndex(ByteArray(0), rootIdx, recencyCell = rootIdx) }

    /**
     * A copy of this trie in [al]'s memory, independent of this trie's vectors, that frees its memory as it closes.
     * It reads the same nodes and leaves; of each leaf, it keeps only the data-page index, not the page's column metadata.
     */
    fun openCopy(al: BufferAllocator): ArrowHashTrie {
        fun VectorReader.openCopy(): Vector = al.openVector(toField("")).closeOnCatch { it.append(this); it }

        val legNames = nodesVec.legNames!!.toList()
        val legs = legNames.safeMap { legName ->
            val leg = nodesVec.legFor(legName).vector
            if (legName == LEAF)
                StructVector(al, false, linkedMapOf(DATA_PAGE_IDX to leg.fieldVector(DATA_PAGE_IDX).openCopy()), leg.valueCount)
            else leg.openCopy()
        }

        return DenseUnionVector(al, legNames, legs).closeOnCatch { copy ->
            copy.ensureCapacity(nodesVec.valueCount)
            repeat(nodesVec.valueCount) { copy.appendSlot(nodesVec.getTypeId(it), nodesVec.getLegOffset(it)) }
            ArrowHashTrie(copy, closeNodesVec = true)
        }
    }

    override fun close() {
        if (closeNodesVec) nodesVec.close()
    }
}

