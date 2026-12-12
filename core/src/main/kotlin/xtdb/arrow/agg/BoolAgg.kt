package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.api.error.Incorrect
import xtdb.arrow.BitVector
import xtdb.arrow.FieldName
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.BOOL
import xtdb.arrow.VectorType.Companion.maybe

/**
 * `bool_and`/`bool_or` over a boolean column: a group with no non-NULL input is NULL.
 */
class BoolAgg(
    private val fromName: FieldName,
    override val colName: FieldName,
    private val hasZeroRow: Boolean,
    private val fold: Fold,
) : AggregateSpec.Factory {

    /**
     * @property absorbing the value that, once seen in a group, is the group's result.
     */
    enum class Fold(val absorbing: Boolean) { AND(false), OR(true) }

    override val type: VectorType = maybe(BOOL)

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val outVec = BitVector(al, nullable = true)

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
            val groupCount = groupCount(groupMapping, inRel.rowCount)
            while (outVec.valueCount < groupCount) outVec.writeNull()

            val inVec = inRel.vectorForOrNull(fromName) ?: return

            inVec.forEachLeaf(null, mask) { leaf, sel, leafMask ->
                fun idx(i: Int) = if (sel == null) i else sel[i]
                fun reachesFold(i: Int) = leafMask.isSet(i) && !leaf.isNull(idx(i))

                if (leaf !is BitVector) {
                    for (i in 0 until leafMask.rowCount) {
                        if (reachesFold(i)) throw Incorrect(
                            "bool_${fold.name.lowercase()} over ${leaf.arrowType}, expected a boolean",
                            "xtdb.group-by/non-boolean-bool-agg-input"
                        )
                    }
                    return@forEachLeaf
                }

                for (i in 0 until leafMask.rowCount) {
                    if (!reachesFold(i)) continue
                    val groupIdx = groupMapping.getInt(i)
                    val v = leaf.getBoolean(idx(i))
                    if (outVec.isNull(groupIdx) || v == fold.absorbing) outVec.setBoolean(groupIdx, v)
                }
            }
        }

        override fun openFinishedVector(): Vector {
            if (hasZeroRow && outVec.valueCount == 0) outVec.writeNull()
            return outVec.openSlice(al)
        }

        override fun close() = outVec.close()
    }
}
