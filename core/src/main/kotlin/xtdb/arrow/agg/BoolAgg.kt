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

        override fun aggregate(groupMapping: GroupMapping, mask: Mask) {
            val groupCount = groupMapping.groupCount()
            while (outVec.valueCount < groupCount) outVec.writeNull()

            val inVec = groupMapping.rel.vectorForOrNull(fromName) ?: return

            inVec.forEachLeaf(al, groupMapping.groupsUnder(mask), null) { leaf, groups, freqs ->
                if (leaf !is BitVector) {
                    eachLiveRow(null, groups, freqs) { idx, _, _ ->
                        if (!leaf.isNull(idx)) throw Incorrect(
                            "bool_${fold.name.lowercase()} over ${leaf.arrowType}, expected a boolean",
                            "xtdb.group-by/non-boolean-bool-agg-input"
                        )
                    }
                    return@forEachLeaf
                }

                eachLiveRow(null, groups, freqs) { idx, groupIdx, _ ->
                    if (leaf.isNull(idx)) return@eachLiveRow
                    val v = leaf.getBoolean(idx)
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
