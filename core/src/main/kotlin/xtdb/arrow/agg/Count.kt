package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.FieldName
import xtdb.arrow.FixedWidthVector
import xtdb.arrow.LongVector
import xtdb.arrow.MonoVector
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.I64

class Count(
    private val fromColName: FieldName,
    override val colName: FieldName,
    private val hasZeroRow: Boolean
) : AggregateSpec.Factory {
    override val type: VectorType = I64

    override fun build(al: BufferAllocator, args: RelationReader): AggregateSpec {
        val outVec = LongVector(al, nullable = false)
        return object : AggregateSpec {

            override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
                val inCol = inRel.vectorForOrNull(fromColName) ?: return

                val rowCount = inRel.rowCount
                val groupCount = groupCount(groupMapping, rowCount)
                while (outVec.valueCount < groupCount) outVec.writeLong(0L)

                countInto(inCol, outVec, groupMapping, mask)
            }

            override fun openFinishedVector(): Vector {
                if (hasZeroRow && outVec.valueCount == 0)
                    outVec.writeLong(0L)

                return outVec.openSlice(al)
            }

            override fun close() = outVec.close()
        }
    }
}

private fun countInto(inVec: VectorReader, outVec: LongVector, groupMapping: GroupMapping, mask: Mask) =
    inVec.forEachLeaf(null, mask) { leaf, sel, leafMask -> countLeaf(leaf, outVec, groupMapping, sel, leafMask) }

private fun countLeaf(leaf: MonoVector, outVec: LongVector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    fun countRow(i: Int) {
        val groupIdx = groupMapping.getInt(i)
        outVec.setLong(groupIdx, outVec.getLong(groupIdx) + 1)
    }

    when (leaf) {
        is FixedWidthVector -> {
            val validity = leaf.validityBuffer
            for (i in 0 until mask.rowCount) {
                if (mask.isSet(i) && (validity == null || validity.getBoolean(if (sel == null) i else sel[i]))) countRow(i)
            }
        }

        else -> for (i in 0 until mask.rowCount) {
            if (mask.isSet(i) && !leaf.isNull(if (sel == null) i else sel[i])) countRow(i)
        }
    }
}
