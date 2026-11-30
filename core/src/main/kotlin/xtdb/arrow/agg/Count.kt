package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.FieldName
import xtdb.arrow.LongVector
import xtdb.arrow.MonoVector
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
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

                for (idx in 0 until rowCount) {
                    if (mask.isSet(idx) && !inCol.isNull(idx)) {
                        val groupIdx = groupMapping.getInt(idx)
                        outVec.setLong(groupIdx, outVec.getLong(groupIdx) + 1)
                    }
                }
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
