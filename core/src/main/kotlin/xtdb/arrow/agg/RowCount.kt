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

class RowCount(override val colName: FieldName, val hasZeroRow: Boolean) : AggregateSpec.Factory {
    override val type: VectorType = I64

    override fun build(al: BufferAllocator, args: RelationReader): AggregateSpec {
        val outVec = LongVector(al, false)

        return object : AggregateSpec {

            override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
                while (outVec.valueCount < groupMapping.groupCount) outVec.writeLong(0L)

                val groups = groupMapping.groups
                for (idx in 0 until inRel.rowCount) {
                    if (mask.isSet(idx)) {
                        val groupIdx = groups.getInt(idx)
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