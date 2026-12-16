package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.FieldName
import xtdb.arrow.MinMax
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType

class FixedWidthMinMax(
    private val fromName: FieldName,
    override val colName: FieldName,
    override val type: VectorType,
    private val hasZeroRow: Boolean,
    private val minMax: MinMax,
) : AggregateSpec.Factory {

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val outVec = al.openVector(type)

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
            while (outVec.valueCount < groupMapping.groupCount) outVec.writeNull()

            val inVec = inRel.vectorForOrNull(fromName) ?: return
            inVec.minMaxInto(outVec, groupMapping.groups, null, mask, minMax)
        }

        override fun openFinishedVector(): Vector {
            if (hasZeroRow && outVec.valueCount == 0)
                outVec.writeNull()

            return outVec.openSlice(al)
        }

        override fun close() = outVec.close()
    }
}
