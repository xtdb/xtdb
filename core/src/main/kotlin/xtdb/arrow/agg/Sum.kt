package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.FieldName
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType
import xtdb.api.error.Incorrect
import xtdb.types.leastUpperBound

class Sum(
    val fromName: FieldName, override val colName: FieldName, override val type: VectorType, val hasZeroRow: Boolean
) : AggregateSpec.Factory {

    companion object {
        @JvmStatic
        fun outType(fromType: VectorType) =
            leastUpperBound(listOf(fromType)) ?: throw Incorrect("Cannot compute SUM over type $fromType")
    }

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val outVec = al.openVector(type)

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
            val inVec = inRel.vectorForOrNull(fromName) ?: return
            val rowCount = inRel.rowCount
            val groupCount = groupCount(groupMapping, rowCount)
            while (outVec.valueCount < groupCount) outVec.writeNull()

            val summer = inVec.sumInto(outVec)
            for (idx in 0 until rowCount) {
                if (mask.isSet(idx)) summer.sumRow(idx, groupMapping.getInt(idx))
            }
        }

        override fun openFinishedVector(): Vector {
            if (hasZeroRow && outVec.valueCount == 0)
                outVec.writeNull()

            return outVec.openSlice(al)
        }

        override fun close() = outVec.close()
    }
}
