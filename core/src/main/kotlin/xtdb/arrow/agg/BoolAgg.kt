package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.BitVector
import xtdb.arrow.BoolOp
import xtdb.arrow.FieldName
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.BOOL
import xtdb.arrow.VectorType.Companion.maybe

class BoolAgg(
    private val fromName: FieldName,
    override val colName: FieldName,
    private val hasZeroRow: Boolean,
    private val op: BoolOp,
) : AggregateSpec.Factory {

    override val type: VectorType = maybe(BOOL)

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val outVec = BitVector(al, nullable = true)

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
            while (outVec.valueCount < groupMapping.groupCount) outVec.writeNull()

            val inVec = inRel.vectorForOrNull(fromName) ?: return
            inVec.boolAggInto(outVec, groupMapping.groups, null, mask, op)
        }

        override fun openFinishedVector(): Vector {
            if (hasZeroRow && outVec.valueCount == 0) outVec.writeNull()
            return outVec.openSlice(al)
        }

        override fun close() = outVec.close()
    }
}
