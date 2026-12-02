package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.*
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.util.closeOnCatch
import kotlin.math.sqrt

sealed class StdDev(override val colName: FieldName, private val varianceFactory: AggregateSpec.Factory) : AggregateSpec.Factory {

    override val type: VectorType = maybe(F64)

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val varianceAgg = varianceFactory.build(al, args)

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) =
            varianceAgg.aggregate(inRel, groupMapping, mask)

        override fun openFinishedVector(): Vector =
            DoubleVector(al, nullable = true).closeOnCatch { outVec ->
                varianceAgg.openFinishedVector().use { it.sqrtInto(outVec) }
            }

        override fun close() = varianceAgg.close()
    }
}

class StdDevPop(fromName: FieldName, toName: FieldName, hasZeroRow: Boolean) :
    StdDev(toName, VariancePop(fromName, "variance", hasZeroRow))

class StdDevSamp(fromName: FieldName, toName: FieldName, hasZeroRow: Boolean) :
    StdDev(toName, VarianceSamp(fromName, "variance", hasZeroRow))

internal fun Vector.sqrtInto(outVec: Vector): Vector =
    when (this) {
        is DoubleVector -> {
            check(outVec is DoubleVector) { "Cannot sqrt DoubleVector into ${outVec.arrowType}" }

            repeat(valueCount) { idx ->
                if (isNull(idx)) outVec.writeNull() else outVec.writeDouble(sqrt(getDouble(idx)))
            }

            outVec
        }

        is ByteVector, is ShortVector, is IntVector, is LongVector, is FloatVector, is DecimalVector,
        is DurationVector, is DateDayVector, is DateMilliVector, is TimestampLocalVector, is TimestampTzVector,
        is FixedSizeBinaryVector, is Time32Vector, is Time64Vector,
        is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector,
        is NullVector, is VariableWidthVector, is ExtensionVector, is BitVector,
        is ListVector, is FixedSizeListVector, is StructVector, is MapVector,
        is DenseUnionVector, is RunEndEncodedVector -> unsupported("sqrtInto")
    }
