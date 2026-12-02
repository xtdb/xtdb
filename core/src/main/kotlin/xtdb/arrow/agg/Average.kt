package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.arrow.*
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.util.closeOnCatch

class Average(val fromName: FieldName, fromType: VectorType, override val colName: FieldName, val hasZeroRow: Boolean) :
    AggregateSpec.Factory {

    private val sumOutType =
        Sum.outType(fromType)
            .let {
                when (it.arrowType) {
                    is ArrowType.Int, is ArrowType.FloatingPoint, is ArrowType.Decimal, is ArrowType.Null -> F64
                    is ArrowType.Duration -> it
                    else -> throw IllegalArgumentException("Cannot compute AVERAGE over type $fromType")
                }
            }
            .let { maybe(it) }

    override val type: VectorType = maybe(sumOutType)

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val sumAgg = Sum(fromName, "sum", sumOutType, hasZeroRow).build(al, args)
        private val countAgg = Count(fromName, "count", hasZeroRow).build(al, args)

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
            sumAgg.aggregate(inRel, groupMapping, mask)
            countAgg.aggregate(inRel, groupMapping, mask)
        }

        override fun openFinishedVector(): Vector =
            al.openVector(type).closeOnCatch { outVec ->
                sumAgg.openFinishedVector().use { sumVec ->
                    countAgg.openFinishedVector().use { countVec ->
                        sumVec.divideInto(countVec, outVec)
                    }
                }
            }

        override fun close() {
            countAgg.close()
            sumAgg.close()
        }
    }
}

internal fun Vector.divideInto(divisorVec: Vector, outVec: Vector): Vector =
    when (this) {
        is DoubleVector -> {
            check(divisorVec is NumericVector) { "Cannot divide DoubleVector by ${divisorVec.arrowType}" }
            check(outVec is DoubleVector) { "Cannot divide DoubleVector into ${outVec.arrowType}" }

            repeat(valueCount) { idx ->
                if (isNull(idx) || divisorVec.isNull(idx)) {
                    outVec.writeNull()
                } else {
                    val dividend = getDouble(idx)
                    val divisor = divisorVec.getAsDouble(idx)
                    if (divisor == 0.0) outVec.writeNull() else outVec.writeDouble(dividend / divisor)
                }
            }

            outVec
        }

        is DurationVector -> {
            check(divisorVec is IntegerVector) { "Cannot divide DurationVector by ${divisorVec.arrowType}" }
            check(outVec is DurationVector) { "Cannot divide DurationVector into ${outVec.arrowType}" }

            repeat(valueCount) { idx ->
                if (isNull(idx) || divisorVec.isNull(idx)) {
                    outVec.writeNull()
                } else {
                    val dividend = getLong(idx)
                    val divisor = divisorVec.getAsLong(idx)
                    if (divisor == 0L) outVec.writeNull() else outVec.writeLong(dividend / divisor)
                }
            }

            outVec
        }

        is ByteVector, is ShortVector, is IntVector, is LongVector, is FloatVector, is DecimalVector,
        is DateDayVector, is DateMilliVector, is TimestampLocalVector, is TimestampTzVector,
        is FixedSizeBinaryVector, is Time32Vector, is Time64Vector,
        is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector,
        is NullVector, is VariableWidthVector, is ExtensionVector, is BitVector,
        is ListVector, is FixedSizeListVector, is StructVector, is MapVector,
        is DenseUnionVector, is RunEndEncodedVector -> unsupported("divideInto")
    }
