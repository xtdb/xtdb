package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.error.Fault
import xtdb.api.error.Incorrect
import xtdb.arrow.*
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.time.hz
import xtdb.util.closeOnCatch
import java.math.BigDecimal

/**
 * `min`/`max` over the numeric and temporal types, with [type] the least upper bound of the input's types.
 *
 * Every value is read as [type] before it's compared, and compared by primitive `<`/`>`:
 * a NaN seeds a group with no other value yet but never displaces one, and `-0.0` and `0.0` don't displace each other.
 */
class FixedWidthMinMax(
    private val fromName: FieldName,
    override val colName: FieldName,
    override val type: VectorType,
    private val hasZeroRow: Boolean,
    private val isMin: Boolean,
) : AggregateSpec.Factory {

    override fun build(al: BufferAllocator, args: RelationReader) = object : AggregateSpec {
        private val winners = when (val outType = type.arrowType) {
            is ArrowType.FloatingPoint -> DoubleWinners(isMin, outType.precision == SINGLE)
            is ArrowType.Decimal -> DecimalWinners(isMin, outType.scale)
            is ArrowType.Timestamp ->
                if (outType.timezone == null) TimestampLocalWinners(isMin, outType.unit)
                else TimestampTzWinners(isMin, outType.unit)

            is ArrowType.Duration -> DurationWinners(isMin, outType.unit)
            is ArrowType.Time -> TimeWinners(isMin, outType.unit)
            is ArrowType.Int -> IntegerWinners(isMin)

            is ArrowType.Date -> when (outType.unit) {
                DateUnit.DAY -> DateDayWinners(isMin)
                DateUnit.MILLISECOND -> DateMilliWinners(isMin)
            }

            is ArrowType.Null -> NullWinners(isMin)
            else -> throw Fault("min/max over a $outType bound", "xtdb.group-by/unsupported-min-max-bound")
        }

        override fun aggregate(inRel: RelationReader, groupMapping: GroupMapping, mask: Mask) {
            winners.ensureGroups(groupCount(groupMapping, inRel.rowCount))
            val inVec = inRel.vectorForOrNull(fromName) ?: return

            inVec.forEachLeaf(null, mask) { leaf, sel, leafMask -> winners.accumulate(leaf, sel, leafMask, groupMapping) }
        }

        override fun openFinishedVector(): Vector =
            al.openVector(type).closeOnCatch { outVec ->
                winners.writeTo(outVec)
                if (hasZeroRow && winners.groupCount == 0) outVec.writeNull()
                outVec
            }

        override fun close() {}
    }
}

private fun outsideLub(leaf: Vector): Nothing =
    throw Fault("min/max over ${leaf.arrowType}, outside its column's least upper bound", "xtdb.group-by/min-max-outside-lub")

private fun Long.scaledBy(factor: Long): Long =
    try {
        Math.multiplyExact(this, factor)
    } catch (e: ArithmeticException) {
        throw Incorrect("data exception - overflow error", "xtdb.expression/overflow-error", cause = e)
    }

private inline fun Vector.forEachRow(
    sel: IntArray?, mask: Mask, groupMapping: GroupMapping, f: (groupIdx: Int, idx: Int) -> Unit
) {
    for (i in 0 until mask.rowCount) {
        if (!mask.isSet(i)) continue
        val idx = if (sel == null) i else sel[i]
        if (!isNull(idx)) f(groupMapping.getInt(i), idx)
    }
}

private sealed class Winners {
    var groupCount = 0
        private set

    fun ensureGroups(groupCount: Int) {
        if (groupCount > this.groupCount) {
            grow(groupCount)
            this.groupCount = groupCount
        }
    }

    protected abstract fun grow(groupCount: Int)

    fun accumulate(leaf: MonoVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is FixedWidthVector -> accumulateFixedWidth(leaf, sel, mask, groupMapping)
            is NullVector -> Unit
            is ExtensionVector -> accumulateExtension(leaf)

            is BitVector, is VariableWidthVector, is ListVector, is FixedSizeListVector, is StructVector, is MapVector ->
                outsideLub(leaf)
        }
    }

    private fun accumulateExtension(leaf: ExtensionVector): Nothing =
        when (leaf) {
            is KeywordVector, is UriVector, is UuidVector, is TransitVector,
            is OidVector, is RegClassVector, is RegProcVector,
            is IntervalMonthDayMicroVector, is TsTzRangeVector, is SetVector -> outsideLub(leaf)
        }

    protected abstract fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping)

    abstract fun writeTo(outVec: Vector)
}

private fun capacityFor(groupCount: Int, current: Int) = maxOf(groupCount, current * 2)

private sealed class LongWinners(private val isMin: Boolean) : Winners() {
    private var isSet = BooleanArray(0)
    private var winners = LongArray(0)

    override fun grow(groupCount: Int) {
        if (groupCount > winners.size) {
            val capacity = capacityFor(groupCount, winners.size)
            isSet = isSet.copyOf(capacity)
            winners = winners.copyOf(capacity)
        }
    }

    protected inline fun fold(leaf: Vector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping, get: (Int) -> Long) =
        leaf.forEachRow(sel, mask, groupMapping) { groupIdx, idx ->
            val v = get(idx)
            if (!isSet[groupIdx]) {
                isSet[groupIdx] = true
                winners[groupIdx] = v
            } else if (if (isMin) v < winners[groupIdx] else v > winners[groupIdx]) {
                winners[groupIdx] = v
            }
        }

    private inline fun writeEach(outVec: Vector, write: (Long) -> Unit) {
        for (groupIdx in 0 until groupCount)
            if (isSet[groupIdx]) write(winners[groupIdx]) else outVec.writeNull()
    }

    override fun writeTo(outVec: Vector) {
        when (outVec) {
            is ByteVector -> writeEach(outVec) { outVec.writeByte(it.toByte()) }
            is ShortVector -> writeEach(outVec) { outVec.writeShort(it.toShort()) }
            is IntVector, is DateDayVector, is Time32Vector -> writeEach(outVec) { outVec.writeInt(it.toInt()) }
            else -> writeEach(outVec) { outVec.writeLong(it) }
        }
    }
}

private class IntegerWinners(isMin: Boolean) : LongWinners(isMin) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is ByteVector -> fold(leaf, sel, mask, groupMapping) { leaf.getAsLong(it) }
            is ShortVector -> fold(leaf, sel, mask, groupMapping) { leaf.getAsLong(it) }
            is IntVector -> fold(leaf, sel, mask, groupMapping) { leaf.getAsLong(it) }
            is LongVector -> fold(leaf, sel, mask, groupMapping) { leaf.getLong(it) }

            is FloatVector, is DoubleVector, is DecimalVector,
            is DateDayVector, is DateMilliVector,
            is TimestampLocalVector, is TimestampTzVector, is DurationVector, is Time32Vector, is Time64Vector,
            is FixedSizeBinaryVector, is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                outsideLub(leaf)
        }
    }
}

private class DateDayWinners(isMin: Boolean) : LongWinners(isMin) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is DateDayVector -> fold(leaf, sel, mask, groupMapping) { leaf.getInt(it).toLong() }

            is NumericVector, is DateMilliVector,
            is TimestampLocalVector, is TimestampTzVector, is DurationVector, is Time32Vector, is Time64Vector,
            is FixedSizeBinaryVector, is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                outsideLub(leaf)
        }
    }
}

private class DateMilliWinners(isMin: Boolean) : LongWinners(isMin) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is DateMilliVector -> fold(leaf, sel, mask, groupMapping) { leaf.getLong(it) }

            is NumericVector, is DateDayVector,
            is TimestampLocalVector, is TimestampTzVector, is DurationVector, is Time32Vector, is Time64Vector,
            is FixedSizeBinaryVector, is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                outsideLub(leaf)
        }
    }
}

private class NullWinners(isMin: Boolean) : LongWinners(isMin) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping): Nothing =
        outsideLub(leaf)
}

private sealed class TemporalLongWinners(isMin: Boolean, private val outUnit: TimeUnit) : LongWinners(isMin) {
    protected inline fun foldScaled(
        leaf: Vector, unit: TimeUnit, sel: IntArray?, mask: Mask, groupMapping: GroupMapping, get: (Int) -> Long
    ) {
        val factor = (outUnit.hz / unit.hz).toLong()
        fold(leaf, sel, mask, groupMapping) { get(it).scaledBy(factor) }
    }
}

private class TimestampLocalWinners(isMin: Boolean, outUnit: TimeUnit) : TemporalLongWinners(isMin, outUnit) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is TimestampLocalVector -> foldScaled(leaf, leaf.unit, sel, mask, groupMapping) { leaf.getLong(it) }

            is NumericVector, is DateDayVector, is DateMilliVector,
            is TimestampTzVector, is DurationVector, is Time32Vector, is Time64Vector,
            is FixedSizeBinaryVector, is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                outsideLub(leaf)
        }
    }
}

private class TimestampTzWinners(isMin: Boolean, outUnit: TimeUnit) : TemporalLongWinners(isMin, outUnit) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is TimestampTzVector -> foldScaled(leaf, leaf.unit, sel, mask, groupMapping) { leaf.getLong(it) }

            is NumericVector, is DateDayVector, is DateMilliVector,
            is TimestampLocalVector, is DurationVector, is Time32Vector, is Time64Vector,
            is FixedSizeBinaryVector, is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                outsideLub(leaf)
        }
    }
}

private class DurationWinners(isMin: Boolean, outUnit: TimeUnit) : TemporalLongWinners(isMin, outUnit) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is DurationVector -> foldScaled(leaf, leaf.unit, sel, mask, groupMapping) { leaf.getLong(it) }

            is NumericVector, is DateDayVector, is DateMilliVector,
            is TimestampLocalVector, is TimestampTzVector, is Time32Vector, is Time64Vector,
            is FixedSizeBinaryVector, is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                outsideLub(leaf)
        }
    }
}

private class TimeWinners(isMin: Boolean, outUnit: TimeUnit) : TemporalLongWinners(isMin, outUnit) {
    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is Time32Vector -> foldScaled(leaf, leaf.unit, sel, mask, groupMapping) { leaf.getInt(it).toLong() }
            is Time64Vector -> foldScaled(leaf, leaf.unit, sel, mask, groupMapping) { leaf.getLong(it) }

            is NumericVector, is DateDayVector, is DateMilliVector,
            is TimestampLocalVector, is TimestampTzVector, is DurationVector,
            is FixedSizeBinaryVector, is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
                outsideLub(leaf)
        }
    }
}

private class DoubleWinners(private val isMin: Boolean, private val isSingle: Boolean) : Winners() {
    private var isSet = BooleanArray(0)
    private var winners = DoubleArray(0)

    override fun grow(groupCount: Int) {
        if (groupCount > winners.size) {
            val capacity = capacityFor(groupCount, winners.size)
            isSet = isSet.copyOf(capacity)
            winners = winners.copyOf(capacity)
        }
    }

    private inline fun fold(leaf: Vector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping, get: (Int) -> Double) =
        leaf.forEachRow(sel, mask, groupMapping) { groupIdx, idx ->
            val v = get(idx)
            if (!isSet[groupIdx]) {
                isSet[groupIdx] = true
                winners[groupIdx] = v
            } else if (if (isMin) v < winners[groupIdx] else v > winners[groupIdx]) {
                winners[groupIdx] = v
            }
        }

    private inline fun foldNumber(
        leaf: Vector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping,
        getAsFloat: (Int) -> Float, getAsDouble: (Int) -> Double
    ) =
        if (isSingle) fold(leaf, sel, mask, groupMapping) { getAsFloat(it).toDouble() }
        else fold(leaf, sel, mask, groupMapping, getAsDouble)

    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is NumericVector -> accumulateNumeric(leaf, sel, mask, groupMapping)

            is DateDayVector, is DateMilliVector, is TimestampLocalVector, is TimestampTzVector, is DurationVector,
            is Time32Vector, is Time64Vector, is FixedSizeBinaryVector,
            is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector -> outsideLub(leaf)
        }
    }

    private fun accumulateNumeric(leaf: NumericVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is ByteVector -> foldNumber(leaf, sel, mask, groupMapping, { leaf.getAsFloat(it) }) { leaf.getAsDouble(it) }
            is ShortVector -> foldNumber(leaf, sel, mask, groupMapping, { leaf.getAsFloat(it) }) { leaf.getAsDouble(it) }
            is IntVector -> foldNumber(leaf, sel, mask, groupMapping, { leaf.getAsFloat(it) }) { leaf.getAsDouble(it) }
            is LongVector -> foldNumber(leaf, sel, mask, groupMapping, { leaf.getAsFloat(it) }) { leaf.getAsDouble(it) }
            is FloatVector -> foldNumber(leaf, sel, mask, groupMapping, { leaf.getFloat(it) }) { leaf.getAsDouble(it) }
            is DoubleVector -> foldNumber(leaf, sel, mask, groupMapping, { leaf.getAsFloat(it) }) { leaf.getDouble(it) }
            is DecimalVector -> foldNumber(leaf, sel, mask, groupMapping, { leaf.getAsFloat(it) }) { leaf.getAsDouble(it) }
        }
    }

    override fun writeTo(outVec: Vector) {
        for (groupIdx in 0 until groupCount)
            when {
                !isSet[groupIdx] -> outVec.writeNull()
                isSingle -> outVec.writeFloat(winners[groupIdx].toFloat())
                else -> outVec.writeDouble(winners[groupIdx])
            }
    }
}

private class DecimalWinners(private val isMin: Boolean, private val scale: Int) : Winners() {
    private var winners = arrayOfNulls<BigDecimal>(0)

    override fun grow(groupCount: Int) {
        if (groupCount > winners.size) winners = winners.copyOf(capacityFor(groupCount, winners.size))
    }

    private inline fun fold(leaf: Vector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping, get: (Int) -> BigDecimal) =
        leaf.forEachRow(sel, mask, groupMapping) { groupIdx, idx ->
            val v = get(idx)
            val winner = winners[groupIdx]
            if (winner == null || (if (isMin) v < winner else v > winner)) winners[groupIdx] = v
        }

    override fun accumulateFixedWidth(leaf: FixedWidthVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is NumericVector -> accumulateNumeric(leaf, sel, mask, groupMapping)

            is DateDayVector, is DateMilliVector, is TimestampLocalVector, is TimestampTzVector, is DurationVector,
            is Time32Vector, is Time64Vector, is FixedSizeBinaryVector,
            is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector -> outsideLub(leaf)
        }
    }

    private fun accumulateNumeric(leaf: NumericVector, sel: IntArray?, mask: Mask, groupMapping: GroupMapping) {
        when (leaf) {
            is DecimalVector -> fold(leaf, sel, mask, groupMapping) { leaf.getDecimal(it) }
            is ByteVector -> fold(leaf, sel, mask, groupMapping) { BigDecimal.valueOf(leaf.getAsLong(it)) }
            is ShortVector -> fold(leaf, sel, mask, groupMapping) { BigDecimal.valueOf(leaf.getAsLong(it)) }
            is IntVector -> fold(leaf, sel, mask, groupMapping) { BigDecimal.valueOf(leaf.getAsLong(it)) }
            is LongVector -> fold(leaf, sel, mask, groupMapping) { BigDecimal.valueOf(leaf.getLong(it)) }

            is FloatVector, is DoubleVector -> outsideLub(leaf)
        }
    }

    override fun writeTo(outVec: Vector) {
        for (groupIdx in 0 until groupCount)
            winners[groupIdx]?.let { outVec.writeObject(it.setScale(scale)) } ?: outVec.writeNull()
    }
}
