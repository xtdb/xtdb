package xtdb.arrow.agg

import xtdb.arrow.*
import xtdb.arrow.VectorIndirection.Mask
import xtdb.time.hz

/**
 * Adds each row of [mask] into [outVec]'s row `groupMapping[i]`.
 * [sel] picks this vector's rows, and [mask] is over the selection's positions: bit `i` of [mask] is row `sel[i]`, or row `i` where [sel] is null.
 * [outVec] MUST already cover every group [groupMapping] names.
 */
internal fun VectorReader.sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (this) {
        is Vector -> vectorSum(this, outVec, groupMapping, sel, mask)

        is IndirectVector -> {
            val innerSel = if (sel == null) this.sel.idxs else IntArray(mask.rowCount) { if (mask.isSet(it)) this.sel[sel[it]] else 0 }
            inner.sumInto(outVec, groupMapping, innerSel, mask)
        }

        else -> unsupported("sumInto")
    }
}

private fun vectorSum(vec: Vector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (vec) {
        is MonoVector -> monoSum(vec, outVec, groupMapping, sel, mask)
        is DenseUnionVector -> unionSum(vec, outVec, groupMapping, sel, mask)
        is RunEndEncodedVector -> vec.unsupported("sumInto")
    }
}

private fun unionSum(vec: DenseUnionVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    val offsets = IntArray(mask.rowCount)
    val legMasks = Array(vec.legCount) { Mask.Builder(mask.rowCount) }

    for (i in 0 until mask.rowCount) {
        if (!mask.isSet(i)) continue
        val idx = if (sel == null) i else sel[i]
        offsets[i] = vec.getLegOffset(idx)
        legMasks[vec.getTypeId(idx).toInt()].add(i)
    }

    for (typeId in 0 until vec.legCount) vectorSum(vec.legAt(typeId), outVec, groupMapping, offsets, legMasks[typeId].build())
}

private fun monoSum(vec: MonoVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (vec) {
        is FixedWidthVector -> fixedWidthSum(vec, outVec, groupMapping, sel, mask)
        is NullVector -> check(outVec is MonoVector)

        is VariableWidthVector, is ExtensionVector, is BitVector,
        is ListVector, is FixedSizeListVector, is StructVector, is MapVector -> vec.unsupported("sumInto")
    }
}

private fun fixedWidthSum(vec: FixedWidthVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (vec) {
        is NumericVector -> numericSum(vec, outVec, groupMapping, sel, mask)
        is DurationVector -> durationSum(vec, outVec, groupMapping, sel, mask)

        is DateDayVector, is DateMilliVector, is TimestampLocalVector, is TimestampTzVector,
        is FixedSizeBinaryVector, is Time32Vector, is Time64Vector,
        is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector -> vec.unsupported("sumInto")
    }
}

private fun numericSum(vec: NumericVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (vec) {
        is ByteVector -> integerSum(vec, outVec, groupMapping, sel, mask)
        is ShortVector -> integerSum(vec, outVec, groupMapping, sel, mask)
        is IntVector -> intSum(vec, outVec, groupMapping, sel, mask)
        is LongVector -> longSum(vec, outVec, groupMapping, sel, mask)
        is FloatVector -> floatSum(vec, outVec, groupMapping, sel, mask)
        is DoubleVector -> doubleSum(vec, outVec, groupMapping, sel, mask)
        is DecimalVector -> decimalSum(vec, outVec, groupMapping, sel, mask)
    }
}

private inline fun FixedWidthVector.sumRows(groupMapping: GroupMapping, sel: IntArray?, mask: Mask, add: (groupIdx: Int, idx: Int) -> Unit) {
    for (i in 0 until mask.rowCount) {
        if (!mask.isSet(i)) continue
        val idx = if (sel == null) i else sel[i]
        if (!isNull(idx)) add(groupMapping.getInt(i), idx)
    }
}

private fun intSum(vec: IntVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (outVec) {
        is IntVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getInt(idx)) }
        is LongVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getInt(idx).toLong()) }
        is DoubleVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getInt(idx).toDouble()) }
        else -> integerSum(vec, outVec, groupMapping, sel, mask)
    }
}

private fun longSum(vec: LongVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (outVec) {
        is LongVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getLong(idx)) }
        is DoubleVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getLong(idx).toDouble()) }
        else -> integerSum(vec, outVec, groupMapping, sel, mask)
    }
}

private fun integerSum(vec: IntegerVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (outVec) {
        is ByteVector -> TODO("sumInto ByteVector not implemented")
        is ShortVector -> TODO("sumInto ShortVector not implemented")
        is IntVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getAsInt(idx)) }
        is LongVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getAsLong(idx)) }
        else -> anyNumericSum(vec, outVec, groupMapping, sel, mask)
    }
}

private fun floatSum(vec: FloatVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (outVec) {
        is FloatVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getFloat(idx)) }
        is DoubleVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getFloat(idx).toDouble()) }
        else -> anyNumericSum(vec, outVec, groupMapping, sel, mask)
    }
}

private fun doubleSum(vec: DoubleVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (outVec) {
        is DoubleVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getDouble(idx)) }
        else -> anyNumericSum(vec, outVec, groupMapping, sel, mask)
    }
}

private fun decimalSum(vec: DecimalVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (outVec) {
        is DecimalVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getDecimal(idx)) }
        else -> anyNumericSum(vec, outVec, groupMapping, sel, mask)
    }
}

private fun anyNumericSum(vec: NumericVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    when (outVec) {
        is FloatVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getAsFloat(idx)) }
        is DoubleVector -> vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getAsDouble(idx)) }
        else -> vec.unsupported("sumInto ${outVec.arrowType}")
    }
}

private fun durationSum(vec: DurationVector, outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
    check(outVec is DurationVector) { "Cannot sum DurationVector into ${outVec.arrowType}" }
    check(outVec.unit >= vec.unit) {
        "Cannot sum DurationVector with unit ${vec.unit} into DurationVector with unit ${outVec.unit}"
    }

    val multiplier = outVec.unit.hz / vec.unit.hz

    vec.sumRows(groupMapping, sel, mask) { g, idx -> outVec.increment(g, vec.getLong(idx) * multiplier) }
}
