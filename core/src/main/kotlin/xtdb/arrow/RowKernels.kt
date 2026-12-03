package xtdb.arrow

import xtdb.api.error.Unsupported
import java.time.ZoneId
import java.util.function.IntBinaryOperator

/** The three-valued `=` of a row of [l] with a row of [r], neither of them null; null where the two types have no `=` between them. */
internal fun equiRows(l: Vector, r: Vector, zone: ZoneId): IntBinaryOperator? = when (l) {
    is MonoVector -> monoEquiRows(l, r, zone)
    is DenseUnionVector, is RunEndEncodedVector -> null
}

/** Orders a row of [l] against a row of [r], neither of them null; null where the two types have no order. */
internal fun compareRows(l: Vector, r: Vector, zone: ZoneId): IntBinaryOperator? = when (l) {
    is MonoVector -> monoCompareRows(l, r, zone)
    is DenseUnionVector, is RunEndEncodedVector -> null
}

private fun monoEquiRows(l: MonoVector, r: Vector, zone: ZoneId): IntBinaryOperator? = when (l) {
    is FixedWidthVector -> fixedWidthEquiRows(l, r, zone)
    is VariableWidthVector -> variableWidthEquiRows(l, r)
    is ExtensionVector -> extensionEquiRows(l, r)

    is BitVector -> if (r is BitVector) IntBinaryOperator { lIdx, rIdx -> b3(l.getBoolean(lIdx) == r.getBoolean(rIdx)) } else null

    is ListVector, is FixedSizeListVector ->
        if (r is ListVector || r is FixedSizeListVector) equiLists(l, r, zone) else null

    is StructVector -> when {
        r !is StructVector -> null
        l.fieldNames != r.fieldNames -> IntBinaryOperator { _, _ -> FALSE_3VL }
        else -> l.fieldNames.map { nestedEquiComparator(l.fieldVector(it), r.fieldVector(it), zone) }
            .reduceOrNull(::and3) ?: IntBinaryOperator { _, _ -> TRUE_3VL }
    }

    is MapVector -> if (r is MapVector) equiObjects(l, r) else null

    is NullVector -> null
}

private fun monoCompareRows(l: MonoVector, r: Vector, zone: ZoneId): IntBinaryOperator? = when (l) {
    is FixedWidthVector -> fixedWidthCompareRows(l, r, zone)
    is VariableWidthVector -> variableWidthCompareRows(l, r)
    is ExtensionVector -> extensionCompareRows(l, r)

    is BitVector -> if (r is BitVector) IntBinaryOperator { lIdx, rIdx -> l.getBoolean(lIdx).compareTo(r.getBoolean(rIdx)) } else null

    is ListVector, is FixedSizeListVector, is StructVector, is MapVector, is NullVector -> null
}

private fun fixedWidthEquiRows(l: FixedWidthVector, r: Vector, zone: ZoneId): IntBinaryOperator? = when (l) {
    is NumericVector -> numericEquiRows(l, r)

    is FixedSizeBinaryVector -> if (r.isBytes) equiBytes(l, r) else null

    is DateDayVector, is DateMilliVector, is TimestampLocalVector, is TimestampTzVector ->
        compareDateTimeRows(l, r, zone)?.asEqui()

    is Time32Vector, is Time64Vector, is DurationVector -> compareTimeRows(l, r)?.asEqui()

    is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
        if (r.isInterval) equiObjects(l, r) else null
}

private fun fixedWidthCompareRows(l: FixedWidthVector, r: Vector, zone: ZoneId): IntBinaryOperator? = when (l) {
    is NumericVector -> numericCompareRows(l, r)

    is FixedSizeBinaryVector -> if (r is VarBinaryVector || r is FixedSizeBinaryVector) compareBytes(l, r) else null

    is DateDayVector, is DateMilliVector, is TimestampLocalVector, is TimestampTzVector ->
        compareDateTimeRows(l, r, zone)

    is Time32Vector, is Time64Vector, is DurationVector -> compareTimeRows(l, r)

    is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector -> compareIntervals(l, r)
}

private val NumericVector.isFloating get() = this is FloatVector || this is DoubleVector

private fun numericEquiRows(l: NumericVector, r: Vector): IntBinaryOperator? = when {
    r !is NumericVector -> null
    l is IntegerVector && r is IntegerVector -> IntBinaryOperator { lIdx, rIdx -> b3(l.getAsLong(lIdx) == r.getAsLong(rIdx)) }
    l.isFloating || r.isFloating -> IntBinaryOperator { lIdx, rIdx -> b3(l.getAsDouble(lIdx) == r.getAsDouble(rIdx)) }
    else -> IntBinaryOperator { lIdx, rIdx -> b3(l.getAsBigDecimal(lIdx).compareTo(r.getAsBigDecimal(rIdx)) == 0) }
}

private fun numericCompareRows(l: NumericVector, r: Vector): IntBinaryOperator? = when {
    r !is NumericVector -> null
    l is IntegerVector && r is IntegerVector -> IntBinaryOperator { lIdx, rIdx -> l.getAsLong(lIdx).compareTo(r.getAsLong(rIdx)) }
    else -> IntBinaryOperator { lIdx, rIdx -> l.getAsDouble(lIdx).compareTo(r.getAsDouble(rIdx)) }
}

private fun variableWidthEquiRows(l: VariableWidthVector, r: Vector): IntBinaryOperator? = when (l) {
    is Utf8Vector, is VarBinaryVector -> if (r.isBytes) equiBytes(l, r) else null
}

private fun variableWidthCompareRows(l: VariableWidthVector, r: Vector): IntBinaryOperator? = when (l) {
    is Utf8Vector -> if (r is Utf8Vector) compareBytes(l, r) else null
    is VarBinaryVector -> if (r is VarBinaryVector || r is FixedSizeBinaryVector) compareBytes(l, r) else null
}

private fun extensionEquiRows(l: ExtensionVector, r: Vector): IntBinaryOperator? = when (l) {
    is KeywordVector, is UuidVector -> if (r.isBytes) equiBytes(l, r) else null

    is IntervalMonthDayMicroVector -> if (r.isInterval) equiObjects(l, r) else null

    is UriVector, is TransitVector, is OidVector, is RegClassVector, is RegProcVector, is TsTzRangeVector ->
        if (r::class == l::class) equiObjects(l, r) else null

    is SetVector -> if (r is SetVector) throw Unsupported("TODO: `==` on sets", "xtdb.expression/set-equality") else null
}

private fun extensionCompareRows(l: ExtensionVector, r: Vector): IntBinaryOperator? = when (l) {
    is KeywordVector, is UuidVector, is UriVector -> if (r::class == l::class) compareBytes(l, r) else null

    is IntervalMonthDayMicroVector -> compareIntervals(l, r)

    is TransitVector, is OidVector, is RegClassVector, is RegProcVector, is TsTzRangeVector, is SetVector -> null
}
