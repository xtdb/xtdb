@file:JvmName("ScalarCompare")

package xtdb.arrow

import xtdb.api.error.Fault
import xtdb.arrow.VectorIndirection.Mask
import java.time.LocalDate

enum class CmpOp { LT, LTE, GT, GTE, EQ, NEQ }

internal fun requireMaskWithin(valueCount: Int, sel: IntArray?, mask: Mask) {
    val n = mask.rowCount
    if (sel == null) {
        if (n > valueCount) throw Fault("mask of $n rows over $valueCount rows", "xtdb/mask-out-of-bounds")
    } else {
        if (n > sel.size) throw Fault("mask of $n rows over a selection of ${sel.size}", "xtdb/mask-out-of-bounds")
    }
}

internal fun BitBuffer?.validWord(w: Int, n: Int, sel: IntArray?): Long {
    if (this == null) return -1L
    // row i is validity bit i, so validity word `w` lines up with mask word `w`, bits past `n` included - the caller's `and` with the mask clears those
    if (sel == null) return wordAt(w)

    val base = w shl 6
    var valid = 0L
    for (b in 0 until minOf(64, n - base)) if (getBoolean(sel[base + b])) valid = valid or (1L shl b)
    return valid
}

internal inline fun evalWords(validity: BitBuffer?, valueCount: Int, sel: IntArray?, mask: Mask, test: (Int) -> Boolean): Mask {
    requireMaskWithin(valueCount, sel, mask)

    val n = mask.rowCount
    val out = LongArray(mask.wordCount)

    for (w in out.indices) {
        val m = mask.word(w)
        if (m == 0L) continue

        val base = w shl 6
        val len = minOf(64, n - base)
        var bits = 0L

        // `test` sees every row of the word, unset and null rows alike, with no branch on either - the final `and` drops their answers
        if (sel == null) {
            for (b in 0 until len) bits = bits or ((if (test(base + b)) 1L else 0L) shl b)
        } else {
            for (b in 0 until len) bits = bits or ((if (test(sel[base + b])) 1L else 0L) shl b)
        }

        out[w] = bits and m and validity.validWord(w, n, sel)
    }

    return Mask.ofWords(out, n)
}

internal inline fun FixedWidthVector.cmpLongs(
    op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask, crossinline read: (Int) -> Long
): Mask = when (op) {
    CmpOp.LT -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) < rhs }
    CmpOp.LTE -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) <= rhs }
    CmpOp.GT -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) > rhs }
    CmpOp.GTE -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) >= rhs }
    CmpOp.EQ -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) == rhs }
    CmpOp.NEQ -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) != rhs }
}

internal inline fun FixedWidthVector.cmpDoubles(
    op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask, crossinline read: (Int) -> Double
): Mask = when (op) {
    CmpOp.LT -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) < rhs }
    CmpOp.LTE -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) <= rhs }
    CmpOp.GT -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) > rhs }
    CmpOp.GTE -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) >= rhs }
    CmpOp.EQ -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) == rhs }
    CmpOp.NEQ -> evalWords(validityBuffer, valueCount, sel, mask) { read(it) != rhs }
}

internal fun notNullBits(validity: BitBuffer?, valueCount: Int, sel: IntArray?, mask: Mask): Mask =
    evalWords(validity, valueCount, sel, mask) { true }

/**
 * Compares each row of [mask] with [rhs]: the answer has the rows of [mask] that are non-null and compare true.
 * [sel] picks this vector's rows, and [mask] is over the selection's positions: bit `k` of [mask] is row `sel[k]`, or row `k` where [sel] is null.
 * A null answer means this vector doesn't cover the comparison with that scalar's domain.
 */
fun Vector.compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask? =
    byLayout(
        numeric = { it.compareLong(op, rhs, sel, mask) },
        dateDay = { null },
        variableWidth = { null },
    )

/** As the `Long` overload of [compare]. */
fun Vector.compare(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask): Mask? =
    byLayout(
        numeric = { it.compareDouble(op, rhs, sel, mask) },
        dateDay = { null },
        variableWidth = { null },
    )

/** As the `Long` overload of [compare]. */
fun Vector.compare(op: CmpOp, rhs: LocalDate, sel: IntArray?, mask: Mask): Mask? =
    byLayout(
        numeric = { null },
        dateDay = { it.cmpLongs(op, rhs.toEpochDay(), sel, mask) { idx -> it.dataBuffer.getInt(idx).toLong() } },
        variableWidth = { null },
    )

/** As the `Long` overload of [compare], comparing [rhs] byte for byte with each row's bytes - a string as its UTF-8 encoding. */
fun Vector.compare(op: CmpOp, rhs: ByteArray, sel: IntArray?, mask: Mask): Mask? =
    byLayout(
        numeric = { null },
        dateDay = { null },
        variableWidth = { it.compareBytes(op, rhs, sel, mask) },
    )

/** The rows of [mask] that are non-null, with [sel] and [mask] as for [compare]; null where this vector doesn't cover it. */
fun Vector.notNull(sel: IntArray?, mask: Mask): Mask? = when (this) {
    is MonoVector -> when (this) {
        is FixedWidthVector -> notNullBits(validityBuffer, valueCount, sel, mask)
        is VariableWidthVector -> notNullBits(validityBuffer, valueCount, sel, mask)

        is ExtensionVector, is BitVector, is NullVector, is ListVector, is FixedSizeListVector,
        is StructVector, is MapVector -> null
    }

    is DenseUnionVector, is RunEndEncodedVector -> null
}

private inline fun Vector.byLayout(
    numeric: (NumericVector) -> Mask?,
    dateDay: (DateDayVector) -> Mask?,
    variableWidth: (VariableWidthVector) -> Mask?,
): Mask? = when (this) {
    is MonoVector -> when (this) {
        is FixedWidthVector -> when (this) {
            is NumericVector -> numeric(this)
            is DateDayVector -> dateDay(this)

            is DateMilliVector, is TimestampLocalVector, is TimestampTzVector, is DurationVector,
            is FixedSizeBinaryVector, is Time32Vector, is Time64Vector,
            is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector -> null
        }

        is VariableWidthVector -> variableWidth(this)

        is ExtensionVector, is BitVector, is NullVector, is ListVector, is FixedSizeListVector,
        is StructVector, is MapVector -> null
    }

    is DenseUnionVector, is RunEndEncodedVector -> null
}

private fun NumericVector.compareLong(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask? = when (this) {
    is IntegerVector -> compareInteger(op, rhs, sel, mask)
    is FloatVector, is DoubleVector -> compareDouble(op, rhs.toDouble(), sel, mask)

    // a decimal compares exactly, which comparing its double wouldn't
    is DecimalVector -> null
}

private fun IntegerVector.compareInteger(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask = when (this) {
    is ByteVector -> cmpLongs(op, rhs, sel, mask) { dataBuffer.getByte(it).toLong() }
    is ShortVector -> cmpLongs(op, rhs, sel, mask) { dataBuffer.getShort(it).toLong() }
    is IntVector -> cmpLongs(op, rhs, sel, mask) { dataBuffer.getInt(it).toLong() }
    is LongVector -> cmpLongs(op, rhs, sel, mask) { dataBuffer.getLong(it) }
}

private fun NumericVector.compareDouble(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask): Mask? = when (this) {
    is ByteVector -> cmpDoubles(op, rhs, sel, mask) { dataBuffer.getByte(it).toDouble() }
    is ShortVector -> cmpDoubles(op, rhs, sel, mask) { dataBuffer.getShort(it).toDouble() }
    is IntVector -> cmpDoubles(op, rhs, sel, mask) { dataBuffer.getInt(it).toDouble() }
    is LongVector -> cmpDoubles(op, rhs, sel, mask) { dataBuffer.getLong(it).toDouble() }
    is FloatVector -> cmpDoubles(op, rhs, sel, mask) { dataBuffer.getFloat(it).toDouble() }
    is DoubleVector -> cmpDoubles(op, rhs, sel, mask) { dataBuffer.getDouble(it) }
    is DecimalVector -> null
}

private fun VariableWidthVector.compareBytes(op: CmpOp, rhs: ByteArray, sel: IntArray?, mask: Mask): Mask? {
    fun eq(idx: Int): Boolean {
        val start = offsetBuffer.getInt(idx)
        return dataBuffer.bytesEqual(start, offsetBuffer.getInt(idx + 1) - start, rhs)
    }

    return when (op) {
        CmpOp.EQ -> evalWords(validityBuffer, valueCount, sel, mask) { eq(it) }
        CmpOp.NEQ -> evalWords(validityBuffer, valueCount, sel, mask) { !eq(it) }
        CmpOp.LT, CmpOp.LTE, CmpOp.GT, CmpOp.GTE -> null
    }
}
