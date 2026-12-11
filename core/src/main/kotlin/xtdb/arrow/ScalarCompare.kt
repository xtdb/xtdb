package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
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

internal fun LongVector.cmpLongs(op: CmpOp, rhs: Long, mask: Mask): Mask {
    val data = dataBuffer

    return when (op) {
        CmpOp.LT -> evalWords(validityBuffer, valueCount, null, mask) { data.getLong(it) < rhs }
        CmpOp.LTE -> evalWords(validityBuffer, valueCount, null, mask) { data.getLong(it) <= rhs }
        CmpOp.GT -> evalWords(validityBuffer, valueCount, null, mask) { data.getLong(it) > rhs }
        CmpOp.GTE -> evalWords(validityBuffer, valueCount, null, mask) { data.getLong(it) >= rhs }
        CmpOp.EQ -> evalWords(validityBuffer, valueCount, null, mask) { data.getLong(it) == rhs }
        CmpOp.NEQ -> evalWords(validityBuffer, valueCount, null, mask) { data.getLong(it) != rhs }
    }
}

internal fun DoubleVector.cmpDoubles(op: CmpOp, rhs: Double, mask: Mask): Mask {
    val data = dataBuffer

    return when (op) {
        CmpOp.LT -> evalWords(validityBuffer, valueCount, null, mask) { data.getDouble(it) < rhs }
        CmpOp.LTE -> evalWords(validityBuffer, valueCount, null, mask) { data.getDouble(it) <= rhs }
        CmpOp.GT -> evalWords(validityBuffer, valueCount, null, mask) { data.getDouble(it) > rhs }
        CmpOp.GTE -> evalWords(validityBuffer, valueCount, null, mask) { data.getDouble(it) >= rhs }
        CmpOp.EQ -> evalWords(validityBuffer, valueCount, null, mask) { data.getDouble(it) == rhs }
        CmpOp.NEQ -> evalWords(validityBuffer, valueCount, null, mask) { data.getDouble(it) != rhs }
    }
}

private fun VariableWidthVector.cmpBytes(op: CmpOp, rhs: ByteArray, sel: IntArray?, mask: Mask): Mask? {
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

private fun FixedWidthVector.cmpAsLongs(al: BufferAllocator, op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask =
    LongVector(al, true).use { longs ->
        asLongsTo(longs, al, sel, mask)
        longs.cmpLongs(op, rhs, mask)
    }

private fun FixedWidthVector.cmpAsDoubles(al: BufferAllocator, op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask): Mask =
    DoubleVector(al, true).use { doubles ->
        asDoublesTo(doubles, al, sel, mask)
        doubles.cmpDoubles(op, rhs, mask)
    }

/**
 * Compares each row of [vec] picked by [sel] and [mask] with [rhs]: the answer has the rows of [mask] that are non-null and compare true.
 * [mask] is over the selection's positions: bit `k` of [mask] is row `sel[k]`, or row `k` where [sel] is null.
 * Null where [vec] isn't a column this scalar compares with: an integer column compares exactly, a float or double column with [rhs] widened to a double.
 *
 * @throws Fault where [mask] has more rows than [sel], or than [vec] where [sel] is null.
 */
fun compare(vec: Vector, al: BufferAllocator, op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask? = when (vec) {
    is IntegerVector -> vec.cmpAsLongs(al, op, rhs, sel, mask)
    is FloatVector, is DoubleVector -> vec.cmpAsDoubles(al, op, rhs.toDouble(), sel, mask)
    else -> null
}

/** As the [Long] overload, with an integer, float or double column widened to doubles. */
fun compare(vec: Vector, al: BufferAllocator, op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask): Mask? = when (vec) {
    // not DecimalVector: a decimal compares exactly, which its double wouldn't
    is IntegerVector, is FloatVector, is DoubleVector -> vec.cmpAsDoubles(al, op, rhs, sel, mask)
    else -> null
}

/** As the [Long] overload, over a date-day column only. */
fun compare(vec: Vector, al: BufferAllocator, op: CmpOp, rhs: LocalDate, sel: IntArray?, mask: Mask): Mask? = when (vec) {
    is DateDayVector -> vec.cmpAsLongs(al, op, rhs.toEpochDay(), sel, mask)
    else -> null
}

/** As the [Long] overload, comparing [rhs] byte for byte with each row's bytes - a string as its UTF-8 encoding - and only for `==` and `<>`. */
fun compare(vec: Vector, op: CmpOp, rhs: ByteArray, sel: IntArray?, mask: Mask): Mask? = when (vec) {
    is VariableWidthVector -> vec.cmpBytes(op, rhs, sel, mask)
    else -> null
}

/** The rows of [mask] that are non-null, with [sel] and [mask] as for [compare]; null where [vec] isn't a column the comparisons cover. */
fun notNull(vec: Vector, sel: IntArray?, mask: Mask): Mask? = when (vec) {
    is FixedWidthVector -> evalWords(vec.validityBuffer, vec.valueCount, sel, mask) { true }
    is VariableWidthVector -> evalWords(vec.validityBuffer, vec.valueCount, sel, mask) { true }
    else -> null
}

internal inline fun FixedWidthVector.longsTo(out: LongVector, sel: IntArray?, mask: Mask?, longAt: (idx: Int) -> Long) {
    val validity = validityBuffer

    if (sel == null) {
        val valueCount = valueCount
        out.writeLongs(valueCount) { data, outValidity, start ->
            for (w in 0 until ((valueCount + 63) ushr 6)) {
                val base = w shl 6
                val n = minOf(64, valueCount - base)
                val rows = -1L ushr (64 - n)
                val liveWord = mask.wordOrAll(w) and (validity?.wordAt(w) ?: -1L) and rows

                outValidity.setWord(start + base, liveWord, n)

                if (liveWord == rows) {
                    for (idx in base until base + n)
                        data[start + idx] = longAt(idx)
                } else {
                    for (b in 0 until n) {
                        val idx = base + b
                        data[start + idx] = if (liveWord and (1L shl b) != 0L) longAt(idx) else 0L
                    }
                }
            }
        }
    } else {
        out.writeLongs(sel.size) { data, outValidity, start ->
            for (slot in sel.indices) {
                val idx = sel[slot]
                val live = (mask == null || mask.isSet(slot)) && (validity == null || validity.getBoolean(idx))
                outValidity.setBit(start + slot, if (live) 1 else 0)
                data[start + slot] = if (live) longAt(idx) else 0L
            }
        }
    }
}
