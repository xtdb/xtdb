package xtdb.arrow

import xtdb.api.error.Fault
import xtdb.arrow.VectorIndirection.Mask

enum class CmpOp { LT, LTE, GT, GTE, EQ, NEQ }

internal inline fun evalWords(validity: BitBuffer?, valueCount: Int, mask: Mask, test: (Int) -> Boolean): Mask {
    val n = mask.rowCount
    if (n > valueCount) throw Fault("mask of $n rows over $valueCount rows", "xtdb/mask-out-of-bounds")

    val out = LongArray(mask.wordCount)

    for (w in out.indices) {
        val m = mask.word(w)
        if (m == 0L) continue

        val base = w shl 6
        val len = minOf(64, n - base)
        var bits = 0L

        // `test` sees every row of the word, unset and null rows alike, with no branch on either - the final `and` drops their answers
        for (b in 0 until len) bits = bits or ((if (test(base + b)) 1L else 0L) shl b)

        // row i is validity bit i, so validity word `w` lines up with mask word `w`, bits past `n` included - the `and` with the mask clears those
        out[w] = bits and m and (validity?.wordAt(w) ?: -1L)
    }

    return Mask.ofWords(out, n)
}

internal inline fun FixedWidthVector.cmpLongs(
    op: CmpOp, rhs: Long, mask: Mask, crossinline read: (Int) -> Long
): Mask = when (op) {
    CmpOp.LT -> evalWords(validityBuffer, valueCount, mask) { read(it) < rhs }
    CmpOp.LTE -> evalWords(validityBuffer, valueCount, mask) { read(it) <= rhs }
    CmpOp.GT -> evalWords(validityBuffer, valueCount, mask) { read(it) > rhs }
    CmpOp.GTE -> evalWords(validityBuffer, valueCount, mask) { read(it) >= rhs }
    CmpOp.EQ -> evalWords(validityBuffer, valueCount, mask) { read(it) == rhs }
    CmpOp.NEQ -> evalWords(validityBuffer, valueCount, mask) { read(it) != rhs }
}

internal inline fun FixedWidthVector.cmpDoubles(
    op: CmpOp, rhs: Double, mask: Mask, crossinline read: (Int) -> Double
): Mask = when (op) {
    CmpOp.LT -> evalWords(validityBuffer, valueCount, mask) { read(it) < rhs }
    CmpOp.LTE -> evalWords(validityBuffer, valueCount, mask) { read(it) <= rhs }
    CmpOp.GT -> evalWords(validityBuffer, valueCount, mask) { read(it) > rhs }
    CmpOp.GTE -> evalWords(validityBuffer, valueCount, mask) { read(it) >= rhs }
    CmpOp.EQ -> evalWords(validityBuffer, valueCount, mask) { read(it) == rhs }
    CmpOp.NEQ -> evalWords(validityBuffer, valueCount, mask) { read(it) != rhs }
}

internal fun notNullBits(validity: BitBuffer?, valueCount: Int, mask: Mask): Mask =
    evalWords(validity, valueCount, mask) { true }
