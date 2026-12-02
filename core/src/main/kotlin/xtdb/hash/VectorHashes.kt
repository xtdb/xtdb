package xtdb.hash

import org.apache.arrow.memory.util.ArrowBufPointer.NULL_HASH_CODE
import xtdb.arrow.*
import xtdb.util.Hasher

/**
 * Appends `hashCode(row, hasher)` to [out] for each row of [sel] in order, or else for each row of this vector.
 * [out] must be non-nullable.
 */
fun VectorReader.hashTo(out: IntVector, hasher: Hasher, sel: IntArray? = null) = readerHashes(this, out, hasher, sel)

/**
 * Appends `hashCode(row, hasher)` to [out] for each non-null row of [sel], or else of this vector, in no promised order.
 * A null row appends nothing, where [hashTo] would append the null hash.
 * [out] must be non-nullable.
 */
fun VectorReader.hashNonNullTo(out: IntVector, hasher: Hasher, sel: IntArray? = null) = nonNullHashes(this, out, hasher, sel)

private fun nonNullHashes(rdr: VectorReader, out: IntVector, hasher: Hasher, sel: IntArray?) {
    when (rdr) {
        is DenseUnionVector -> unionNonNullHashes(rdr, out, hasher, sel)

        is IndirectVector -> nonNullHashes(rdr.inner, out, hasher, if (sel != null) rdr.sel.select(sel) else rdr.sel.idxs)

        else -> readerHashes(rdr, out, hasher, nonNullRows(rdr, sel))
    }
}

private fun nonNullRows(rdr: VectorReader, sel: IntArray?): IntArray? {
    val rowCount = sel?.size ?: rdr.valueCount
    val rows = IntArray(rowCount)
    var n = 0
    for (i in 0 until rowCount) {
        val idx = if (sel == null) i else sel[i]
        if (!rdr.isNull(idx)) rows[n++] = idx
    }

    return if (n == rowCount) sel else rows.copyOf(n)
}

private fun unionNonNullHashes(duv: DenseUnionVector, out: IntVector, hasher: Hasher, sel: IntArray?) {
    val rowCount = sel?.size ?: duv.valueCount
    fun row(i: Int) = if (sel == null) i else sel[i]

    val legRowCounts = IntArray(duv.legCount)
    for (i in 0 until rowCount) {
        val typeId = duv.getTypeId(row(i)).toInt()
        if (typeId >= 0) legRowCounts[typeId]++
    }

    val legSels = Array(duv.legCount) { IntArray(legRowCounts[it]) }
    legRowCounts.fill(0)
    for (i in 0 until rowCount) {
        val idx = row(i)
        val typeId = duv.getTypeId(idx).toInt()
        if (typeId >= 0) legSels[typeId][legRowCounts[typeId]++] = duv.getLegOffset(idx)
    }

    legSels.forEachIndexed { typeId, legSel ->
        if (legSel.isNotEmpty()) nonNullHashes(duv.legAt(typeId), out, hasher, legSel)
    }
}

private fun readerHashes(rdr: VectorReader, out: IntVector, hasher: Hasher, sel: IntArray?) {
    when (rdr) {
        is Vector -> vectorHashes(rdr, out, hasher, sel)

        is IndirectVector -> readerHashes(rdr.inner, out, hasher, if (sel != null) rdr.sel.select(sel) else rdr.sel.idxs)

        else -> perRowHashes(rdr, out, sel, hasher)
    }
}

private fun vectorHashes(vec: Vector, out: IntVector, hasher: Hasher, sel: IntArray?) {
    when (vec) {
        is MonoVector -> monoHashes(vec, out, hasher, sel)
        is DenseUnionVector, is RunEndEncodedVector -> perRowHashes(vec, out, sel, hasher)
    }
}

private fun monoHashes(vec: MonoVector, out: IntVector, hasher: Hasher, sel: IntArray?) {
    when (vec) {
        is FixedWidthVector -> fixedWidthHashes(vec, out, hasher, sel)
        is VariableWidthVector -> variableWidthHashes(vec, out, sel, hasher)

        is ExtensionVector -> when (vec) {
            is KeywordVector, is UriVector, is UuidVector, is TransitVector,
            is OidVector, is RegClassVector, is RegProcVector,
            is IntervalMonthDayMicroVector, is TsTzRangeVector -> readerHashes(vec.inner, out, hasher, sel)

            is SetVector -> perRowHashes(vec, out, sel, hasher)
        }

        is BitVector, is NullVector, is ListVector, is FixedSizeListVector, is StructVector, is MapVector ->
            perRowHashes(vec, out, sel, hasher)
    }
}

private fun fixedWidthHashes(vec: FixedWidthVector, out: IntVector, hasher: Hasher, sel: IntArray?) {
    when (vec) {
        is NumericVector -> numericHashes(vec, out, hasher, sel)

        is DateDayVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is DateMilliVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is TimestampLocalVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is TimestampTzVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is DurationVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }

        is FixedSizeBinaryVector, is Time32Vector, is Time64Vector,
        is IntervalYearMonthVector, is IntervalDayTimeVector, is IntervalMonthDayNanoVector ->
            rawBytesHashes(vec, out, sel, hasher)
    }
}

private fun numericHashes(vec: NumericVector, out: IntVector, hasher: Hasher, sel: IntArray?) {
    when (vec) {
        is ByteVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is ShortVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is IntVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is LongVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is FloatVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is DoubleVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
        is DecimalVector -> out.writeHashes(vec, sel) { vec.hashCode0(it, hasher) }
    }
}

private fun perRowHashes(vec: VectorReader, out: IntVector, sel: IntArray?, hasher: Hasher) {
    out.writeInts(sel?.size ?: vec.valueCount) { i -> vec.hashCode(if (sel == null) i else sel[i], hasher) }
}

private inline fun IntVector.writeHashes(
    validity: BitBuffer?, valueCount: Int, sel: IntArray?, hash: (idx: Int) -> Int
) = writeInts(sel?.size ?: valueCount) { i ->
    val idx = if (sel == null) i else sel[i]
    if (validity != null && !validity.getBoolean(idx)) NULL_HASH_CODE else hash(idx)
}

private inline fun IntVector.writeHashes(vec: FixedWidthVector, sel: IntArray?, hash: (idx: Int) -> Int) =
    writeHashes(vec.validityBuffer, vec.valueCount, sel, hash)

/**
 * For the fixed-width types that keep [FixedWidthVector]'s default `hashCode0`, which hashes each row's bytes.
 */
private fun rawBytesHashes(vec: FixedWidthVector, out: IntVector, sel: IntArray?, hasher: Hasher) {
    val data = vec.dataBuffer
    val width = vec.byteWidth
    out.writeHashes(vec.validityBuffer, vec.valueCount, sel) { data.hashCode(hasher, it * width, width) }
}

private fun variableWidthHashes(vec: VariableWidthVector, out: IntVector, sel: IntArray?, hasher: Hasher) {
    val offsets = vec.offsetBuffer
    val data = vec.dataBuffer

    out.writeHashes(vec.validityBuffer, vec.valueCount, sel) {
        val start = offsets.getInt(it)
        data.hashCode(hasher, start, offsets.getInt(it + 1) - start)
    }
}
