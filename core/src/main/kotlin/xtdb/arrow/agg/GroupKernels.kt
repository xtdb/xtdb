package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.api.error.Unsupported
import xtdb.arrow.BitBuffer
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.DoubleVector
import xtdb.arrow.FixedWidthVector
import xtdb.arrow.FloatVector
import xtdb.arrow.IndirectVector
import xtdb.arrow.IntVector
import xtdb.arrow.LongVector
import xtdb.arrow.MonoVector
import xtdb.arrow.RunEndEncodedVector
import xtdb.arrow.Vector
import xtdb.arrow.VectorReader

internal inline fun eachLiveRow(
    validity: BitBuffer?, groups: IntArray, freqs: IntArray?, body: (row: Int, group: Int, freq: Int) -> Unit
) {
    if (freqs == null) {
        eachValidRow(validity, groups.size) { row ->
            val g = groups[row]
            if (g >= 0) body(row, g, 1)
        }
    } else {
        eachValidRow(validity, groups.size) { row ->
            val g = groups[row]
            val f = freqs[row]
            if (g >= 0 && f != 0) body(row, g, f)
        }
    }
}

internal inline fun eachValidRow(validity: BitBuffer?, rowCount: Int, visit: (row: Int) -> Unit) {
    for (w in 0 until ((rowCount + 63) ushr 6)) {
        val base = w shl 6
        val n = minOf(64, rowCount - base)
        val rows = -1L ushr (64 - n)
        val live = if (validity == null) rows else validity.wordAt(w) and rows

        if (live == rows) {
            for (row in base until base + n) visit(row)
        } else {
            var bits = live
            while (bits != 0L) {
                visit(base + java.lang.Long.numberOfTrailingZeros(bits))
                bits = bits and (bits - 1)
            }
        }
    }
}

internal fun FixedWidthVector.countRows(out: LongVector, groups: IntArray, freqs: IntArray?) =
    eachLiveRow(validityBuffer, groups, freqs) { _, g, f -> out.setLong(g, out.getLong(g) + f) }

internal inline fun FixedWidthVector.sumInts(out: IntVector, groups: IntArray, freqs: IntArray?, valueAt: (Int) -> Int) =
    eachLiveRow(validityBuffer, groups, freqs) { row, g, f -> out.increment(g, valueAt(row) * f) }

internal inline fun FixedWidthVector.sumLongs(out: LongVector, groups: IntArray, freqs: IntArray?, valueAt: (Int) -> Long) =
    eachLiveRow(validityBuffer, groups, freqs) { row, g, f -> out.increment(g, valueAt(row) * f) }

internal inline fun FixedWidthVector.sumFloats(out: FloatVector, groups: IntArray, freqs: IntArray?, valueAt: (Int) -> Float) =
    eachLiveRow(validityBuffer, groups, freqs) { row, g, f -> out.increment(g, valueAt(row) * f) }

internal inline fun FixedWidthVector.sumDoubles(out: DoubleVector, groups: IntArray, freqs: IntArray?, valueAt: (Int) -> Double) =
    eachLiveRow(validityBuffer, groups, freqs) { row, g, f -> out.increment(g, valueAt(row) * f) }

internal inline fun DenseUnionVector.forEachLeg(
    groups: IntArray, freqs: IntArray?, kernel: (leg: Vector, groups: IntArray, freqs: IntArray?) -> Unit
) {
    val legGroups = Array(legCount) { IntArray(legAt(it).valueCount) { -1 } }
    val legFreqs = if (freqs == null) null else Array(legCount) { IntArray(legAt(it).valueCount) }

    for (slot in groups.indices) {
        val g = groups[slot]
        val typeId = getTypeId(slot).toInt()
        if (g < 0 || typeId < 0) continue

        val offset = getLegOffset(slot)
        legGroups[typeId][offset] = g
        if (legFreqs != null) legFreqs[typeId][offset] = freqs!![slot]
    }

    for (typeId in 0 until legCount) kernel(legAt(typeId), legGroups[typeId], legFreqs?.get(typeId))
}

// a join's output selects from its in-memory build side, up to ~100k rows, for a probe batch of 1-2k: translating walks every build row each batch - untuned
private const val SPARSE_SELECTION_RATIO = 4

internal fun VectorReader.withOwnRows(
    al: BufferAllocator, groups: IntArray, freqs: IntArray?, kernel: (Vector, IntArray, IntArray?) -> Unit
) {
    when (this) {
        is Vector -> kernel(this, groups, freqs)

        is IndirectVector -> {
            val innerCount = inner.valueCount

            if (innerCount <= SPARSE_SELECTION_RATIO * groups.size) {
                val idxs = sel.idxs
                val innerGroups = IntArray(innerCount) { -1 }
                val innerFreqs = IntArray(innerCount)
                var duplicated = false
                var split = false

                for (slot in groups.indices) {
                    val g = groups[slot]
                    val f = if (freqs == null) 1 else freqs[slot]
                    if (g < 0 || f == 0) continue

                    val row = idxs[slot]
                    when (innerGroups[row]) {
                        -1 -> { innerGroups[row] = g; innerFreqs[row] = f }
                        g -> { innerFreqs[row] += f; duplicated = true }
                        else -> { split = true; break }
                    }
                }

                if (!split)
                    return inner.withOwnRows(al, innerGroups, if (duplicated || freqs != null) innerFreqs else null, kernel)
            }

            openDirectSlice(al).use { gathered -> kernel(gathered, groups, freqs) }
        }

        else -> throw Unsupported("aggregating over ${this::class.simpleName}", "xtdb.group-by/unsupported-agg-input-reader")
    }
}

internal fun VectorReader.forEachLeaf(
    al: BufferAllocator, groups: IntArray, freqs: IntArray?, kernel: (MonoVector, IntArray, IntArray?) -> Unit
) = withOwnRows(al, groups, freqs) { vec, ownGroups, ownFreqs -> vec.leaves(al, ownGroups, ownFreqs, kernel) }

private fun Vector.leaves(al: BufferAllocator, groups: IntArray, freqs: IntArray?, kernel: (MonoVector, IntArray, IntArray?) -> Unit) {
    when (this) {
        is MonoVector -> kernel(this, groups, freqs)

        is DenseUnionVector ->
            forEachLeg(groups, freqs) { leg, legGroups, legFreqs -> leg.leaves(al, legGroups, legFreqs, kernel) }

        is RunEndEncodedVector ->
            runValues.select(IntArray(groups.size) { if (groups[it] < 0) 0 else runIdx(it) })
                .forEachLeaf(al, groups, freqs, kernel)
    }
}
