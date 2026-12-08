package xtdb.hash

import com.carrotsearch.hppc.IntArrayList
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer.NULL_HASH_CODE
import xtdb.arrow.*
import xtdb.arrow.VectorIndirection.Mask
import xtdb.util.Hasher

internal inline fun IntVector.writeHashes(validity: BitBuffer?, valueCount: Int, mask: Mask?, hash: (idx: Int) -> Int) {
    writeInts(valueCount) { data, start ->
        for (w in 0 until ((valueCount + 63) ushr 6)) {
            val base = w shl 6
            val n = minOf(64, valueCount - base)
            val rows = -1L ushr (64 - n)
            val maskWord = mask?.word(w) ?: -1L
            val liveWord = maskWord and (validity?.wordAt(w) ?: -1L)

            if ((liveWord and rows) == rows) {
                for (idx in base until base + n)
                    data[start + idx] = hash(idx)
            } else {
                for (b in 0 until n) {
                    val idx = base + b

                    data[start + idx] = when {
                        maskWord and (1L shl b) == 0L -> 0
                        liveWord and (1L shl b) == 0L -> NULL_HASH_CODE
                        else -> hash(idx)
                    }
                }
            }
        }
    }
}

internal inline fun IntVector.writeHashes(validity: BitBuffer?, sel: IntArray, mask: Mask?, hash: (idx: Int) -> Int) {
    writeInts(sel.size) { data, start ->
        for (slot in sel.indices) {
            val idx = sel[slot]
            data[start + slot] = when {
                mask != null && !mask.isSet(slot) -> 0
                validity != null && !validity.getBoolean(idx) -> NULL_HASH_CODE
                else -> hash(idx)
            }
        }
    }
}

internal fun liveSlots(validity: BitBuffer?, valueCount: Int, sel: IntArray?, mask: Mask?): Mask? {
    if (validity == null) return mask

    if (sel == null) {
        val words = LongArray((valueCount + 63) ushr 6) { w ->
            validity.wordAt(w) and (mask?.word(w) ?: -1L) and (-1L ushr (64 - minOf(64, valueCount - (w shl 6))))
        }
        return Mask.ofWords(words, valueCount)
    }

    val live = Mask.Builder(sel.size)
    for (slot in sel.indices) {
        if (mask != null && !mask.isSet(slot)) continue
        if (validity.getBoolean(sel[slot])) live.add(slot)
    }
    return live.build()
}

internal fun FixedWidthVector.rawBytesHashes(out: IntVector, sel: IntArray?, mask: Mask?, hasher: Hasher) {
    val width = byteWidth
    val data = dataBuffer

    if (sel == null)
        out.writeHashes(validityBuffer, valueCount, mask) { data.hashCode(hasher, it * width, width) }
    else
        out.writeHashes(validityBuffer, sel, mask) { data.hashCode(hasher, it * width, width) }
}

internal fun VariableWidthVector.variableWidthHashes(out: IntVector, sel: IntArray?, mask: Mask?, hasher: Hasher) {
    val offsets = offsetBuffer
    val data = dataBuffer

    fun hashAt(idx: Int): Int {
        val start = offsets.getInt(idx)
        return data.hashCode(hasher, start, offsets.getInt(idx + 1) - start)
    }

    val validity = validityBuffer
    if (sel == null) out.writeHashes(validity, valueCount, mask, ::hashAt)
    else out.writeHashes(validity, sel, mask, ::hashAt)
}

internal inline fun FixedWidthVector.doublesTo(out: DoubleVector, sel: IntArray?, mask: Mask?, doubleAt: (idx: Int) -> Double) {
    val validity = validityBuffer

    if (sel == null) {
        val valueCount = valueCount
        out.writeDoubles(valueCount) { data, outValidity, start ->
            for (w in 0 until ((valueCount + 63) ushr 6)) {
                val base = w shl 6
                val n = minOf(64, valueCount - base)
                val rows = -1L ushr (64 - n)
                val liveWord = (mask?.word(w) ?: -1L) and (validity?.wordAt(w) ?: -1L) and rows

                outValidity.setWord(start + base, liveWord, n)

                if (liveWord == rows) {
                    for (idx in base until base + n)
                        data[start + idx] = doubleAt(idx)
                } else {
                    for (b in 0 until n) {
                        val idx = base + b
                        data[start + idx] = if (liveWord and (1L shl b) != 0L) doubleAt(idx) else 0.0
                    }
                }
            }
        }
    } else {
        out.writeDoubles(sel.size) { data, outValidity, start ->
            for (slot in sel.indices) {
                val idx = sel[slot]
                val live = (mask == null || mask.isSet(slot)) && (validity == null || validity.getBoolean(idx))
                outValidity.setBit(start + slot, if (live) 1 else 0)
                data[start + slot] = if (live) doubleAt(idx) else 0.0
            }
        }
    }
}

internal fun FixedWidthVector.copyRowsTo(data: ExtensibleBuffer, outValidity: BitBuffer, start: Int, mask: Mask?) {
    val validity = validityBuffer
    val valueCount = valueCount
    val width = byteWidth.toLong()

    data.setBytes(start * width, dataBuffer, 0, valueCount * width)

    for (w in 0 until ((valueCount + 63) ushr 6)) {
        val base = w shl 6
        val n = minOf(64, valueCount - base)
        val rows = -1L ushr (64 - n)
        outValidity.setWord(start + base, (mask?.word(w) ?: -1L) and (validity?.wordAt(w) ?: -1L) and rows, n)
    }
}

internal fun DoubleVector.doubleHashes(out: IntVector, mask: Mask?, hasher: Hasher) {
    val data = dataBuffer
    out.writeHashes(validityBuffer, valueCount, mask) { hasher.hash(data.getDouble(it)) }
}

internal fun FixedWidthVector.hashViaDoubles(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
    DoubleVector(al, true).use { doubles ->
        hashDoublesTo(doubles, al, sel, mask)
        doubles.doubleHashes(out, mask, hasher)
    }

internal inline fun VectorReader.elementHashes(
    out: IntVector, al: BufferAllocator, hasher: Hasher, valueCount: Int,
    sel: IntArray?, mask: Mask?, isNull: (idx: Int) -> Boolean, start: (idx: Int) -> Int,
    count: (idx: Int) -> Int, fold: (acc: Int, elHash: Int) -> Int
) {
    val elIdxs = IntArrayList()

    if (sel == null) {
        for (idx in 0 until valueCount) {
            if (mask != null && !mask.isSet(idx) || isNull(idx)) continue
            val elStart = start(idx)
            repeat(count(idx)) { elIdxs.add(elStart + it) }
        }
    } else {
        for (slot in sel.indices) {
            val idx = sel[slot]
            if (mask != null && !mask.isSet(slot) || isNull(idx)) continue
            val elStart = start(idx)
            repeat(count(idx)) { elIdxs.add(elStart + it) }
        }
    }

    IntVector.open(al, false).use { elHashes ->
        hashTo(elHashes, al, hasher, elIdxs.toArray())

        // `writeHashes` calls back for exactly the masked-in rows, in slot order, so the null ones are the rows the loop above skipped
        var elPos = 0
        if (sel == null) {
            out.writeHashes(null, valueCount, mask) { idx ->
                if (isNull(idx)) NULL_HASH_CODE
                else {
                    var acc = 0
                    repeat(count(idx)) { acc = fold(acc, elHashes.getInt(elPos++)) }
                    acc
                }
            }
        } else {
            out.writeHashes(null, sel, mask) { idx ->
                if (isNull(idx)) NULL_HASH_CODE
                else {
                    var acc = 0
                    repeat(count(idx)) { acc = fold(acc, elHashes.getInt(elPos++)) }
                    acc
                }
            }
        }
    }
}
