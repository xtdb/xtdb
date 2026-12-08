package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.BitVectorHelper
import kotlin.math.max

internal class BitBuffer private constructor(
    private val allocator: BufferAllocator,
    var buf: ArrowBuf
) : AutoCloseable {

    companion object {
        private fun bufferSize(bitCount: Int) = BitVectorHelper.getValidityBufferSizeFromCount(bitCount).toLong()
    }

    constructor(allocator: BufferAllocator) : this(allocator, allocator.empty)

    constructor(
        allocator: BufferAllocator, initialBitCapacity: Int
    ) : this(
        allocator,
        allocator.buffer(bufferSize(initialBitCapacity))
            .apply { setZero(0, capacity()) }
    )

    private fun newCapacity(currentCapacity: Long, targetCapacity: Long): Long {
        var newCapacity = max(currentCapacity, 128)
        while (newCapacity < targetCapacity) newCapacity *= 2
        return newCapacity
    }

    private fun realloc(targetCapacityBytes: Long) {
        val currentCapacity = buf.capacity()

        val newBuf = allocator.buffer(newCapacity(currentCapacity, targetCapacityBytes)).apply {
            setBytes(0, buf, 0, currentCapacity)
            setZero(currentCapacity, capacity() - currentCapacity)
        }

        buf.close()
        buf = newBuf
    }

    fun ensureCapacity(bitCount: Int) {
        val capacity = bufferSize(bitCount)
        if (buf.capacity() < capacity) realloc(capacity)
    }

    fun getBoolean(idx: Int) = BitVectorHelper.get(buf, idx) == 1

    fun wordAt(w: Int): Long {
        val off = w.toLong() * 8
        if (off + 8 <= buf.capacity()) return buf.getLong(off)
        var word = 0L
        var b = 0
        while (off + b < buf.capacity()) {
            word = word or ((buf.getByte(off + b).toLong() and 0xff) shl (8 * b)); b++
        }
        return word
    }

    fun setBit(bitIdx: Int, bit: Int) = BitVectorHelper.setValidityBit(buf, bitIdx, bit)

    fun setWord(startBit: Int, word: Long, bitCount: Int) {
        if (bitCount == 64 && startBit and 63 == 0) return buf.setLong((startBit ushr 3).toLong(), word)

        var i = 0
        while (i < bitCount) {
            val bitIdx = startBit + i
            val byteIdx = (bitIdx ushr 3).toLong()
            val shift = bitIdx and 7
            val take = minOf(8 - shift, bitCount - i)
            val byteMask = ((1 shl take) - 1) shl shift
            val bits = ((word ushr i).toInt() shl shift) and byteMask
            buf.setByte(byteIdx, (buf.getByte(byteIdx).toInt() and byteMask.inv()) or bits)
            i += take
        }
    }

    // Bits past the range in a byte the range enters at its bit 0 are cleared, rather than kept.
    fun setOnes(startBit: Int, len: Int) {
        var bitsRemaining = len
        val destBuf = buf
        var bitIdx = startBit

        if (bitIdx % 8 != 0) {
            val bitsInFirstByte = minOf(8 - (bitIdx % 8), bitsRemaining)
            var tailByte = destBuf.getByte((bitIdx / 8).toLong()).toInt()

            for (i in 0 until bitsInFirstByte) {
                tailByte = tailByte or (1 shl ((bitIdx + i) % 8))
            }

            destBuf.setByte((bitIdx / 8).toLong(), tailByte)
            bitIdx += bitsInFirstByte
            bitsRemaining -= bitsInFirstByte
        }

        val fullBytes = bitsRemaining / 8
        if (fullBytes > 0) {
            destBuf.setOne((bitIdx / 8).toLong(), fullBytes.toLong())
            bitIdx += fullBytes * 8
            bitsRemaining -= fullBytes * 8
        }

        if (bitsRemaining > 0)
            destBuf.setByte((bitIdx / 8).toLong(), (1 shl bitsRemaining) - 1)
    }

    fun setBits(dstStart: Int, src: BitBuffer?, sel: IntArray) = setBits(dstStart, src, sel.size) { sel[it] }

    fun setBits(dstStart: Int, src: BitBuffer?, startIdx: Int, len: Int) = setBits(dstStart, src, len) { startIdx + it }

    private inline fun setBits(dstStart: Int, src: BitBuffer?, count: Int, srcIdx: (Int) -> Int) {
        if (src == null) return setOnes(dstStart, count)

        val srcRdr = src.valueReader()
        val destBuf = buf

        var bitIdx = dstStart
        var tailByte = if (bitIdx % 8 == 0) 0 else destBuf.getByte((bitIdx / 8).toLong()).toInt()

        for (i in 0 until count) {
            val mask = 1 shl (bitIdx % 8)
            srcRdr.pos = srcIdx(i)

            tailByte = if (srcRdr.readBoolean()) tailByte or mask else tailByte and mask.inv()

            if (++bitIdx % 8 == 0) {
                destBuf.setByte((bitIdx / 8 - 1).toLong(), tailByte)
                tailByte = 0
            }
        }

        if (bitIdx % 8 != 0)
            destBuf.setByte((bitIdx / 8).toLong(), tailByte)
    }

    fun valueReader() = object : ValueReader {
        override var pos = 0

        private var cacheByte = -1
        private var cacheByteIdx = -1L

        private fun Int.isSetAtIndex(bitIdx: Int) = (this.shr(bitIdx % 8) and 1) == 1

        override fun readBoolean(): Boolean {
            val pos = this.pos
            val selByteIdx = (pos / 8).toLong()
            if (selByteIdx != cacheByteIdx) {
                cacheByteIdx = selByteIdx
                cacheByte = buf.getByte(selByteIdx).toInt()
            }

            return cacheByte.isSetAtIndex(pos)
        }
    }

    /**
     * Writes the bits `[startBit, startBit + bitLen)` to [out] as one buffer, shifted down where [startBit]
     * falls mid-byte, because an Arrow page's validity starts at bit zero.
     */
    internal fun writePage(out: PageOutput, startBit: Int, bitLen: Int) {
        val byteLen = bufferSize(bitLen)
        val shift = startBit % 8

        when {
            bitLen == 0 -> out.writeEmptyBuffer()

            shift == 0 -> out.writeBuffer(buf, (startBit / 8).toLong(), byteLen)

            else -> out.writeBuffer(byteLen) { dst ->
                val srcByte = (startBit / 8).toLong()
                val lastByte = byteLen.toInt() - 1

                for (j in 0..lastByte) {
                    val lo = (buf.getByte(srcByte + j).toInt() and 0xff) ushr shift
                    val hiByte = srcByte + j + 1
                    val hi =
                        if (hiByte < buf.capacity()) (buf.getByte(hiByte).toInt() and 0xff) shl (8 - shift)
                        else 0

                    dst[j] = (lo or hi).toByte()
                }

                // without this the trailing bits are whatever followed the range, so a page's bytes
                // would depend on rows it doesn't contain
                val tailBits = bitLen % 8
                if (tailBits != 0) dst[lastByte] = (dst[lastByte].toInt() and ((1 shl tailBits) - 1)).toByte()
            }
        }
    }

    internal fun unloadBuffer(buffers: MutableList<ArrowBuf>, bitCount: Int) {
        buffers.add(buf.readerIndex(0).writerIndex(bufferSize(bitCount)))
    }

    internal fun loadBuffer(arrowBuf: ArrowBuf, bitCount: Int) {
        val oldBuf = buf

        if (arrowBuf.capacity() == 0L) {
            // vectors with no nulls are allowed to specify a zero-length validity buffer
            // at the moment, we allocate one and fill it with ones,
            // but we could optimise this away - i.e. only allocate when we need to write a zero
            buf = allocator.buffer(bufferSize(bitCount)).apply { setZero(0, capacity()) }
            oldBuf.close()
            ensureCapacity(bitCount)
            setOnes(0, bitCount)
        } else {
            buf = arrowBuf.referenceManager.transferOwnership(arrowBuf, allocator).transferredBuffer
            oldBuf.close()
        }
    }

    fun openSlice(al: BufferAllocator) =
        BitBuffer(al, buf.referenceManager.transferOwnership(buf, al).transferredBuffer)

    fun clear() {
        buf.setZero(0, buf.capacity())
    }

    override fun close() {
        buf.close()
        buf = allocator.empty
    }
}
