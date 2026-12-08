package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.apache.arrow.memory.util.ByteFunctionHelpers
import org.apache.arrow.memory.util.hash.ArrowBufHasher
import org.apache.arrow.vector.util.DecimalUtility
import xtdb.api.error.Unsupported
import xtdb.arrow.ArrowUtil.toByteBuffer
import xtdb.util.Hasher
import java.math.BigDecimal
import java.nio.ByteBuffer
import kotlin.math.max
import kotlin.math.min

internal val NULL_CHECKS =
    System.getenv("XTDB_VECTOR_NULL_CHECKS")?.toBoolean()
        ?: System.getProperty("xtdb.vector.null-checks")?.toBoolean()
        ?: true

internal class ExtensibleBuffer private constructor(
    private val allocator: BufferAllocator, private var buf: ArrowBuf, private val maxCapacity: Long
) : AutoCloseable {

    init {
        checkCapacity(buf.capacity())
    }

    constructor(allocator: BufferAllocator) : this(allocator, allocator.empty, Long.MAX_VALUE)

    constructor(
        allocator: BufferAllocator, initialSize: Long
    ) : this(allocator, allocator.buffer(initialSize).apply { setZero(0, capacity()) }, Long.MAX_VALUE)

    companion object {
        fun withMaxCapacity(allocator: BufferAllocator, maxCapacity: Long) =
            ExtensibleBuffer(allocator, allocator.empty, maxCapacity)
    }

    private fun checkCapacity(capacity: Long) {
        if (capacity > maxCapacity)
            throw Unsupported(
                "Can't hold more than $maxCapacity bytes in a single vector buffer",
                errorCode = "xtdb.arrow/buffer-capacity-exceeded",
            )
    }

    private fun newCapacity(currentCapacity: Long, targetCapacity: Long): Long {
        var newCapacity = max(currentCapacity, 128)
        while (newCapacity < targetCapacity) newCapacity *= 2
        return min(newCapacity, maxCapacity)
    }

    private fun realloc(targetCapacity: Long) {
        checkCapacity(targetCapacity)
        val currentCapacity = buf.capacity()

        val newBuf = allocator.buffer(newCapacity(currentCapacity, targetCapacity)).apply {
            setBytes(0, buf, 0, currentCapacity)
            setZero(currentCapacity, capacity() - currentCapacity)
        }

        buf.close()
        buf = newBuf
    }

    fun ensureCapacity(capacity: Long) {
        if (buf.capacity() < capacity) realloc(capacity)
    }

    fun setZero(startByte: Long, len: Long) {
        buf.setZero(startByte, len)
    }

    fun getByte(idx: Int) = buf.getByte((idx * Byte.SIZE_BYTES).toLong())

    operator fun set(idx: Int, v: Byte) = buf.setByte(idx.toLong() * Byte.SIZE_BYTES, v.toInt())

    fun getShort(idx: Int) = buf.getShort((idx * Short.SIZE_BYTES).toLong())

    operator fun set(idx: Int, v: Short) = buf.setShort(idx.toLong() * Short.SIZE_BYTES, v.toInt())

    fun getInt(idx: Int) = buf.getInt((idx * Int.SIZE_BYTES).toLong())

    operator fun set(idx: Int, v: Int) = buf.setInt(idx.toLong() * Int.SIZE_BYTES, v)

    fun getLong(idx: Int) = buf.getLong((idx * Long.SIZE_BYTES).toLong())

    operator fun set(idx: Int, v: Long) = buf.setLong(idx.toLong() * Long.SIZE_BYTES, v)

    fun getFloat(idx: Int) = buf.getFloat((idx * Float.SIZE_BYTES).toLong())

    operator fun set(idx: Int, v: Float) = buf.setFloat(idx.toLong() * Float.SIZE_BYTES, v)

    fun getDouble(idx: Int) = buf.getDouble((idx * Double.SIZE_BYTES).toLong())

    operator fun set(idx: Int, v: Double) = buf.setDouble(idx.toLong() * Double.SIZE_BYTES, v)

    fun getBytes(start: Int, len: Int) = buf.toByteBuffer(start.toLong(), len.toLong())

    fun bytesEqual(start: Int, len: Int, bytes: ByteArray): Boolean {
        if (len != bytes.size) return false
        for (i in bytes.indices) if (buf.getByte(start.toLong() + i) != bytes[i]) return false
        return true
    }

    fun bytesEqual(start: Int, len: Int, other: ExtensibleBuffer, otherStart: Int, otherLen: Int): Boolean =
        ByteFunctionHelpers.equal(buf, start.toLong(), (start + len).toLong(), other.buf, otherStart.toLong(), (otherStart + otherLen).toLong()) == 1

    fun setBytes(startByte: Long, bytes: ByteArray) {
        buf.setBytes(startByte, bytes)
    }

    fun setBytes(startByte: Long, bytes: ByteBuffer) {
        buf.setBytes(startByte, bytes.duplicate())
    }

    fun setBytes(startByte: Long, src: ExtensibleBuffer, srcStart: Long, len: Long) {
        buf.setBytes(startByte, src.buf, srcStart, len)
    }

    fun gather(destStart: Int, src: ExtensibleBuffer, sel: IntArray, byteWidth: Int) {
        val dst = buf
        val srcBuf = src.buf
        val w = byteWidth.toLong()
        val base = destStart * w

        // a per-row setBytes gathers i64 at under half this speed (#6589)
        when (byteWidth) {
            1 -> for (i in sel.indices) dst.setByte(base + i, srcBuf.getByte(sel[i].toLong()).toInt())
            2 -> for (i in sel.indices) dst.setShort(base + i * 2L, srcBuf.getShort(sel[i] * 2L).toInt())
            4 -> for (i in sel.indices) dst.setInt(base + i * 4L, srcBuf.getInt(sel[i] * 4L))
            8 -> for (i in sel.indices) dst.setLong(base + i * 8L, srcBuf.getLong(sel[i] * 8L))

            16 -> for (i in sel.indices) {
                val s = sel[i] * 16L
                val d = base + i * 16L
                dst.setLong(d, srcBuf.getLong(s))
                dst.setLong(d + 8, srcBuf.getLong(s + 8))
            }

            else -> for (i in sel.indices) dst.setBytes(base + i * w, srcBuf, sel[i] * w, w)
        }
    }

    fun setBigDecimal(idx: Int, value: BigDecimal, byteWidth: Int) {
        DecimalUtility.writeBigDecimalToArrowBuf(value, buf, idx, byteWidth)
    }

    fun readBigDecimal(idx: Int, scale: Int, byteWidth: Int): BigDecimal =
        DecimalUtility.getBigDecimalFromArrowBuf(buf, idx, scale, byteWidth)

    fun getPointer(idx: Int, len: Int, reuse: ArrowBufPointer? = null) =
        (reuse ?: ArrowBufPointer()).apply { set(this@ExtensibleBuffer.buf, idx.toLong(), len.toLong()) }

    internal fun writePage(out: PageOutput, startByte: Long, byteLen: Long) = out.writeBuffer(buf, startByte, byteLen)

    internal fun writeRebasedOffsets(out: PageOutput, startIdx: Int, len: Int) {
        val byteLen = (len + 1).toLong() * Int.SIZE_BYTES

        if (startIdx == 0) return writePage(out, 0, byteLen)

        val base = getInt(startIdx)
        out.writeBuffer(byteLen) { dst ->
            for (i in 0..len) dst.setIntLE(i * Int.SIZE_BYTES, getInt(startIdx + i) - base)
        }
    }

    internal fun unloadBuffer(buffers: MutableList<ArrowBuf>, byteLen: Long) {
        buffers.add(buf.readerIndex(0).writerIndex(byteLen))
    }

    internal fun loadBuffer(arrowBuf: ArrowBuf) {
        checkCapacity(arrowBuf.capacity())
        val oldBuf = buf
        buf = arrowBuf.referenceManager.transferOwnership(arrowBuf, allocator).transferredBuffer
        oldBuf.close()
    }

    fun openSlice(al: BufferAllocator) =
        ExtensibleBuffer(al, buf.referenceManager.transferOwnership(buf, al).transferredBuffer, maxCapacity)

    fun clear() {
        buf.setZero(0, buf.capacity())
    }

    override fun close() {
        buf.close()
        buf = allocator.empty
    }

    fun hashCode(hasher: ArrowBufHasher, start: Long, len: Long) = hasher.hashCode(buf, start, len)

    fun hashCode(hasher: Hasher, start: Int, len: Int) = hasher.hash(buf, start, len)
}
