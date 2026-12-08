package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.hash.rawBytesHashes
import xtdb.util.Hasher
import java.lang.Long.reverseBytes
import java.nio.ByteBuffer

class FixedSizeBinaryVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override val byteWidth: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : FixedWidthVector(), LongLongVectorReader {

    override val arrowType = ArrowType.FixedSizeBinary(byteWidth)

    constructor(al: BufferAllocator, nullable: Boolean, byteWidth: Int)
            : this(al, 0, byteWidth, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al))

    override fun writeBytes(v: ByteBuffer) {
        assert(v.remaining() == byteWidth) { "Expected $byteWidth bytes for $arrowType, got ${v.remaining()}" }
        writeBytes0(v)
    }

    override fun getBytes(idx: Int): ByteBuffer = getBytes0(idx)

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getByteArray(idx)

    private fun assertLongLong() =
        assert(byteWidth == 16) { "long-long access needs FixedSizeBinary(16), not $arrowType" }

    override fun getLongLongHigh(idx: Int): Long {
        assertLongLong()
        return reverseBytes(dataBuffer.getLong(idx * 2))
    }

    override fun getLongLongLow(idx: Int): Long {
        assertLongLong()
        return reverseBytes(dataBuffer.getLong(idx * 2 + 1))
    }

    override fun writeLongLong(high: Long, low: Long) {
        assertLongLong()
        val idx = nextIdx()
        dataBuffer[idx * 2] = reverseBytes(high)
        dataBuffer[idx * 2 + 1] = reverseBytes(low)
        writeNotNull(idx)
    }

    override fun writeObject0(value: Any) = when (value) {
        is ByteBuffer -> writeBytes(value)
        is ByteArray -> writeBytes(ByteBuffer.wrap(value))
        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeBytes(v.readBytes())

    override fun openSlice(al: BufferAllocator) =
        FixedSizeBinaryVector(al, valueCount, byteWidth, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.rawBytesHashes(out, sel, mask, hasher)

    override fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?): Unit = unsupported("hashDoublesTo")
    override fun metaMinMax(mask: Mask, minMax: DoubleMinMax): Unit = unsupported("metaMinMax")

    override fun equiRows(other: Vector, zone: ZoneId) = if (other.isBytes) equiBytes(this, other) else null
    override fun compareRows(other: Vector, zone: ZoneId) = if (other is VarBinaryVector || other is FixedSizeBinaryVector) compareBytes(this, other) else null
}
