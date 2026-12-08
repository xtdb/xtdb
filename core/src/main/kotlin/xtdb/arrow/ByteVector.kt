package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.hash.doublesTo
import xtdb.hash.hashViaDoubles
import xtdb.util.Hasher

class ByteVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : IntegerVector() {

    constructor(
        al: BufferAllocator, nullable: Boolean
    ) : this(al, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al))

    override val byteWidth = Byte.SIZE_BYTES
    override val arrowType: ArrowType = I8_TYPE

    override fun getByte(idx: Int) = getByte0(idx)
    override fun writeByte(v: Byte) = writeByte0(v)
    override fun setByte(idx: Int, v: Byte) = setByte0(idx, v)

    override fun getAsInt(idx: Int) = getByte(idx).toInt()
    override fun getAsLong(idx: Int) = getByte(idx).toLong()
    override fun getAsFloat(idx: Int) = getByte(idx).toFloat()
    override fun getAsDouble(idx: Int) = getByte(idx).toDouble()

    override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask) = cmpLongs(op, rhs, sel, mask) { dataBuffer.getByte(it).toLong() }
    override fun compare(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask) = cmpDoubles(op, rhs, sel, mask) { dataBuffer.getByte(it).toDouble() }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getByte(idx)

    override fun writeObject0(value: Any) {
        if (value is Byte) writeByte(value) else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeByte(v.readByte())

    override fun rowCopier0(src: VectorReader): RowCopier {
        check(src is ByteVector)
        return super.rowCopier0(src)
    }

    override fun openSlice(al: BufferAllocator) =
        ByteVector(al, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun asLongsTo(out: LongVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        this.longsTo(out, sel, mask) { dataBuffer.getByte(it).toLong() }

    override fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        this.doublesTo(out, sel, mask) { dataBuffer.getByte(it).toDouble() }

    override fun metaMinMax(mask: Mask, minMax: DoubleMinMax) = minMaxOver(mask, minMax) { dataBuffer.getByte(it).toDouble() }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        hashViaDoubles(out, al, hasher, sel, mask)
}