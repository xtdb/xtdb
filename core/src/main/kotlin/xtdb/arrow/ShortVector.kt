package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.hash.doubleHashes
import xtdb.util.Hasher

class ShortVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : IntegerVector() {

    override val arrowType: ArrowType = I16_TYPE
    override val byteWidth = Short.SIZE_BYTES

    constructor(al: BufferAllocator, nullable: Boolean)
            : this(al, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al))

    override fun getShort(idx: Int) = getShort0(idx)
    override fun writeShort(v: Short) = writeShort0(v)
    override fun setShort(idx: Int, v: Short) = setShort0(idx, v)

    override fun getAsInt(idx: Int) = getShort(idx).toInt()
    override fun getAsLong(idx: Int) = getShort(idx).toLong()
    override fun getAsFloat(idx: Int) = getShort(idx).toFloat()
    override fun getAsDouble(idx: Int) = getShort(idx).toDouble()

    override fun minMaxInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax) =
        minMaxIntegersInto(outVec, groups, sel, mask, minMax) { getShort(it).toLong() }

    override fun compare(op: CmpOp, rhs: Long, mask: Mask) = cmpLongs(op, rhs, mask) { dataBuffer.getShort(it).toLong() }
    override fun compare(op: CmpOp, rhs: Double, mask: Mask) = cmpDoubles(op, rhs, mask) { dataBuffer.getShort(it).toDouble() }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getShort(idx)

    override fun writeObject0(value: Any) {
        if (value is Short) writeShort(value) else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeShort(v.readShort())

    override fun openSlice(al: BufferAllocator) =
        ShortVector(al, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        this.doubleHashes(out, sel, mask, hasher) { dataBuffer.getShort(it).toDouble() }
}