package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.hash.doublesTo
import xtdb.hash.hashViaDoubles
import xtdb.util.Hasher

class FloatVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : NumericVector() {

    override val byteWidth = Float.SIZE_BYTES
    override val arrowType: ArrowType = F32_TYPE

    constructor(al: BufferAllocator, nullable: Boolean)
            : this(al, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al))

    override fun getFloat(idx: Int) = getFloat0(idx)

    override fun writeFloat(v: Float) {
        val idx = nextIdx()
        dataBuffer[idx] = v
        writeNotNull(idx)
    }

    override fun setFloat(idx: Int, v: Float) = setFloat0(idx, v)

    override fun getAsFloat(idx: Int) = getFloat(idx)
    override fun getAsDouble(idx: Int) = getFloat(idx).toDouble()

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        when (outVec) {
            is FloatVector -> sumFloats(outVec, groupMapping, sel, mask) { getFloat(it) }
            is DoubleVector -> sumDoubles(outVec, groupMapping, sel, mask) { getFloat(it).toDouble() }
            else -> super.sumInto(outVec, groupMapping, sel, mask)
        }
    }

    override fun compare(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask) = cmpDoubles(op, rhs, sel, mask) { dataBuffer.getFloat(it).toDouble() }

    fun increment(idx: Int, v: Float) {
        setFloat(idx, if (isNull(idx)) v else getFloat(idx) + v)
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getFloat(idx)

    override fun writeObject0(value: Any) {
        if (value is Float) writeFloat(value) else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeFloat(v.readFloat())

    override fun openSlice(al: BufferAllocator) =
        FloatVector(al, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun asDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) = hashDoublesTo(out, al, sel, mask)

    override fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        this.doublesTo(out, sel, mask) { dataBuffer.getFloat(it).toDouble() }

    override fun metaMinMax(mask: Mask, minMax: DoubleMinMax) = minMaxOver(mask, minMax) { dataBuffer.getFloat(it).toDouble() }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        hashViaDoubles(out, al, hasher, sel, mask)
}