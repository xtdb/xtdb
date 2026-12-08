package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.hash.copyRowsTo
import xtdb.hash.doublesTo
import xtdb.hash.hashViaDoubles
import xtdb.util.Hasher

class DoubleVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : NumericVector() {

    constructor(al: BufferAllocator, nullable: Boolean)
            : this(al, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al))

    override val byteWidth = Double.SIZE_BYTES
    override val arrowType: ArrowType = F64_TYPE

    internal inline fun writeDoubles(n: Int, write: (data: ExtensibleBuffer, validity: BitBuffer, start: Int) -> Unit) {
        nullable = true
        val start = valueCount
        ensureCapacity(start + n)
        write(dataBuffer, checkNotNull(validityBuffer), start)
        valueCount = start + n
    }

    override fun getDouble(idx: Int) = getDouble0(idx)
    override fun writeDouble(v: Double) = writeDouble0(v)
    override fun setDouble(idx: Int, v: Double) = setDouble0(idx, v)

    override fun getAsFloat(idx: Int) = getDouble(idx).toFloat()
    override fun getAsDouble(idx: Int) = getDouble(idx)

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        when (outVec) {
            is DoubleVector -> sumDoubles(outVec, groupMapping, sel, mask) { getDouble(it) }
            else -> super.sumInto(outVec, groupMapping, sel, mask)
        }
    }

    override fun compare(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask) = cmpDoubles(op, rhs, sel, mask) { dataBuffer.getDouble(it) }

    fun increment(idx: Int, v: Double) {
        setDouble(idx, if (isNull(idx)) v else getDouble(idx) + v)
    }

    override fun divideInto(divisorVec: Vector, outVec: Vector): Vector {
        check(divisorVec is NumericVector) { "Cannot divide DoubleVector by ${divisorVec.arrowType}" }
        check(outVec is DoubleVector) { "Cannot divide DoubleVector into ${outVec.arrowType}" }

        repeat(valueCount) { idx ->
            if (isNull(idx) || divisorVec.isNull(idx)) {
                outVec.writeNull()
            } else {
                val dividend = getDouble(idx)
                val divisor = divisorVec.getAsDouble(idx)
                if (divisor == 0.0) outVec.writeNull() else outVec.writeDouble(dividend / divisor)
            }
        }

        return outVec
    }

    override fun squareInto(outVec: Vector): MonoVector {
        check(outVec is DoubleVector) { "Cannot square DoubleVector into ${outVec.arrowType}" }
        repeat(valueCount) { idx ->
            if (isNull(idx)) {
                outVec.writeNull()
            } else {
                val value = getDouble(idx)
                outVec.writeDouble(value * value)
            }
        }

        return outVec
    }

    override fun sqrtInto(outVec: Vector): Vector {
        check(outVec is DoubleVector) { "Cannot sqrt DoubleVector into ${outVec.arrowType}" }
        repeat(valueCount) { idx ->
            if (isNull(idx)) {
                outVec.writeNull()
            } else {
                val value = getDouble(idx)
                outVec.writeDouble(kotlin.math.sqrt(value))
            }
        }

        return outVec
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getDouble(idx)

    override fun writeObject0(value: Any) {
        if (value is Double) writeDouble(value) else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeDouble(v.readDouble())

    override fun openSlice(al: BufferAllocator) =
        DoubleVector(al, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun asDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) = hashDoublesTo(out, al, sel, mask)

    override fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        if (sel == null) out.writeDoubles(valueCount) { data, validity, start -> copyRowsTo(data, validity, start, mask) }
        else this.doublesTo(out, sel, mask) { dataBuffer.getDouble(it) }

    override fun metaMinMax(mask: Mask, minMax: DoubleMinMax) = minMaxOver(mask, minMax) { dataBuffer.getDouble(it) }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        hashViaDoubles(out, al, hasher, sel, mask)
}