package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.Types.MinorType
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.hash.copyRowsTo
import xtdb.hash.doublesTo
import xtdb.hash.hashViaDoubles
import xtdb.util.Hasher

class LongVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : IntegerVector() {

    constructor(al: BufferAllocator, nullable: Boolean)
            : this(al, 0, if (nullable) BitBuffer(al) else null, ExtensibleBuffer(al))

    override val arrowType: ArrowType = MinorType.BIGINT.type
    override val byteWidth = Long.SIZE_BYTES

    internal inline fun writeLongs(n: Int, write: (data: ExtensibleBuffer, validity: BitBuffer, start: Int) -> Unit) {
        nullable = true
        val start = valueCount
        ensureCapacity(start + n)
        write(dataBuffer, checkNotNull(validityBuffer), start)
        valueCount = start + n
    }

    override fun getLong(idx: Int) = getLong0(idx)
    override fun writeLong(v: Long) = writeLong0(v)
    override fun setLong(idx: Int, v: Long) = setLong0(idx, v)

    override fun getAsInt(idx: Int) = getLong(idx).toInt()
    override fun getAsLong(idx: Int) = getLong(idx)
    override fun getAsFloat(idx: Int) = getLong(idx).toFloat()
    override fun getAsDouble(idx: Int) = getLong(idx).toDouble()

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        when (outVec) {
            is LongVector -> sumLongs(outVec, groupMapping, sel, mask) { getLong(it) }
            is DoubleVector -> sumDoubles(outVec, groupMapping, sel, mask) { getLong(it).toDouble() }
            else -> super.sumInto(outVec, groupMapping, sel, mask)
        }
    }

    override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask) = cmpLongs(op, rhs, sel, mask) { dataBuffer.getLong(it) }
    override fun compare(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask) = cmpDoubles(op, rhs, sel, mask) { dataBuffer.getLong(it).toDouble() }

    fun increment(idx: Int, v: Long) {
        setLong(idx, if (isNull(idx)) v else getLong(idx) + v)
    }

    override fun squareInto(outVec: Vector): Vector {
        check(outVec is DoubleVector) { "Cannot square LongVector into ${outVec.arrowType}" }
        repeat(valueCount) { idx ->
            if (isNull(idx)) outVec.writeNull() else getAsDouble(idx).let { outVec.writeDouble(it * it) }
        }

        return outVec
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getLong(idx)

    override fun writeObject0(value: Any) {
        if (value is Long) writeLong(value) else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeLong(v.readLong())

    override fun openSlice(al: BufferAllocator) =
        LongVector(al, valueCount, validityBuffer?.openSlice(al), dataBuffer.openSlice(al))

    override fun asLongsTo(out: LongVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        if (sel == null) out.writeLongs(valueCount) { data, validity, start -> copyRowsTo(data, validity, start, mask) }
        else this.longsTo(out, sel, mask) { dataBuffer.getLong(it) }

    override fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        this.doublesTo(out, sel, mask) { dataBuffer.getLong(it).toDouble() }

    override fun metaMinMax(mask: Mask, minMax: DoubleMinMax) = minMaxOver(mask, minMax) { dataBuffer.getLong(it).toDouble() }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        hashViaDoubles(out, al, hasher, sel, mask)
}