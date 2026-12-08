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
import xtdb.util.closeOnCatch

class IntVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : IntegerVector() {

    override val arrowType: ArrowType = I32_TYPE
    override val byteWidth = Int.SIZE_BYTES

    companion object {
        private fun openValidityBuffer(al: BufferAllocator, valueCount: Int) =
            BitBuffer(al, valueCount)

        private fun openDataBuffer(al: BufferAllocator, valueCount: Int) =
            ExtensibleBuffer(al, valueCount.toLong() * Int.SIZE_BYTES)

        @JvmStatic
        @JvmOverloads
        fun open(al: BufferAllocator, nullable: Boolean, valueCount: Int = 0): IntVector =
            openDataBuffer(al, valueCount).closeOnCatch { dataBuffer ->
                val validityBuffer = if (nullable) openValidityBuffer(al, valueCount) else null
                validityBuffer.closeOnCatch {
                    IntVector(al, valueCount, validityBuffer, dataBuffer)
                }
            }
    }

    internal inline fun writeInts(n: Int, write: (data: ExtensibleBuffer, start: Int) -> Unit) {
        check(validityBuffer == null) { "writeInts on a nullable IntVector" }
        val start = valueCount
        ensureCapacity(start + n)
        write(dataBuffer, start)
        valueCount = start + n
    }

    internal inline fun mapInts(f: (idx: Int, v: Int) -> Int) {
        repeat(valueCount) { dataBuffer[it] = f(it, dataBuffer.getInt(it)) }
    }

    override fun getInt(idx: Int) = getInt0(idx)
    override fun writeInt(v: Int) = writeInt0(v)
    override fun setInt(idx: Int, v: Int) = setInt0(idx, v)
    operator fun set(idx: Int, v: Int) = setInt(idx, v)

    override fun getAsInt(idx: Int) = getInt(idx)
    override fun getAsLong(idx: Int) = getInt(idx).toLong()
    override fun getAsFloat(idx: Int) = getInt(idx).toFloat()
    override fun getAsDouble(idx: Int) = getInt(idx).toDouble()

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        when (outVec) {
            is IntVector -> sumInts(outVec, groupMapping, sel, mask) { getInt(it) }
            is LongVector -> sumLongs(outVec, groupMapping, sel, mask) { getInt(it).toLong() }
            is DoubleVector -> sumDoubles(outVec, groupMapping, sel, mask) { getInt(it).toDouble() }
            else -> super.sumInto(outVec, groupMapping, sel, mask)
        }
    }

    override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask) = cmpLongs(op, rhs, sel, mask) { dataBuffer.getInt(it).toLong() }
    override fun compare(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask) = cmpDoubles(op, rhs, sel, mask) { dataBuffer.getInt(it).toDouble() }

    fun increment(idx: Int, v: Int) {
        setInt(idx, if (isNull(idx)) v else getInt(idx) + v)
    }

    override fun squareInto(outVec: Vector): Vector {
        check(outVec is DoubleVector) { "Cannot square IntVector into ${outVec.arrowType}" }

        repeat(valueCount) { idx ->
            if (isNull(idx)) outVec.writeNull() else getInt(idx).toDouble().let { outVec.writeDouble(it * it) }
        }

        return outVec
    }

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) = getInt(idx)

    override fun writeObject0(value: Any) {
        if (value is Int) writeInt(value) else throw InvalidWriteObjectException(this, value)
    }

    override fun writeValue0(v: ValueReader) = writeInt(v.readInt())

    override fun openSlice(al: BufferAllocator) =
        dataBuffer.openSlice(al).closeOnCatch { dataBuffer ->
            val validityBuffer = this.validityBuffer?.openSlice(al)
            validityBuffer.closeOnCatch {
                IntVector(al, valueCount, validityBuffer, dataBuffer)
            }
        }

    override fun asLongsTo(out: LongVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        this.longsTo(out, sel, mask) { dataBuffer.getInt(it).toLong() }

    override fun hashDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) =
        this.doublesTo(out, sel, mask) { dataBuffer.getInt(it).toDouble() }

    override fun metaMinMax(mask: Mask, minMax: DoubleMinMax) = minMaxOver(mask, minMax) { dataBuffer.getInt(it).toDouble() }

    override fun hashTo(out: IntVector, al: BufferAllocator, hasher: Hasher, sel: IntArray?, mask: Mask?) =
        hashViaDoubles(out, al, hasher, sel, mask)
}