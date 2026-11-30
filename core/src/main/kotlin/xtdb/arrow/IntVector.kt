package xtdb.arrow

import com.carrotsearch.hppc.DoubleArrayList
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.arrow.metadata.MetadataFlavour
import xtdb.hash.addDoubles
import xtdb.util.Hasher
import xtdb.util.closeOnCatch

class IntVector private constructor(
    override val al: BufferAllocator,
    override var valueCount: Int,
    override var validityBuffer: BitBuffer?, override val dataBuffer: ExtensibleBuffer
) : IntegerVector(), MetadataFlavour.Number {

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

    internal inline fun writeInts(n: Int, f: (i: Int) -> Int) {
        check(validityBuffer == null) { "writeInts on a nullable IntVector" }
        val start = valueCount
        ensureCapacity(start + n)
        for (i in 0 until n) dataBuffer[start + i] = f(i)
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

    override fun hashCode0(idx: Int, hasher: Hasher) = hasher.hash(getInt(idx).toDouble())

    override fun openSlice(al: BufferAllocator) =
        dataBuffer.openSlice(al).closeOnCatch { dataBuffer ->
            val validityBuffer = this.validityBuffer?.openSlice(al)
            validityBuffer.closeOnCatch {
                IntVector(al, valueCount, validityBuffer, dataBuffer)
            }
        }

    override fun doublesTo(out: DoubleArrayList, sel: IntArray?) = out.addDoubles(valueCount, sel) { dataBuffer.getInt(it).toDouble() }
}