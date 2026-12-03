package xtdb.arrow

import java.math.BigDecimal
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.VectorIndirection.Mask

sealed class IntegerVector : NumericVector() {

    abstract fun getAsInt(idx: Int): Int
    abstract override fun getAsLong(idx: Int): Long

    abstract override fun openSlice(al: BufferAllocator): IntegerVector

    abstract override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask

    override fun sumInto(outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask) {
        when (outVec) {
            is ByteVector -> TODO("sumInto ByteVector not implemented")
            is ShortVector -> TODO("sumInto ShortVector not implemented")
            is IntVector -> sumInts(outVec, groups, sel, mask) { getAsInt(it) }
            is LongVector -> sumLongs(outVec, groups, sel, mask) { getAsLong(it) }
            else -> super.sumInto(outVec, groups, sel, mask)
        }
    }

    internal inline fun sumInts(
        outVec: IntVector, groups: VectorReader, sel: IntArray?, mask: Mask,
        get: (Int) -> Int
    ) {
        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            if (!isNull(idx)) outVec.increment(groups.getInt(i), get(idx))
        }
    }

    internal inline fun sumLongs(
        outVec: LongVector, groups: VectorReader, sel: IntArray?, mask: Mask,
        get: (Int) -> Long
    ) {
        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            if (!isNull(idx)) outVec.increment(groups.getInt(i), get(idx))
        }
    }

    override fun getAsBigDecimal(idx: Int): BigDecimal = BigDecimal.valueOf(getAsLong(idx))
}