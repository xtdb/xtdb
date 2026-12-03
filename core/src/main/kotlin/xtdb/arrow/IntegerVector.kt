package xtdb.arrow

import java.math.BigDecimal
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.sumInts
import xtdb.arrow.agg.sumLongs

sealed class IntegerVector : NumericVector() {

    abstract fun getAsInt(idx: Int): Int
    abstract override fun getAsLong(idx: Int): Long

    abstract override fun openSlice(al: BufferAllocator): IntegerVector

    abstract override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask

    override fun sumInto(outVec: Vector, groups: IntArray, freqs: IntArray?) {
        when (outVec) {
            is ByteVector -> TODO("sumInto ByteVector not implemented")
            is ShortVector -> TODO("sumInto ShortVector not implemented")
            is IntVector -> sumInts(outVec, groups, freqs) { getAsInt(it) }
            is LongVector -> sumLongs(outVec, groups, freqs) { getAsLong(it) }
            else -> super.sumInto(outVec, groups, freqs)
        }
    }

    override fun getAsBigDecimal(idx: Int): BigDecimal = BigDecimal.valueOf(getAsLong(idx))
}