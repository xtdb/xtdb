package xtdb.arrow

import java.math.BigDecimal
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.VectorIndirection.Mask

sealed class IntegerVector : NumericVector() {

    abstract fun getAsInt(idx: Int): Int
    abstract override fun getAsLong(idx: Int): Long

    abstract override fun openSlice(al: BufferAllocator): IntegerVector

    abstract override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask

    override fun getAsBigDecimal(idx: Int): BigDecimal = BigDecimal.valueOf(getAsLong(idx))
}