package xtdb.arrow

import java.math.BigDecimal
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping

sealed class IntegerVector : NumericVector() {

    abstract fun getAsInt(idx: Int): Int
    abstract override fun getAsLong(idx: Int): Long

    abstract override fun openSlice(al: BufferAllocator): IntegerVector

    abstract override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask

    abstract override fun asLongsTo(out: LongVector, al: BufferAllocator, sel: IntArray?, mask: Mask?)

    final override fun asDoublesTo(out: DoubleVector, al: BufferAllocator, sel: IntArray?, mask: Mask?) = hashDoublesTo(out, al, sel, mask)

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        when (outVec) {
            is ByteVector -> TODO("sumInto ByteVector not implemented")
            is ShortVector -> TODO("sumInto ShortVector not implemented")
            is IntVector -> sumInts(outVec, groupMapping, sel, mask) { getAsInt(it) }
            is LongVector -> sumLongs(outVec, groupMapping, sel, mask) { getAsLong(it) }
            else -> super.sumInto(outVec, groupMapping, sel, mask)
        }
    }

    internal inline fun sumInts(
        outVec: IntVector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask,
        get: (Int) -> Int
    ) {
        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            if (!isNull(idx)) outVec.increment(groupMapping.getInt(i), get(idx))
        }
    }

    internal inline fun sumLongs(
        outVec: LongVector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask,
        get: (Int) -> Long
    ) {
        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            if (!isNull(idx)) outVec.increment(groupMapping.getInt(i), get(idx))
        }
    }

    override fun getAsBigDecimal(idx: Int): BigDecimal = BigDecimal.valueOf(getAsLong(idx))
}