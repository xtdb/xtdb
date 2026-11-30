package xtdb.arrow

import java.time.ZoneId
import java.util.function.IntBinaryOperator
import java.math.BigDecimal
import com.carrotsearch.hppc.DoubleArrayList
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.agg.GroupMapping
import xtdb.hash.doubleHashes
import xtdb.util.Hasher

sealed class NumericVector : FixedWidthVector() {

    abstract fun getAsFloat(idx: Int): Float
    abstract override fun getAsDouble(idx: Int): Double

    /**
     * Appends each row's value (of [sel], else of this vector) as `hashCode0` hashes it; a null row's value is ignored.
     */
    internal abstract fun doublesTo(out: DoubleArrayList, sel: IntArray?)

    override fun compare(op: CmpOp, rhs: Long, sel: IntArray?, mask: Mask): Mask? = compare(op, rhs.toDouble(), sel, mask)

    abstract override fun compare(op: CmpOp, rhs: Double, sel: IntArray?, mask: Mask): Mask?

    final override fun hashTo(out: IntVector, hasher: Hasher, sel: IntArray?) =
        doubleHashes(this, out, sel, hasher) { doublesTo(it, sel) }

    override fun sumInto(outVec: Vector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask) {
        when (outVec) {
            is FloatVector -> sumFloats(outVec, groupMapping, sel, mask) { getAsFloat(it) }
            is DoubleVector -> sumDoubles(outVec, groupMapping, sel, mask) { getAsDouble(it) }
            else -> unsupported("sumInto ${outVec.arrowType}")
        }
    }

    // inline, so that each concrete vector's override runs its own copy of the loop over its own typed read
    internal inline fun sumDoubles(
        outVec: DoubleVector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask,
        get: (Int) -> Double
    ) {
        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            if (!isNull(idx)) outVec.increment(groupMapping.getInt(i), get(idx))
        }
    }

    internal inline fun sumFloats(
        outVec: FloatVector, groupMapping: GroupMapping, sel: IntArray?, mask: Mask,
        get: (Int) -> Float
    ) {
        for (i in 0 until mask.rowCount) {
            if (!mask.isSet(i)) continue
            val idx = if (sel == null) i else sel[i]
            if (!isNull(idx)) outVec.increment(groupMapping.getInt(i), get(idx))
        }
    }

    internal open fun getAsBigDecimal(idx: Int): BigDecimal = BigDecimal.valueOf(getAsDouble(idx))

    private val isFloating get() = this is FloatVector || this is DoubleVector

    override fun equiRows(other: Vector, zone: ZoneId): IntBinaryOperator? = when {
        other !is NumericVector -> null
        this is IntegerVector && other is IntegerVector -> IntBinaryOperator { l, r -> b3(getAsLong(l) == other.getAsLong(r)) }
        isFloating || other.isFloating -> IntBinaryOperator { l, r -> b3(getAsDouble(l) == other.getAsDouble(r)) }
        else -> IntBinaryOperator { l, r -> b3(getAsBigDecimal(l).compareTo(other.getAsBigDecimal(r)) == 0) }
    }

    override fun compareRows(other: Vector, zone: ZoneId): IntBinaryOperator? = when {
        other !is NumericVector -> null
        this is IntegerVector && other is IntegerVector -> IntBinaryOperator { l, r -> getAsLong(l).compareTo(other.getAsLong(r)) }
        else -> IntBinaryOperator { l, r -> getAsDouble(l).compareTo(other.getAsDouble(r)) }
    }
}