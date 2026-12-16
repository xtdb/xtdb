package xtdb.arrow

import org.apache.arrow.vector.types.TimeUnit
import xtdb.api.error.Incorrect
import xtdb.arrow.VectorIndirection.Mask
import xtdb.time.hz
import java.math.BigDecimal
import java.util.Arrays

enum class MinMax {
    MIN {
        override fun displaces(v: Long, current: Long) = v < current
        override fun displaces(v: Double, current: Double) = v < current
        override fun displaces(v: BigDecimal, current: BigDecimal) = v < current
        override fun displaces(v: ByteArray, current: ByteArray) = Arrays.compareUnsigned(v, current) < 0
    },

    MAX {
        override fun displaces(v: Long, current: Long) = v > current
        override fun displaces(v: Double, current: Double) = v > current
        override fun displaces(v: BigDecimal, current: BigDecimal) = v > current
        override fun displaces(v: ByteArray, current: ByteArray) = Arrays.compareUnsigned(v, current) > 0
    };

    internal abstract fun displaces(v: Long, current: Long): Boolean
    internal abstract fun displaces(v: Double, current: Double): Boolean
    internal abstract fun displaces(v: BigDecimal, current: BigDecimal): Boolean
    internal abstract fun displaces(v: ByteArray, current: ByteArray): Boolean
}

internal fun TimeUnit.factorTo(outUnit: TimeUnit): Long = (outUnit.hz / hz).toLong()

internal fun Long.scaledBy(factor: Long): Long =
    try {
        Math.multiplyExact(this, factor)
    } catch (e: ArithmeticException) {
        throw Incorrect("data exception - overflow error", "xtdb.expression/overflow-error", cause = e)
    }

internal inline fun FixedWidthVector.minMaxLongs(
    groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax,
    get: (Int) -> Long, outIsNull: (Int) -> Boolean, outGet: (Int) -> Long, outSet: (Int, Long) -> Unit
) {
    mask.forEachLiveRow(validityBuffer, sel) { i, idx ->
        val groupIdx = groups.getInt(i)
        val v = get(idx)
        if (outIsNull(groupIdx) || minMax.displaces(v, outGet(groupIdx))) outSet(groupIdx, v)
    }
}

internal inline fun FixedWidthVector.minMaxLongsInto(
    outVec: MonoVector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax, get: (Int) -> Long
) = minMaxLongs(groups, sel, mask, minMax, get, outVec::isNull, outVec::getLong, outVec::setLong)

internal inline fun FixedWidthVector.minMaxIntsInto(
    outVec: MonoVector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax, get: (Int) -> Long
) = minMaxLongs(
    groups, sel, mask, minMax, get,
    outVec::isNull, { outVec.getInt(it).toLong() }, { idx, v -> outVec.setInt(idx, v.toInt()) }
)

internal inline fun FixedWidthVector.minMaxDoubles(
    groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax,
    get: (Int) -> Double, outIsNull: (Int) -> Boolean, outGet: (Int) -> Double, outSet: (Int, Double) -> Unit
) {
    mask.forEachLiveRow(validityBuffer, sel) { i, idx ->
        val groupIdx = groups.getInt(i)
        val v = get(idx)
        if (outIsNull(groupIdx) || minMax.displaces(v, outGet(groupIdx))) outSet(groupIdx, v)
    }
}

internal inline fun FixedWidthVector.minMaxFloatsInto(
    outVec: FloatVector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax, get: (Int) -> Float
) = minMaxDoubles(
    groups, sel, mask, minMax, { get(it).toDouble() },
    outVec::isNull, { outVec.getFloat(it).toDouble() }, { idx, v -> outVec.setFloat(idx, v.toFloat()) }
)

internal inline fun FixedWidthVector.minMaxDoublesInto(
    outVec: DoubleVector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax, get: (Int) -> Double
) = minMaxDoubles(groups, sel, mask, minMax, get, outVec::isNull, outVec::getDouble, outVec::setDouble)

internal inline fun FixedWidthVector.minMaxDecimalsInto(
    outVec: DecimalVector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax, get: (Int) -> BigDecimal
) {
    mask.forEachLiveRow(validityBuffer, sel) { i, idx ->
        val groupIdx = groups.getInt(i)
        val v = get(idx)
        if (outVec.isNull(groupIdx) || minMax.displaces(v, outVec.getDecimal(groupIdx)))
            outVec.setBigDecimal(groupIdx, v.setScale(outVec.scale))
    }
}

internal inline fun IntegerVector.minMaxIntegersInto(
    outVec: Vector, groups: VectorReader, sel: IntArray?, mask: Mask, minMax: MinMax, get: (Int) -> Long
) {
    when (outVec) {
        is ByteVector -> minMaxLongs(
            groups, sel, mask, minMax, get,
            outVec::isNull, { outVec.getByte(it).toLong() }, { idx, v -> outVec.setByte(idx, v.toByte()) }
        )

        is ShortVector -> minMaxLongs(
            groups, sel, mask, minMax, get,
            outVec::isNull, { outVec.getShort(it).toLong() }, { idx, v -> outVec.setShort(idx, v.toShort()) }
        )

        is IntVector -> minMaxIntsInto(outVec, groups, sel, mask, minMax, get)

        is LongVector -> minMaxLongsInto(outVec, groups, sel, mask, minMax, get)
        is FloatVector -> minMaxFloatsInto(outVec, groups, sel, mask, minMax) { get(it).toFloat() }
        is DoubleVector -> minMaxDoublesInto(outVec, groups, sel, mask, minMax) { get(it).toDouble() }
        is DecimalVector -> minMaxDecimalsInto(outVec, groups, sel, mask, minMax) { BigDecimal.valueOf(get(it)) }
        else -> unsupported("minMaxInto ${outVec.arrowType}")
    }
}
