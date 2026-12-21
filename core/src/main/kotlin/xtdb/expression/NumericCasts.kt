@file:JvmName("NumericCasts")

package xtdb.expression

import xtdb.api.error.Incorrect
import xtdb.expression.IntType.*
import java.math.BigDecimal
import java.math.RoundingMode.DOWN
import java.math.RoundingMode.HALF_EVEN
import kotlin.math.truncate

private fun outOfRange(value: Any, type: String) =
    Incorrect(
        "data exception - ${if (value is String) "\"$value\"" else value} is out of range for :$type",
        "xtdb.expression/numeric-out-of-range",
        mapOf("value" to value, "type" to type)
    )

private fun invalidInput(s: String, type: String) =
    Incorrect(
        "data exception - invalid input for :$type: \"$s\"",
        "xtdb.expression/number-format-error",
        mapOf("value" to s, "type" to type)
    )

private enum class IntType(val min: Long, val max: Long) {
    I8(Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong()),
    I16(Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong()),
    I32(Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong()),
    I64(Long.MIN_VALUE, Long.MAX_VALUE);

    private val typeName = name.lowercase()

    private val minDouble = min.toDouble()

    // `max + 1.0` rather than `max`: for i64 both round to 2^63, which has to be excluded
    private val maxDoubleExclusive = max.toDouble() + 1.0

    private val minDecimal = BigDecimal.valueOf(min)
    private val maxDecimal = BigDecimal.valueOf(max)

    private fun inBounds(n: Long) = n in min..max

    fun checkBounds(n: Long): Long = if (inBounds(n)) n else throw outOfRange(n, typeName)

    fun truncateToLong(x: Double): Long {
        val t = truncate(x)
        if (t.isNaN() || t < minDouble || t >= maxDoubleExclusive) throw outOfRange(x, typeName)
        return t.toLong()
    }

    fun truncateToLong(x: BigDecimal): Long {
        val t = x.setScale(0, DOWN)
        if (t < minDecimal || t > maxDecimal) throw outOfRange(x, typeName)
        return t.toLong()
    }

    fun parse(s: String): Long {
        val n = s.toLongOrNull()
            ?: throw if (s.toBigIntegerOrNull() != null) outOfRange(s, typeName) else invalidInput(s, typeName)
        if (!inBounds(n)) throw outOfRange(s, typeName)
        return n
    }
}

fun toI8(x: Byte) = x
fun toI8(x: Short) = I8.checkBounds(x.toLong()).toByte()
fun toI8(x: Long) = I8.checkBounds(x).toByte()
fun toI8(x: Double) = I8.truncateToLong(x).toByte()
fun toI8(x: BigDecimal) = I8.truncateToLong(x).toByte()

fun toI16(x: Byte) = x.toShort()
fun toI16(x: Short) = x
fun toI16(x: Long) = I16.checkBounds(x).toShort()
fun toI16(x: Double) = I16.truncateToLong(x).toShort()
fun toI16(x: BigDecimal) = I16.truncateToLong(x).toShort()

fun toI32(x: Byte) = x.toInt()
fun toI32(x: Short) = x.toInt()
fun toI32(x: Long) = I32.checkBounds(x).toInt()
fun toI32(x: Double) = I32.truncateToLong(x).toInt()
fun toI32(x: BigDecimal) = I32.truncateToLong(x).toInt()

fun toI64(x: Byte) = x.toLong()
fun toI64(x: Short) = x.toLong()
fun toI64(x: Long) = x
fun toI64(x: Double) = I64.truncateToLong(x)
fun toI64(x: BigDecimal) = I64.truncateToLong(x)

fun toF32(x: Byte) = x.toFloat()
fun toF32(x: Short) = x.toFloat()
fun toF32(x: Long) = x.toFloat()

fun toF32(x: Double): Float {
    val f = x.toFloat()
    if (f.isInfinite() && !x.isInfinite()) throw outOfRange(x, "f32")
    return f
}

fun toF32(x: BigDecimal): Float {
    val f = x.toFloat()
    if (f.isInfinite()) throw outOfRange(x, "f32")
    return f
}

fun toF64(x: Byte) = x.toDouble()
fun toF64(x: Short) = x.toDouble()
fun toF64(x: Long) = x.toDouble()
fun toF64(x: Double) = x
fun toF64(x: BigDecimal) = x.toDouble()

fun toDecimal(x: Byte, scale: Int) = toDecimal(x.toLong(), scale)
fun toDecimal(x: Short, scale: Int) = toDecimal(x.toLong(), scale)
fun toDecimal(x: Long, scale: Int): BigDecimal = BigDecimal.valueOf(x).setScale(scale, HALF_EVEN)

fun toDecimal(x: Double, scale: Int): BigDecimal {
    if (x.isNaN() || x.isInfinite()) throw outOfRange(x, "decimal")
    return BigDecimal.valueOf(x).setScale(scale, HALF_EVEN)
}

fun toDecimal(x: BigDecimal, scale: Int): BigDecimal = x.setScale(scale, HALF_EVEN)

fun parseI8(s: String) = I8.parse(s).toByte()
fun parseI16(s: String) = I16.parse(s).toShort()
fun parseI32(s: String) = I32.parse(s).toInt()
fun parseI64(s: String) = I64.parse(s)
fun parseF32(s: String) = s.toFloatOrNull() ?: throw invalidInput(s, "f32")
fun parseF64(s: String) = s.toDoubleOrNull() ?: throw invalidInput(s, "f64")

fun parseDecimal(s: String, scale: Int): BigDecimal =
    (s.toBigDecimalOrNull() ?: throw invalidInput(s, "decimal")).setScale(scale, HALF_EVEN)
