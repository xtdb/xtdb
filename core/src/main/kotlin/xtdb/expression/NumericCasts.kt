@file:JvmName("NumericCasts")

package xtdb.expression

import xtdb.api.error.Incorrect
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

private fun Long.checkRange(min: Long, max: Long, type: String): Long =
    if (this in min..max) this else throw outOfRange(this, type)

private fun Double.truncateToLong(type: String, min: Long, max: Long): Long {
    val t = truncate(this)
    // `max + 1.0` rather than `max`: for i64 both round to 2^63, which has to be excluded
    if (t.isNaN() || t < min.toDouble() || t >= max.toDouble() + 1.0) throw outOfRange(this, type)
    return t.toLong()
}

private fun BigDecimal.truncateToLong(type: String, min: Long, max: Long): Long {
    val t = setScale(0, DOWN)
    if (t < BigDecimal.valueOf(min) || t > BigDecimal.valueOf(max)) throw outOfRange(this, type)
    return t.toLong()
}

fun toI8(x: Byte) = toI8(x.toLong())
fun toI8(x: Short) = toI8(x.toLong())
fun toI8(x: Long) = x.checkRange(Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong(), "i8").toByte()
fun toI8(x: Double) = x.truncateToLong("i8", Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong()).toByte()
fun toI8(x: BigDecimal) = x.truncateToLong("i8", Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong()).toByte()

fun toI16(x: Byte) = toI16(x.toLong())
fun toI16(x: Short) = toI16(x.toLong())
fun toI16(x: Long) = x.checkRange(Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong(), "i16").toShort()
fun toI16(x: Double) = x.truncateToLong("i16", Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong()).toShort()
fun toI16(x: BigDecimal) = x.truncateToLong("i16", Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong()).toShort()

fun toI32(x: Byte) = toI32(x.toLong())
fun toI32(x: Short) = toI32(x.toLong())
fun toI32(x: Long) = x.checkRange(Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong(), "i32").toInt()
fun toI32(x: Double) = x.truncateToLong("i32", Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong()).toInt()
fun toI32(x: BigDecimal) = x.truncateToLong("i32", Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong()).toInt()

fun toI64(x: Byte) = toI64(x.toLong())
fun toI64(x: Short) = toI64(x.toLong())
fun toI64(x: Long) = x
fun toI64(x: Double) = x.truncateToLong("i64", Long.MIN_VALUE, Long.MAX_VALUE)
fun toI64(x: BigDecimal) = x.truncateToLong("i64", Long.MIN_VALUE, Long.MAX_VALUE)

fun toF32(x: Byte) = toF32(x.toLong())
fun toF32(x: Short) = toF32(x.toLong())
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

fun toF64(x: Byte) = toF64(x.toLong())
fun toF64(x: Short) = toF64(x.toLong())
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

private fun parseLong(s: String, type: String): Long =
    s.toLongOrNull()
        ?: if (s.toBigIntegerOrNull() != null) throw outOfRange(s, type) else throw invalidInput(s, type)

private fun parseLong(s: String, type: String, min: Long, max: Long): Long {
    val n = parseLong(s, type)
    if (n !in min..max) throw outOfRange(s, type)
    return n
}

fun parseI8(s: String) = parseLong(s, "i8", Byte.MIN_VALUE.toLong(), Byte.MAX_VALUE.toLong()).toByte()
fun parseI16(s: String) = parseLong(s, "i16", Short.MIN_VALUE.toLong(), Short.MAX_VALUE.toLong()).toShort()
fun parseI32(s: String) = parseLong(s, "i32", Int.MIN_VALUE.toLong(), Int.MAX_VALUE.toLong()).toInt()
fun parseI64(s: String) = parseLong(s, "i64")
fun parseF32(s: String) = s.toFloatOrNull() ?: throw invalidInput(s, "f32")
fun parseF64(s: String) = s.toDoubleOrNull() ?: throw invalidInput(s, "f64")

fun parseDecimal(s: String, scale: Int): BigDecimal =
    (s.toBigDecimalOrNull() ?: throw invalidInput(s, "decimal")).setScale(scale, HALF_EVEN)
