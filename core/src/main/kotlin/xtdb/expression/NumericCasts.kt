@file:JvmName("NumericCasts")

package xtdb.expression

import clojure.lang.RT
import java.math.BigDecimal
import java.math.RoundingMode.HALF_EVEN

fun toI8(x: Long) = RT.byteCast(x)
fun toI8(x: Double) = RT.byteCast(x)
fun toI8(x: BigDecimal) = RT.byteCast(x)

fun toI16(x: Long) = RT.shortCast(x)
fun toI16(x: Double) = RT.shortCast(x)
fun toI16(x: BigDecimal) = RT.shortCast(x)

fun toI32(x: Long) = RT.intCast(x)
fun toI32(x: Double) = RT.intCast(x)
fun toI32(x: BigDecimal) = RT.intCast(x)

fun toI64(x: Long) = x
fun toI64(x: Double) = RT.longCast(x)
fun toI64(x: BigDecimal) = RT.longCast(x)

fun toF32(x: Long) = RT.floatCast(x)
fun toF32(x: Double) = RT.floatCast(x)
fun toF32(x: BigDecimal) = RT.floatCast(x)

fun toF64(x: Long) = x.toDouble()
fun toF64(x: Double) = x
fun toF64(x: BigDecimal) = x.toDouble()

fun toDecimal(x: Long, scale: Int): BigDecimal = BigDecimal.valueOf(x).setScale(scale, HALF_EVEN)
fun toDecimal(x: Double, scale: Int): BigDecimal = BigDecimal.valueOf(x).setScale(scale, HALF_EVEN)
fun toDecimal(x: BigDecimal, scale: Int): BigDecimal = x.setScale(scale, HALF_EVEN)

fun parseI8(s: String) = s.toByte()
fun parseI16(s: String) = s.toShort()
fun parseI32(s: String) = s.toInt()
fun parseI64(s: String) = s.toLong()
fun parseF32(s: String) = s.toFloat()
fun parseF64(s: String) = s.toDouble()
fun parseDecimal(s: String, scale: Int): BigDecimal = BigDecimal(s).setScale(scale, HALF_EVEN)
