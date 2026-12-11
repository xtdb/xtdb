package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.DateUnit
import org.apache.arrow.vector.types.IntervalUnit
import org.apache.arrow.vector.types.TimeUnit
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.VectorType.Companion.DATE_DAY
import xtdb.arrow.VectorType.Companion.DURATION_MICRO
import xtdb.arrow.VectorType.Companion.F32
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I16
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.I8
import xtdb.arrow.VectorType.Companion.IID
import xtdb.arrow.VectorType.Companion.INSTANT
import xtdb.arrow.VectorType.Companion.INTERVAL_MDN
import xtdb.arrow.VectorType.Companion.INTERVAL_YEAR
import xtdb.arrow.VectorType.Companion.TIMESTAMP_MICRO
import xtdb.arrow.VectorType.Companion.TIME_NANO
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Null
import xtdb.arrow.VectorType.Scalar
import xtdb.test.AllocatorResolver
import xtdb.time.Interval
import java.math.BigDecimal
import java.nio.ByteBuffer
import java.time.Duration
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZoneId
import kotlin.reflect.KClass

@ExtendWith(AllocatorResolver::class)
class ScalarCompareTest {

    private fun LongVector.slots() = List(valueCount) { if (isNull(it)) null else getLong(it) }
    private fun DoubleVector.slots() = List(valueCount) { if (isNull(it)) null else getDouble(it) }

    private fun FixedWidthVector.longs(al: BufferAllocator, sel: IntArray? = null, mask: Mask? = null) =
        LongVector(al, false).use { out -> asLongsTo(out, al, sel, mask); out.slots() }

    private fun FixedWidthVector.doubles(al: BufferAllocator, sel: IntArray? = null, mask: Mask? = null) =
        DoubleVector(al, false).use { out -> asDoublesTo(out, al, sel, mask); out.slots() }

    private fun FixedWidthVector.hashDoubles(al: BufferAllocator, sel: IntArray? = null, mask: Mask? = null) =
        DoubleVector(al, false).use { out -> hashDoublesTo(out, al, sel, mask); out.slots() }

    private fun open(al: BufferAllocator, type: VectorType, values: List<Any?>) = Vector.fromList(al, type, values) as FixedWidthVector

    @Test
    fun `staged longs append a slot per selected row in order, null for a null row or a masked-out slot`(al: BufferAllocator) {
        LongVector(al, true).use { vec ->
            vec.writeLong(1)
            vec.writeNull()
            vec.writeLong(-5)

            LongVector(al, false).use { out ->
                out.writeLong(42)
                vec.asLongsTo(out, al, null, null)
                vec.asLongsTo(out, al, intArrayOf(2, 0, 1, -1), rowMask(4) { it != 3 })

                assertEquals(listOf(42L, 1L, null, -5L, -5L, 1L, null, null), out.slots())
            }
        }
    }

    @Test
    fun `staged doubles append a slot per selected row in order, null for a null row or a masked-out slot`(al: BufferAllocator) {
        IntVector.open(al, true).use { vec ->
            vec.writeInt(1)
            vec.writeNull()
            vec.writeInt(-5)

            DoubleVector(al, false).use { out ->
                out.writeDouble(42.0)
                vec.asDoublesTo(out, al, null, null)
                vec.asDoublesTo(out, al, intArrayOf(2, 0, 1, -1), rowMask(4) { it != 3 })

                assertEquals(listOf(42.0, 1.0, null, -5.0, -5.0, 1.0, null, null), out.slots())
            }
        }
    }

    @Test
    fun `staging a whole column lands after what out holds, across 64-row words`(al: BufferAllocator) {
        val n = 150
        val values = List(n) { if (it % 7 == 3) null else it }
        val mask = rowMask(n) { it % 5 != 1 }
        val shortMask = rowMask(100) { it % 5 != 1 }

        fun expected(mask: Mask?) = values.mapIndexed { idx, v -> if (mask == null || idx < mask.rowCount && mask.isSet(idx)) v else null }
        val expected = expected(mask) + expected(shortMask) + expected(null)

        for (longValues in listOf(values, values.map { it?.toLong() })) {
            open(al, Null, longValues).use { vec ->
                LongVector(al, true).use { out ->
                    repeat(3) { out.writeLong(-1) }
                    vec.asLongsTo(out, al, null, mask)
                    vec.asLongsTo(out, al, null, shortMask)
                    vec.asLongsTo(out, al, null, null)

                    assertEquals(List(3) { -1L } + expected.map { it?.toLong() }, out.slots(), "${vec::class.simpleName}")
                }
            }
        }

        for (doubleValues in listOf(values, values.map { it?.toDouble() })) {
            open(al, Null, doubleValues).use { vec ->
                DoubleVector(al, true).use { out ->
                    repeat(3) { out.writeDouble(-1.0) }
                    vec.asDoublesTo(out, al, null, mask)
                    vec.asDoublesTo(out, al, null, shortMask)
                    vec.asDoublesTo(out, al, null, null)

                    assertEquals(List(3) { -1.0 } + expected.map { it?.toDouble() }, out.slots(), "${vec::class.simpleName}")
                }
            }
        }
    }

    @Test
    fun `integer vectors stage their values as longs, and date-days their epoch days`(al: BufferAllocator) {
        for ((type, values) in listOf(
            I8 to listOf(1.toByte(), null, Byte.MIN_VALUE),
            I16 to listOf(1.toShort(), null, Short.MIN_VALUE),
            I32 to listOf(1, null, Int.MIN_VALUE),
            I64 to listOf(1L, null, Long.MIN_VALUE),
        )) {
            open(al, maybe(type), values).use { vec ->
                assertEquals(values.map { (it as Number?)?.toLong() }, vec.longs(al), "$type")
            }
        }

        val dates = listOf(LocalDate.of(2020, 1, 1), null, LocalDate.of(1969, 12, 31))
        open(al, maybe(DATE_DAY), dates).use { vec ->
            assertEquals(dates.map { it?.toEpochDay() }, vec.longs(al))
            assertEquals(listOf(18262L, null), vec.longs(al, intArrayOf(0, 2), rowMask(2) { it == 0 }))
        }
    }

    @Test
    fun `integer and floating-point vectors stage the doubles they hash`(al: BufferAllocator) {
        for ((type, values) in listOf(
            I8 to listOf(1.toByte(), null, Byte.MIN_VALUE),
            I16 to listOf(1.toShort(), null, Short.MIN_VALUE),
            I32 to listOf(1, null, Int.MIN_VALUE),
            I64 to listOf(1L, null, Long.MAX_VALUE),
            F32 to listOf(1.5f, null, -0.0f, Float.NaN),
            F64 to listOf(1.5, null, -0.0, Double.NaN),
        )) {
            open(al, maybe(type), values).use { vec ->
                assertEquals(vec.hashDoubles(al), vec.doubles(al), "$type")

                val sel = intArrayOf(2, 1, 0)
                val mask = rowMask(3) { it != 2 }
                assertEquals(vec.hashDoubles(al, sel, mask), vec.doubles(al, sel, mask), "$type sel")
            }
        }
    }

    private fun KClass<out FixedWidthVector>.concreteSubclasses(): List<KClass<out FixedWidthVector>> =
        when {
            isSealed -> sealedSubclasses.flatMap { it.concreteSubclasses() }
            isAbstract -> error("$simpleName isn't sealed, so its subclasses can't be listed")
            else -> listOf(this)
        }

    @Test
    fun `only the integer, date-day and floating-point vectors stage for comparison`(al: BufferAllocator) {
        val zdt = Instant.parse("2024-03-05T10:15:30Z").atZone(ZoneId.of("UTC"))

        val cases = listOf(
            "i8" to open(al, I8, listOf(1.toByte())),
            "i16" to open(al, I16, listOf(1.toShort())),
            "i32" to open(al, I32, listOf(1)),
            "i64" to open(al, I64, listOf(1L)),
            "f32" to open(al, F32, listOf(1.5f)),
            "f64" to open(al, F64, listOf(1.5)),
            "decimal" to open(al, Null, listOf(BigDecimal("1.5"))),
            "date-day" to open(al, DATE_DAY, listOf(LocalDate.of(2020, 1, 1))),
            "date-milli" to open(al, Scalar(ArrowType.Date(DateUnit.MILLISECOND)), listOf(LocalDate.of(2020, 1, 1))),
            "timestamp-local" to open(al, TIMESTAMP_MICRO, listOf(LocalDateTime.of(2020, 1, 1, 12, 30))),
            "timestamp-tz" to open(al, INSTANT, listOf(zdt)),
            "time32" to open(al, Scalar(ArrowType.Time(TimeUnit.MILLISECOND, 32)), listOf(LocalTime.of(10, 15))),
            "time64" to open(al, TIME_NANO, listOf(LocalTime.of(10, 15))),
            "duration" to open(al, DURATION_MICRO, listOf(Duration.ofSeconds(5))),
            "interval-year-month" to open(al, INTERVAL_YEAR, listOf(Interval(14, 0, 0))),
            "interval-day-time" to open(al, Scalar(ArrowType.Interval(IntervalUnit.DAY_TIME)), listOf(Interval(0, 3, 5_000_000))),
            "interval-mdn" to open(al, INTERVAL_MDN, listOf(Interval(1, 2, 3))),
            "fixed-size-binary" to open(al, IID, listOf(ByteBuffer.wrap(ByteArray(16)))),
        )

        try {
            assertEquals(
                FixedWidthVector::class.concreteSubclasses().toSet(),
                cases.mapTo(mutableSetOf()) { (_, vec) -> vec::class },
                "every concrete fixed-width vector has a case"
            )

            fun supported(stage: (FixedWidthVector) -> Unit) =
                cases.filter { (_, vec) -> runCatching { stage(vec) }.exceptionOrNull() !is UnsupportedOperationException }.map { it.first }

            assertEquals(listOf("i8", "i16", "i32", "i64", "date-day"), supported { it.longs(al) })
            assertEquals(listOf("i8", "i16", "i32", "i64", "f32", "f64"), supported { it.doubles(al) })
        } finally {
            cases.forEach { (_, vec) -> vec.close() }
        }
    }

    private val ops: Map<CmpOp, (Int) -> Boolean> = mapOf(
        CmpOp.LT to { it < 0 }, CmpOp.LTE to { it <= 0 }, CmpOp.GT to { it > 0 },
        CmpOp.GTE to { it >= 0 }, CmpOp.EQ to { it == 0 }, CmpOp.NEQ to { it != 0 },
    )

    private fun <T> expectedRows(values: List<T?>, mask: Mask, op: CmpOp, cmp: (T) -> Int?) =
        values.indices.filter { idx -> mask.isSet(idx) && values[idx]?.let { v -> cmp(v)?.let(ops.getValue(op)) } == true }

    @Test
    fun `each op over staged longs keeps the masked rows that are non-null and compare true`(al: BufferAllocator) {
        val values = listOf(1L, null, 5L, -3L, 5L, Long.MIN_VALUE, Long.MAX_VALUE, 5L)
        val mask = rowMask(values.size) { it != 4 }

        (Vector.fromList(al, maybe(I64), values) as LongVector).use { vec ->
            for (op in CmpOp.entries) {
                assertEquals(expectedRows(values, mask, op) { it.compareTo(5L) }, vec.cmpLongs(op, 5L, mask).toSelection().toList(), "$op")
            }
        }
    }

    @Test
    fun `each op over staged doubles keeps the masked rows that are non-null and compare true, NaN comparing false`(al: BufferAllocator) {
        val values = listOf(0.0, null, -0.0, Double.NaN, 2.5, -1.5, Double.POSITIVE_INFINITY, 0.0)
        val mask = rowMask(values.size) { it != 7 }

        (Vector.fromList(al, maybe(F64), values) as DoubleVector).use { vec ->
            for (rhs in listOf(0.0, -0.0, Double.NaN)) {
                for (op in CmpOp.entries) {
                    val expected = expectedRows(values, mask, op) { v ->
                        when {
                            v.isNaN() || rhs.isNaN() -> if (op == CmpOp.NEQ) 1 else null
                            v < rhs -> -1
                            v > rhs -> 1
                            else -> 0
                        }
                    }
                    assertEquals(expected, vec.cmpDoubles(op, rhs, mask).toSelection().toList(), "$op $rhs")
                }
            }
        }
    }

    @Test
    fun `comparing through a selection answers over the selection's positions`(al: BufferAllocator) {
        val values = listOf(10, null, -7, 3, 3, 0)
        val sel = intArrayOf(5, 3, 1, 0, 3, 2, 4)
        val mask = rowMask(sel.size) { it != 4 }
        val selected = sel.map { values[it] }

        open(al, maybe(I32), values).use { vec ->
            for (op in CmpOp.entries) {
                assertEquals(
                    expectedRows(selected, mask, op) { it.compareTo(3) },
                    compare(vec, al, op, 3L, sel, mask)?.toSelection()?.toList(), "$op long"
                )
                assertEquals(
                    expectedRows(selected, mask, op) { it.toDouble().compareTo(2.5) },
                    compare(vec, al, op, 2.5, sel, mask)?.toSelection()?.toList(), "$op double"
                )
            }

            assertEquals(listOf(0, 1, 3, 5, 6), notNull(vec, sel, mask)?.toSelection()?.toList())
        }
    }
}
