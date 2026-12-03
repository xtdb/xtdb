package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.TimeUnit.MICROSECOND
import org.apache.arrow.vector.types.TimeUnit.SECOND
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.LongVector
import xtdb.arrow.NullVector
import xtdb.arrow.RunEndEncodedVector
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.F32
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I16
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.I8
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.scalar
import java.math.BigDecimal
import java.time.Duration

class SumIntoTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    companion object {
        @JvmStatic
        fun outTypes() = listOf(I64, F32, F64)

        @JvmStatic
        fun floatingOutTypes() = listOf(F32, F64)

        @JvmStatic
        fun inAndOutTypes() = listOf(
            I8 to I32, I8 to I64, I8 to F32, I8 to F64,
            I16 to I32, I16 to I64, I16 to F32, I16 to F64,
            I32 to I32, I32 to I64, I32 to F32, I32 to F64,
            I64 to I32, I64 to I64, I64 to F32, I64 to F64,
            F32 to F32, F32 to F64,
            F64 to F32, F64 to F64,
        ).map { (inType, outType) -> Arguments.of(inType, outType) }
    }

    private fun sum(inVec: VectorReader, outVec: Vector, groups: IntArray, freqs: IntArray?) =
        inVec.withOwnRows(allocator, groups, freqs) { vec, g, f -> vec.sumInto(outVec, g, f) }

    private fun openNullOutVec(outType: VectorType, groupCount: Int) =
        allocator.openVector(maybe(outType)).apply { repeat(groupCount) { writeNull() } }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto accumulates each group into the output's rows`(outType: VectorType) {
        val values = listOf(1L, 2L, null, 4L, 8L, 16L, 32L)
        val groups = intArrayOf(0, 2, 1, 0, 2, 4, 4)

        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            openNullOutVec(outType, 5).use { outVec ->
                sum(inVec, outVec, groups, null)

                assertEquals(5, outVec.valueCount)
                assertEquals(5.0, outVec.getAsDouble(0))
                assertTrue(outVec.isNull(1), "a group with only null values stays null")
                assertEquals(10.0, outVec.getAsDouble(2))
                assertTrue(outVec.isNull(3), "a group no row maps to stays null")
                assertEquals(48.0, outVec.getAsDouble(4))
            }
        }
    }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto weights each row by its freq`(outType: VectorType) {
        val values = listOf(1L, 2L, null, 4L, 8L)
        val groups = intArrayOf(0, 1, 1, 0, 1)
        val freqs = intArrayOf(3, 2, 5, 0, 1)

        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            openNullOutVec(outType, 2).use { outVec ->
                sum(inVec, outVec, groups, freqs)

                assertEquals(3.0, outVec.getAsDouble(0), "a zero freq skips the row")
                assertEquals(12.0, outVec.getAsDouble(1), "a null contributes nothing, however often it's counted")
            }
        }
    }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto skips a row whose group is -1, and leaves the group it would have created null`(outType: VectorType) {
        Vector.fromList(allocator, maybe(I64), listOf(1L, 2L, 4L)).use { inVec ->
            openNullOutVec(outType, 2).use { outVec ->
                sum(inVec, outVec, intArrayOf(0, -1, 0), null)

                assertEquals(5.0, outVec.getAsDouble(0))
                assertTrue(outVec.isNull(1))
            }
        }
    }

    @Test
    fun `sumInto reads validity across more than one word`() {
        val values = List(200) { if (it % 7 == 0) null else it.toLong() }
        val groups = IntArray(values.size) { it % 3 }

        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            openNullOutVec(I64, 3).use { outVec ->
                sum(inVec, outVec, groups, null)

                repeat(3) { g ->
                    assertEquals(values.indices.filter { it % 3 == g }.sumOf { values[it] ?: 0L }, outVec.getLong(g))
                }
            }
        }
    }

    private val values = listOf(1L, 2L, null, 4L, 8L, 16L, 32L)
    private val rows = intArrayOf(6, 0, 3, 2, 1)
    private val groups = intArrayOf(0, 1, 0, 1, -1)

    private fun assertSumsRows(outType: VectorType, sumRows: (inVec: Vector, outVec: Vector) -> Unit) {
        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            openNullOutVec(outType, 3).use { outVec ->
                sumRows(inVec, outVec)

                assertEquals(36.0, outVec.getAsDouble(0))
                assertEquals(1.0, outVec.getAsDouble(1))
                assertTrue(outVec.isNull(2), "a group nothing reaches stays null")
            }
        }
    }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a selection reads the rows it selects`(outType: VectorType) =
        assertSumsRows(outType) { inVec, outVec ->
            sum(inVec.select(rows), outVec, groups, null)
        }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a dense selection takes the same groups`(outType: VectorType) =
        assertSumsRows(outType) { inVec, outVec ->
            val all = intArrayOf(6, 0, 3, 2, 1, 5, 4)
            sum(inVec.select(all), outVec, intArrayOf(0, 1, 0, 1, -1, -1, -1), null)
        }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a selection composed with a selection reads the rows both select`(outType: VectorType) =
        assertSumsRows(outType) { inVec, outVec ->
            val reversed = IntArray(values.size) { values.size - 1 - it }
            val inReversed = IntArray(rows.size) { reversed.indexOf(rows[it]) }

            sum(inVec.select(reversed).select(inReversed), outVec, groups, null)
        }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a mask reads the rows it sets`(outType: VectorType) {
        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            openNullOutVec(outType, 2).use { outVec ->
                sum(inVec.select(Mask.ofWords(longArrayOf(0b1001001L), values.size)), outVec, intArrayOf(0, 1, 0), null)

                assertEquals(33.0, outVec.getAsDouble(0))
                assertEquals(4.0, outVec.getAsDouble(1))
            }
        }
    }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a selection that picks a row twice into one group counts it twice`(outType: VectorType) {
        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            openNullOutVec(outType, 2).use { outVec ->
                sum(inVec.select(intArrayOf(1, 1, 0, 1)), outVec, intArrayOf(0, 0, 1, 0), null)

                assertEquals(6.0, outVec.getAsDouble(0))
                assertEquals(1.0, outVec.getAsDouble(1))
            }
        }
    }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a selection that picks a row into two groups sums it into each`(outType: VectorType) {
        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            openNullOutVec(outType, 3).use { outVec ->
                sum(inVec.select(intArrayOf(1, 0, 1, 1)), outVec, intArrayOf(0, 1, 2, 0), null)

                assertEquals(4.0, outVec.getAsDouble(0))
                assertEquals(1.0, outVec.getAsDouble(1))
                assertEquals(2.0, outVec.getAsDouble(2))
            }
        }
    }

    @Test
    fun `sumInto through a sparse selection of a long vector reads the rows it selects`() {
        val big = List(1000) { it.toLong() }

        Vector.fromList(allocator, I64, big).use { inVec ->
            openNullOutVec(I64, 2).use { outVec ->
                sum(inVec.select(intArrayOf(999, 5, 999)), outVec, intArrayOf(0, 1, 0), intArrayOf(1, 2, 3))

                assertEquals(3996L, outVec.getLong(0))
                assertEquals(10L, outVec.getLong(1))
            }
        }
    }

    @ParameterizedTest
    @MethodSource("floatingOutTypes")
    fun `sumInto over a union sums each leg's rows, and a null leg adds nothing`(outType: VectorType) {
        val values = listOf(1L, 2.5, null, 4L, 8.5, 16L, null)
        val groups = intArrayOf(0, 1, 1, 0, 1, -1, 2)

        DenseUnionVector(allocator).use { inVec ->
            values.forEach { inVec.writeObject(it) }

            openNullOutVec(outType, 3).use { outVec ->
                sum(inVec, outVec, groups, null)

                assertEquals(5.0, outVec.getAsDouble(0))
                assertEquals(11.0, outVec.getAsDouble(1))
                assertTrue(outVec.isNull(2), "a group only null rows reach stays null")
            }
        }
    }

    @ParameterizedTest
    @MethodSource("floatingOutTypes")
    fun `sumInto over a union weights each leg's rows by their freqs`(outType: VectorType) {
        val values = listOf(1L, 2.5, 4L)

        DenseUnionVector(allocator).use { inVec ->
            values.forEach { inVec.writeObject(it) }

            openNullOutVec(outType, 1).use { outVec ->
                sum(inVec, outVec, intArrayOf(0, 0, 0), intArrayOf(2, 2, 0))

                assertEquals(7.0, outVec.getAsDouble(0))
            }
        }
    }

    @ParameterizedTest
    @MethodSource("inAndOutTypes")
    fun `sumInto sums each input type into each output type it sums into`(inType: VectorType, outType: VectorType) {
        val values = listOf(1, 2, null, 4, 8).map {
            when (inType) {
                I8 -> it?.toByte()
                I16 -> it?.toShort()
                I32 -> it
                I64 -> it?.toLong()
                F32 -> it?.toFloat()
                else -> it?.toDouble()
            }
        }
        val groups = intArrayOf(0, 1, 1, 0, -1)

        Vector.fromList(allocator, maybe(inType), values).use { inVec ->
            openNullOutVec(outType, 2).use { outVec ->
                sum(inVec, outVec, groups, null)

                assertEquals(5.0, outVec.getAsDouble(0))
                assertEquals(2.0, outVec.getAsDouble(1))
            }
        }
    }

    private val decimalType = scalar(ArrowType.Decimal(10, 2, 128))

    @ParameterizedTest
    @MethodSource("floatingOutTypes")
    fun `sumInto sums decimals into a floating output`(outType: VectorType) {
        Vector.fromList(allocator, maybe(decimalType), listOf(BigDecimal("1.25"), null, BigDecimal("2.50"))).use { inVec ->
            openNullOutVec(outType, 1).use { outVec ->
                sum(inVec, outVec, intArrayOf(0, 0, 0), null)

                assertEquals(3.75, outVec.getAsDouble(0))
            }
        }
    }

    @Test
    fun `sumInto sums decimals into a decimal output, exactly, at their freqs`() {
        Vector.fromList(allocator, maybe(decimalType), listOf(BigDecimal("1.25"), null, BigDecimal("2.50"))).use { inVec ->
            openNullOutVec(decimalType, 1).use { outVec ->
                sum(inVec, outVec, intArrayOf(0, 0, 0), intArrayOf(1, 1, 3))

                assertEquals(BigDecimal("8.75"), outVec.getObject(0))
            }
        }
    }

    @Test
    fun `sumInto sums durations into a finer unit`() {
        val seconds = scalar(ArrowType.Duration(SECOND))
        val micros = scalar(ArrowType.Duration(MICROSECOND))

        Vector.fromList(allocator, maybe(seconds), listOf(Duration.ofSeconds(10), null, Duration.ofSeconds(15))).use { inVec ->
            openNullOutVec(micros, 1).use { outVec ->
                sum(inVec, outVec, intArrayOf(0, 0, 0), intArrayOf(2, 1, 1))

                assertEquals(Duration.ofSeconds(35), outVec.getObject(0))
            }
        }
    }

    @Test
    fun `sumInto over a null vector adds nothing`() {
        openNullOutVec(I64, 1).use { outVec ->
            sum(NullVector(valueCount = 2), outVec, intArrayOf(0, 0), null)

            assertTrue(outVec.isNull(0))
        }
    }

    private fun sumOneRow(inVec: Vector, outType: VectorType) =
        inVec.use {
            openNullOutVec(outType, 1).use { outVec -> sum(inVec, outVec, intArrayOf(0), null) }
        }

    @Test
    fun `sumInto refuses an input it has no sum for`() {
        assertThrows<UnsupportedOperationException> { sumOneRow(Vector.fromList(allocator, UTF8, listOf("a")), I64) }

        assertThrows<UnsupportedOperationException>("a run-end-encoded input") {
            sumOneRow(RunEndEncodedVector(allocator, LongVector(allocator, true)).apply { writeRun(1L, 1) }, I64)
        }
    }

    @Test
    fun `sumInto refuses an output its input doesn't sum into`() {
        assertThrows<UnsupportedOperationException> { sumOneRow(Vector.fromList(allocator, F64, listOf(1.0)), I64) }
        assertThrows<UnsupportedOperationException> { sumOneRow(Vector.fromList(allocator, I64, listOf(1L)), decimalType) }

        assertThrows<IllegalStateException> {
            sumOneRow(Vector.fromList(allocator, scalar(ArrowType.Duration(SECOND)), listOf(Duration.ofSeconds(1))), F64)
        }
    }
}
