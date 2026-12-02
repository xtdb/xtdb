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

    private fun openNullOutVec(outType: VectorType, groupCount: Int) =
        allocator.openVector(maybe(outType)).apply { repeat(groupCount) { writeNull() } }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto accumulates each group into the output's rows`(outType: VectorType) {
        val values = listOf(1L, 2L, null, 4L, 8L, 16L, 32L)
        val groups = intArrayOf(0, 2, 1, 0, 2, 4, 4)

        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            Vector.fromList(allocator, I32, groups.toList()).use { groupMapping ->
                openNullOutVec(outType, 5).use { outVec ->
                    inVec.sumInto(outVec, groupMapping, null, Mask.all(values.size))

                    assertEquals(5, outVec.valueCount)
                    assertEquals(5.0, outVec.getAsDouble(0))
                    assertTrue(outVec.isNull(1), "a group with only null values stays null")
                    assertEquals(10.0, outVec.getAsDouble(2))
                    assertTrue(outVec.isNull(3), "a group no row maps to stays null")
                    assertEquals(48.0, outVec.getAsDouble(4))
                }
            }
        }
    }

    private val values = listOf(1L, 2L, null, 4L, 8L, 16L, 32L)
    private val rows = intArrayOf(6, 0, 3, 2, 1)
    private val groups = listOf(0, 1, 0, 1, 2)
    private val allButLastRow = Mask.ofWords(longArrayOf(0b01111L), rows.size)

    private fun assertSumsRows(outType: VectorType, sum: (inVec: Vector, outVec: Vector, groupMapping: Vector, mask: Mask) -> Unit) {
        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            Vector.fromList(allocator, I32, groups).use { groupMapping ->
                openNullOutVec(outType, 3).use { outVec ->
                    sum(inVec, outVec, groupMapping, allButLastRow)

                    assertEquals(36.0, outVec.getAsDouble(0))
                    assertEquals(1.0, outVec.getAsDouble(1))
                    assertTrue(outVec.isNull(2), "a group only excluded rows reach stays null")
                }
            }
        }
    }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto sums the rows the mask sets, at the rows given`(outType: VectorType) =
        assertSumsRows(outType) { inVec, outVec, groupMapping, mask ->
            inVec.sumInto(outVec, groupMapping, rows, mask)
        }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a selection reads the rows it selects`(outType: VectorType) =
        assertSumsRows(outType) { inVec, outVec, groupMapping, mask ->
            inVec.select(rows).sumInto(outVec, groupMapping, null, mask)
        }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a mask selection reads the rows it sets`(outType: VectorType) =
        assertSumsRows(outType) { inVec, outVec, _, _ ->
            val maskedRows = rows.filterIndexed { i, _ -> allButLastRow.isSet(i) }.sorted()
            val selection = Mask.ofWords(longArrayOf(maskedRows.fold(0L) { word, row -> word or (1L shl row) }), values.size)

            Vector.fromList(allocator, I32, maskedRows.map { groups[rows.indexOf(it)] }).use { maskedGroups ->
                inVec.select(selection).sumInto(outVec, maskedGroups, null, Mask.all(maskedRows.size))
            }
        }

    @ParameterizedTest
    @MethodSource("outTypes")
    fun `sumInto through a selection, at the rows given, composes the two`(outType: VectorType) =
        assertSumsRows(outType) { inVec, outVec, groupMapping, mask ->
            val reversed = IntArray(values.size) { values.size - 1 - it }

            inVec.select(reversed).sumInto(outVec, groupMapping, IntArray(rows.size) { reversed[rows[it]] }, mask)
        }

    @ParameterizedTest
    @MethodSource("floatingOutTypes")
    fun `sumInto over a union sums each leg's rows the mask sets, and a null leg adds nothing`(outType: VectorType) {
        val values = listOf(1L, 2.5, null, 4L, 8.5, 16L, null)
        val groups = listOf(0, 1, 1, 0, 1, 2, 2)
        val mask = Mask.ofWords(longArrayOf(0b1010111L), values.size)

        DenseUnionVector(allocator).use { inVec ->
            values.forEach { inVec.writeObject(it) }

            Vector.fromList(allocator, I32, groups).use { groupMapping ->
                openNullOutVec(outType, 3).use { outVec ->
                    inVec.sumInto(outVec, groupMapping, null, mask)

                    assertEquals(1.0, outVec.getAsDouble(0))
                    assertEquals(11.0, outVec.getAsDouble(1))
                    assertTrue(outVec.isNull(2), "a group only null and excluded rows reach stays null")
                }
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
        val groups = listOf(0, 1, 1, 0, 1)

        Vector.fromList(allocator, maybe(inType), values).use { inVec ->
            Vector.fromList(allocator, I32, groups).use { groupMapping ->
                openNullOutVec(outType, 2).use { outVec ->
                    inVec.sumInto(outVec, groupMapping, null, Mask.ofWords(longArrayOf(0b01111L), values.size))

                    assertEquals(5.0, outVec.getAsDouble(0))
                    assertEquals(2.0, outVec.getAsDouble(1))
                }
            }
        }
    }

    private val decimalType = scalar(ArrowType.Decimal(10, 2, 128))

    @ParameterizedTest
    @MethodSource("floatingOutTypes")
    fun `sumInto sums decimals into a floating output`(outType: VectorType) {
        Vector.fromList(allocator, maybe(decimalType), listOf(BigDecimal("1.25"), null, BigDecimal("2.50"))).use { inVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groupMapping ->
                openNullOutVec(outType, 1).use { outVec ->
                    inVec.sumInto(outVec, groupMapping, null, Mask.all(3))

                    assertEquals(3.75, outVec.getAsDouble(0))
                }
            }
        }
    }

    @Test
    fun `sumInto sums decimals into a decimal output`() {
        Vector.fromList(allocator, maybe(decimalType), listOf(BigDecimal("1.25"), null, BigDecimal("2.50"))).use { inVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groupMapping ->
                openNullOutVec(decimalType, 1).use { outVec ->
                    inVec.sumInto(outVec, groupMapping, null, Mask.all(3))

                    assertEquals(BigDecimal("3.75"), outVec.getObject(0))
                }
            }
        }
    }

    @Test
    fun `sumInto sums durations into a finer unit`() {
        val seconds = scalar(ArrowType.Duration(SECOND))
        val micros = scalar(ArrowType.Duration(MICROSECOND))

        Vector.fromList(allocator, maybe(seconds), listOf(Duration.ofSeconds(10), null, Duration.ofSeconds(15))).use { inVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groupMapping ->
                openNullOutVec(micros, 1).use { outVec ->
                    inVec.sumInto(outVec, groupMapping, null, Mask.all(3))

                    assertEquals(Duration.ofSeconds(25), outVec.getObject(0))
                }
            }
        }
    }

    @Test
    fun `sumInto over a null vector adds nothing`() {
        Vector.fromList(allocator, I32, listOf(0, 0)).use { groupMapping ->
            openNullOutVec(I64, 1).use { outVec ->
                NullVector(valueCount = 2).sumInto(outVec, groupMapping, null, Mask.all(2))

                assertTrue(outVec.isNull(0))
            }
        }
    }

    private fun sumOneRow(inVec: Vector, outType: VectorType) =
        inVec.use {
            Vector.fromList(allocator, I32, listOf(0)).use { groupMapping ->
                openNullOutVec(outType, 1).use { outVec -> inVec.sumInto(outVec, groupMapping, null, Mask.all(1)) }
            }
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
