package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.RelationReader
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.ArrowType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.arrow.*
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.scalar
import org.apache.arrow.vector.types.TimeUnit
import java.math.BigDecimal
import java.time.Duration
import kotlin.use

class AggregateTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    @Test
    fun `Sum aggregates integer values`() {
        Vector.fromList(allocator, I32, listOf(10, 20, 30, 40)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(30, result.getInt(0))
                        assertEquals(70, result.getInt(1))
                    }
                }
            }
        }
    }

    @Test
    fun `Sum handles nulls`() {
        Vector.fromList(allocator, maybe(I32), listOf(10, null, 30)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(40, result.getInt(0))
                    }
                }
            }
        }
    }

    @Test
    fun `Average calculates mean of values`() {
        Vector.fromList(allocator, F64, listOf(10.0, 20.0, 30.0, 40.0)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val avgFactory = Average("values", valuesVec.type, "avg", false)
                avgFactory.build(allocator, RelationReader.DUAL).use { avgAgg ->
                    avgAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    avgAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(15.0, result.getDouble(0), 0.0001)
                        assertEquals(35.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Variance population calculates variance`() {
        Vector.fromList(allocator, F64, listOf(10.0, 20.0, 30.0, 40.0)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val varFactory = VariancePop("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    varAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(25.0, result.getDouble(0), 0.0001)
                        assertEquals(25.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Variance sample calculates sample variance`() {
        Vector.fromList(allocator, F64, listOf(10.0, 20.0, 30.0)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val varFactory = VarianceSamp("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    varAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(100.0, result.getDouble(0), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `StdDev population calculates standard deviation`() {
        Vector.fromList(allocator, F64, listOf(10.0, 20.0, 30.0, 40.0)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val stdDevFactory = StdDevPop("values", "std-dev", false)
                stdDevFactory.build(allocator, RelationReader.DUAL).use { stdDevAgg ->
                    stdDevAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    stdDevAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(5.0, result.getDouble(0), 0.0001)
                        assertEquals(5.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `StdDev sample calculates sample standard deviation`() {
        Vector.fromList(allocator, F64, listOf(10.0, 20.0, 30.0)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val stdDevFactory = StdDevSamp("values", "std-dev", false)
                stdDevFactory.build(allocator, RelationReader.DUAL).use { stdDevAgg ->
                    stdDevAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    stdDevAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(10.0, result.getDouble(0), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Variance handles nulls correctly`() {
        Vector.fromList(allocator, maybe(F64), listOf(10.0, null, 30.0)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val varFactory = VariancePop("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    varAgg.openFinishedVector().use { result ->
                        assertEquals(1, result.valueCount)
                        assertEquals(100.0, result.getDouble(0), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Sum aggregates decimal values`() {
        val decimalType = scalar(ArrowType.Decimal(10, 2, 128))
        Vector.fromList(allocator, decimalType,
            listOf(BigDecimal("10.50"), BigDecimal("20.25"), BigDecimal("30.75"), BigDecimal("40.00"))).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val sumFactory = Sum("values", "sum", decimalType, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(BigDecimal("30.75"), result.getObject(0))
                        assertEquals(BigDecimal("70.75"), result.getObject(1))
                    }
                }
            }
        }
    }

    @Test
    fun `Sum of a decimal column skips its nulls, and an all-NULL group sums to NULL`() {
        val decimalType = maybe(scalar(ArrowType.Decimal(10, 2, 128)))
        Vector.fromList(allocator, decimalType, listOf(null, BigDecimal("1.50"), null)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                Sum("values", "sum", decimalType, false).build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(listOf(BigDecimal("1.50"), null), result.asList)
                    }
                }
            }
        }
    }

    @Test
    fun `Sum of a duration column skips its nulls, and an all-NULL group sums to NULL`() {
        val durationType = maybe(scalar(ArrowType.Duration(TimeUnit.MICROSECOND)))
        Vector.fromList(allocator, durationType, listOf(null, Duration.ofSeconds(10), null)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                Sum("values", "sum", durationType, false).build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(listOf(Duration.ofSeconds(10), null), result.asList)
                    }
                }
            }
        }
    }

    @Test
    fun `Average calculates mean of decimal values`() {
        val decimalType = scalar(ArrowType.Decimal(10, 2, 128))
        Vector.fromList(allocator, decimalType,
            listOf(BigDecimal("10.00"), BigDecimal("20.00"), BigDecimal("30.00"), BigDecimal("40.00"))).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val avgFactory = Average("values", valuesVec.type, "avg", false)
                avgFactory.build(allocator, RelationReader.DUAL).use { avgAgg ->
                    avgAgg.aggregate(GroupMapping(inRel, groups), Mask.all(inRel.rowCount))
                    avgAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(15.0, result.getDouble(0), 0.0001)
                        assertEquals(35.0, result.getDouble(1), 0.0001)
                    }
                }
            }
        }
    }

    @Test
    fun `Sum excludes rows the mask does not set`() {
        val mask = Mask.ofWords(longArrayOf(0b0101L), 4)
        Vector.fromList(allocator, I32, listOf(10, 20, 30, 40)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(GroupMapping(inRel, groups), mask)
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(10, result.getInt(0))
                        assertEquals(30, result.getInt(1))
                    }
                }
            }
        }
    }

    @Test
    fun `Sum reads NULL for a group the mask excludes entirely`() {
        val mask = Mask.ofWords(longArrayOf(0b011L), 3)
        Vector.fromList(allocator, I32, listOf(10, 20, 30)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(GroupMapping(inRel, groups), mask)
                    sumAgg.openFinishedVector().use { result ->
                        assertEquals(2, result.valueCount)
                        assertEquals(30, result.getInt(0))
                        assertEquals(true, result.isNull(1))
                    }
                }
            }
        }
    }

    @Test
    fun `Count and RowCount read 0 for a group the mask excludes entirely`() {
        val mask = Mask.ofWords(longArrayOf(0b011L), 3)
        Vector.fromList(allocator, maybe(I32), listOf(10, null, 30)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                    RowCount("row-count", false).build(allocator, RelationReader.DUAL).use { rowCountAgg ->
                        countAgg.aggregate(GroupMapping(inRel, groups), mask)
                        rowCountAgg.aggregate(GroupMapping(inRel, groups), mask)

                        countAgg.openFinishedVector().use { result ->
                            assertEquals(listOf(1L, 0L), result.asList)
                        }
                        rowCountAgg.openFinishedVector().use { result ->
                            assertEquals(listOf(2L, 0L), result.asList)
                        }
                    }
                }
            }
        }
    }

    @Test
    fun `Sum of a selected F64 column accumulates across batches, a group the mask excludes reading NULL`() {
        Vector.fromList(allocator, maybe(F64), listOf(1.0, 2.0, null, 4.0, 8.0)).use { valuesVec ->
            Sum("values", "sum", maybe(F64), false).build(allocator, RelationReader.DUAL).use { sumAgg ->
                Vector.fromList(allocator, I32, listOf(0, 1, 0)).use { groups ->
                    val inRel = RelationReader.from(mapOf("values" to valuesVec.select(intArrayOf(4, 2, 0))), 3)
                    sumAgg.aggregate(GroupMapping(inRel, groups), Mask.all(3))
                }

                Vector.fromList(allocator, I32, listOf(1, 2, 0)).use { groups ->
                    val inRel = RelationReader.from(mapOf("values" to valuesVec.select(intArrayOf(3, 1, 1))), 3)
                    sumAgg.aggregate(GroupMapping(inRel, groups), Mask.ofWords(longArrayOf(0b101L), 3))
                }

                sumAgg.openFinishedVector().use { result ->
                    assertEquals(listOf(11.0, 4.0, null), result.asList)
                }
            }
        }
    }

    private val countRows = intArrayOf(4, 1, 0, 3, 2, 0)
    private val countGroups = listOf(0, 0, 1, 1, 0, 1)
    private val allButLastRow = Mask.ofWords(longArrayOf(0b011111L), countRows.size)

    private fun countSelected(valuesVec: VectorReader, count: AggregateSpec) =
        Vector.fromList(allocator, I32, countGroups).use { groups ->
            count.aggregate(GroupMapping(RelationReader.from(mapOf("values" to valuesVec.select(countRows)), countRows.size), groups), allButLastRow)
        }

    @Test
    fun `Count of a selected nullable fixed-width column skips its nulls, across selection and mask indirections`() {
        Vector.fromList(allocator, maybe(I32), listOf(null, 20, 30, null, 50)).use { valuesVec ->
            Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                countSelected(valuesVec, countAgg)

                Vector.fromList(allocator, I32, listOf(1, 0, 1)).use { groups ->
                    val inRel = RelationReader.from(mapOf("values" to valuesVec.select(Mask.ofWords(longArrayOf(0b11001L), 5))), 3)
                    countAgg.aggregate(GroupMapping(inRel, groups), Mask.all(3))
                }

                countAgg.openFinishedVector().use { result ->
                    assertEquals(listOf(3L, 1L), result.asList)
                }
            }
        }
    }

    @Test
    fun `Count of a selected non-nullable fixed-width column counts every row the mask sets`() {
        Vector.fromList(allocator, I32, listOf(10, 20, 30, 40, 50)).use { valuesVec ->
            Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                countSelected(valuesVec, countAgg)

                countAgg.openFinishedVector().use { result ->
                    assertEquals(listOf(3L, 2L), result.asList)
                }
            }
        }
    }

    @Test
    fun `Count of a selected union column skips its nulls`() {
        DenseUnionVector(allocator).use { valuesVec ->
            listOf(null, 10L, "a", null, 2.5).forEach { valuesVec.writeObject(it) }

            Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                countSelected(valuesVec, countAgg)

                countAgg.openFinishedVector().use { result ->
                    assertEquals(listOf(3L, 0L), result.asList)
                }
            }
        }
    }

    @Test
    fun `Count reads 0 for a group introduced by a batch without its column`() {
        Vector.fromList(allocator, I32, listOf(0)).use { firstGroups ->
            Vector.fromList(allocator, I32, listOf(10)).use { valuesVec ->
                Vector.fromList(allocator, I32, listOf(1)).use { secondGroups ->
                    Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                        countAgg.aggregate(GroupMapping(RelationReader.from(emptyMap(), 1), firstGroups), Mask.all(1))
                        countAgg.aggregate(GroupMapping(RelationReader.from(mapOf("values" to valuesVec), 1), secondGroups), Mask.all(1))
                        countAgg.openFinishedVector().use { result ->
                            assertEquals(listOf(0L, 1L), result.asList)
                        }
                    }
                }
            }
        }
    }

    private fun minMaxOf(valuesVec: VectorReader, mask: Mask): List<Any?> =
        listOf(true, false).map { isMin ->
            Vector.fromList(allocator, I32, List(mask.rowCount) { 0 }).use { groups ->
                FixedWidthMinMax("values", "out", maybe(I64), false, isMin).build(allocator, RelationReader.DUAL).use { agg ->
                    agg.aggregate(GroupMapping(RelationReader.from(mapOf("values" to valuesVec), mask.rowCount), groups), mask)
                    agg.openFinishedVector().use { it.getObject(0) }
                }
            }
        }

    @Test
    fun `min and max of a selected run-end-encoded column read each row's run`() {
        RunEndEncodedVector(allocator, LongVector(allocator, true)).use { valuesVec ->
            listOf(5L to 2, null to 1, 9L to 2, 1L to 1).forEach { (v, len) -> valuesVec.writeRun(v, len) }

            val notFirstRow = Mask.Builder(4).apply { add(1); add(2); add(3) }.build()
            assertEquals(listOf(5L, 9L), minMaxOf(valuesVec.select(intArrayOf(5, 3, 2, 0)), notFirstRow))
        }
    }

    @Test
    fun `min and max of a union column skip its undefined slots`() {
        DenseUnionVector(allocator).use { valuesVec ->
            valuesVec.writeObject(3L)
            valuesVec.writeUndefined()
            valuesVec.writeObject(7L)

            assertEquals(listOf(3L, 7L), minMaxOf(valuesVec, Mask.all(3)))
        }
    }

    @Test
    fun `min and max of a selected run-end-encoded union column read each row's run, skipping its undefined slots`() {
        RunEndEncodedVector(allocator, DenseUnionVector(allocator)).use { valuesVec ->
            valuesVec.writeRun(4L, 2)
            valuesVec.writeUndefined()
            valuesVec.writeUndefined()
            valuesVec.writeRun(9, 1)
            valuesVec.writeRun(1L, 1)

            val notFirstRow = Mask.Builder(5).apply { add(1); add(2); add(3); add(4) }.build()
            assertEquals(listOf(4L, 9L), minMaxOf(valuesVec.select(intArrayOf(5, 2, 4, 0, 3)), notFirstRow))
        }
    }

    private fun groupedMinMaxOf(factory: (isMin: Boolean) -> AggregateSpec.Factory, valuesVec: VectorReader, groups: List<Int>) =
        listOf(true, false).map { isMin ->
            Vector.fromList(allocator, I32, groups).use { groupsVec ->
                factory(isMin).build(allocator, RelationReader.DUAL).use { agg ->
                    agg.aggregate(GroupMapping(RelationReader.from(mapOf("values" to valuesVec), groups.size), groupsVec), Mask.all(groups.size))
                    agg.openFinishedVector().use { it.asList }
                }
            }
        }

    @Test
    fun `min and max of a run-end-encoded column read a run spanning two groups into each`() {
        RunEndEncodedVector(allocator, LongVector(allocator, true)).use { valuesVec ->
            listOf(5L to 3, 9L to 1).forEach { (v, len) -> valuesVec.writeRun(v, len) }

            assertEquals(
                listOf(listOf(5L, 5L), listOf(5L, 9L)),
                groupedMinMaxOf({ FixedWidthMinMax("values", "out", maybe(I64), false, it) }, valuesVec, listOf(0, 1, 1, 1))
            )
        }
    }

    @Test
    fun `min and max of a varchar column read a row selected into two groups into each`() {
        Vector.fromList(allocator, maybe(UTF8), listOf("b", "a")).use { valuesVec ->
            assertEquals(
                listOf(listOf("a", "b"), listOf("b", "b")),
                groupedMinMaxOf({ VarWidthMinMax("values", "out", maybe(UTF8), false, it) }, valuesVec.select(intArrayOf(0, 1, 0)), listOf(0, 0, 1))
            )
        }
    }
}
