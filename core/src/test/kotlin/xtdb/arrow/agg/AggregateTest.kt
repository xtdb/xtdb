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

    private fun VectorReader.asGroupMapping() =
        GroupMapping(this, (0 until valueCount).maxOfOrNull { getInt(it) }?.plus(1) ?: 0)

    @Test
    fun `Sum aggregates integer values`() {
        Vector.fromList(allocator, I32, listOf(10, 20, 30, 40)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val avgFactory = Average("values", valuesVec.type, "avg", false)
                avgFactory.build(allocator, RelationReader.DUAL).use { avgAgg ->
                    avgAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val varFactory = VariancePop("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val varFactory = VarianceSamp("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val stdDevFactory = StdDevPop("values", "std-dev", false)
                stdDevFactory.build(allocator, RelationReader.DUAL).use { stdDevAgg ->
                    stdDevAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val stdDevFactory = StdDevSamp("values", "std-dev", false)
                stdDevFactory.build(allocator, RelationReader.DUAL).use { stdDevAgg ->
                    stdDevAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 0)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val varFactory = VariancePop("values", "var", false)
                varFactory.build(allocator, RelationReader.DUAL).use { varAgg ->
                    varAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val sumFactory = Sum("values", "sum", decimalType, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                Sum("values", "sum", decimalType, false).build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                Sum("values", "sum", durationType, false).build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val avgFactory = Average("values", valuesVec.type, "avg", false)
                avgFactory.build(allocator, RelationReader.DUAL).use { avgAgg ->
                    avgAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(inRel.rowCount))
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 4)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), mask)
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                val sumFactory = Sum("values", "sum", I32, false)
                sumFactory.build(allocator, RelationReader.DUAL).use { sumAgg ->
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), mask)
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
            Vector.fromList(allocator, I32, listOf(0, 0, 1)).use { groupMapping ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 3)
                Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                    RowCount("row-count", false).build(allocator, RelationReader.DUAL).use { rowCountAgg ->
                        countAgg.aggregate(inRel, groupMapping.asGroupMapping(), mask)
                        rowCountAgg.aggregate(inRel, groupMapping.asGroupMapping(), mask)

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
                Vector.fromList(allocator, I32, listOf(0, 1, 0)).use { groupMapping ->
                    val inRel = RelationReader.from(mapOf("values" to valuesVec.select(intArrayOf(4, 2, 0))), 3)
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(3))
                }

                Vector.fromList(allocator, I32, listOf(1, 2, 0)).use { groupMapping ->
                    val inRel = RelationReader.from(mapOf("values" to valuesVec.select(intArrayOf(3, 1, 1))), 3)
                    sumAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.ofWords(longArrayOf(0b101L), 3))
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
        Vector.fromList(allocator, I32, countGroups).use { groupMapping ->
            count.aggregate(RelationReader.from(mapOf("values" to valuesVec.select(countRows)), countRows.size), groupMapping.asGroupMapping(), allButLastRow)
        }

    @Test
    fun `Count of a selected nullable fixed-width column skips its nulls, across selection and mask indirections`() {
        Vector.fromList(allocator, maybe(I32), listOf(null, 20, 30, null, 50)).use { valuesVec ->
            Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                countSelected(valuesVec, countAgg)

                Vector.fromList(allocator, I32, listOf(1, 0, 1)).use { groupMapping ->
                    val inRel = RelationReader.from(mapOf("values" to valuesVec.select(Mask.ofWords(longArrayOf(0b11001L), 5))), 3)
                    countAgg.aggregate(inRel, groupMapping.asGroupMapping(), Mask.all(3))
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
        Vector.fromList(allocator, I32, listOf(0)).use { firstMapping ->
            Vector.fromList(allocator, I32, listOf(10)).use { valuesVec ->
                Vector.fromList(allocator, I32, listOf(1)).use { secondMapping ->
                    Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                        countAgg.aggregate(RelationReader.from(emptyMap(), 1), firstMapping.asGroupMapping(), Mask.all(1))
                        countAgg.aggregate(RelationReader.from(mapOf("values" to valuesVec), 1), secondMapping.asGroupMapping(), Mask.all(1))
                        countAgg.openFinishedVector().use { result ->
                            assertEquals(listOf(0L, 1L), result.asList)
                        }
                    }
                }
            }
        }
    }

    @Test
    fun `Sum, Count and RowCount cover every group the mapper has assigned, not only those the batch names`() {
        Vector.fromList(allocator, I32, listOf(10, 20)).use { valuesVec ->
            Vector.fromList(allocator, I32, listOf(1, 1)).use { groups ->
                val inRel = RelationReader.from(mapOf("values" to valuesVec), 2)
                val groupMapping = GroupMapping(groups, 3)

                Sum("values", "sum", maybe(I32), false).build(allocator, RelationReader.DUAL).use { sumAgg ->
                    Count("values", "count", false).build(allocator, RelationReader.DUAL).use { countAgg ->
                        RowCount("row-count", false).build(allocator, RelationReader.DUAL).use { rowCountAgg ->
                            sumAgg.aggregate(inRel, groupMapping, Mask.all(2))
                            countAgg.aggregate(inRel, groupMapping, Mask.all(2))
                            rowCountAgg.aggregate(inRel, groupMapping, Mask.all(2))

                            sumAgg.openFinishedVector().use { assertEquals(listOf(null, 30, null), it.asList) }
                            countAgg.openFinishedVector().use { assertEquals(listOf(0L, 2L, 0L), it.asList) }
                            rowCountAgg.openFinishedVector().use { assertEquals(listOf(0L, 2L, 0L), it.asList) }
                        }
                    }
                }
            }
        }
    }
}
