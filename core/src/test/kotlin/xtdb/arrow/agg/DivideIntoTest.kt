package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorType.Companion.DURATION_MICRO
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.maybe
import java.time.Duration

class DivideIntoTest {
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
    fun `divideInto divides doubles by integers`() {
        Vector.fromList(allocator, F64, listOf(100.0, 50.0, 75.0)).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(4, 2, 3)).use { divisorVec ->
                allocator.openVector(F64).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(3, resultVec.valueCount)
                    assertEquals(25.0, resultVec.getDouble(0), 0.0001)
                    assertEquals(25.0, resultVec.getDouble(1), 0.0001)
                    assertEquals(25.0, resultVec.getDouble(2), 0.0001)
                }
            }
        }
    }

    @Test
    fun `divideInto divides doubles by doubles`() {
        Vector.fromList(allocator, F64, listOf(10.0)).use { dividendVec ->
            Vector.fromList(allocator, F64, listOf(4.0)).use { divisorVec ->
                allocator.openVector(F64).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(2.5, resultVec.getDouble(0), 0.0001)
                }
            }
        }
    }

    @Test
    fun `divideInto handles null double dividend`() {
        Vector.fromList(allocator, maybe(F64), listOf(null, 50.0)).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(4, 2)).use { divisorVec ->
                allocator.openVector(maybe(F64)).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(2, resultVec.valueCount)
                    assertTrue(resultVec.isNull(0))
                    assertEquals(25.0, resultVec.getDouble(1), 0.0001)
                }
            }
        }
    }

    @Test
    fun `divideInto handles null divisor of a double`() {
        Vector.fromList(allocator, F64, listOf(100.0, 50.0)).use { dividendVec ->
            Vector.fromList(allocator, maybe(I32), listOf(4, null)).use { divisorVec ->
                allocator.openVector(maybe(F64)).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(2, resultVec.valueCount)
                    assertEquals(25.0, resultVec.getDouble(0), 0.0001)
                    assertTrue(resultVec.isNull(1))
                }
            }
        }
    }

    @Test
    fun `divideInto handles double division by zero`() {
        Vector.fromList(allocator, F64, listOf(100.0, 50.0, 75.0)).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(0, 2, 0)).use { divisorVec ->
                allocator.openVector(maybe(F64)).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(3, resultVec.valueCount)
                    assertTrue(resultVec.isNull(0))
                    assertEquals(25.0, resultVec.getDouble(1), 0.0001)
                    assertTrue(resultVec.isNull(2))
                }
            }
        }
    }

    @Test
    fun `divideInto refuses to divide a double by a non-numeric`() {
        Vector.fromList(allocator, F64, listOf(100.0)).use { dividendVec ->
            Vector.fromList(allocator, DURATION_MICRO, listOf(Duration.ofSeconds(1))).use { divisorVec ->
                allocator.openVector(F64).use { resultVec ->
                    assertThrows<IllegalStateException> { dividendVec.divideInto(divisorVec, resultVec) }
                }
            }
        }
    }

    @Test
    fun `divideInto refuses a double into an output other than double`() {
        Vector.fromList(allocator, F64, listOf(100.0)).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(4)).use { divisorVec ->
                allocator.openVector(I64).use { resultVec ->
                    assertThrows<IllegalStateException> { dividendVec.divideInto(divisorVec, resultVec) }
                }
            }
        }
    }

    @Test
    fun `divideInto divides durations by integers`() {
        Vector.fromList(allocator, DURATION_MICRO,
            listOf(Duration.ofSeconds(100), Duration.ofSeconds(50), Duration.ofSeconds(75))).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(4, 2, 3)).use { divisorVec ->
                allocator.openVector(DURATION_MICRO).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(3, resultVec.valueCount)
                    assertEquals(Duration.ofSeconds(25), resultVec.getObject(0))
                    assertEquals(Duration.ofSeconds(25), resultVec.getObject(1))
                    assertEquals(Duration.ofSeconds(25), resultVec.getObject(2))
                }
            }
        }
    }

    @Test
    fun `divideInto handles null duration dividend`() {
        Vector.fromList(allocator, maybe(DURATION_MICRO),
            listOf(null, Duration.ofSeconds(50))).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(4, 2)).use { divisorVec ->
                allocator.openVector(maybe(DURATION_MICRO)).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(2, resultVec.valueCount)
                    assertTrue(resultVec.isNull(0))
                    assertEquals(Duration.ofSeconds(25), resultVec.getObject(1))
                }
            }
        }
    }

    @Test
    fun `divideInto handles null divisor of a duration`() {
        Vector.fromList(allocator, DURATION_MICRO,
            listOf(Duration.ofSeconds(100), Duration.ofSeconds(50))).use { dividendVec ->
            Vector.fromList(allocator, maybe(I32), listOf(4, null)).use { divisorVec ->
                allocator.openVector(maybe(DURATION_MICRO)).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(2, resultVec.valueCount)
                    assertEquals(Duration.ofSeconds(25), resultVec.getObject(0))
                    assertTrue(resultVec.isNull(1))
                }
            }
        }
    }

    @Test
    fun `divideInto handles duration division by zero`() {
        Vector.fromList(allocator, DURATION_MICRO,
            listOf(Duration.ofSeconds(100), Duration.ofSeconds(50), Duration.ofSeconds(75))).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(0, 2, 0)).use { divisorVec ->
                allocator.openVector(maybe(DURATION_MICRO)).use { resultVec ->
                    dividendVec.divideInto(divisorVec, resultVec)

                    assertEquals(3, resultVec.valueCount)
                    assertTrue(resultVec.isNull(0))
                    assertEquals(Duration.ofSeconds(25), resultVec.getObject(1))
                    assertTrue(resultVec.isNull(2))
                }
            }
        }
    }

    @Test
    fun `divideInto refuses to divide a duration by a non-integer`() {
        Vector.fromList(allocator, DURATION_MICRO, listOf(Duration.ofSeconds(100))).use { dividendVec ->
            Vector.fromList(allocator, F64, listOf(4.0)).use { divisorVec ->
                allocator.openVector(DURATION_MICRO).use { resultVec ->
                    assertThrows<IllegalStateException> { dividendVec.divideInto(divisorVec, resultVec) }
                }
            }
        }
    }

    @Test
    fun `divideInto refuses a duration into an output other than duration`() {
        Vector.fromList(allocator, DURATION_MICRO, listOf(Duration.ofSeconds(100))).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(4)).use { divisorVec ->
                allocator.openVector(F64).use { resultVec ->
                    assertThrows<IllegalStateException> { dividendVec.divideInto(divisorVec, resultVec) }
                }
            }
        }
    }

    @Test
    fun `divideInto refuses a dividend other than double or duration`() {
        Vector.fromList(allocator, I64, listOf(100L)).use { dividendVec ->
            Vector.fromList(allocator, I32, listOf(4)).use { divisorVec ->
                allocator.openVector(I64).use { resultVec ->
                    assertThrows<UnsupportedOperationException> { dividendVec.divideInto(divisorVec, resultVec) }
                }
            }
        }
    }
}
