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
import xtdb.arrow.VectorType.Companion.F32
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.maybe

class SquareIntoTest {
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
    fun `squareInto squares values`() {
        Vector.fromList(allocator, F64, listOf(2.0, 3.0, 5.0)).use { inVec ->
            allocator.openVector(F64).use { resultVec ->
                inVec.squareInto(resultVec)

                assertEquals(3, resultVec.valueCount)
                assertEquals(4.0, resultVec.getDouble(0), 0.0001)
                assertEquals(9.0, resultVec.getDouble(1), 0.0001)
                assertEquals(25.0, resultVec.getDouble(2), 0.0001)
            }
        }
    }

    @Test
    fun `squareInto handles nulls`() {
        Vector.fromList(allocator, maybe(F64), listOf(2.0, null, 5.0)).use { inVec ->
            allocator.openVector(maybe(F64)).use { resultVec ->
                inVec.squareInto(resultVec)

                assertEquals(3, resultVec.valueCount)
                assertEquals(4.0, resultVec.getDouble(0), 0.0001)
                assertTrue(resultVec.isNull(1))
                assertEquals(25.0, resultVec.getDouble(2), 0.0001)
            }
        }
    }

    @Test
    fun `squareInto squares ints and longs into doubles`() {
        for (type in listOf(maybe(I32), maybe(I64))) {
            val values = if (type == maybe(I32)) listOf(3, null, -4) else listOf(3L, null, -4L)

            Vector.fromList(allocator, type, values).use { inVec ->
                allocator.openVector(maybe(F64)).use { resultVec ->
                    inVec.squareInto(resultVec)

                    assertEquals(3, resultVec.valueCount, "$type")
                    assertEquals(9.0, resultVec.getDouble(0), "$type")
                    assertTrue(resultVec.isNull(1), "$type")
                    assertEquals(16.0, resultVec.getDouble(2), "$type")
                }
            }
        }
    }

    @Test
    fun `squareInto through a selection reads the rows it selects`() {
        Vector.fromList(allocator, F64, listOf(2.0, 3.0, 5.0)).use { inVec ->
            allocator.openVector(F64).use { resultVec ->
                val squared = inVec.select(intArrayOf(2, 0)).squareInto(resultVec)

                assertEquals(2, squared.valueCount)
                assertEquals(25.0, squared.getDouble(0))
                assertEquals(4.0, squared.getDouble(1))
            }
        }
    }

    @Test
    fun `squareInto refuses an input other than int, long or double`() {
        for ((type, value) in listOf(F32 to 2.0f, UTF8 to "a")) {
            Vector.fromList(allocator, type, listOf(value)).use { inVec ->
                allocator.openVector(F64).use { resultVec ->
                    assertThrows<UnsupportedOperationException>("$type") { inVec.squareInto(resultVec) }
                }
            }
        }
    }

    @Test
    fun `squareInto refuses an output other than double`() {
        Vector.fromList(allocator, I64, listOf(2L)).use { inVec ->
            allocator.openVector(I64).use { resultVec ->
                assertThrows<IllegalStateException> { inVec.squareInto(resultVec) }
            }
        }
    }
}
