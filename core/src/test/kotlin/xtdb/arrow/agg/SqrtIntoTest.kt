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
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.maybe

class SqrtIntoTest {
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
    fun `sqrtInto takes square root of values`() {
        Vector.fromList(allocator, F64, listOf(4.0, 9.0, 25.0)).use { inVec ->
            allocator.openVector(F64).use { resultVec ->
                inVec.sqrtInto(resultVec)

                assertEquals(3, resultVec.valueCount)
                assertEquals(2.0, resultVec.getDouble(0), 0.0001)
                assertEquals(3.0, resultVec.getDouble(1), 0.0001)
                assertEquals(5.0, resultVec.getDouble(2), 0.0001)
            }
        }
    }

    @Test
    fun `sqrtInto handles nulls`() {
        Vector.fromList(allocator, maybe(F64), listOf(4.0, null, 25.0)).use { inVec ->
            allocator.openVector(maybe(F64)).use { resultVec ->
                inVec.sqrtInto(resultVec)

                assertEquals(3, resultVec.valueCount)
                assertEquals(2.0, resultVec.getDouble(0), 0.0001)
                assertTrue(resultVec.isNull(1))
                assertEquals(5.0, resultVec.getDouble(2), 0.0001)
            }
        }
    }

    @Test
    fun `sqrtInto refuses an input other than double`() {
        Vector.fromList(allocator, I64, listOf(4L)).use { inVec ->
            allocator.openVector(F64).use { resultVec ->
                assertThrows<UnsupportedOperationException> { inVec.sqrtInto(resultVec) }
            }
        }
    }

    @Test
    fun `sqrtInto refuses an output other than double`() {
        Vector.fromList(allocator, F64, listOf(4.0)).use { inVec ->
            allocator.openVector(I64).use { resultVec ->
                assertThrows<IllegalStateException> { inVec.sqrtInto(resultVec) }
            }
        }
    }
}
