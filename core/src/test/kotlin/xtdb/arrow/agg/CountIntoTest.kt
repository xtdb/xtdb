package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.LongVector
import xtdb.arrow.Vector
import xtdb.arrow.VectorReader
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.maybe

class CountIntoTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    private fun counts(inVec: VectorReader, groupCount: Int, groups: IntArray, freqs: IntArray?): List<Long> =
        LongVector(allocator, nullable = false).use { outVec ->
            repeat(groupCount) { outVec.writeLong(0L) }
            inVec.withOwnRows(allocator, groups, freqs) { vec, g, f -> vec.countInto(outVec, g, f) }
            List(groupCount) { outVec.getLong(it) }
        }

    @Test
    fun `countInto counts each group's non-null rows, at their freqs`() {
        Vector.fromList(allocator, maybe(I64), listOf(1L, null, 3L, 4L, 5L)).use { inVec ->
            assertEquals(listOf(2L, 1L), counts(inVec, 2, intArrayOf(0, 1, 0, -1, 1), null))
            assertEquals(listOf(5L, 0L), counts(inVec, 2, intArrayOf(0, 1, 0, -1, 1), intArrayOf(2, 4, 3, 1, 0)))
        }
    }

    @Test
    fun `countInto reads validity across more than one word`() {
        val values = List(200) { if (it % 7 == 0) null else it.toLong() }

        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            val expected = List(3) { g -> values.indices.count { it % 3 == g && values[it] != null }.toLong() }
            assertEquals(expected, counts(inVec, 3, IntArray(values.size) { it % 3 }, null))
        }
    }

    @Test
    fun `countInto counts a variable-width vector's non-null rows, at their freqs`() {
        Vector.fromList(allocator, maybe(UTF8), listOf("a", null, "c")).use { inVec ->
            assertEquals(listOf(4L), counts(inVec, 1, intArrayOf(0, 0, 0), intArrayOf(1, 5, 3)))
        }
    }

    @Test
    fun `countInto over a union counts each leg's non-null rows`() {
        DenseUnionVector(allocator).use { inVec ->
            listOf(1L, "two", null, 4.5, "five").forEach { inVec.writeObject(it) }

            assertEquals(listOf(2L, 1L), counts(inVec, 2, intArrayOf(0, 0, 0, 1, -1), null))
            assertEquals(listOf(5L, 2L), counts(inVec, 2, intArrayOf(0, 0, 0, 1, -1), intArrayOf(3, 2, 7, 2, 1)))
        }
    }

    @Test
    fun `countInto through a selection counts a row selected twice into one group twice, and into two groups once in each`() {
        Vector.fromList(allocator, maybe(I64), listOf(1L, null, 3L)).use { inVec ->
            assertEquals(listOf(3L, 0L), counts(inVec.select(intArrayOf(0, 1, 0, 2)), 2, intArrayOf(0, 0, 0, 0), null))
            assertEquals(listOf(2L, 1L), counts(inVec.select(intArrayOf(0, 1, 0, 2)), 2, intArrayOf(0, 1, 1, 0), null))
        }
    }
}
