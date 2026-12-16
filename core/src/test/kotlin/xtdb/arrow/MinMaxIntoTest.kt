package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.maybe

class MinMaxIntoTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    private fun minMaxOf(groupCount: Int, groups: List<Int>, minMax: (outVec: Vector, groupMapping: Vector) -> Unit) =
        Vector.fromList(allocator, I32, groups).use { groupMapping ->
            allocator.openVector(maybe(I64)).use { outVec ->
                repeat(groupCount) { outVec.writeNull() }
                minMax(outVec, groupMapping)
                outVec.asList
            }
        }

    @ParameterizedTest
    @EnumSource(MinMax::class)
    fun `minMaxInto keeps each group's least or greatest value, and a group with no value stays null`(minMax: MinMax) {
        val values = listOf(5L, 2L, null, 9L, 1L, 7L)
        val groups = listOf(0, 0, 1, 0, 2, 2)

        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            assertEquals(
                when (minMax) {
                    MinMax.MIN -> listOf(2L, null, 1L, null)
                    MinMax.MAX -> listOf(9L, null, 7L, null)
                },
                minMaxOf(4, groups) { outVec, groupMapping ->
                    inVec.minMaxInto(outVec, groupMapping, null, Mask.all(values.size), minMax)
                })
        }
    }

    @Test
    fun `minMaxInto compares against the values already in the output`() {
        Vector.fromList(allocator, maybe(I64), listOf(5L, 3L)).use { first ->
            Vector.fromList(allocator, maybe(I64), listOf(4L, 8L)).use { second ->
                assertEquals(listOf(4L, 3L), minMaxOf(2, listOf(0, 1)) { outVec, groupMapping ->
                    first.minMaxInto(outVec, groupMapping, null, Mask.all(2), MinMax.MIN)
                    second.minMaxInto(outVec, groupMapping, null, Mask.all(2), MinMax.MIN)
                })
            }
        }
    }

    private val values = listOf(5L, 2L, null, 9L, 1L, 7L)
    private val rows = intArrayOf(3, 1, 0, 4, 5)
    private val groups = listOf(0, 0, 1, 1, 1)
    private val allButLastRow = Mask.ofWords(longArrayOf(0b01111L), rows.size)

    @Test
    fun `minMaxInto reads the rows the mask sets, at the rows given`() {
        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            assertEquals(listOf(9L, 5L), minMaxOf(2, groups) { outVec, groupMapping ->
                inVec.minMaxInto(outVec, groupMapping, rows, allButLastRow, MinMax.MAX)
            })
        }
    }

    @Test
    fun `minMaxInto through a selection, at the rows given, composes the two`() {
        Vector.fromList(allocator, maybe(I64), values).use { inVec ->
            val reversed = IntArray(values.size) { values.size - 1 - it }

            assertEquals(listOf(9L, 5L), minMaxOf(2, groups) { outVec, groupMapping ->
                inVec.select(reversed)
                    .minMaxInto(outVec, groupMapping, IntArray(rows.size) { reversed[rows[it]] }, allButLastRow, MinMax.MAX)
            })
        }
    }

    @Test
    fun `minMaxInto over a union reads each leg's rows the mask sets, skipping null and undefined slots`() {
        DenseUnionVector(allocator).use { inVec ->
            inVec.writeObject(3L)
            inVec.writeUndefined()
            inVec.writeObject(7)
            inVec.writeNull()
            inVec.writeObject(1L)
            inVec.writeObject(9)

            val notLastRow = Mask.ofWords(longArrayOf(0b011111L), 6)

            assertEquals(listOf(7L, 1L), minMaxOf(2, listOf(0, 0, 0, 1, 1, 1)) { outVec, groupMapping ->
                inVec.minMaxInto(outVec, groupMapping, null, notLastRow, MinMax.MAX)
            })
        }
    }
}
