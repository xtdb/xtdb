package xtdb.arrow

import clojure.lang.Keyword
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import xtdb.api.error.Incorrect
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.BOOL
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.maybe

class BoolAggIntoTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    private fun boolAggOf(groupCount: Int, groups: List<Int>, boolAgg: (outVec: BitVector, groupMapping: Vector) -> Unit) =
        Vector.fromList(allocator, I32, groups).use { groupMapping ->
            BitVector(allocator, nullable = true).use { outVec ->
                repeat(groupCount) { outVec.writeNull() }
                boolAgg(outVec, groupMapping)
                outVec.asList
            }
        }

    private fun boolAggsOf(inVec: VectorReader, mask: Mask) =
        BoolOp.entries.map { op ->
            boolAggOf(1, List(mask.rowCount) { 0 }) { outVec, groupMapping ->
                inVec.boolAggInto(outVec, groupMapping, null, mask, op)
            }.single()
        }

    @ParameterizedTest
    @EnumSource(BoolOp::class)
    fun `boolAggInto folds each group's non-null values, and a group with none stays null`(op: BoolOp) {
        val values = listOf(true, false, null, true, true, false, false, null)
        val groups = listOf(0, 0, 1, 2, 2, 3, 3, 4)

        Vector.fromList(allocator, maybe(BOOL), values).use { inVec ->
            assertEquals(
                when (op) {
                    BoolOp.AND -> listOf(false, null, true, false, null)
                    BoolOp.OR -> listOf(true, null, true, false, null)
                },
                boolAggOf(5, groups) { outVec, groupMapping ->
                    inVec.boolAggInto(outVec, groupMapping, null, Mask.all(values.size), op)
                })
        }
    }

    @Test
    fun `boolAggInto folds against the values already in the output`() {
        Vector.fromList(allocator, maybe(BOOL), listOf(true, true)).use { first ->
            Vector.fromList(allocator, maybe(BOOL), listOf(false, true)).use { second ->
                assertEquals(listOf(false, true), boolAggOf(2, listOf(0, 1)) { outVec, groupMapping ->
                    first.boolAggInto(outVec, groupMapping, null, Mask.all(2), BoolOp.AND)
                    second.boolAggInto(outVec, groupMapping, null, Mask.all(2), BoolOp.AND)
                })
            }
        }
    }

    @Test
    fun `bool_and and bool_or each refuse a non-boolean row that reaches the fold`() {
        Vector.fromList(allocator, maybe(I64), listOf(null, 1L)).use { inVec ->
            for (op in BoolOp.entries) {
                val ex = assertThrows<Incorrect>("$op") {
                    boolAggOf(1, listOf(0, 0)) { outVec, groupMapping ->
                        inVec.boolAggInto(outVec, groupMapping, null, Mask.all(2), op)
                    }
                }
                assertEquals(
                    Keyword.intern("xtdb.group-by", "non-boolean-bool-agg-input"),
                    ex.data.valAt(Keyword.intern("xtdb.error", "code")),
                    "$op"
                )
            }
        }
    }

    @Test
    fun `a non-boolean vector whose rows are null or outside the mask contributes nothing`() {
        Vector.fromList(allocator, maybe(I64), listOf(null, 1L)).use { inVec ->
            assertEquals(listOf(null, null), boolAggsOf(inVec, Mask.Builder(2).apply { add(0) }.build()))
        }
    }

    @Test
    fun `a union's non-boolean leg outside the mask contributes nothing`() {
        DenseUnionVector(allocator).use { inVec ->
            inVec.writeObject(true)
            inVec.writeObject(1L)
            inVec.writeObject(false)

            assertEquals(listOf(false, true), boolAggsOf(inVec, Mask.Builder(3).apply { add(0); add(2) }.build()))
        }
    }

    @Test
    fun `a union's undefined slots are skipped`() {
        DenseUnionVector(allocator).use { inVec ->
            inVec.writeObject(true)
            inVec.writeUndefined()
            inVec.writeObject(false)

            assertEquals(listOf(false, true), boolAggsOf(inVec, Mask.all(3)))
        }
    }

    @Test
    fun `a selection folds the rows it selects`() {
        Vector.fromList(allocator, maybe(BOOL), listOf(false, true, null, true)).use { inVec ->
            assertEquals(listOf(true, true), boolAggsOf(inVec.select(intArrayOf(3, 2, 1, 0)), Mask.all(3)))
        }
    }
}
