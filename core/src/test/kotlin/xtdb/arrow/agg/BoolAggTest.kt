package xtdb.arrow.agg

import clojure.lang.Keyword
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.api.error.Incorrect
import xtdb.arrow.*
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorType.Companion.I32

class BoolAggTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    private fun boolAggOf(fold: BoolAgg.Fold, valuesVec: VectorReader, mask: Mask): Any? =
        Vector.fromList(allocator, I32, List(mask.rowCount) { 0 }).use { groups ->
            BoolAgg("values", "out", false, fold).build(allocator, RelationReader.DUAL).use { agg ->
                agg.aggregate(GroupMapping(RelationReader.from(mapOf("values" to valuesVec), mask.rowCount), groups), mask)
                agg.openFinishedVector().use { it.getObject(0) }
            }
        }

    private fun boolAggsOf(valuesVec: VectorReader, mask: Mask): List<Any?> =
        BoolAgg.Fold.entries.map { boolAggOf(it, valuesVec, mask) }

    @Test
    fun `bool_and and bool_or of a selected run-end-encoded column read each row's run`() {
        RunEndEncodedVector(allocator, BitVector(allocator, true)).use { valuesVec ->
            listOf(true to 2, null to 1, false to 1).forEach { (v, len) -> valuesVec.writeRun(v, len) }

            val notFirstRow = Mask.Builder(3).apply { add(1); add(2) }.build()
            assertEquals(listOf(true, true), boolAggsOf(valuesVec.select(intArrayOf(3, 2, 0)), notFirstRow))
        }
    }

    @Test
    fun `bool_and and bool_or each refuse a run-end-encoded column of non-booleans`() {
        RunEndEncodedVector(allocator, LongVector(allocator, true)).use { valuesVec ->
            valuesVec.writeRun(1L, 2)

            for (fold in BoolAgg.Fold.entries) {
                val ex = assertThrows<Incorrect>("bool_${fold.name.lowercase()}") { boolAggOf(fold, valuesVec, Mask.all(2)) }
                assertEquals(Keyword.intern("xtdb.group-by", "non-boolean-bool-agg-input"), ex.data.valAt(Keyword.intern("xtdb.error", "code")), "bool_${fold.name.lowercase()}")
            }
        }
    }

    @Test
    fun `bool_and and bool_or of a union column skip its undefined slots`() {
        DenseUnionVector(allocator).use { valuesVec ->
            valuesVec.writeObject(true)
            valuesVec.writeUndefined()
            valuesVec.writeObject(false)

            assertEquals(listOf(false, true), boolAggsOf(valuesVec, Mask.all(3)))
        }
    }
}
