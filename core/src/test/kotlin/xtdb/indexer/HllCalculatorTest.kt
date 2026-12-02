package xtdb.indexer

import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.STRUCT_TYPE
import xtdb.arrow.VectorType.Companion.I64
import xtdb.test.AllocatorResolver
import xtdb.trie.ColumnName
import xtdb.util.HLL
import xtdb.util.Hasher
import xtdb.util.add
import xtdb.util.createHLL

@ExtendWith(AllocatorResolver::class)
class HllCalculatorTest {

    private fun perRowHlls(op: DenseUnionVector): Map<ColumnName, HLL> {
        val putRdr = op.legForOrNull("put")?.vector ?: return emptyMap()
        return putRdr.fieldNames.orEmpty().associateWith { col ->
            val rdr = putRdr.fieldVector(col)
            createHLL().also { hll ->
                for (i in 0 until op.valueCount) {
                    if (op.getLeg(i) != "put") continue
                    val putIdx = op.getLegOffset(i)
                    if (!rdr.isNull(putIdx)) hll.add(rdr, putIdx)
                }
            }
        }
    }

    @Test
    fun `hlls match the per-row hlls over interleaved puts, deletes, erases, nulls and a backfilled column`(al: BufferAllocator) {
        val zeroHashDouble = Double.fromBits(0x00000000_DC9C212BL)

        DenseUnionVector(al).use { op ->
            val put = op.legFor("put", STRUCT_TYPE, false)
            val delete = op.legFor("delete", STRUCT_TYPE, true)
            val erase = op.legFor("erase", STRUCT_TYPE, true)

            for (i in 0 until 300) {
                val leg = when (i % 7) {
                    3 -> delete.also { it.vector.writeObject(mapOf("x" to i.toLong())) }
                    5 -> erase.also { it.vector.writeObject(mapOf("x" to i.toLong())) }
                    else -> put.also {
                        it.vector.writeObject(
                            buildMap {
                                put("a", if (i == 1) zeroHashDouble else i.toDouble())
                                put("b", if (i % 4 == 0) null else "s${i % 11}")
                                if (i >= 150) put("c", i.toDouble())
                            }
                        )
                    }
                }
                leg.endLeg()
            }

            assertEquals(0, put.vector.fieldVector("a").hashCode(1, Hasher.Xx()), "a non-null value hashing to the null hash")

            val hlls = computeHlls(al, op)
            assertEquals(setOf("a", "b", "c"), hlls.keys)
            assertEquals(perRowHlls(op), hlls)
        }
    }

    @Test
    fun `hlls match the per-row hlls over a mixed-type column with null and absent rows`(al: BufferAllocator) {
        DenseUnionVector(al).use { op ->
            val put = op.legFor("put", STRUCT_TYPE, false)
            val delete = op.legFor("delete", STRUCT_TYPE, true)

            for (i in 0 until 60) {
                val leg = when {
                    i % 5 == 2 -> delete.also { it.vector.writeObject(mapOf("x" to i.toLong())) }
                    i % 5 == 4 -> put.also {
                        it.vector.fieldVector("m").writeUndefined()
                        it.vector.writeObject(mapOf("a" to i.toDouble()))
                    }

                    else -> put.also {
                        it.vector.writeObject(
                            mapOf(
                                "a" to i.toDouble(),
                                "m" to when (i % 3) {
                                    0 -> i.toLong()
                                    1 -> "s$i"
                                    else -> null
                                }
                            )
                        )
                    }
                }
                leg.endLeg()
            }

            val m = put.vector.fieldVector("m") as DenseUnionVector
            assertEquals(-1, m.getTypeId(op.getLegOffset(4)).toInt(), "an absent row in the mixed-type column")

            assertEquals(perRowHlls(op), computeHlls(al, op))
        }
    }

    @Test
    fun `a relation without put rows has an empty hll per put column`(al: BufferAllocator) {
        DenseUnionVector(al).use { op ->
            op.legFor("put", STRUCT_TYPE, false).vector.fieldVector("a", I64.arrowType, true)
            val delete = op.legFor("delete", STRUCT_TYPE, true)
            repeat(5) {
                delete.vector.writeObject(mapOf("x" to it.toLong()))
                delete.endLeg()
            }

            assertEquals(perRowHlls(op), computeHlls(al, op))
            assertEquals(mapOf("a" to createHLL()), computeHlls(al, op))
        }
    }

    @Test
    fun `a union without a put leg has no hlls`(al: BufferAllocator) {
        DenseUnionVector(al).use { op ->
            val delete = op.legFor("delete", STRUCT_TYPE, true)
            delete.vector.writeObject(mapOf("x" to 1L))
            delete.endLeg()

            assertEquals(emptyMap<ColumnName, HLL>(), computeHlls(al, op))
        }
    }
}
