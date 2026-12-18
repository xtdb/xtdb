package xtdb.operator.join

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.hash.MurmurHasher.combineHashCode
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertNotNull
import org.junit.jupiter.api.assertNull
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.api.query.IKeyFn.KeyFn.SNAKE_CASE_STRING
import xtdb.arrow.IntVector
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.test.AllocatorResolver
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.util.Hasher

@ExtendWith(AllocatorResolver::class)
class BuildSideTest {

    private fun BuildSide.candidates(hash: Int): List<Int> {
        val cursor = cursor().also { it.seek(hash) }
        return buildList { while (cursor.hasNext()) add(cursor.nextInt()) }
    }

    private fun RelationReader.idHash(al: BufferAllocator, idx: Int) =
        IntVector.open(al, false).use { out ->
            this["id"].hashTo(out, al, Hasher.Xx(), intArrayOf(idx))
            combineHashCode(0, out.getInt(0))
        }

    @Test
    fun testBuildSideWithDiskSpill(al: BufferAllocator) {
        val vecTypes = mapOf(
            "id" to maybe(I32),
            "name" to maybe(VectorType.UTF8),
            "value" to maybe(I32)
        )

        val john = mapOf("id" to 1, "name" to "John", "value" to 100)
        val jane = mapOf("id" to 2, "name" to "Jane", "value" to 200)
        val bob = mapOf("id" to 3, "name" to "Bob", "value" to 300)

        val rows = listOf(john, jane, bob)

        val partOneRows = listOf(bob, bob, bob)
        val partTwoRows = listOf(john, jane, john, jane, john, jane)

        Relation.openFromRows(al, rows).use { rel ->
            // without nil row
            BuildSide(
                al, vecTypes, listOf("id"),
                trackUnmatchedIdxs = false,
                withNilRow = false,
                inMemoryThreshold = 5
            ).use { buildSide ->
                buildSide.append(rel)
                buildSide.append(rel)
                buildSide.append(rel)

                buildSide.end()

                assertNotNull(buildSide.spill)

                assertEquals(4, buildSide.partCount)
                buildSide.loadPart(0)
                buildSide.dataRel.let { rel ->
                    assertEquals(3, rel.rowCount)
                    assertEquals(partOneRows, rel.toMaps(SNAKE_CASE_STRING))

                    val bobHash = rel.idHash(al, 0)
                    assertEquals(listOf(0, 1, 2), buildSide.candidates(bobHash).sorted())
                }

                buildSide.loadPart(1)
                buildSide.dataRel.let { rel ->
                    assertEquals(6, rel.rowCount)
                    assertEquals(partTwoRows, rel.toMaps(SNAKE_CASE_STRING))

                    val johnHash = rel.idHash(al, 0)
                    assertEquals(listOf(0, 2, 4), buildSide.candidates(johnHash).sorted())
                }

                buildSide.loadPart(2)
                assertEquals(0, buildSide.dataRel.rowCount)

                buildSide.loadPart(3)
                assertEquals(0, buildSide.dataRel.rowCount)
            }

            // with nil row
            BuildSide(
                al, vecTypes, listOf("id"),
                trackUnmatchedIdxs = false,
                withNilRow = true,
                inMemoryThreshold = 5
            ).use { buildSide ->
                buildSide.append(rel)
                buildSide.append(rel)
                buildSide.append(rel)

                buildSide.end()

                assertNotNull(buildSide.spill)

                assertEquals(4, buildSide.partCount)

                buildSide.loadPart(0)
                buildSide.dataRel.let { rel ->
                    assertEquals(4, rel.rowCount)

                    assertEquals(partOneRows + emptyMap(), rel.toMaps(SNAKE_CASE_STRING))
                }

                buildSide.loadPart(1)
                buildSide.dataRel.let { rel ->
                    assertEquals(7, rel.rowCount)

                    assertEquals(partTwoRows + emptyMap(), rel.toMaps(SNAKE_CASE_STRING))
                }

                buildSide.loadPart(2)
                assertEquals(1, buildSide.dataRel.rowCount)

                buildSide.loadPart(3)
                assertEquals(1, buildSide.dataRel.rowCount)
            }
        }
    }

    @Test
    fun testBuildSideWithoutDiskSpill(al: BufferAllocator) {
        val vecTypes = mapOf(
            "id" to maybe(I32),
            "name" to maybe(VectorType.UTF8),
            "value" to maybe(I32)
        )

        val rows = listOf(
            mapOf("id" to 1, "name" to "John", "value" to 100),
            mapOf("id" to 2, "name" to "Jane", "value" to 200),
            mapOf("id" to 3, "name" to "Bob", "value" to 300)
        )

        Relation(al, vecTypes).use { rel ->
            rel.writeRows(*rows.toTypedArray())

            BuildSide(
                al, vecTypes, listOf("id"),
                trackUnmatchedIdxs = false,
                withNilRow = false,
                inMemoryThreshold = 5
            ).use { buildSide ->
                buildSide.append(rel)

                buildSide.end()

                assertNull(buildSide.spill)

                val builtRelation = buildSide.dataRel

                assertEquals(3, builtRelation.rowCount)

                assertEquals(rows, builtRelation.toMaps(SNAKE_CASE_STRING))
            }
        }
    }

    @Test
    fun testProbeFilteredBuildSideWithNilRow(al: BufferAllocator) {
        val vecTypes = mapOf("id" to maybe(I32))
        val rowCount = 2000

        Relation(al, vecTypes).use { rel ->
            rel.writeRows(*Array(rowCount + 100) { mapOf("id" to it) })
            val hashes = List(rel.rowCount) { rel.idHash(al, it) }

            BuildSide(al, vecTypes, listOf("id"), trackUnmatchedIdxs = false, withNilRow = true).use { buildSide ->
                buildSide.append(rel.select(IntArray(rowCount) { it }))
                buildSide.end()

                assertNotNull(requireNotNull(buildSide.buildMap).probeFilter)
                assertEquals(rowCount, buildSide.nullRowIdx)

                hashes.forEachIndexed { idx, hash ->
                    assertEquals(if (idx < rowCount) listOf(idx) else emptyList(), buildSide.candidates(hash), "id $idx")
                }
            }
        }
    }
}
