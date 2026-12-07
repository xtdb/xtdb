package xtdb.operator.join

import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.IntVector
import xtdb.operator.join.BuildSideMap.Companion.hashBits
import xtdb.test.AllocatorResolver
import kotlin.random.Random

@ExtendWith(AllocatorResolver::class)
class BuildSideMapTest {

    @Test
    fun testHashBits() {
        assertEquals(0, hashBits(0))
        assertEquals(1, hashBits(1))
        assertEquals(6, hashBits(20))
        assertEquals(8, hashBits(100))
        assertEquals(15, hashBits(10000))
        assertEquals(32, hashBits(Int.MAX_VALUE))
    }

    private fun BuildSideMap.candidates(hash: Int): List<Int> {
        val cursor = Cursor().also { it.seek(hash) }
        return buildList { while (cursor.hasNext()) add(cursor.nextInt()) }
    }

    @Test
    fun testCursorHasNoCandidatesUntilSought(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(0)

            BuildSideMap.from(al, hashCol, 0).use { map ->
                val cursor = map.Cursor()
                assertFalse(cursor.hasNext())

                cursor.seek(0)
                assertTrue(cursor.hasNext())
                assertTrue(cursor.hasNext(), "hasNext doesn't consume a row")
                assertEquals(0, cursor.nextInt())
                assertFalse(cursor.hasNext())
                assertThrows<NoSuchElementException> { cursor.nextInt() }
            }
        }
    }

    @Test
    fun testBasicPutAndGet(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(100)
            hashCol.writeInt(200)
            hashCol.writeInt(300)
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0), map.candidates(100))
                assertEquals(listOf(1), map.candidates(200))
                assertEquals(listOf(2), map.candidates(300))
            }
        }
    }

    @Test
    fun testNonExistentHash(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(100)
            hashCol.writeInt(200)
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertTrue(map.candidates(999).isEmpty())
            }
        }
    }

    @Test
    fun testCollisionHandling(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            val sameHash = 12345
            hashCol.writeInt(sameHash)
            hashCol.writeInt(sameHash)
            hashCol.writeInt(sameHash)
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0, 1, 2), map.candidates(sameHash).sorted())
            }
        }
    }

    @Test
    fun testEmptyMap(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertTrue(map.candidates(100).isEmpty())
            }
        }
    }

    @Test
    fun testSingleElement(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(42)
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0), map.candidates(42))
                assertTrue(map.candidates(99).isEmpty())
            }
        }
    }

    @Test
    fun testLargeDataset(al: BufferAllocator) {
        val size = 1000
        IntVector.open(al, false).use { hashCol ->
            repeat(size) { i -> hashCol.writeInt(i * 7) }
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(50), map.candidates(350))
                assertEquals(listOf(100), map.candidates(700))
                assertTrue(map.candidates(1).isEmpty())
            }
        }
    }

    @Test
    fun testQuadraticProbing(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            repeat(20) { i -> hashCol.writeInt(i) }
            
            BuildSideMap.from(al, hashCol, 0, 0.5).use { map ->
                repeat(20) { i ->
                    assertEquals(listOf(i), map.candidates(i), "Failed to find element $i")
                }
            }
        }
    }

    @Test
    fun testZeroHash(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(0)
            hashCol.writeInt(100)
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0), map.candidates(0))
            }
        }
    }

    @Test
    fun testNegativeHashes(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(-100)
            hashCol.writeInt(-200)
            hashCol.writeInt(Int.MIN_VALUE)
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0), map.candidates(-100))
                assertEquals(listOf(1), map.candidates(-200))
                assertEquals(listOf(2), map.candidates(Int.MIN_VALUE))
            }
        }
    }

    @Test
    fun testMaxIntHash(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(Int.MAX_VALUE)
            hashCol.writeInt(Int.MAX_VALUE - 1)
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0), map.candidates(Int.MAX_VALUE))
                assertEquals(listOf(1), map.candidates(Int.MAX_VALUE - 1))
            }
        }
    }

    @Test
    fun testMixedCollisionsAndUniqueHashes(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(1000)  // unique
            hashCol.writeInt(2000)  // collision group
            hashCol.writeInt(2000)  // collision group
            hashCol.writeInt(3000)  // unique
            hashCol.writeInt(2000)  // collision group
            
            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0), map.candidates(1000))
                assertEquals(listOf(1, 2, 4), map.candidates(2000).sorted())
                assertEquals(listOf(3), map.candidates(3000))
                assertTrue(map.candidates(9999).isEmpty())
            }
        }
    }

    @Test
    fun testFindValueAndRemoveOnMatch(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(1000)  // unique
            hashCol.writeInt(2000)  // collision group
            hashCol.writeInt(2000)  // collision group
            hashCol.writeInt(3000)  // unique
            hashCol.writeInt(2000)  // collision group

            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(0, map.findValue(1000, {_ -> 1}, false))
                assertEquals(2, map.findValue(2000, {idx -> if (idx == 2) 1 else -1}, true))
                assertEquals(-1, map.findValue(2000, {idx -> if (idx == 2) 1 else -1}, true))
                assertEquals(1, map.findValue(2000, {idx -> if (idx == 1) 1 else -1}, true))
                assertEquals(4, map.findValue(2000, {idx -> if (idx == 4) 1 else -1}, true))
                assertEquals(3, map.findValue(3000, {idx -> if (idx == 3) 1 else -1}, true))
            }
        }
    }

    @Test
    fun testQuadraticProbingCycles(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            hashCol.writeInt(0)
            hashCol.writeInt(0)

            BuildSideMap.from(al, hashCol, 0).use { map ->
                assertEquals(listOf(0, 1), map.candidates(0))
            }
        }
    }

    private fun partHashes(partBits: Int, partIdx: Int, count: Int) =
        List(count) { i -> (i * 0x9E3779B1.toInt()) shl partBits or partIdx }

    @Test
    fun testShiftedPutAndGet(al: BufferAllocator) {
        val hashes = partHashes(4, 5, 1000)

        IntVector.open(al, false).use { hashCol ->
            hashes.forEach { hashCol.writeInt(it) }

            BuildSideMap.from(al, hashCol, 4).use { map ->
                hashes.forEachIndexed { idx, hash ->
                    assertEquals(listOf(idx), map.candidates(hash), "hash $hash")
                    assertEquals(idx, map.findValue(hash, { 1 }, false), "hash $hash")
                }
            }
        }
    }

    @Test
    fun testShiftedMiss(al: BufferAllocator) {
        IntVector.open(al, false).use { hashCol ->
            partHashes(4, 5, 100).forEach { hashCol.writeInt(it) }

            BuildSideMap.from(al, hashCol, 4).use { map ->
                partHashes(4, 5, 200).drop(100).forEach { hash ->
                    assertTrue(map.candidates(hash).isEmpty(), "hash $hash")
                    assertEquals(-1, map.findValue(hash, { 1 }, false), "hash $hash")
                }
            }
        }
    }

    @Test
    fun testShiftedCollisionsAndRemoveOnMatch(al: BufferAllocator) {
        val (unique, shared) = partHashes(4, 5, 2)

        IntVector.open(al, false).use { hashCol ->
            listOf(shared, unique, shared, shared).forEach { hashCol.writeInt(it) }

            BuildSideMap.from(al, hashCol, 4).use { map ->
                assertEquals(listOf(0, 2, 3), map.candidates(shared).sorted())
                assertEquals(listOf(1), map.candidates(unique))

                assertEquals(2, map.findValue(shared, { idx -> if (idx == 2) 1 else -1 }, true))
                assertEquals(-1, map.findValue(shared, { idx -> if (idx == 2) 1 else -1 }, true))
                assertEquals(0, map.findValue(shared, { idx -> if (idx == 0) 1 else -1 }, true))
                assertEquals(3, map.findValue(shared, { idx -> if (idx == 3) 1 else -1 }, true))
                assertEquals(1, map.findValue(unique, { 1 }, true))
            }
        }
    }

    private fun randomHashes(count: Int, seed: Long) = Random(seed).let { rnd -> List(count) { rnd.nextInt() } }

    private fun IntVector.writeAll(hashes: List<Int>) = apply { hashes.forEach { writeInt(it) } }

    @Test
    fun testProbeFilterOnlyForMapsOfAtLeast4096Slots(al: BufferAllocator) {
        IntVector.open(al, false).writeAll(randomHashes(1228, 0)).use { hashCol ->
            BuildSideMap.from(al, hashCol, 0).use { map -> assertNull(map.probeFilter, "2048-slot map") }
        }

        IntVector.open(al, false).writeAll(randomHashes(1229, 0)).use { hashCol ->
            BuildSideMap.from(al, hashCol, 0).use { map -> assertNotNull(map.probeFilter, "4096-slot map") }
        }
    }

    private fun assertFiltered(al: BufferAllocator, hashShift: Int, present: List<Int>, absent: List<Int>) {
        IntVector.open(al, false).writeAll(present).use { hashCol ->
            BuildSideMap.from(al, hashCol, hashShift).use { map ->
                val filter = requireNotNull(map.probeFilter)

                present.forEachIndexed { idx, hash ->
                    assertTrue(idx in map.candidates(hash), "hash $hash")
                    assertEquals(idx, map.findValue(hash, { if (it == idx) 1 else -1 }, false), "hash $hash")
                }

                absent.forEach { hash ->
                    assertTrue(map.candidates(hash).isEmpty(), "hash $hash")
                    assertEquals(-1, map.findValue(hash, { 1 }, false), "hash $hash")
                }

                val passed = absent.count { filter.mayContain(it) }
                assertTrue(passed < absent.size / 40, "$passed of ${absent.size} absent hashes passed the filter")
            }
        }
    }

    @Test
    fun testProbeFilterKeepsEveryBuildHash(al: BufferAllocator) {
        val hashes = randomHashes(20_000, 1)
        val present = hashes.take(10_000)
        assertFiltered(al, 0, present, hashes.drop(10_000) - present.toSet())
    }

    @Test
    fun testProbeFilterOnPartitionedHashes(al: BufferAllocator) {
        val hashes = partHashes(4, 5, 20_000)
        assertFiltered(al, 4, hashes.take(10_000), hashes.drop(10_000))
    }
}
