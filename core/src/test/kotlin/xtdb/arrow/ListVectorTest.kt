package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.VectorUnloader
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.arrow.VectorType.Companion.listTypeOf
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.arrow.VectorType.Companion.fromLegs

class ListVectorTest {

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
    fun `a slice appends after the lists it already holds`() {
        ListVector(allocator, false, NullVector()).use { listVec ->
            listVec.writeObject(listOf(1, 2))
            listVec.writeObject(listOf(3))

            listVec.openSlice(allocator).use { slice ->
                slice.writeObject(listOf(4, 5))

                assertEquals(listOf(listOf(1, 2), listOf(3), listOf(4, 5)), slice.asList)
            }

            assertEquals(listOf(listOf(1, 2), listOf(3)), listVec.asList, "the vector it was taken from is unchanged")
        }
    }

    @Test
    fun `promotes el-vector`() {
        ListVector(allocator, false, NullVector()).use { listVec ->
            listVec.writeObject(listOf(1, 2, 3))
            listVec.writeObject(listOf(4, 5, "6"))
            assertEquals(listOf(listOf(1, 2, 3), listOf(4, 5, "6")), listVec.asList)

            assertEquals(
                "list" ofType listTypeOf(fromLegs(VectorType.I32, VectorType.UTF8)),
                listVec.toField("list")
            )
        }
    }

    @Test
    fun `promotes el-vector with a null already written`() {
        ListVector(allocator, false, NullVector()).use { listVec ->
            listVec.writeObject(listOf(null))
            listVec.writeObject(listOf(1, 2, 3))

            assertEquals(listOf(listOf(null), listOf(1, 2, 3)), listVec.asList)
        }
    }

    // xtdb.expression's list comparisons emit a read that faults on a bottom element type, relying on
    // this to keep their `.size` gate exact - so promotion here is not a local change (#5948).
    @Test
    fun `a bottom el-type and a non-empty list cannot coexist`() {
        ListVector(allocator, false, NullVector(false)).use { listVec ->
            listVec.writeObject(emptyList<Any>())
            assertEquals(listTypeOf(VectorType.Nothing), listVec.type)

            listVec.writeObject(listOf(1))
            assertEquals(listTypeOf(VectorType.I32), listVec.type, "the first element promotes it")
        }
    }

    @Test
    fun `an empty list's batch survives Arrow's unloader without moving the shared empty buffer`() {
        Relation(allocator, linkedMapOf<String, Vector>("l" to ListVector(allocator, false, NullVector())), 0).use { rel ->
            rel.openAsRoot(allocator).use { root ->
                VectorUnloader(root).recordBatch.use { rb -> rb.buffers.forEach { it.nioBuffer() } }
            }
        }

        assertEquals(0, allocator.empty.writerIndex())
    }

    @Test
    fun `an empty map's batch survives Arrow's unloader without moving the shared empty buffer`() {
        val entries = StructVector(allocator, false, linkedMapOf("key" to IntVector.open(allocator, false), "value" to Utf8Vector(allocator, true)))
        val map = MapVector(ListVector(allocator, false, entries), false)

        Relation(allocator, linkedMapOf<String, Vector>("m" to map), 0).use { rel ->
            rel.openAsRoot(allocator).use { root ->
                VectorUnloader(root).recordBatch.use { rb -> rb.buffers.forEach { it.nioBuffer() } }
            }
        }

        assertEquals(0, allocator.empty.writerIndex())
    }

    @Test
    fun `an empty list leg's batch survives Arrow's unloader without moving the shared empty buffer`() {
        Relation.openFromRows(allocator, listOf(mapOf("l" to listOf(1L), "u" to listOf("a")), mapOf("u" to 1L))).use { rel ->
            Relation(allocator, rel.schema).use { empty ->
                for (r in listOf(empty, rel)) {
                    r.openAsRoot(allocator).use { root ->
                        VectorUnloader(root).recordBatch.use { rb -> rb.buffers.forEach { it.nioBuffer() } }
                    }
                }
            }
        }

        assertEquals(0, allocator.empty.writerIndex())
    }
}
