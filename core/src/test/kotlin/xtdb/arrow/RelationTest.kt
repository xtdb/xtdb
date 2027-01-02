package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.api.query.IKeyFn.KeyFn.SNAKE_CASE_STRING
import xtdb.arrow.Relation.Companion.loader
import xtdb.kw
import xtdb.arrow.VectorType.Companion.asUnionFieldOf
import xtdb.arrow.VectorType.Companion.listTypeOf
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.ofType
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.nio.channels.ClosedByInterruptException
import java.nio.channels.SeekableByteChannel

class RelationTest {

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
    fun testScalarRoundTrip() {
        val buf = ByteArrayOutputStream()

        IntVector.open(allocator, false).use { i32 ->
            Utf8Vector(allocator, true).use { utf8 ->
                val rel = Relation(allocator, linkedMapOf<String, Vector>("i32" to i32, "utf8" to utf8), 0)

                rel.startUnload(Channels.newChannel(buf))
                    .use { unloader ->
                        i32.writeInt(1)
                        utf8.writeObject("Hello")
                        rel.endRow()
                        i32.writeInt(2)
                        utf8.writeNull()
                        rel.endRow()

                        unloader.writePage()
                        rel.clear()

                        i32.writeInt(3)
                        utf8.writeObject("world!")
                        rel.endRow()

                        unloader.writePage()

                        unloader.end()
                    }
            }
        }

        loader(allocator, buf.toByteArray().asChannel).use { loader ->
            assertEquals(2, loader.pageCount)

            Relation(allocator, loader.schema).use { rel ->
                val i32 = rel["i32"]
                val utf8 = rel["utf8"]

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(1, i32.getInt(0))
                assertEquals("Hello", utf8.getObject(0))
                assertEquals(2, i32.getInt(1))
                assertTrue(utf8.isNull(1))

                loader.loadPage(1, rel)

                assertEquals(1, rel.rowCount)
                assertEquals(3, i32.getInt(0))
                assertEquals("world!", utf8.getObject(0))

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(1, i32.getInt(0))
                assertEquals("Hello", utf8.getObject(0))
                assertEquals(2, i32.getInt(1))
                assertTrue(utf8.isNull(1))
            }
        }
    }

    @Test
    fun testListRoundTrip() {
        val buf = ByteArrayOutputStream()

        val elVector = IntVector.open(allocator, true)

        val list0 = listOf(1, 4, null, 12)
        val list1 = listOf(8)
        val list2 = listOf(1, 0, -1, null)

        ListVector(allocator, false, elVector).use { listVec ->
            val rel = Relation(allocator, linkedMapOf<String, Vector>("list" to listVec), 0)

            rel.startUnload(Channels.newChannel(buf))
                .use { unloader ->
                    listVec.writeObject(list0)
                    rel.endRow()
                    listVec.writeObject(list1)
                    rel.endRow()

                    unloader.writePage()
                    rel.clear()

                    listVec.writeObject(list2)
                    rel.endRow()

                    unloader.writePage()

                    unloader.end()
                }
        }

        loader(allocator, buf.toByteArray().asChannel).use { loader ->
            assertEquals(2, loader.pageCount)

            Relation(allocator, loader.schema).use { rel ->
                val listVec = rel["list"]

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(list0, listVec.getObject(0))
                assertEquals(list1, listVec.getObject(1))

                loader.loadPage(1, rel)

                assertEquals(1, rel.rowCount)
                assertEquals(list2, listVec.getObject(0))

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(list0, listVec.getObject(0))
                assertEquals(list1, listVec.getObject(1))
            }
        }
    }

    @Test
    fun testDuvRoundTrip() {
        val duv = DenseUnionVector(
            allocator,
            listOf("i32", "utf8"),
            listOf(
                IntVector.open(allocator, false),
                Utf8Vector(allocator, true)
            )
        )

        val i32Leg = duv.legFor("i32")
        val utf8Leg = duv.legFor("utf8")

        i32Leg.vector.writeInt(12)
        i32Leg.endLeg()
        utf8Leg.vector.writeObject("hello")
        utf8Leg.endLeg()
        utf8Leg.vector.writeObject("world!")
        utf8Leg.endLeg()
        i32Leg.vector.writeInt(34)
        i32Leg.endLeg()
        utf8Leg.vector.writeNull()
        utf8Leg.endLeg()

        val duvValues = listOf(12, "hello", "world!", 34, null)

        assertEquals(duvValues, duv.asList)

        val buf = ByteArrayOutputStream()

        Relation(allocator, linkedMapOf<String, Vector>("duv" to duv), duv.valueCount).use { rel ->
            rel.startUnload(Channels.newChannel(buf)).use { unloader ->
                unloader.writePage()
                unloader.end()
            }
        }

        loader(allocator, buf.toByteArray().asChannel).use { loader ->
            loader.loadPage(0, allocator).use { rel ->
                assertEquals(duvValues, rel["duv"].asList)
            }
        }
    }

    @Test
    fun `a page read that fails mid-channel releases its buffer`() {
        val buf = ByteArrayOutputStream()

        IntVector.open(allocator, false).use { i32 ->
            val rel = Relation(allocator, linkedMapOf<String, Vector>("i32" to i32), 0)
            rel.startUnload(Channels.newChannel(buf)).use { unloader ->
                i32.writeInt(1)
                rel.endRow()
                unloader.writePage()
                unloader.end()
            }
        }

        val inner = buf.toByteArray().asChannel
        var interrupted = false
        val ch = object : SeekableByteChannel by inner {
            override fun read(dst: ByteBuffer): Int =
                if (interrupted) throw ClosedByInterruptException() else inner.read(dst)
        }

        loader(allocator, ch).use { loader ->
            interrupted = true
            Relation(allocator, loader.schema).use { rel ->
                assertThrows<ClosedByInterruptException> { loader.loadPage(0, rel) }
            }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `a page read that hits the end of the channel fails, and releases its buffer`() {
        val inner = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(mapOf("i32" to 1))
            rel.asArrowFile.asChannel
        }

        var ended = false
        val ch = object : SeekableByteChannel by inner {
            override fun read(dst: ByteBuffer): Int = if (ended) -1 else inner.read(dst)
        }

        ArrowFileLoader.openFromChannel(allocator, ch).use { loader ->
            ended = true
            assertThrows<IOException> { loader.openPage(0) }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun `fromRecordBatch releases the buffers it loaded when the load throws`() {
        val bytes = Relation(allocator, "i32" ofType VectorType.I32, "i64" ofType VectorType.I64).use { rel ->
            rel.writeRows(mapOf("i32" to 1, "i64" to 2L))
            rel.asArrowFile
        }

        ArrowFileLoader.openFromChannel(allocator, bytes.asChannel).use { loader ->
            loader.openPage(0).use { rb ->
                val i32Only = schema("i32" ofType VectorType.I32)
                assertThrows<IllegalArgumentException> { Relation.fromRecordBatch(allocator, i32Only, rb) }
            }
        }

        assertEquals(0, allocator.allocatedMemory)
    }

    @Test
    fun testStreamRoundTrip() {
        val row1 = mapOf("i32" to 4)
        val row2 = mapOf("i32" to 8)

        val bytes = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(row1, row2)
            rel.asArrowStream
        }

        val rows = Relation.StreamLoader(allocator, bytes.asChannel).use { loader ->
            Relation(allocator, loader.schema).use { rel ->
                assertTrue(loader.loadNextPage(rel))

                rel.toMaps(SNAKE_CASE_STRING)
                    .also {
                        assertFalse(loader.loadNextPage(rel))
                    }
            }
        }

        assertEquals(listOf(row1, row2), rows)
    }

    @Test
    fun testPromotion() {
        Relation(allocator).use { rel ->
            val intVec = rel.vectorFor("foo", I32_TYPE, false)
            intVec.writeInt(32)
            rel.endRow()

            assertEquals(listOf(mapOf("foo".kw to 32)), rel.asMaps)

            val strVec = rel.vectorFor("bar", UTF8_TYPE, false)
            strVec.writeObject("hello")
            rel.endRow()

            assertEquals(
                schema("foo" ofType maybe(VectorType.I32), "bar" ofType maybe(VectorType.UTF8)),
                rel.schema
            )

            assertEquals(
                listOf(
                    mapOf("foo".kw to 32),
                    mapOf("bar".kw to "hello")
                ),
                rel.asMaps
            )
        }
    }

    @Test
    fun testWriteRows() {
        val rows = listOf(
            mapOf("foo" to 32),
            mapOf("foo" to 64, "bar" to "hello"),
            mapOf("bar" to listOf("a", "promotion"))
        )
        Relation.openFromRows(allocator, rows).use { rel ->
            assertEquals(
                schema(
                    "foo" ofType maybe(VectorType.I32),
                    "bar".asUnionFieldOf(
                        "utf8" to maybe(VectorType.UTF8),
                        "list" to listTypeOf(VectorType.UTF8)
                    )
                ),
                rel.schema
            )

            assertEquals(rows, rel.toMaps(SNAKE_CASE_STRING))
        }
    }

    // xtdb.expression emits a read that faults on a bottom-typed column, relying on this to keep it
    // unreachable - so a change to this padding is not a local change (#5948).
    @Test
    fun `endRows takes a short column off the lattice bottom`() {
        Relation(allocator, linkedMapOf<String, Vector>("a" to NullVector(false)), 0).use { rel ->
            assertEquals(VectorType.Nothing, rel["a"].type)

            rel.endRows(1)
            assertEquals(VectorType.Null, rel["a"].type, "padding writes a real null")
        }
    }
}
