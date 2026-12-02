package xtdb.arrow

import clojure.lang.RT
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.types.pojo.Field
import org.apache.arrow.vector.types.pojo.FieldType
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.arrow.I32_TYPE
import xtdb.arrow.Relation.Companion.loader
import xtdb.arrow.UTF8_TYPE
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.asStructOf
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.arrow.VectorType.Companion.structOf
import io.kotest.matchers.shouldBe
import io.kotest.property.Arb
import io.kotest.property.arbitrary.*
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import java.io.ByteArrayOutputStream
import java.nio.channels.Channels

class StructVectorTest {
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
    fun `a struct's fields are looked up by name in Kotlin, not through Clojure's get`() {
        StructVector(allocator, false).use { struct ->
            struct.writeObject(mapOf("a" to 1L))

            assertSame(struct.fieldVector("a"), struct["a"])
            assertNull(RT.get(struct, "a"))
        }
    }

    @Test
    fun structVectorValues() {
        val children = linkedMapOf<String, Vector>(
            "i32" to IntVector.open(allocator, false),
            "utf8" to Utf8Vector(allocator, true)
        )

        val m1 = mapOf("i32" to 4, "utf8" to "Hello")
        val m2 = mapOf("i32" to 8)
        val m3 = mapOf("i32" to 12, "utf8" to "world!")

        StructVector(allocator, true, children).use { structVec ->
            structVec.writeObject(m1)
            structVec.writeObject(m2)
            structVec.writeObject(m3)

            assertEquals(listOf(m1, m2, m3), structVec.asList)
        }
    }

    @Test
    fun useNestedWriters() {
        val children = linkedMapOf<String, Vector>(
            "i32" to IntVector.open(allocator, false),
            "utf8" to Utf8Vector(allocator, true)
        )

        StructVector(allocator, false, children).use { structVec ->
            val i32Writer = structVec.fieldVector("i32")
            val utf8Writer = structVec.fieldVector("utf8")

            i32Writer.writeInt(4)
            utf8Writer.writeObject("Hello")
            structVec.endStruct()

            i32Writer.writeInt(8)
            structVec.endStruct()

            i32Writer.writeInt(12)
            utf8Writer.writeObject("world!")
            structVec.endStruct()

            assertEquals(
                listOf(
                    mapOf("i32" to 4, "utf8" to "Hello"),
                    mapOf("i32" to 8),
                    mapOf("i32" to 12, "utf8" to "world!")
                ),
                structVec.asList
            )
        }
    }

    @Test
    fun createsMissingVectors() {
        StructVector(allocator, false).use { structVec ->
            val i32Writer = structVec.fieldVector("i32", I32_TYPE, false)

            i32Writer.writeInt(4)
            structVec.endStruct()

            val utf8Writer = structVec.fieldVector("utf8", UTF8_TYPE, false)

            i32Writer.writeInt(8)
            utf8Writer.writeObject("Hello")
            structVec.endStruct()

            i32Writer.writeInt(12)
            utf8Writer.writeObject("world!")
            structVec.endStruct()

            assertEquals(
                listOf(
                    mapOf("i32" to 4),
                    mapOf("i32" to 8, "utf8" to "Hello"),
                    mapOf("i32" to 12, "utf8" to "world!")
                ),
                structVec.asList
            )
        }

    }

    @Test
    fun roundTripsThroughFile() {
        val m1 = mapOf("i32" to 4, "utf8" to "Hello")
        val m2 = mapOf("i32" to 8)
        val m3 = mapOf("i32" to 12, "utf8" to "world!")

        val buf = ByteArrayOutputStream()

        val children = linkedMapOf<String, Vector>(
            "i32" to IntVector.open(allocator, false),
            "utf8" to Utf8Vector(allocator, true)
        )

        StructVector(allocator, false, children).use { structVec ->
            val rel = Relation(allocator, linkedMapOf<String, Vector>("struct" to structVec), 0)

            rel.startUnload(Channels.newChannel(buf))
                .use { unloader ->
                    structVec.writeObject(m1)
                    rel.endRow()
                    structVec.writeObject(m2)
                    rel.endRow()

                    unloader.writePage()
                    rel.clear()

                    structVec.writeObject(m3)
                    rel.endRow()

                    unloader.writePage()

                    unloader.end()
                }
        }

        loader(allocator, buf.toByteArray().asChannel).use { loader ->
            Relation(allocator, loader.schema).use { rel ->
                val structVec = rel["struct"]

                assertEquals(2, loader.pageCount)

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(m1, structVec.getObject(0))
                assertEquals(m2, structVec.getObject(1))

                loader.loadPage(1, rel)

                assertEquals(1, rel.rowCount)
                assertEquals(m3, structVec.getObject(0))

                loader.loadPage(0, rel)

                assertEquals(2, rel.rowCount)
                assertEquals(m1, structVec.getObject(0))
                assertEquals(m2, structVec.getObject(1))
            }
        }
    }

    @Test
    fun `a struct's ensureCapacity makes its children's rows settable by index`() {
        StructVector(allocator, false, linkedMapOf<String, Vector>("i64" to LongVector(allocator, false))).use { structVec ->
            structVec.ensureCapacity(100)
            structVec.valueCount shouldBe 0

            val child = structVec.fieldVector("i64") as LongVector
            child.setLong(99, 42)
            child.valueCount = 100
            child.getLong(99) shouldBe 42L
        }
    }

    @Test
    fun `from null into struct vector`() {
        NullVector().use { nullVector ->
            nullVector.writeNull()
            nullVector.writeNull()
            nullVector.writeNull()

            StructVector(allocator, true,
                linkedMapOf(
                    "i32" to IntVector.open(allocator, false),
                    "utf8" to Utf8Vector(allocator, true)
                )).use { copy ->

                nullVector.rowCopier(copy).copyRange(0, 3)

                assertEquals(3, copy.valueCount)
                assertNull(copy.getObject(1))
            }
        }
    }

    @Test
    fun `use nested writers with DUV and nulls - 3946`() {
        val children = linkedMapOf(
            "i32" to IntVector.open(allocator, false),
            "duv" to DenseUnionVector(allocator, listOf("i32", "utf8"), listOf(
                IntVector.open(allocator, false),
                Utf8Vector(allocator, true)
            )))

        StructVector(allocator, false, children).use { structVec ->
            val i32Writer = structVec.fieldVector("i32")
            val duvWriter = structVec.fieldVector("duv")
            val nestedUtf8Writer = duvWriter.legFor("utf8").vector
            i32Writer.writeInt(1)
            nestedUtf8Writer.writeObject("one")
            structVec.endStruct()

            i32Writer.writeInt(2)
            structVec.endStruct()

            assertEquals(
                listOf(
                    mapOf("i32" to 1, "duv" to "one"),
                    mapOf("i32" to 2),
                ),
                structVec.asList
            )
        }
    }

    @Test
    fun `can add keys to a struct`() {
        StructVector(allocator, false).use { structVec ->
            val els = listOf(
                mapOf("i32" to 4),
                mapOf("i32" to 8, "utf8" to "Hello"),
                mapOf("utf8" to "World")
            )
            structVec.writeObject(els[0])
            structVec.writeObject(els[1])
            structVec.writeObject(els[2])

            assertEquals(els, structVec.asList)

            assertEquals(
                "struct" ofType structOf("i32" to maybe(I32), "utf8" to maybe(UTF8)),
                structVec.toField("struct")
            )
        }
    }

    @Test
    fun `writing null to struct doesn't make the underlying vectors nullable`() {
        StructVector(allocator, false).use { structVec ->
            structVec.writeObject(mapOf("i32" to 4, "utf8" to "Hello"))
            structVec.writeNull()

            assertEquals(
                listOf(mapOf("i32" to 4, "utf8" to "Hello"), null),
                structVec.asList
            )

            assertEquals(
                "struct" ofType maybe(structOf("i32" to I32, "utf8" to UTF8)),
                structVec.toField("struct")
            )
        }
    }

    @Test
    fun `promoting a struct key to a union`() {
        StructVector(allocator, false).use { structVec ->
            val els = listOf(mapOf("a" to 4), mapOf("a" to "Hello"))
                .onEach(structVec::writeObject)

            assertEquals(els, structVec.asList)

            assertEquals(
                Field("struct", FieldType(false, STRUCT, null), listOf(
                    Field("a", FieldType(false, UNION_TYPE, null), listOf(
                        Field("i32", FieldType(false, I32_TYPE, null), emptyList()),
                        Field("utf8", FieldType(false, UTF8_TYPE, null), emptyList())
                    ))
                )),
                structVec.toField("struct")
            )
        }
    }

    @Test
    fun `copy whole struct into empty struct`() {
        StructVector(allocator, true, linkedMapOf(
            "i32" to IntVector.open(allocator, false),
            "utf8" to Utf8Vector(allocator, true)
        )).use { src ->
            src.writeObject(mapOf("i32" to 1, "utf8" to "one"))
            src.writeNull()
            src.writeObject(mapOf("i32" to 3, "utf8" to "three"))

            StructVector(allocator, true, linkedMapOf(
                "i32" to IntVector.open(allocator, false),
                "utf8" to Utf8Vector(allocator, true)
            )).use { dest ->
                src.rowCopier(dest).copyRange(0, src.valueCount)

                assertEquals(src.valueCount, dest.valueCount)
                assertEquals(src.asList, dest.asList)
            }
        }
    }

    @Test
    fun `copy whole struct into struct with existing rows`() {
        StructVector(allocator, false, linkedMapOf(
            "i32" to IntVector.open(allocator, false),
            "utf8" to Utf8Vector(allocator, true)
        )).use { src ->
            src.writeObject(mapOf("i32" to 10, "utf8" to "ten"))
            src.writeObject(mapOf("i32" to 20, "utf8" to "twenty"))

            StructVector(allocator, false, linkedMapOf(
                "i32" to IntVector.open(allocator, false),
                "utf8" to Utf8Vector(allocator, true)
            )).use { dest ->
                dest.writeObject(mapOf("i32" to 1, "utf8" to "existing"))

                src.rowCopier(dest).copyRange(0, src.valueCount)

                assertEquals(3, dest.valueCount)
                assertEquals(
                    listOf(
                        mapOf("i32" to 1, "utf8" to "existing"),
                        mapOf("i32" to 10, "utf8" to "ten"),
                        mapOf("i32" to 20, "utf8" to "twenty")
                    ),
                    dest.asList
                )
            }
        }
    }

    @Test
    fun `copy partial range from struct`() {
        StructVector(allocator, true, linkedMapOf(
            "i32" to IntVector.open(allocator, false),
            "utf8" to Utf8Vector(allocator, true)
        )).use { src ->
            src.writeObject(mapOf("i32" to 1, "utf8" to "one"))
            src.writeObject(mapOf("i32" to 2, "utf8" to "two"))
            src.writeNull()
            src.writeObject(mapOf("i32" to 4, "utf8" to "four"))
            src.writeObject(mapOf("i32" to 5, "utf8" to "five"))

            StructVector(allocator, true, linkedMapOf(
                "i32" to IntVector.open(allocator, false),
                "utf8" to Utf8Vector(allocator, true)
            )).use { dest ->
                // Copy rows 1-3 (indices 1, 2, 3)
                src.rowCopier(dest).copyRange(1, 3)

                assertEquals(3, dest.valueCount)
                assertEquals(
                    listOf(
                        mapOf("i32" to 2, "utf8" to "two"),
                        null,
                        mapOf("i32" to 4, "utf8" to "four")
                    ),
                    dest.asList
                )
            }
        }
    }

    // xtdb.expression's struct comparisons emit a read that faults on a bottom-typed field, relying
    // on this to keep it unreachable - so relaxing the padding here is not a local change (#5948).
    @Test
    fun `a bottom-typed child and a non-null struct row cannot coexist`() {
        StructVector(allocator, true, linkedMapOf("a" to NullVector(false))).use { structVec ->
            assertEquals(VectorType.Nothing, structVec.fieldVector("a").type)

            structVec.writeNull()
            assertEquals(VectorType.Nothing, structVec.fieldVector("a").type, "a null row writes undefineds")

            structVec.endStruct()
            assertEquals(VectorType.Null, structVec.fieldVector("a").type, "a non-null row pads with writeNull()")
        }
    }

    @Test
    fun `taking a copier from an empty source leaves the destination alone`() {
        StructVector(allocator, false, linkedMapOf("name" to Utf8Vector(allocator, false)))
            .use { dest ->
                StructVector(allocator, false).use { src ->
                    src.rowCopier(dest)

                    assertEquals(UTF8, dest.fieldVector("name").type)
                }
            }
    }

    @Test
    fun `taking a copier from a source with rows widens the destination`() {
        StructVector(allocator, false, linkedMapOf("name" to Utf8Vector(allocator, false)))
            .use { dest ->
                StructVector(allocator, false).use { src ->
                    src.endStruct()

                    src.rowCopier(dest)

                    assertEquals(maybe(UTF8), dest.fieldVector("name").type)
                }
            }
    }

    private val arbScalar: Arb<Any?> =
        Arb.choice(Arb.constant(null), Arb.long(-3L..3L), Arb.string(0..3), Arb.boolean(), Arb.double())

    private fun arbDoc(depth: Int): Arb<Map<String, Any?>> =
        Arb.map(Arb.element("a", "b", "c"), if (depth == 0) arbScalar else Arb.choice(arbScalar, arbDoc(depth - 1)), 0, 3)

    @Test
    fun `copyRows reads back the same values as copyRow`() = runTest {
        fun arbRow(nullable: Boolean) = if (nullable) Arb.choice(Arb.constant(null), arbDoc(2)) else arbDoc(2)

        checkAll(arbitrary {
            val srcNullable = Arb.boolean().bind()
            val destNullable = Arb.boolean().bind()
            val srcRows = Arb.list(arbRow(srcNullable), 0..40).bind()
            val destRows = Arb.list(arbRow(destNullable), 0..4).bind()
            val sel = if (srcRows.isEmpty()) IntArray(0) else Arb.list(Arb.int(srcRows.indices), 0..48).bind().toIntArray()
            val split = Arb.int(0..sel.size).bind()
            Triple(srcNullable to srcRows, destNullable to destRows, sel.copyOfRange(0, split) to sel.copyOfRange(split, sel.size))
        }) { (srcCase, destCase, sels) ->
            val (firstSel, secondSel) = sels

            fun openVec(nullableRows: Pair<Boolean, List<Any?>>) =
                StructVector(allocator, nullableRows.first).apply { nullableRows.second.forEach { writeObject(it) } }

            openVec(srcCase).use { src ->
                openVec(destCase).use { perRow ->
                    openVec(destCase).use { batched ->
                        val perRowCopier = src.rowCopier(perRow)
                        (firstSel + secondSel).forEach { perRowCopier.copyRow(it) }

                        val batchedCopier = src.rowCopier(batched)
                        batchedCopier.copyRows(firstSel)
                        batchedCopier.copyRows(secondSel)

                        batched.asList shouldBe perRow.asList
                        batched.vectors.forEach { it.valueCount shouldBe batched.valueCount }
                    }
                }
            }
        }
    }
}
