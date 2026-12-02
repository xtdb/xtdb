package xtdb.arrow

import io.kotest.matchers.shouldBe
import io.kotest.property.Arb
import io.kotest.property.arbitrary.*
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import clojure.lang.RT
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.TaggedValue
import xtdb.api.error.Unsupported
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.metadata.MetadataFlavour
import xtdb.kw
import xtdb.util.Hasher

class DenseUnionVectorTest {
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
    fun testDenseUnionVector() {
        DenseUnionVector(
            allocator,
            listOf("i32", "utf8"),
            listOf(
                IntVector.open(allocator, false),
                Utf8Vector(allocator, true)
            )
        ).use { duv ->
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

            assertEquals(5, duv.valueCount)
            assertEquals(listOf(12, 34), i32Leg.vector.asList)
            assertEquals(listOf("hello", "world!", null), utf8Leg.vector.asList)
            assertEquals(listOf(12, "hello", "world!", 34, null), duv.asList)

            assertEquals(listOf(0, 1, 1, 0, 1).map { it.toByte() }, duv.typeIds())
            assertEquals(listOf(0, 0, 1, 1, 2), duv.offsets())
        }
    }

    @Test
    fun `a union's legs are looked up by legFor, not fieldVector`() {
        openDuv(listOf(12, "hello", 34)).use { duv ->
            assertEquals(listOf(12, 34), duv.legFor("i32").vector.asList)
            assertEquals(listOf(12, 34), duv["i32"].asList)
            assertEquals(listOf("hello"), duv.legForOrNull("utf8")?.vector?.asList)

            val utf8Leg = duv.legFor("utf8")
            assertEquals("utf8", utf8Leg.name)
            assertEquals(1.toByte(), utf8Leg.typeId)

            assertNull(duv.legForOrNull("i64"))
            assertThrows<IllegalStateException> { duv.legFor("i64") }

            assertThrows<UnsupportedOperationException> { duv.fieldVectorOrNull("i32") }
            assertThrows<UnsupportedOperationException> { duv.fieldVector("i32") }
            assertThrows<UnsupportedOperationException> { duv.fieldVector("i32", I32_TYPE, false) }
        }
    }

    @Test
    fun `legFor creates a leg the union doesn't have and returns the one it does`() {
        DenseUnionVector(allocator).use { duv ->
            val ints = duv.legFor("i64", I64_TYPE, false)
            ints.vector.writeLong(1)
            ints.endLeg()

            val strs = duv.legFor("utf8", UTF8_TYPE, false)
            strs.vector.writeObject("a")
            strs.endLeg()

            assertSame(ints, duv.legFor("i64", I64_TYPE, true))
            ints.vector.writeNull()
            ints.endLeg()

            assertEquals(listOf("i64", "utf8"), duv.legNames.toList())
            assertEquals(listOf(1L, "a", null), duv.asList)
            assertEquals(maybe(I64), duv.legFor("i64").vector.type)
        }
    }

    @Test
    fun `a leg's own union is looked up by legFor too`() {
        DenseUnionVector(allocator).use { duv ->
            (duv.legFor("struct", STRUCT_TYPE, false).vector.fieldVector("a", UNION_TYPE, false) as DenseUnionVector)
                .legFor("i64", I64_TYPE, false)

            val aLeg = duv.legFor("struct").vector.fieldVector("a")
            assertEquals(I64, aLeg.legFor("i64").vector.type)
            assertNull(aLeg.legForOrNull("utf8"))
            assertThrows<UnsupportedOperationException> { aLeg.fieldVectorOrNull("i64") }
        }
    }

    @Test
    fun `a union's legs are looked up by name in Kotlin, not through Clojure's get`() {
        DenseUnionVector(allocator).use { duv ->
            val leg = duv.legFor("i64", I64_TYPE, false)
            leg.vector.writeLong(1)
            leg.endLeg()

            assertEquals(listOf(1L), duv["i64"].asList)
            assertNull(RT.get(duv, "i64"))
        }
    }

    @Test
    fun `legFor is unsupported on anything but a union`() {
        IntVector.open(allocator, false).use { vec ->
            assertThrows<UnsupportedOperationException> { vec.legForOrNull("i32") }
        }

        StructVector(allocator, false).use { vec ->
            vec.fieldVector("a", I64_TYPE, false)
            assertThrows<UnsupportedOperationException> { vec.legForOrNull("a") }
        }
    }

    @Test
    fun `a bytes leg's metadata hashes the union rows a selection picks from that leg, in selection order`() {
        DenseUnionVector(
            allocator,
            listOf("i32", "utf8"),
            listOf(
                IntVector.open(allocator, false),
                Utf8Vector(allocator, true)
            )
        ).use { duv ->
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

            val bytes = duv.metadataFlavours.filterIsInstance<MetadataFlavour.Bytes>().single()

            fun hashes(hasher: Hasher, sel: IntArray?) =
                IntVector.open(allocator, false).use { out ->
                    bytes.hashTo(out, hasher, sel)
                    out.asList
                }

            for (hasher in listOf(Hasher.Xx(), Hasher.Murmur3())) {
                assertEquals(listOf(4, 2).map { duv.hashCode(it, hasher) }, hashes(hasher, intArrayOf(4, 0, 2, 3)))
                assertEquals(listOf(1, 2, 4).map { duv.hashCode(it, hasher) }, hashes(hasher, null))
            }
        }
    }

    @Test
    fun `value reader follows each row's leg`() {
        DenseUnionVector(
            allocator,
            listOf("i32", "utf8"),
            listOf(
                IntVector.open(allocator, false),
                Utf8Vector(allocator, true)
            )
        ).use { duv ->
            val i32Leg = duv.legFor("i32")
            val utf8Leg = duv.legFor("utf8")

            i32Leg.vector.writeInt(12)
            i32Leg.endLeg()
            utf8Leg.vector.writeObject("hello")
            utf8Leg.endLeg()
            utf8Leg.vector.writeNull()
            utf8Leg.endLeg()
            i32Leg.vector.writeInt(34)
            i32Leg.endLeg()

            val rdr = duv.valueReader()

            fun readAt(pos: Int): Triple<String?, Boolean, Any?> {
                rdr.pos = pos
                return Triple(rdr.leg, rdr.isNull, if (rdr.isNull) null else rdr.readObject())
            }

            assertEquals(
                listOf(Triple("i32", false, 12), Triple("utf8", false, "hello"),
                    Triple("utf8", true, null), Triple("i32", false, 34)),
                listOf(0, 1, 2, 3).map(::readAt)
            )

            assertEquals(Triple("i32", false, 34), readAt(3))
            assertEquals(Triple("utf8", false, "hello"), readAt(1))
            assertEquals(34, rdr.also { it.pos = 3 }.readInt())
        }
    }

    private fun ValueReader.present() = Pair(leg, if (isNull) null else readObject())

    @Test
    fun `value reader positions across absent rows and reads the present rows after them`() {
        openDuv(listOf(12L, Undefined, "hello", Undefined, Undefined, null, 34L)).use { duv ->
            val expected = listOf(
                Pair("i64", 12L), Pair("utf8", "hello"), Pair("null", null), Pair("i64", 34L)
            )
            val presentRows = intArrayOf(0, 2, 5, 6)

            val rdr = duv.valueReader()
            assertEquals(
                expected,
                (0..<duv.valueCount).mapNotNull { idx ->
                    rdr.pos = idx
                    if (idx in presentRows) rdr.present() else null
                },
                "direct"
            )

            assertEquals(
                expected,
                duv.valueReader().asSequence().mapNotNull { row ->
                    if (row.pos in presentRows) row.present() else null
                }.toList(),
                "iterated"
            )

            val sel = intArrayOf(1, 6, 3, 0, 4, 2)
            assertEquals(
                listOf(Pair("i64", 34L), Pair("i64", 12L), Pair("utf8", "hello")),
                duv.select(sel).valueReader().asSequence().mapNotNull { row ->
                    if (sel[row.pos] in presentRows) row.present() else null
                }.toList(),
                "select(IntArray)"
            )
        }
    }

    @Test
    fun `a leg is the leg's own vector, in its own rows, and a selection over the union hands it out unselected`() {
        openDuv(listOf(1L, "a", 2L, "b", 3L)).use { duv ->
            val leg = duv.legFor("i64").vector
            assertEquals(listOf(1L, 2L, 3L), leg.asList)

            val selected = duv.select(intArrayOf(4, 1, 0))
            assertSame(leg, selected.legFor("i64").vector)
            assertEquals(listOf("i64", "utf8", "i64"), List(3) { selected.getLeg(it) })
            assertEquals(listOf(2, 0, 0), List(3) { selected.getLegOffset(it) })
        }
    }

    @Test
    fun `naming a leg with its type creates it without writing a row`() {
        DenseUnionVector(allocator).use { duv ->
            val leg = duv.legFor("i64", I64_TYPE, false)

            assertEquals(0, duv.valueCount)
            assertEquals(setOf("i64"), duv.legNames)
            assertSame(leg.vector, duv.legFor("i64").vector)
        }
    }

    @Test
    fun `value reader on an absent row reads as the vector's own getters do`() {
        openDuv(listOf(12L, Undefined)).use { duv ->
            val rdr = duv.valueReader().also { it.pos = 1 }

            assertNull(duv.getLeg(1))
            assertNull(rdr.leg)
            assertEquals(true, duv.isNull(1))
            assertEquals(true, rdr.isNull)

            assertThrows<IllegalStateException> { duv.getObject(1) }
            assertThrows<IllegalStateException> { rdr.readObject() }
            assertThrows<NullPointerException> { duv.getLong(1) }
            assertThrows<NullPointerException> { rdr.readLong() }
        }
    }

    @Test
    fun `a tagged value is written into the leg its tag names, and reads back tagged`() {
        val rows = listOf(
            TaggedValue("delete".kw, null),
            TaggedValue("label".kw, "a"),
            12L,
            TaggedValue("delete".kw, null),
            TaggedValue("label".kw, "b"),
        )

        openDuv(rows).use { duv ->
            assertEquals(listOf("delete", "label", "i64"), duv.legNames.toList())
            assertEquals(listOf(0, 1, 2, 0, 1).map { it.toByte() }, duv.typeIds())
            assertEquals(listOf(0, 0, 0, 1, 1), duv.offsets())
            assertEquals(rows, duv.asList)

            openDuv(duv.asList).use { copy -> assertEquals(rows, copy.asList) }
        }
    }

    @Test
    fun `a tagged null widens its existing leg to nullable`() {
        DenseUnionVector(allocator, listOf("delete"), listOf(NullVector(nullable = false))).use { duv ->
            duv.writeObject(TaggedValue("delete".kw, null))

            assertEquals(true, duv.childFields.single().isNullable)
            assertEquals(listOf(TaggedValue("delete".kw, null)), duv.asList)
        }
    }

    @Test
    fun `a tagged value of another type cannot be written into an existing leg`() {
        openDuv(listOf(TaggedValue("label".kw, "a"))).use { duv ->
            assertThrows<Unsupported> { duv.writeObject(TaggedValue("label".kw, 12L)) }
        }
    }

    @Test
    fun `scalar into DUV #3609`() {
        IntVector.open(allocator, false).use { myIntVec ->
            myIntVec.writeInt(32)
            myIntVec.writeInt(64)

            DenseUnionVector(
                allocator,
                listOf("utf8", "i32"),
                listOf(
                    Utf8Vector(allocator, false),
                    IntVector.open(allocator, true)
                )
            ).use { destVec ->
                myIntVec.rowCopier(destVec).run {
                    copyRow(1)
                    copyRow(0)
                }

                assertEquals(listOf(64, 32), destVec.asList)
            }
        }
    }

    @Test
    fun `nullable mono into DUV`() {
        DoubleVector(allocator, true).use { dblVec ->
            dblVec.writeDouble(3.14)
            dblVec.writeNull()
            dblVec.writeDouble(2.71)

            DenseUnionVector(
                allocator,
                listOf("f64"),
                listOf(DoubleVector(allocator, true))
            ).use { destVec ->
                dblVec.rowCopier(destVec).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(3.14, null, 2.71), destVec.asList)
            }
        }
    }


    @Test
    fun `from null into duv vector`() {
        NullVector().use { nullVector ->
            nullVector.writeNull()
            nullVector.writeNull()
            nullVector.writeNull()

            DenseUnionVector(
                allocator,
                listOf("i64"),
                listOf(LongVector(allocator, true))
            ).use { copy ->
                val copier = nullVector.rowCopier(copy)
                copier.copyRow(0)
                copier.copyRow(1)
                copier.copyRow(2)

                assertEquals(3, copy.valueCount)
                assertNull(copy.getObject(1))
            }
        }
    }

    @Test
    fun `from nullable duv vector to mono vector`() {
        DenseUnionVector(
            allocator,
            listOf("null", "i32"),
            listOf(
                NullVector(),
                IntVector.open(allocator, false),
            )
        ).use { duv ->
            val intLeg = duv.legFor("i32")
            val nullLeg = duv.legFor("null")
            intLeg.vector.writeInt(12)
            intLeg.endLeg()
            nullLeg.vector.writeNull()
            nullLeg.endLeg()
            intLeg.vector.writeInt(34)
            intLeg.endLeg()

            assertEquals(3, duv.valueCount)

            IntVector.open(allocator, true).use { mono ->
                duv.rowCopier(mono).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(1, 0, 1).map { it.toByte() }, duv.typeIds())
                assertEquals(listOf(12, null, 34), mono.asList)
            }
        }

        DenseUnionVector(
            allocator,
            listOf("null", "struct"),
            listOf(
                NullVector(),
                StructVector(allocator, false,
                    linkedMapOf(
                        "a" to IntVector.open(allocator, false),
                        "b" to IntVector.open(allocator, false)
                    )
                ),
            )
        ).use { duv ->
            val obj1 = mapOf("a" to 1, "b" to 2)
            val obj2 = mapOf("a" to 3, "b" to 4)

            val structLeg = duv.legFor("struct")
            val nullLeg = duv.legFor("null")
            structLeg.vector.writeObject(obj1)
            structLeg.endLeg()
            nullLeg.vector.writeNull()
            nullLeg.endLeg()
            structLeg.vector.writeObject(obj2)
            structLeg.endLeg()

            assertEquals(3, duv.valueCount)

            StructVector(allocator, true,
                linkedMapOf(
                    "a" to IntVector.open(allocator, false),
                    "b" to IntVector.open(allocator, false)
                )
            ).use { mono ->
                duv.rowCopier(mono).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(1, 0, 1).map { it.toByte() }, duv.typeIds())
                assertEquals(listOf(obj1, null, obj2), mono.asList)
            }
        }

        DenseUnionVector(
            allocator,
            listOf("null", "list"),
            listOf(
                NullVector(),
                ListVector(allocator, false, IntVector.open(allocator, false))
            ))
        .use { duv ->
            val obj1 = listOf(1, 2)
            val obj2 = emptyList<Int>()

            val structLeg = duv.legFor("list")
            val nullLeg = duv.legFor("null")
            structLeg.vector.writeObject(obj1)
            structLeg.endLeg()
            nullLeg.vector.writeNull()
            nullLeg.endLeg()
            structLeg.vector.writeObject(obj2)
            structLeg.endLeg()

            assertEquals(3, duv.valueCount)

            ListVector(allocator, false, IntVector.open(allocator, false)).use { mono ->
                duv.rowCopier(mono).run {
                    copyRow(0)
                    copyRow(1)
                    copyRow(2)
                }

                assertEquals(listOf(1, 0, 1).map { it.toByte() }, duv.typeIds())
                assertEquals(listOf(obj1, null, obj2), mono.asList)
            }
        }
    }

    @Test
    fun `copy whole DUV into empty DUV`() {
        DenseUnionVector(
            allocator,
            listOf("i32", "utf8"),
            listOf(
                IntVector.open(allocator, false),
                Utf8Vector(allocator, true)
            )
        ).use { src ->
            src.writeObject(12)
            src.writeObject("hello")
            src.writeObject(34)
            val utf8Leg = src.legFor("utf8")
            utf8Leg.vector.writeNull()
            utf8Leg.endLeg()

            DenseUnionVector(
                allocator,
                listOf("i32", "utf8"),
                listOf(
                    IntVector.open(allocator, false),
                    Utf8Vector(allocator, true)
                )
            ).use { dest ->
                src.rowCopier(dest).copyRange(0, src.valueCount)

                assertEquals(src.valueCount, dest.valueCount)
                assertEquals(src.asList, dest.asList)
                assertEquals(src.typeIds(), dest.typeIds())
                assertEquals(src.offsets(), dest.offsets())
            }
        }
    }

    @Test
    fun `copy whole DUV into DUV with existing rows`() {
        DenseUnionVector(
            allocator,
            listOf("i32", "utf8"),
            listOf(
                IntVector.open(allocator, false),
                Utf8Vector(allocator, true)
            )
        ).use { src ->
            src.writeObject(12)
            src.writeObject("hello")
            src.writeObject(34)

            DenseUnionVector(
                allocator,
                listOf("i32", "utf8"),
                listOf(
                    IntVector.open(allocator, false),
                    Utf8Vector(allocator, true)
                )
            ).use { dest ->
                dest.writeObject("existing")
                dest.writeObject(99)

                assertEquals(2, dest.valueCount)

                src.rowCopier(dest).copyRange(0, src.valueCount)

                assertEquals(5, dest.valueCount)
                assertEquals(listOf("existing", 99, 12, "hello", 34), dest.asList)
                assertEquals(listOf(1, 0, 0, 1, 0).map { it.toByte() }, dest.typeIds())
                assertEquals(listOf(0, 0, 1, 1, 2), dest.offsets())
            }
        }
    }

    private object Undefined

    private val arbScalar: Arb<Any?> =
        Arb.choice(
            Arb.constant(null), Arb.long(-3L..3L), Arb.string(0..3), Arb.boolean(), Arb.numericDouble(),
            Arb.list(Arb.long(-3L..3L), 0..3)
        )

    private fun arbDoc(depth: Int): Arb<Map<String, Any?>> =
        Arb.map(Arb.element("a", "b", "c"), if (depth == 0) arbScalar else Arb.choice(arbScalar, arbDoc(depth - 1)), 0, 3)

    private val arbRow: Arb<Any?> = Arb.choice(arbScalar, arbDoc(2), Arb.constant(Undefined))

    private fun openDuv(rows: List<Any?>) =
        DenseUnionVector(allocator).apply {
            for (row in rows) if (row === Undefined) writeUndefined() else writeObject(row)
        }

    private val DenseUnionVector.rows
        get() = (0..<valueCount).map { if (getTypeId(it) < 0) Undefined else getObject(it) }

    private fun checkSameValuesAsCopyRow(srcRows: List<Any?>, destRows: List<Any?>, sel: IntArray, copy: (RowCopier) -> Unit) {
        openDuv(srcRows).use { src ->
            openDuv(destRows).use { perRow ->
                openDuv(destRows).use { batched ->
                    val perRowCopier = src.rowCopier(perRow)
                    sel.forEach { perRowCopier.copyRow(it) }

                    copy(src.rowCopier(batched))

                    batched.rows shouldBe perRow.rows

                    perRow.writeObject(0L)
                    batched.writeObject(0L)
                    batched.offsets().last() shouldBe perRow.offsets().last()
                }
            }
        }
    }

    @Test
    fun `copyRows reads back the same values as copyRow`() = runTest {
        checkAll(arbitrary {
            val srcRows = Arb.list(arbRow, 0..40).bind()
            val destRows = Arb.list(arbRow, 0..4).bind()
            val sel = if (srcRows.isEmpty()) IntArray(0) else Arb.list(Arb.int(srcRows.indices), 0..48).bind().toIntArray()
            val split = Arb.int(0..sel.size).bind()
            Triple(srcRows, destRows, sel to split)
        }) { (srcRows, destRows, selSplit) ->
            val (sel, split) = selSplit

            checkSameValuesAsCopyRow(srcRows, destRows, sel) { copier ->
                copier.copyRows(sel.copyOfRange(0, split))
                copier.copyRows(sel.copyOfRange(split, sel.size))
            }
        }
    }

    @Test
    fun `copyRange over part of the source reads back the same values as copyRow`() = runTest {
        checkAll(arbitrary {
            val srcRows = Arb.list(arbRow, 1..40).bind()
            val destRows = Arb.list(arbRow, 0..4).bind()
            val start = Arb.int(0..srcRows.size).bind()
            val len = Arb.int(0..srcRows.size - start - (if (start == 0) 1 else 0)).bind()
            Triple(srcRows, destRows, start to len)
        }) { (srcRows, destRows, range) ->
            val (start, len) = range

            checkSameValuesAsCopyRow(srcRows, destRows, IntArray(len) { start + it }) { copier ->
                copier.copyRange(start, len)
            }
        }
    }

    private fun openLongs(nullable: Boolean, values: List<Long?>) =
        LongVector(allocator, nullable).apply { values.forEach { writeObject(it) } }

    private val arbLongs: Arb<Pair<Boolean, List<Long?>>> = arbitrary {
        val nullable = Arb.boolean().bind()
        val value = Arb.long(-3L..3L).let { if (nullable) it.orNull() else it }
        nullable to Arb.list(value, 1..40).bind()
    }

    private fun checkMonoCopySameAsCopyRow(
        src: LongVector, destRows: List<Any?>, sel: IntArray, copy: (RowCopier) -> Unit
    ) {
        openDuv(destRows).use { perRow ->
            openDuv(destRows).use { batched ->
                val perRowCopier = src.rowCopier(perRow)
                sel.forEach { perRowCopier.copyRow(it) }

                copy(src.rowCopier(batched))

                batched.rows.drop(destRows.size) shouldBe sel.map { src.getObject(it) }
                batched.rows shouldBe perRow.rows
                batched.legNames shouldBe perRow.legNames
                batched.typeIds() shouldBe perRow.typeIds()
                batched.offsets() shouldBe perRow.offsets()
                batched.legAt(batched.legNames.indexOf("i64")).nullable shouldBe src.nullable
            }
        }
    }

    @Test
    fun `copyRows from a mono source lays out the same slots and values as copyRow`() = runTest {
        checkAll(arbitrary {
            val (nullable, values) = arbLongs.bind()
            val destRows = Arb.list(arbRow, 0..4).bind()
            val sel = Arb.list(Arb.int(values.indices), 0..48).bind().toIntArray()
            val split = Arb.int(0..sel.size).bind()
            Triple(nullable to values, destRows, sel to split)
        }) { (src, destRows, selSplit) ->
            val (sel, split) = selSplit

            openLongs(src.first, src.second).use { srcVec ->
                checkMonoCopySameAsCopyRow(srcVec, destRows, sel) { copier ->
                    copier.copyRows(sel.copyOfRange(0, split))
                    copier.copyRows(sel.copyOfRange(split, sel.size))
                }
            }
        }
    }

    @Test
    fun `copyRange from a mono source lays out the same slots and values as copyRow`() = runTest {
        checkAll(arbitrary {
            val (nullable, values) = arbLongs.bind()
            val destRows = Arb.list(arbRow, 0..4).bind()
            val start = Arb.int(0..values.size).bind()
            val len = Arb.int(0..values.size - start).bind()
            Triple(nullable to values, destRows, start to len)
        }) { (src, destRows, range) ->
            val (start, len) = range

            openLongs(src.first, src.second).use { srcVec ->
                checkMonoCopySameAsCopyRow(srcVec, destRows, IntArray(len) { start + it }) { copier ->
                    copier.copyRange(start, len)
                }
            }
        }
    }

    private fun DenseUnionVector.slots() = typeIds().zip(offsets()).map { (t, o) -> t.toInt() to o }

    @Test
    fun `ending a leg points one slot at each of its rows not yet ended, in order`() {
        DenseUnionVector(allocator).use { duv ->
            val ints = duv.legFor("i64", I64_TYPE, false)
            val strs = duv.legFor("utf8", UTF8_TYPE, true)

            ints.vector.writeLong(12)
            ints.endLeg()
            strs.vector.writeObject("hello")
            strs.vector.writeNull()
            strs.vector.writeObject("world")
            strs.endLeg(2)
            duv.writeUndefined()
            ints.vector.writeLong(34)
            ints.endLeg()
            strs.endLeg()

            assertEquals(listOf(0 to 0, 1 to 0, 1 to 1, -1 to 0, 0 to 1, 1 to 2), duv.slots())
            assertEquals(listOf(12L, "hello", null), List(3) { duv.getObject(it) })
            assertEquals(listOf(34L, "world"), List(2) { duv.getObject(4 + it) })
        }
    }

    @Test
    fun `a struct leg's children are written raw, and only ending the leg appends its slot`() {
        DenseUnionVector(allocator).use { duv ->
            duv.writeObject(1L)
            val put = duv.legFor("put", STRUCT_TYPE, false)
            val id = put.vector.fieldVector("id", I64_TYPE, false)

            id.writeLong(10); put.vector.endStruct()
            id.writeLong(20); put.vector.endStruct()
            assertEquals(1, duv.valueCount)

            put.endLeg(2)

            assertEquals(listOf(0 to 0, 1 to 0, 1 to 1), duv.slots())
            assertEquals(listOf(1L, TaggedValue("put".kw, mapOf("id" to 10L)), TaggedValue("put".kw, mapOf("id" to 20L))), duv.asList)
        }
    }

    @Test
    fun `a leg can't be ended past the rows written to it`() {
        DenseUnionVector(allocator).use { duv ->
            val ints = duv.legFor("i64", I64_TYPE, false)
            ints.vector.writeLong(1)
            ints.vector.writeLong(2)
            ints.endLeg()

            assertThrows<IllegalStateException> { ints.endLeg(2) }
            assertEquals(1, duv.valueCount)
        }
    }

    @Test
    fun `a union with leg rows no slot points at can't be written`() {
        DenseUnionVector(allocator).use { duv ->
            duv.writeObject(1L)
            duv.legFor("i64", I64_TYPE, false).vector.writeLong(2)

            val rel = Relation(allocator, linkedMapOf("u" to duv as Vector), duv.valueCount)
            assertThrows<IllegalStateException> { rel.toArrowStream() }
            assertThrows<IllegalStateException> { rel.asArrowStream }
        }
    }

    @Test
    fun `a leg keeps its identity when it widens to nullable`() {
        DenseUnionVector(allocator).use { duv ->
            val ints = duv.legFor("i64", I64_TYPE, false)
            val intsVec = ints.vector
            intsVec.writeLong(1)
            ints.endLeg()

            assertSame(ints, duv.legFor("i64", I64_TYPE, true))
            assertSame(intsVec, ints.vector)
            assertEquals(true, intsVec.nullable)

            intsVec.writeNull()
            ints.endLeg()
            assertEquals(listOf(1L, null), duv.asList)
        }
    }

    @Test
    fun `cleared or reloaded, a union ends its legs from where they now stand`() {
        DenseUnionVector(allocator).use { duv ->
            listOf(1L, "a", 2L).forEach(duv::writeObject)

            val rel = Relation(allocator, linkedMapOf("u" to duv as Vector), duv.valueCount)
            Relation.openFromArrowStream(allocator, rel.asArrowStream).use { loaded ->
                val loadedDuv = loaded["u"] as DenseUnionVector
                val ints = loadedDuv.legFor("i64")
                ints.vector.writeLong(3)
                ints.endLeg()
                assertEquals(listOf(1L, "a", 2L, 3L), loadedDuv.asList)
                assertEquals(2, loadedDuv.getLegOffset(3))
            }

            duv.clear()
            val strs = duv.legFor("utf8")
            strs.vector.writeObject("b")
            strs.endLeg()
            assertEquals(listOf(1 to 0), duv.slots())
        }
    }

    @Test
    fun `an indirect vector over a union reads each selected row's leg offset`() {
        DenseUnionVector(allocator).use { duv ->
            listOf(1L, "a", 2L, "b", 3L).forEach(duv::writeObject)

            val sel = IndirectVector(duv, VectorIndirection.selection(intArrayOf(4, 1, 3)))
            assertEquals(listOf(2, 0, 1), List(sel.valueCount) { sel.getLegOffset(it) })
        }
    }

    @Test
    fun `getAsLong and readAsLong read each row through its own integer leg`() {
        DenseUnionVector(
            allocator,
            listOf("i16", "i32", "i64"),
            listOf(
                ShortVector(allocator, false),
                IntVector.open(allocator, false),
                LongVector(allocator, false)
            )
        ).use { duv ->
            duv.writeObject((-12).toShort())
            duv.writeObject(Int.MIN_VALUE)
            duv.writeObject(Long.MAX_VALUE)

            val expected = listOf(-12L, Int.MIN_VALUE.toLong(), Long.MAX_VALUE)

            List(3) { duv.getAsLong(it) } shouldBe expected

            val selected = duv.select(intArrayOf(2, 0))
            List(2) { selected.getAsLong(it) } shouldBe listOf(Long.MAX_VALUE, -12L)

            val rdr = duv.valueReader()
            List(3) { rdr.pos = it; rdr.readAsLong() } shouldBe expected
        }
    }

    @Test
    fun `getAsDouble and readAsDouble read each row through its own floating-point leg`() {
        DenseUnionVector(
            allocator,
            listOf("f32", "f64"),
            listOf(
                FloatVector(allocator, false),
                DoubleVector(allocator, false)
            )
        ).use { duv ->
            duv.writeObject(1.5f)
            duv.writeObject(-2.25)

            val expected = listOf(1.5, -2.25)

            List(2) { duv.getAsDouble(it) } shouldBe expected

            val selected = duv.select(intArrayOf(1, 0))
            List(2) { selected.getAsDouble(it) } shouldBe expected.reversed()

            val rdr = duv.valueReader()
            List(2) { rdr.pos = it; rdr.readAsDouble() } shouldBe expected
        }
    }
}
