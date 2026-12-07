package xtdb.metadata

import xtdb.api.error.Fault
import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import io.kotest.property.Arb
import io.kotest.property.arbitrary.*
import io.kotest.property.checkAll
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.TaggedValue
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.FixedSizeBinaryVector
import xtdb.arrow.ListVector
import xtdb.arrow.LongVector
import xtdb.arrow.Relation
import xtdb.arrow.RunEndEncodedVector
import xtdb.arrow.StructVector
import xtdb.arrow.Vector
import xtdb.arrow.VectorReader
import xtdb.bloom.bloomContains
import xtdb.bloom.bloomPositions
import xtdb.kw
import xtdb.test.AllocatorResolver
import xtdb.trie.MetadataFileWriter
import xtdb.trie.Trie
import java.net.URI
import java.time.*
import java.util.UUID

@ExtendWith(AllocatorResolver::class)
class ColumnMetadataTest {

    private data class Stats(val count: Long, val min: Double?, val max: Double?)

    private fun <R> childMetadata(
        al: BufferAllocator, docs: List<Map<String, Any>?>, childName: String, calculateBlooms: Boolean,
        read: (structVec: StructVector, colsVec: VectorReader, idx: Int) -> R
    ): R =
        StructVector(al, true).use { structVec ->
            docs.forEach { structVec.writeObject(it) }

            Relation(al, MetadataFileWriter.metaRelSchema(recencyBranches = false)).use { metaRel ->
                val colsVec = metaRel["nodes"].legFor("leaf").vector.fieldVector("columns").listElements
                ColumnMetadata(al, colsVec, calculateBlooms).writeMetadata("struct", structVec)

                val idx = (0 until colsVec.valueCount).single { colsVec.fieldVector("col-name").getObject(it) == childName }
                read(structVec, colsVec, idx)
            }
        }

    private fun childBloomContains(al: BufferAllocator, docs: List<Map<String, Any>?>, childName: String) =
        childMetadata(al, docs, childName, true) { structVec, colsVec, idx ->
            val bloomVec = colsVec.fieldVector("bytes").fieldVector("bloom")
            val childVec = structVec[childName]

            docs.indices.map { bloomContains(bloomVec, idx, bloomPositions(childVec, al, intArrayOf(it))) }
        }

    private fun childStats(al: BufferAllocator, docs: List<Map<String, Any>?>, childName: String): Stats =
        childMetadata(al, docs, childName, false) { _, colsVec, idx ->
            val numbers: VectorReader? = colsVec.fieldVectorOrNull("numbers")

            Stats(
                colsVec.fieldVector("count").getLong(idx),
                numbers?.takeUnless { it.isNull(idx) }?.let { it.fieldVector("min").getDouble(idx) },
                numbers?.takeUnless { it.isNull(idx) }?.let { it.fieldVector("max").getDouble(idx) },
            )
        }

    @Test
    fun `a struct whose child is over a different number of rows than it is refused`(al: BufferAllocator) {
        StructVector(al, true).use { structVec ->
            repeat(3) { structVec.writeObject(mapOf("a" to it.toLong())) }
            structVec["a"].writeLong(3)

            Relation(al, MetadataFileWriter.metaRelSchema(recencyBranches = false)).use { metaRel ->
                val colsVec = metaRel["nodes"].legFor("leaf").vector.fieldVector("columns").listElements
                shouldThrow<Fault> { ColumnMetadata(al, colsVec, false).writeMetadata("struct", structVec) }
            }
        }
    }

    @Test
    fun `a selection naming a row outside its column is refused`(al: BufferAllocator) {
        LongVector(al, false).use { col ->
            repeat(3) { col.writeLong(it.toLong()) }
            shouldThrow<Fault> { metadata(al, mapOf("c" to col), intArrayOf(0, 3)) }
        }
    }

    @Test
    fun `a struct child's metadata leaves out the rows where the struct is null`(al: BufferAllocator) {
        childStats(al, listOf(mapOf("a" to 5L), null, mapOf("a" to 7L)), "a") shouldBe Stats(2, 5.0, 7.0)
    }

    @Test
    fun `a struct child promoted to a union leaves out the rows where the struct is null`(al: BufferAllocator) {
        childStats(al, listOf(mapOf("a" to 1L), null, mapOf("a" to true)), "a") shouldBe Stats(2, 1.0, 1.0)
    }

    @Test
    fun `a nested struct's child leaves out the rows where an outer struct is null`(al: BufferAllocator) {
        val docs = listOf(mapOf("s" to mapOf("a" to 5L)), null, mapOf("s" to mapOf("a" to 7L)))
        childStats(al, docs, "a") shouldBe Stats(2, 5.0, 7.0)
    }

    @Test
    fun `a struct leg of a union leaves out the rows where an outer struct is null`(al: BufferAllocator) {
        val docs = listOf(
            mapOf("s" to mapOf("a" to 5L)), null, mapOf("s" to 3L),
            null, mapOf("s" to mapOf("a" to 7L)), mapOf("s" to mapOf("a" to 9L))
        )
        childStats(al, docs, "a") shouldBe Stats(3, 5.0, 9.0)
    }

    @Test
    fun `a struct child's bloom leaves out the rows where the struct is null`(al: BufferAllocator) {
        childBloomContains(al, listOf(mapOf("a" to "foo"), null, mapOf("a" to "bar")), "a") shouldBe
                listOf(true, false, true)
    }

    @Test
    fun `a struct child promoted to a union leaves the rows where the struct is null out of its bloom`(al: BufferAllocator) {
        childBloomContains(al, listOf(mapOf("a" to "foo"), null, mapOf("a" to 1L), mapOf("a" to "bar")), "a") shouldBe
                listOf(true, false, false, true)
    }

    private val iids = listOf(1L, 1L, 2L, 3L, 3L, 3L).map { it * 0x0101010101010101L }
    private val longs = listOf(7L, 7L, 9L, 9L, 9L, 12L)

    private fun openIidVec(al: BufferAllocator) = FixedSizeBinaryVector(al, false, 16)

    @Test
    fun `run-encoded columns write the same metadata as the rows they encode`(al: BufferAllocator) {
        RunEndEncodedVector(al, LongVector(al, false)).use { runLongs ->
            RunEndEncodedVector(al, openIidVec(al)).use { runIids ->
                LongVector(al, false).use { plainLongs ->
                    openIidVec(al).use { plainIids ->
                        longs.forEach { runLongs.writeLong(it); plainLongs.writeLong(it) }
                        iids.forEach { runIids.writeLongLong(it, it); plainIids.writeLongLong(it, it) }

                        metadata(al, mapOf("n" to runLongs, "_iid" to runIids)) shouldBe
                                metadata(al, mapOf("n" to plainLongs, "_iid" to plainIids))
                    }
                }
            }
        }
    }

    @Test
    fun `a run-encoded struct child writes the same metadata as the rows it encodes, where the struct isn't null`(al: BufferAllocator) {
        fun structOf(longsVec: Vector, iidsVec: Vector) =
            StructVector(al, true, linkedMapOf("n" to longsVec, "iid" to iidsVec)).also { structVec ->
                repeat(2) { structVec.writeUndefined() }

                for ((long, iid) in longs.zip(iids)) {
                    longsVec.writeLong(long)
                    iidsVec.writeLongLong(iid, iid)
                    structVec.endStruct()
                }
            }

        structOf(RunEndEncodedVector(al, LongVector(al, false)), RunEndEncodedVector(al, openIidVec(al))).use { runs ->
            structOf(LongVector(al, false), openIidVec(al)).use { plain ->
                metadata(al, mapOf("s" to runs)) shouldBe metadata(al, mapOf("s" to plain))
            }
        }
    }

    @Test
    fun `a run-encoded struct child keeps a run the struct is null on only part of, and drops one it is null across`(al: BufferAllocator) {
        val runs = listOf(Triple(7L, 1L, 3), Triple(20L, 2L, 2), Triple(12L, 3L, 3))
        val nullRows = setOf(0, 3, 4)
        val rowCount = runs.sumOf { it.third }

        val runChildren = linkedMapOf<String, Vector>()

        StructVector(al, true, runChildren).use { runStruct ->
            // the children go in once the struct's rows are written, as writing a null struct row would open a run of its own in each
            repeat(rowCount) { if (it in nullRows) runStruct.writeUndefined() else runStruct.endStruct() }

            runChildren["n"] = RunEndEncodedVector(al, LongVector(al, false)).also { vec ->
                runs.forEach { (n, _, len) -> vec.writeRun(n, len) }
            }
            runChildren["iid"] = RunEndEncodedVector(al, openIidVec(al)).also { vec ->
                runs.forEach { (_, iid, len) -> repeat(len) { vec.writeLongLong(iid, iid) } }
            }

            val longsVec = LongVector(al, false)
            val iidsVec = openIidVec(al)

            StructVector(al, true, linkedMapOf("n" to longsVec, "iid" to iidsVec)).use { plainStruct ->
                runs.flatMap { (n, iid, len) -> List(len) { n to iid } }.forEachIndexed { row, (n, iid) ->
                    if (row in nullRows) {
                        plainStruct.writeUndefined()
                    } else {
                        longsVec.writeLong(n)
                        iidsVec.writeLongLong(iid, iid)
                        plainStruct.endStruct()
                    }
                }

                metadata(al, mapOf("s" to runStruct)) shouldBe metadata(al, mapOf("s" to plainStruct))
            }
        }
    }

    private fun Any?.withBytesAsLists(): Any? = when (this) {
        is ByteArray -> toList()
        is Map<*, *> -> mapValues { it.value.withBytesAsLists() }
        is List<*> -> map { it.withBytesAsLists() }
        else -> this
    }

    private fun metadata(al: BufferAllocator, cols: Map<String, Vector>, sel: IntArray? = null): List<Any?> =
        Relation(al, MetadataFileWriter.metaRelSchema(recencyBranches = false)).use { metaRel ->
            val colsVec = metaRel["nodes"].legFor("leaf").vector.fieldVector("columns").listElements
            val colMeta = ColumnMetadata(al, colsVec, calculateBlooms = true)
            cols.forEach { (name, col) -> colMeta.writeMetadata(name, col, sel) }
            colsVec.asList.map { it.withBytesAsLists() }
        }

    /**
     * A page of [events] - a document is a put, a leg name a row of that leg - as it reads loaded from a file,
     * its buffers sized to its rows.
     */
    private fun loadedPage(al: BufferAllocator, events: List<Any>): Relation =
        Relation(al, Schema(listOf(Trie.dataRelSchema(null).findField("op")))).use { rel ->
            val opVec = rel["op"]

            for (event in events) {
                opVec.writeObject(if (event is Map<*, *>) TaggedValue("put".kw, event) else TaggedValue((event as String).kw, null))
                rel.endRow()
            }

            Relation.openFromArrowStream(al, rel.asArrowStream)
        }

    @Test
    fun `a union leg's columns write the metadata of the leg's own rows, whatever other legs' rows lie between them`(al: BufferAllocator) {
        val docs = listOf(
            mapOf("n" to 3L, "s" to "foo", "m" to mapOf("a" to 5L, "inner" to mapOf("b" to "x"))),
            mapOf("n" to "four", "l" to listOf(1L, 2L)),
            mapOf("m" to mapOf("a" to 7L), "l" to listOf(3L)),
            mapOf("n" to 1L, "s" to "bar", "m" to mapOf("a" to 9L, "inner" to mapOf("b" to "y"))),
        )

        StructVector(al, false).use { puts ->
            docs.forEach { puts.writeObject(it) }

            loadedPage(al, listOf("delete") + docs.flatMap { listOf(it, "delete", "erase", "delete") }).use { page ->
                val putLeg = page["op"].legFor("put").vector

                metadata(al, putLeg.fieldNames!!.associateWith { putLeg.fieldVector(it) }) shouldBe
                        metadata(al, puts.fieldNames.associateWith { puts[it] })
            }
        }
    }

    @Test
    fun `a struct's list child leaves the elements under the struct's null rows out of its metadata`(al: BufferAllocator) {
        val children = linkedMapOf<String, Vector>()

        StructVector(al, true, children).use { withElements ->
            withElements.writeUndefined()
            withElements.endStruct()

            children["l"] = ListVector(al, false, LongVector(al, false)).also { listVec ->
                listOf(listOf(1L, 2L), listOf(3L)).forEach { listVec.writeObject(it) }
            }

            StructVector(al, true).use { plain ->
                plain.writeObject(null)
                plain.writeObject(mapOf("l" to listOf(3L)))

                metadata(al, mapOf("s" to withElements)) shouldBe metadata(al, mapOf("s" to plain))
            }
        }
    }

    private val arbScalar: Arb<Any?> = Arb.choice(
        Arb.constant(null), Arb.long(-3L..3L), Arb.int(-3..3), Arb.numericDouble(-3.0, 3.0), Arb.float(-3f, 3f),
        Arb.string(0..3), Arb.boolean(), Arb.byteArray(Arb.int(0..3), Arb.byte()),
        Arb.element("a", "b").map { it.kw }, Arb.element(UUID(0, 1), UUID(1, 0)), Arb.element(URI("a:b"), URI("c:d")),
        Arb.int(-3..3).map { LocalDate.ofEpochDay(it.toLong()) },
        Arb.int(-3..3).map { Instant.ofEpochSecond(it.toLong()).atZone(ZoneOffset.UTC) },
        Arb.int(-3..3).map { LocalDateTime.ofEpochSecond(it.toLong(), 0, ZoneOffset.UTC) },
        Arb.int(0..3).map { LocalTime.ofSecondOfDay(it.toLong()) },
        Arb.int(-3..3).map { Duration.ofSeconds(it.toLong()) },
    )

    private fun arbValue(depth: Int): Arb<Any?> =
        if (depth == 0) arbScalar
        else Arb.choice(
            arbScalar,
            Arb.list(arbValue(depth - 1), 0..3),
            Arb.set(Arb.long(-3L..3L), 0..3),
            Arb.map(Arb.element("a", "b", "c"), arbValue(depth - 1), 0, 3),
        )

    private fun Arb.Companion.selection(rowCount: Int): Arb<IntArray> =
        Arb.list(Arb.boolean(), rowCount..rowCount)
            .flatMap { picks -> Arb.shuffle(picks.indices.filter { picks[it] }) }
            .map { it.toIntArray() }

    private suspend fun checkSelectionMatchesGather(al: BufferAllocator, arbRows: Arb<List<Any?>>, openVec: (List<Any?>) -> Vector) {
        checkAll(arbitrary { arbRows.bind().let { rows -> rows to Arb.selection(rows.size).bind() } }) { (rows, sel) ->
            openVec(rows).use { col ->
                col.select(sel).openDirectSlice(al).use { gathered ->
                    metadata(al, mapOf("c" to col), sel) shouldBe metadata(al, mapOf("c" to gathered))
                }
            }
        }
    }

    @Test
    fun `a union's metadata over a selection is the metadata of those rows gathered`(al: BufferAllocator) = runTest {
        checkSelectionMatchesGather(al, Arb.list(arbValue(2), 0..30)) { rows ->
            DenseUnionVector(al).apply { rows.forEach { writeObject(it) } }
        }
    }

    @Test
    fun `a nullable struct's metadata over a selection is the metadata of those rows gathered`(al: BufferAllocator) = runTest {
        val arbDoc = Arb.map(Arb.element("a", "b", "c"), arbValue(1), 0, 3).orNull()

        checkSelectionMatchesGather(al, Arb.list(arbDoc, 0..30)) { rows ->
            StructVector(al, true).apply { rows.forEach { writeObject(it) } }
        }
    }

    @Test
    fun `a run-encoded column's metadata over a selection is the metadata of those rows gathered`(al: BufferAllocator) = runTest {
        val arbRuns = Arb.list(Arb.pair(Arb.long(-3L..3L), Arb.int(1..4)), 0..8)
            .map { runs -> runs.flatMap { (n, len) -> List(len) { n } } }

        checkSelectionMatchesGather(al, arbRuns) { rows ->
            RunEndEncodedVector(al, LongVector(al, false)).apply { rows.forEach { writeLong(it as Long) } }
        }

        checkSelectionMatchesGather(al, arbRuns) { rows ->
            RunEndEncodedVector(al, openIidVec(al)).apply { rows.forEach { writeLongLong(it as Long, it) } }
        }
    }
}
