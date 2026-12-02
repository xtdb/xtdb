package xtdb.metadata

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.matchers.shouldBe
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.IntVector
import xtdb.arrow.Relation
import xtdb.arrow.STRUCT_TYPE
import xtdb.arrow.StructVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader
import xtdb.arrow.metadata.DoubleMinMax
import xtdb.arrow.metadata.MetadataFlavour
import xtdb.bloom.bloomContains
import xtdb.bloom.bloomHashes
import xtdb.test.AllocatorResolver
import xtdb.trie.MetadataFileWriter
import xtdb.trie.Trie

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
    fun `a metadata fold refuses a mask over a different number of rows than its vector`(al: BufferAllocator) {
        IntVector.open(al, false).use { intVec ->
            repeat(3) { intVec.writeInt(it) }
            val numeric = intVec.metadataFlavours.single() as MetadataFlavour.Numeric
            shouldThrow<IllegalStateException> { numeric.minMaxInto(DoubleMinMax(), Mask.all(4)) }
        }

        StructVector(al, true).use { structVec ->
            repeat(3) { structVec.writeObject(mapOf("a" to it.toLong())) }
            val struct = structVec.metadataFlavours.single() as MetadataFlavour.Struct
            shouldThrow<IllegalStateException> { struct.childMask(Mask.all(4)) }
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
        val docs = listOf(mapOf("a" to "foo"), null, mapOf("a" to "bar"))

        childMetadata(al, docs, "a", true) { structVec, colsVec, idx ->
            val bloomVec = colsVec.fieldVector("bytes").fieldVector("bloom")
            val childVec = structVec["a"]

            listOf(0, 1, 2).map { bloomContains(bloomVec, idx, bloomHashes(childVec, it)) }
        } shouldBe listOf(true, false, true)
    }

    private fun Any?.withBytesAsLists(): Any? = when (this) {
        is ByteArray -> toList()
        is Map<*, *> -> mapValues { it.value.withBytesAsLists() }
        is List<*> -> map { it.withBytesAsLists() }
        else -> this
    }

    private fun metadata(al: BufferAllocator, cols: Map<String, VectorReader>): List<Any?> =
        Relation(al, MetadataFileWriter.metaRelSchema(recencyBranches = false)).use { metaRel ->
            val colsVec = metaRel["nodes"].legFor("leaf").vector.fieldVector("columns").listElements
            val colMeta = ColumnMetadata(al, colsVec, calculateBlooms = true)
            cols.forEach { (name, col) -> colMeta.writeMetadata(name, col) }
            colsVec.asList.map { it.withBytesAsLists() }
        }

    /**
     * A page of [events] - a document is a put, a leg name a row of that leg - as it reads loaded from a file,
     * its buffers sized to its rows.
     */
    private fun loadedPage(al: BufferAllocator, events: List<Any>): Relation =
        Relation(al, Schema(listOf(Trie.dataRelSchema(null).findField("op")))).use { rel ->
            val opVec = rel["op"]
            val putVec = opVec.legFor("put", STRUCT_TYPE, false).vector

            for (event in events) {
                if (event is Map<*, *>) putVec.writeObject(event) else opVec.legFor(event as String).vector.writeNull()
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
}
