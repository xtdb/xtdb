package xtdb.trie

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.ArrowWriter
import xtdb.storage.BufferPool
import xtdb.arrow.Relation
import xtdb.table.TableSlug

class DataFileWriter(
    al: BufferAllocator, private val bp: BufferPool,
    private val slug: TableSlug, private val trieKey: TrieKey, dataSchema: Schema,
) : AutoCloseable {
    val dataRel: Relation = Relation(al, dataSchema)

    private val dataFileWriter: ArrowWriter =
        runCatching { bp.openArrowWriter(slug.dataFilePath(trieKey), dataRel) }
            .onFailure { dataRel.close() }
            .getOrThrow()

    fun writePage() {
        dataFileWriter.writePage()
        dataRel.clear()
    }

    /** Writes rows `[startIdx, startIdx + len)` of [src] as a page, without copying them into [dataRel] first; [src] MUST have [dataRel]'s schema. */
    fun writePage(src: Relation, startIdx: Int, len: Int) = dataFileWriter.writePage(src, startIdx, len)

    suspend fun end(): FileSize = dataFileWriter.end()

    override fun close() {
        dataFileWriter.close()
        dataRel.close()
    }
}