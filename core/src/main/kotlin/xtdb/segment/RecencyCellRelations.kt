package xtdb.segment

import com.carrotsearch.hppc.IntObjectHashMap
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.storage.DataFile
import xtdb.trie.ArrowHashTrie
import xtdb.util.closeAll

internal class RecencyCellRelations(private val al: BufferAllocator, private val dataFile: DataFile) : AutoCloseable {

    private inner class Cell : AutoCloseable {
        val rel = Relation(al, dataFile.footer.schema)
        var loadedPageIdx = -1

        suspend fun load(dataPageIdx: Int): RelationReader {
            if (loadedPageIdx != dataPageIdx) {
                loadedPageIdx = -1
                dataFile.getRecordBatch(dataPageIdx).use { rel.load(it) }
                loadedPageIdx = dataPageIdx
            }
            return rel
        }

        override fun close() = rel.close()
    }

    private val cells = IntObjectHashMap<Cell>()

    suspend fun load(leaf: ArrowHashTrie.Leaf): RelationReader =
        (cells.get(leaf.recencyCell) ?: Cell().also { cells.put(leaf.recencyCell, it) }).load(leaf.dataPageIndex)

    override fun close() = cells.closeAll()
}
