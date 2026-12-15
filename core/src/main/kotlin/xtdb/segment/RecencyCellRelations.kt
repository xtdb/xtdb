package xtdb.segment

import com.carrotsearch.hppc.IntObjectHashMap
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.trie.ArrowHashTrie
import xtdb.util.closeAll

internal class RecencyCellRelations(private val al: BufferAllocator, private val loader: Relation.Loader) : AutoCloseable {

    private inner class Cell : AutoCloseable {
        val rel = Relation(al, loader.schema)
        var loadedPageIdx = -1

        fun load(dataPageIdx: Int): RelationReader {
            if (loadedPageIdx != dataPageIdx) {
                loadedPageIdx = -1
                loader.loadPage(dataPageIdx, rel)
                loadedPageIdx = dataPageIdx
            }
            return rel
        }

        override fun close() = rel.close()
    }

    private val cells = IntObjectHashMap<Cell>()

    fun load(leaf: ArrowHashTrie.Leaf): RelationReader =
        (cells.get(leaf.recencyCell) ?: Cell().also { cells.put(leaf.recencyCell, it) }).load(leaf.dataPageIndex)

    override fun close() = loader.use { cells.closeAll() }
}
