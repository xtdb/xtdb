package xtdb.indexer

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.IntVector
import xtdb.arrow.VectorReader
import xtdb.hash.hashNonNullTo
import xtdb.trie.ColumnName
import xtdb.util.HLL
import xtdb.util.Hasher
import xtdb.util.createHLL
import xtdb.util.plus

// Nulls are excluded so that rows appended before a column entered the
// put schema (which read back as null at the column's vector position)
// don't inflate that column's cardinality.
fun computeHlls(al: BufferAllocator, opRdr: VectorReader): Map<ColumnName, HLL> {
    val putRdr = opRdr.legForOrNull("put")?.vector ?: return emptyMap()

    return IntVector.open(al, false).use { hashes ->
        putRdr.fieldNames.orEmpty().associateWith { col ->
            hashes.clear()
            putRdr.fieldVector(col).hashNonNullTo(hashes, Hasher.Xx())

            createHLL().also { hll ->
                for (i in 0 until hashes.valueCount) hll + hashes.getInt(i)
            }
        }
    }
}
