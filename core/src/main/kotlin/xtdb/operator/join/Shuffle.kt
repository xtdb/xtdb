package xtdb.operator.join

import com.carrotsearch.hppc.IntArrayList
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.IntVector
import xtdb.arrow.Relation
import xtdb.arrow.Relation.RelationUnloader
import xtdb.arrow.RelationReader
import xtdb.arrow.VectorWriter
import xtdb.expression.map.IndexHasher.Companion.hasher
import xtdb.trie.ColumnName
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.util.safelyOpening
import java.nio.file.Path
import kotlin.io.path.deleteIfExists

internal const val HASH_COL_NAME = "xt/join-hash"

class Shuffle private constructor(
    private val al: BufferAllocator, private val inDataRel: Relation, hashColNames: List<ColumnName>,

    val dataFile: Path, private val outDataRel: Relation, private val dataUnloader: RelationUnloader,
    val hashFile: Path, private val hashRel: Relation, private val hashUnloader: RelationUnloader,

    val partCount: Int
) : AutoCloseable {

    init {
        require(partCount > 0 && partCount.countOneBits() == 1) { "partCount ($partCount) must be a positive power of two" }
    }

    val schema get() = inDataRel.schema

    val partBits: Int = partCount.countTrailingZeroBits()
    private val hashMask: Int = partCount - 1
    private val approxRowsPerPart get() = inDataRel.rowCount / partCount

    private val dataRowCopier = inDataRel.rowCopier(outDataRel)
    private val hasher = inDataRel.hasher(hashColNames)
    private val hashes = IntVector.open(al, false)
    private val hashScratch = IntVector.open(al, false)
    private val hashCopier = RelationReader.from(mapOf(HASH_COL_NAME to hashes)).rowCopier(hashRel)

    fun shuffle() {
        val selections = Array(partCount) { IntArrayList(approxRowsPerPart) }

        hasher.hashTo(hashes, hashScratch, al)
        repeat(inDataRel.rowCount) { inIdx -> selections[hashes.getInt(inIdx) and hashMask].add(inIdx) }

        for (selection in selections) {
            outDataRel.clear()
            hashRel.clear()

            val selArray = selection.toArray()
            dataRowCopier.copyRows(selArray)
            hashCopier.copyRows(selArray)

            dataUnloader.writePage()
            hashUnloader.writePage()
        }
    }

    fun end() {
        dataUnloader.end()
        hashUnloader.end()
    }

    private var reloader: Relation.Loader? = null
    private var reloadDataRel: Relation? = null

    private val dataReloader get() = reloader ?: Relation.loader(al, dataFile).also { this.reloader = it }

    /** The number of times [shuffle] was called; read only after [end]. */
    val blockCount: Int get() = dataReloader.pageCount / partCount

    private fun pageIdx(blockIdx: Int, partIdx: Int) = blockIdx * partCount + partIdx

    /** Gathers every block's page of the given partition into [dataRel]. */
    fun loadDataPart(dataRel: Relation, partIdx: Int) {
        dataRel.clear()
        val reloader = dataReloader
        val reloadDataRel = this.reloadDataRel ?: Relation(al, reloader.schema).also { this.reloadDataRel = it }

        repeat(blockCount) { blockIdx ->
            reloader.loadPage(pageIdx(blockIdx, partIdx), reloadDataRel)
            dataRel.append(reloadDataRel)
        }
    }

    /** Loads one block's page of the given partition into [dataRel], which must have this shuffle's [schema]. */
    fun loadDataPage(dataRel: Relation, blockIdx: Int, partIdx: Int) =
        dataReloader.loadPage(pageIdx(blockIdx, partIdx), dataRel)

    private var hashReloader: Relation.Loader? = null
    private var reloadHashRel: Relation? = null

    private fun loadHashPages(hashCol: VectorWriter, pageIdxs: IntProgression) {
        hashCol.clear()
        val reloader = this.hashReloader ?: Relation.loader(al, hashFile).also { this.hashReloader = it }
        val reloadHashRel = this.reloadHashRel ?: Relation(al, reloader.schema).also { this.reloadHashRel = it }

        val inCol = reloadHashRel[HASH_COL_NAME]
        for (pageIdx in pageIdxs) {
            reloader.loadPage(pageIdx, reloadHashRel)
            hashCol.append(inCol)
        }
    }

    /** Gathers the hashes of every block's page of the given partition into [hashCol], row for row with [loadDataPart]. */
    fun loadHashPart(hashCol: VectorWriter, partIdx: Int) =
        loadHashPages(hashCol, partIdx until blockCount * partCount step partCount)

    /** Loads the hashes of one block's page of the given partition into [hashCol], row for row with [loadDataPage]. */
    fun loadHashPage(hashCol: VectorWriter, blockIdx: Int, partIdx: Int) =
        pageIdx(blockIdx, partIdx).let { loadHashPages(hashCol, it..it) }

    override fun close() {
        reloadHashRel?.close()
        hashReloader?.close()
        reloadDataRel?.close()
        reloader?.close()

        dataUnloader.close()
        outDataRel.close()

        hashUnloader.close()
        hashRel.close()

        hashScratch.close()
        hashes.close()

        hashFile.deleteIfExists()
        dataFile.deleteIfExists()
    }

    companion object {
        /** Enough partitions that each is expected to hold between half a block's worth of rows and a whole one. */
        fun partCountFor(blockCount: Int): Int = (blockCount.takeHighestOneBit() shl 1).coerceAtLeast(1)

        fun open(
            al: BufferAllocator, inDataRel: Relation, hashColNames: List<ColumnName>, partCount: Int
        ): Shuffle = safelyOpening {
            val dataFile = openTempFile("xtdb-build-side-shuffle-", ".arrow")
            val outDataRel = open { Relation(al, inDataRel.schema) }
            val dataUnloader = open { outDataRel.startUnload(dataFile) }

            val hashFile = openTempFile("xtdb-build-side-shuffle-hash-", ".arrow")
            val outHashRel = open { Relation(al, HASH_COL_NAME ofType I32) }
            val hashUnloader = open { outHashRel.startUnload(hashFile) }

            Shuffle(
                al, inDataRel, hashColNames,
                dataFile, outDataRel, dataUnloader,
                hashFile, outHashRel, hashUnloader,
                partCount
            )
        }
    }
}
