package xtdb.trie

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.BOOL
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.INSTANT
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.asListOf
import xtdb.arrow.VectorType.Companion.asStructOf
import xtdb.arrow.VectorType.Companion.asUnionFieldOf
import xtdb.arrow.VectorType.Companion.listTypeOf
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.structOf
import xtdb.arrow.schema
import xtdb.indexer.update
import xtdb.log.proto.TemporalMetadata
import xtdb.log.proto.TrieMetadata
import xtdb.metadata.ColumnMetadata
import xtdb.storage.BufferPool
import xtdb.table.TableSlug

class MetadataFileWriter(
    al: BufferAllocator, private val bp: BufferPool,
    private val slug: TableSlug, private val trieKey: TrieKey,
    private val dataRel: RelationReader,
    calculateBlooms: Boolean
) : AutoCloseable {
    companion object {

        /**
         * @param recencyBranches whether the trie may branch on recency - true only for data carrying [Trie.RECENCY_COL],
         *   so that files without it keep the schema earlier releases read.
         */
        @JvmStatic
        fun metaRelSchema(recencyBranches: Boolean) = schema(
            "nodes".asUnionFieldOf(
                listOfNotNull(
                    "nil" to VectorType.Null,
                    "branch-iid" asListOf maybe(I32),
                    if (recencyBranches) "branch-recency" asListOf structOf("max-recency" to INSTANT, "idx" to I32) else null,
                    "leaf".asStructOf(
                        "data-page-idx" to I32,
                        "columns" to listTypeOf(
                            structOf("col-name" to UTF8, "root-col?" to BOOL, "count" to I64),
                        )
                    )
                )
            )
        )
    }

    private val iidVec = dataRel["_iid"]
    private val validFromVec = dataRel["_valid_from"]
    private val validToVec = dataRel["_valid_to"]
    private val systemFromVec = dataRel["_system_from"]
    private val recencyVec = dataRel.vectorForOrNull(Trie.RECENCY_COL)

    private val opReader = dataRel["op"]
    private val putReader = opReader.legForOrNull("put")?.vector

    private val metaRel = Relation(al, metaRelSchema(recencyBranches = recencyVec != null))

    private val nodeWtr = metaRel["nodes"] as DenseUnionVector
    private val nullBranchLeg = nodeWtr.legFor("nil")

    private val iidBranchLeg = nodeWtr.legFor("branch-iid")
    private val iidBranchWtr = iidBranchLeg.raw
    private val iidBranchElWtr = iidBranchWtr.listElements

    private val recencyBranchLeg = recencyVec?.let { nodeWtr.legFor("branch-recency") }

    private val leafLeg = nodeWtr.legFor("leaf")
    private val leafWtr = leafLeg.raw
    private val pageIdxWtr = leafWtr.fieldVector("data-page-idx")

    private val colsVec = leafWtr.fieldVector("columns")
    private val colMetaWriter = ColumnMetadata(al, colsVec.listElements, calculateBlooms)

    private var pageIdx = 0

    private var rowCount = 0
    private val temporalMetaBuilder = TemporalMetadata.newBuilder()

    fun writeNull(): RowIndex {
        val pos = nodeWtr.valueCount
        nullBranchLeg.raw.writeNull()
        nullBranchLeg.endLeg()
        return pos
    }

    fun writeIidBranch(idxs: IntArray): Int {
        val rowIdx = nodeWtr.valueCount

        for (idx in idxs)
            if (idx < 0) iidBranchElWtr.writeNull() else iidBranchElWtr.writeInt(idx)

        iidBranchWtr.endList()
        iidBranchLeg.endLeg()
        metaRel.endRow()

        return rowIdx
    }

    /**
     * @param buckets each bucket's inclusive recency upper bound, ascending, with its subtree's [RowIndex]
     */
    fun writeRecencyBranch(buckets: List<Pair<RecencyMicros, RowIndex>>): RowIndex {
        val recencyBranchLeg = checkNotNull(recencyBranchLeg) { "data without ${Trie.RECENCY_COL} can't branch on recency" }
        val recencyBranchWtr = recencyBranchLeg.raw
        val bucketWtr = recencyBranchWtr.listElements
        val rowIdx = nodeWtr.valueCount

        for ((maxRecency, idx) in buckets) {
            bucketWtr.fieldVector("max-recency").writeLong(maxRecency)
            bucketWtr.fieldVector("idx").writeInt(idx)
            bucketWtr.endStruct()
        }

        recencyBranchWtr.endList()
        recencyBranchLeg.endLeg()
        metaRel.endRow()

        return rowIdx
    }

    fun writeLeaf(): RowIndex {
        val metaPos = nodeWtr.valueCount

        colMetaWriter.writeMetadata("_iid", iidVec)
        colMetaWriter.writeMetadata("_valid_from", validFromVec)
        colMetaWriter.writeMetadata("_valid_to", validToVec)
        colMetaWriter.writeMetadata("_system_from", systemFromVec)
        recencyVec?.let { colMetaWriter.writeMetadata(Trie.RECENCY_COL, it) }

        rowCount += dataRel.rowCount
        temporalMetaBuilder?.update(validFromVec, validToVec, systemFromVec)

        for (colName in putReader?.fieldNames.orEmpty()) {
            putReader?.fieldVectorOrNull(colName)?.let { colMetaWriter.writeMetadata(colName, it) }
        }

        colsVec.endList()

        pageIdxWtr.writeInt(pageIdx++)
        leafWtr.endStruct()
        leafLeg.endLeg()
        metaRel.endRow()

        return metaPos
    }

    suspend fun end(): TrieMetadata {
        bp.openArrowWriter(slug.metaFilePath(trieKey), metaRel)
            .use { metaFileWriter ->
                metaFileWriter.writePage()
                metaFileWriter.end()
            }

        return TrieMetadata.newBuilder()
            .also { if (rowCount > 0) it.setTemporalMetadata(temporalMetaBuilder) }
            .setRowCount(rowCount.toLong())
            .build()
    }

    override fun close() = metaRel.close()
}