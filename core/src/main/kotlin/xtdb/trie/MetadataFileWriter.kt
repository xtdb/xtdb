package xtdb.trie

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.DenseUnionVector
import xtdb.arrow.Relation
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
    private val dataRel: Relation,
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

    private val recencyBranches = dataRel.vectorForOrNull(Trie.RECENCY_COL) != null

    private val metaRel = Relation(al, metaRelSchema(recencyBranches))

    private val nodeWtr = metaRel["nodes"] as DenseUnionVector
    private val nullBranchLeg = nodeWtr.legFor("nil")

    private val iidBranchLeg = nodeWtr.legFor("branch-iid")
    private val iidBranchWtr = iidBranchLeg.vector
    private val iidBranchElWtr = iidBranchWtr.listElements

    private val recencyBranchLeg = if (recencyBranches) nodeWtr.legFor("branch-recency") else null

    private val leafLeg = nodeWtr.legFor("leaf")
    private val leafWtr = leafLeg.vector
    private val pageIdxWtr = leafWtr.fieldVector("data-page-idx")

    private val colsVec = leafWtr.fieldVector("columns")
    private val colMetaWriter = ColumnMetadata(al, colsVec.listElements, calculateBlooms)

    private var pageIdx = 0

    private var rowCount = 0
    private val temporalMetaBuilder = TemporalMetadata.newBuilder()

    fun writeNull(): RowIndex {
        val pos = nodeWtr.valueCount
        nullBranchLeg.vector.writeNull()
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
        val recencyBranchWtr = recencyBranchLeg.vector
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

    fun writeLeaf(): RowIndex = writeLeaf(dataRel, null)

    /**
     * The leaf whose page is the rows of [src] that [sel] picks - each at most once - or all of [src]'s rows if [sel] is null.
     * [src] has [dataRel]'s schema, but need not be [dataRel].
     */
    fun writeLeaf(src: Relation, sel: IntArray?): RowIndex {
        val metaPos = nodeWtr.valueCount

        val validFromVec = src["_valid_from"]
        val validToVec = src["_valid_to"]
        val systemFromVec = src["_system_from"]

        colMetaWriter.writeMetadata("_iid", src["_iid"], sel)
        colMetaWriter.writeMetadata("_valid_from", validFromVec, sel)
        colMetaWriter.writeMetadata("_valid_to", validToVec, sel)
        colMetaWriter.writeMetadata("_system_from", systemFromVec, sel)
        src.vectorForOrNull(Trie.RECENCY_COL)?.let { colMetaWriter.writeMetadata(Trie.RECENCY_COL, it, sel) }

        rowCount += sel?.size ?: src.rowCount
        temporalMetaBuilder?.update(validFromVec, validToVec, systemFromVec, sel)

        val opVec = src["op"]
        opVec.legForOrNull("put")?.let { putLeg ->
            val putVec = putLeg.vector
            val putSel = sel?.let { (opVec as DenseUnionVector).legSelections(it)[putLeg.typeId.toInt()] }

            for (colName in putVec.fieldNames.orEmpty()) {
                putVec.fieldVectorOrNull(colName)?.let { colMetaWriter.writeMetadata(colName, it, putSel) }
            }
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