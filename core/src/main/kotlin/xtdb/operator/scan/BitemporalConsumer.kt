package xtdb.operator.scan

import com.carrotsearch.hppc.IntArrayList
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.*
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.operator.SelectionSpec
import xtdb.time.TEMPORAL_COL_NAMES
import xtdb.trie.ColumnName
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.util.closeAllOnCatch
import kotlin.Long.Companion.MAX_VALUE as MAX_LONG

class BitemporalConsumer(private val rels: List<RelBuilder>) {

    class RelBuilder private constructor(
        private val rel: RelationReader, private val contentColNames: List<ColumnName>,
        private val contentSel: IntArrayList,
        private val validFromVec: VectorWriter?, private val validToVec: VectorWriter?,
        private val systemFromVec: VectorWriter?, private val systemToVec: VectorWriter?
    ) : AutoCloseable {
        companion object {
            private inline fun <R> unlessNot(condition: Boolean, block: () -> R): R? =
                if (condition) block() else null

            fun open(
                al: BufferAllocator, rel: RelationReader, colNames: List<ColumnName>, contentSel: IntArrayList
            ): RelBuilder =
                mutableListOf<VectorWriter>().closeAllOnCatch { temporalVecs ->
                    fun openTemporalVec(name: String, nullable: Boolean): VectorWriter {
                        val vec = al.openVector(maybe(VectorType.INSTANT, nullable))
                        temporalVecs.add(vec)
                        return vec
                    }

                    RelBuilder(
                        rel, colNames.filterNot { it in TEMPORAL_COL_NAMES }, contentSel,
                        validFromVec = unlessNot("_valid_from" in colNames) { openTemporalVec("_valid_from", false) },
                        validToVec = unlessNot("_valid_to" in colNames) { openTemporalVec("_valid_to", true) },
                        systemFromVec = unlessNot("_system_from" in colNames) { openTemporalVec("_system_from", false) },
                        systemToVec = unlessNot("_system_to" in colNames) { openTemporalVec("_system_to", true) }
                    )
                }
        }

        fun accept(
            idx: Int,
            validFrom: Long, validTo: Long,
            systemFrom: Long, systemTo: Long
        ) {
            contentSel.add(idx)

            validFromVec?.writeLong(validFrom)
            validToVec?.let { if (validTo == MAX_LONG) it.writeNull() else it.writeLong(validTo) }
            systemFromVec?.writeLong(systemFrom)
            systemToVec?.let { if (systemTo == MAX_LONG) it.writeNull() else it.writeLong(systemTo) }
        }

        fun build(colPreds: List<SelectionSpec>): RelationReader {
            val (accepted, acceptedFootprint) = selection(contentSel.size(), rel.rowCount) { contentSel[it] }
            val all = build(accepted, acceptedFootprint) { it }

            val matching = colPreds.fold(Mask.all(all.rowCount)) { acc, colPred ->
                if (acc.cardinality == 0) acc else colPred.select(all, acc)
            }

            if (matching.cardinality == all.rowCount) return all

            val kept = matching.idxs
            val (keptSel, keptFootprint) = selection(kept.size, rel.rowCount) { accepted[kept[it]] }
            return build(keptSel, keptFootprint) { it.select(matching) }
        }

        private inline fun selection(size: Int, rowCount: Int, idx: (Int) -> Int): Pair<IntArray, Mask> {
            val sel = IntArray(size)
            val words = LongArray((rowCount + 63) ushr 6)
            for (i in 0 until size) {
                val row = idx(i)
                sel[i] = row
                words[row ushr 6] = words[row ushr 6] or (1L shl (row and 63))
            }
            return sel to Mask.ofWords(words, rowCount)
        }

        private inline fun build(
            selArray: IntArray, footprint: Mask, temporal: (RelationReader) -> RelationReader
        ): RelationReader {
            val opRdr = rel["op"]
            val putReader =
                // an erase-only leaf writes `put` as an empty struct (see #4577) — treat that as
                // "no puts here" rather than merging its absent columns in. Checked via the struct's
                // children rather than `_id`-presence, matching CompactionMerge's emptiness test: not
                // every table mandates an `_id`, and the two predicates agree for every one that does.
                opRdr.legForOrNull("put")?.vector
                    ?.takeIf { putVec -> !putVec.fieldNames.isNullOrEmpty() }
                    ?.let { putVec ->
                        val (legSel, legFootprint) =
                            selection(selArray.size, putVec.valueCount) { opRdr.getLegOffset(selArray[it]) }
                        putVec.select(legSel, legFootprint)
                    }

            val cols = linkedMapOf<String, VectorReader>()

            for (colName in contentColNames)
                cols[colName] =
                    if (colName == "_iid") rel["_iid"].select(selArray, footprint)
                    else putReader?.fieldVectorOrNull(colName) ?: NullVector(true, selArray.size)

            val temporalCols = linkedMapOf<String, VectorReader>()
            validFromVec?.let { temporalCols["_valid_from"] = it }
            validToVec?.let { temporalCols["_valid_to"] = it }
            systemFromVec?.let { temporalCols["_system_from"] = it }
            systemToVec?.let { temporalCols["_system_to"] = it }
            cols.putAll(temporal(RelationReader.from(temporalCols, contentSel.size())).cols)

            return RelationReader.from(cols, selArray.size)
        }

        override fun close() {
            validFromVec?.close()
            validToVec?.close()
            systemFromVec?.close()
            systemToVec?.close()
        }
    }

    fun accept(
        relIdx: Int, rowIdx: Int,
        validFrom: Long, validTo: Long,
        systemFrom: Long, systemTo: Long
    ) {
        rels[relIdx].accept(rowIdx, validFrom, validTo, systemFrom, systemTo)
    }
}
