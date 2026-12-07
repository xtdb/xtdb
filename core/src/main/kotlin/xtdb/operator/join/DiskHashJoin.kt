package xtdb.operator.join

import org.apache.arrow.memory.BufferAllocator
import xtdb.api.ICursor
import xtdb.arrow.IntVector
import xtdb.arrow.Relation
import xtdb.arrow.RelationReader
import xtdb.arrow.FieldName
import xtdb.arrow.VectorTypes
import xtdb.util.closeOnCatch
import java.util.function.Consumer

class DiskHashJoin private constructor(
    private val al: BufferAllocator, private val buildSide: BuildSide,
    private val probeCursor: ICursor, private val probeKeyColNames: List<FieldName>, private val probeShuffle: Shuffle,
    private val joinType: JoinType, comparatorFactory: ComparatorFactory,
) : ICursor {
    override val cursorType = "disk-hash-join"
    override val childCursors = listOf(probeCursor)

    private val partCount = buildSide.partCount
    private val probeBlockCount = probeShuffle.blockCount

    private val stepsPerPart = probeBlockCount + 1

    private var step: Int = -1
    private val probeRel = Relation(al, probeShuffle.schema)
    private val probeColNames = probeRel.schema.fields.map { it.name }
    private val hashCol = IntVector.open(al, false)
    private val probeSide = ProbeSide(al, buildSide, probeKeyColNames, comparatorFactory)

    override fun tryAdvance(c: Consumer<in RelationReader>): Boolean {
        while (true) {
            if (++step >= stepsPerPart * partCount) return false

            val partIdx = step / stepsPerPart
            val blockIdx = step.mod(stepsPerPart)

            if (blockIdx == 0) buildSide.loadPart(partIdx)

            if (blockIdx == probeBlockCount) {
                buildSide.unmatchedIdxsRel(probeColNames, joinType)
                    ?.let { unmatchedIdxsRel ->
                        c.accept(unmatchedIdxsRel)
                        return true
                    }
            } else {
                probeShuffle.loadDataPage(probeRel, blockIdx, partIdx)
                if (probeRel.rowCount == 0) continue

                probeShuffle.loadHashPage(hashCol, blockIdx, partIdx)

                val joinedRel = joinType.probe(probeSide.forBatch(probeRel, hashCol))

                if (joinedRel.rowCount > 0) {
                    c.accept(joinedRel)
                    return true
                }
            }
        }
    }

    override fun close() {
        probeSide.close()
        hashCol.close()
        probeRel.close()
        probeShuffle.close()
        probeCursor.close()
        // we don't own buildSide
    }

    companion object {
        @JvmStatic
        fun open(
            al: BufferAllocator,
            buildSide: BuildSide, probeCursor: ICursor,
            probeVecTypes: VectorTypes, probeKeyColNames: List<FieldName>,
            joinType: JoinType, comparatorFactory: ComparatorFactory,
        ): DiskHashJoin =
            Relation(al, probeVecTypes).use { blockRel ->
                Shuffle.open(al, blockRel, probeKeyColNames, buildSide.partCount).closeOnCatch { shuffle ->
                    probeCursor.forEachRemaining { inRel ->
                        blockRel.append(inRel)
                        if (blockRel.rowCount > buildSide.inMemoryThreshold) {
                            shuffle.shuffle()
                            blockRel.clear()
                        }
                    }

                    if (blockRel.rowCount > 0) shuffle.shuffle()
                    shuffle.end()

                    DiskHashJoin(
                        al, buildSide,
                        probeCursor, probeKeyColNames,
                        shuffle, joinType, comparatorFactory
                    )
                }
            }
    }
}
