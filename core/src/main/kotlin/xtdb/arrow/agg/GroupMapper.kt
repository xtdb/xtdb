package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorReader
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.operator.distinct.DistinctRelationMap
import xtdb.operator.distinct.DistinctRelationMap.Companion.insertedIdx

typealias GroupMapping = VectorReader

internal fun groupCount(groupMapping: GroupMapping, rowCount: Int): Int {
    var max = -1
    for (idx in 0 until rowCount) max = maxOf(max, groupMapping.getInt(idx))
    return max + 1
}

interface GroupMapper : AutoCloseable {
    fun groupMapping(inRelation: RelationReader): GroupMapping
    fun finish(): RelationReader

    class Null(al: BufferAllocator) : GroupMapper {
        private val groupMapping = al.openVector(I32)

        override fun groupMapping(inRelation: RelationReader): GroupMapping {
            groupMapping.clear()
            repeat(inRelation.rowCount) {
                groupMapping.writeInt(0)
            }

            return groupMapping
        }

        override fun finish(): RelationReader = RelationReader.from(emptyMap(), 1)

        override fun close() = groupMapping.close()
    }

    class Mapper(al: BufferAllocator, private val relMap: DistinctRelationMap) : GroupMapper {
        private val groupMapping = al.openVector(I32)

        override fun groupMapping(inRelation: RelationReader): GroupMapping {
            groupMapping.clear()
            val builder = relMap.buildFromRelation(inRelation, relMap.hashesFor(inRelation))

            repeat(inRelation.rowCount) { idx ->
                groupMapping.writeInt(insertedIdx(builder.addIfNotPresent(idx)))
            }

            return groupMapping
        }

        override fun finish(): RelationReader = relMap.getBuiltRelation()

        override fun close() {
            groupMapping.close()
            relMap.close()
        }
    }
}
