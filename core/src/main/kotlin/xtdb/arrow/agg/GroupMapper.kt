package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.Vector.Companion.openVector
import xtdb.arrow.VectorIndirection.Mask
import xtdb.arrow.VectorReader
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.operator.distinct.DistinctRelationMap
import xtdb.operator.distinct.DistinctRelationMap.Companion.insertedIdx

class GroupMapping(val rel: RelationReader, val groups: VectorReader) {
    internal fun groupCount(): Int {
        var max = -1
        for (idx in 0 until rel.rowCount) max = maxOf(max, groups.getInt(idx))
        return max + 1
    }

    internal fun groupsUnder(mask: Mask) = IntArray(rel.rowCount) { if (mask.isSet(it)) groups.getInt(it) else -1 }
}

interface GroupMapper : AutoCloseable {
    fun groupMapping(inRelation: RelationReader): GroupMapping
    fun finish(): RelationReader

    class Null(al: BufferAllocator) : GroupMapper {
        private val groups = al.openVector(I32)

        override fun groupMapping(inRelation: RelationReader): GroupMapping {
            groups.clear()
            repeat(inRelation.rowCount) {
                groups.writeInt(0)
            }

            return GroupMapping(inRelation, groups)
        }

        override fun finish(): RelationReader = RelationReader.from(emptyMap(), 1)

        override fun close() = groups.close()
    }

    class Mapper(al: BufferAllocator, private val relMap: DistinctRelationMap) : GroupMapper {
        private val groups = al.openVector(I32)

        override fun groupMapping(inRelation: RelationReader): GroupMapping {
            groups.clear()
            val builder = relMap.buildFromRelation(inRelation, relMap.hashesFor(inRelation))

            repeat(inRelation.rowCount) { idx ->
                groups.writeInt(insertedIdx(builder.addIfNotPresent(idx)))
            }

            return GroupMapping(inRelation, groups)
        }

        override fun finish(): RelationReader = relMap.getBuiltRelation()

        override fun close() {
            groups.close()
            relMap.close()
        }
    }
}
