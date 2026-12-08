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

/**
 * One batch's rows mapped to their groups.
 *
 * @property groups each row's group index, an int.
 * @property groupCount the number of groups the mapper has assigned so far, across every batch: every index in [groups] is below it.
 */
class GroupMapping(val groups: VectorReader, val groupCount: Int)

interface GroupMapper : AutoCloseable {
    fun groupMapping(inRelation: RelationReader): GroupMapping
    fun finish(): RelationReader

    class Null(al: BufferAllocator) : GroupMapper {
        private val groups = al.openVector(I32)
        private var groupCount = 0

        override fun groupMapping(inRelation: RelationReader): GroupMapping {
            groups.clear()
            repeat(inRelation.rowCount) {
                groups.writeInt(0)
            }
            if (inRelation.rowCount > 0) groupCount = 1

            return GroupMapping(groups, groupCount)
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

            return GroupMapping(groups, relMap.getBuiltRelation().rowCount)
        }

        override fun finish(): RelationReader = relMap.getBuiltRelation()

        override fun close() {
            groups.close()
            relMap.close()
        }
    }
}
