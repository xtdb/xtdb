package xtdb.arrow.agg

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import xtdb.arrow.RelationReader
import xtdb.arrow.Vector
import xtdb.arrow.VectorType.Companion.I32
import xtdb.operator.distinct.DistinctRelationMap
import java.time.ZoneOffset.UTC

class GroupMapperTest {
    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    private fun GroupMapper.map(keys: List<Int>): Pair<List<Any?>, Int> =
        Vector.fromList(allocator, I32, keys).use { keyVec ->
            groupMapping(RelationReader.from(mapOf("k" to keyVec), keys.size))
                .let { it.groups.asList to it.groupCount }
        }

    @Test
    fun `the group count is every group assigned so far, including those a batch doesn't name`() {
        GroupMapper.Mapper(allocator, DistinctRelationMap(allocator, mapOf("k" to I32), listOf("k"), false, true, UTC)).use { mapper ->
            assertEquals(listOf(0, 1, 0) to 2, mapper.map(listOf(10, 20, 10)))
            assertEquals(listOf(0, 0) to 2, mapper.map(listOf(10, 10)))
            assertEquals(listOf(2, 1) to 3, mapper.map(listOf(30, 20)))
            assertEquals(emptyList<Int>() to 3, mapper.map(emptyList()))
        }
    }

    @Test
    fun `the null mapper assigns its one group with the first row`() {
        GroupMapper.Null(allocator).use { mapper ->
            assertEquals(emptyList<Int>() to 0, mapper.map(emptyList()))
            assertEquals(listOf(0, 0) to 1, mapper.map(listOf(1, 2)))
            assertEquals(emptyList<Int>() to 1, mapper.map(emptyList()))
        }
    }
}
