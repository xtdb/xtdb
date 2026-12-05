package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.VectorType.Companion.URI as URI_TYPE
import xtdb.test.AllocatorResolver
import java.net.URI

@ExtendWith(AllocatorResolver::class)
class UriVectorTest {

    @Test
    fun `a URI is stored in its normal form`(al: BufferAllocator) {
        Vector.fromList(al, URI_TYPE, listOf(URI("HTTP://Example.com/a/../b"), null)).use { v ->
            assertEquals(listOf(URI("http://example.com/b"), null), v.asList)
        }
    }
}
