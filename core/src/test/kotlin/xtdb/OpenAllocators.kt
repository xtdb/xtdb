package xtdb

import org.apache.arrow.memory.AllocationListener
import org.apache.arrow.memory.BufferAllocator
import java.util.concurrent.ConcurrentHashMap

/**
 * Which descendants of the allocator it listens to are open.
 *
 * Arrow reports an allocator closed over an open child only in debug mode, which the test tasks turn off.
 */
internal class OpenAllocators : AllocationListener {
    private val open = ConcurrentHashMap.newKeySet<BufferAllocator>()

    val names get() = open.map { it.name }

    override fun onChildAdded(parentAllocator: BufferAllocator, childAllocator: BufferAllocator) {
        open += childAllocator
    }

    override fun onChildRemoved(parentAllocator: BufferAllocator, childAllocator: BufferAllocator) {
        open -= childAllocator
    }
}
