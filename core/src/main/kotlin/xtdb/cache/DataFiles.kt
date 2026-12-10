package xtdb.cache

import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import kotlinx.coroutines.*
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.BufferLedger
import org.apache.arrow.memory.ForeignAllocation
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import xtdb.api.error.Busy
import xtdb.api.error.Fault
import xtdb.arrow.ArrowUtil.arrowBufToRecordBatch
import xtdb.storage.DataFile
import xtdb.util.logger
import xtdb.util.warn
import java.lang.foreign.Arena
import java.lang.foreign.MemorySegment
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Semaphore
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

private val LOGGER = DataFiles::class.logger

// each mapped file is a VMA, and vm.max_map_count defaults to 65530 per process - half of it leaves room for the JVM's own mappings and the memory cache's
internal const val MAX_MAPPED_DATA_FILES = 32768

/**
 * The node's mapped data files, shared by every database on it.
 *
 * A file is mapped once, however many readers it has; a mapping is in use while a page buffer over it is live, and idle otherwise.
 * Concurrent readers of one page share its buffer, so its bytes are reserved against the allocator once.
 *
 * Idle mappings are unmapped, in Caffeine's eviction order, while their total size is over [maxIdleBytes].
 * A new file mapped at [maxMappedFiles], in use and idle together, unmaps the coldest idle one first;
 * when every mapping is in use, mapping another fails with [Busy] rather than waiting, as a reader waiting for a mapping may already hold others.
 *
 * A mapping still in use by a loaded page when this closes is unmapped when its last page is released.
 * A page buffer still held in this allocator when it closes, not yet loaded into a query's, is a leak, as with any Arrow allocator.
 */
internal class DataFiles(
    al: BufferAllocator,
    private val pathLoader: MemoryCache.PathLoader,
    dispatcher: CoroutineDispatcher,
    maxIdleBytes: Long,
    private val maxMappedFiles: Int = MAX_MAPPED_DATA_FILES,
) : AutoCloseable {

    // page buffers are wrapped here, then transferred to the reading query's allocator as they're loaded
    private val al = al.newChildAllocator("data-files", 0, Long.MAX_VALUE)

    // loads run here rather than on the first reader's coroutine, so that its cancellation doesn't fail the others waiting on the file
    private val scope = CoroutineScope(SupervisorJob() + dispatcher)

    // not a child of `scope`, so that a page released after close still unmaps its file
    private val unmapScope = CoroutineScope(SupervisorJob() + dispatcher)

    private val permits = Semaphore(maxMappedFiles)

    private val mappedFiles = AtomicInteger()
    private val mappedBytes = AtomicLong()

    @Volatile
    private var closed = false

    internal data class Stats(val mappedFiles: Int, val mappedBytes: Long)

    internal val stats get() = Stats(mappedFiles.get(), mappedBytes.get())

    private inner class Mapping(val key: Path, val arena: Arena, val segment: MemorySegment, val onUnmap: AutoCloseable?) {
        val size get() = segment.byteSize()

        private val unmapped = AtomicBoolean()

        init {
            mappedFiles.incrementAndGet()
            mappedBytes.addAndGet(size)
        }

        fun unmap() {
            if (!unmapped.compareAndSet(false, true)) return

            mappedFiles.decrementAndGet()
            mappedBytes.addAndGet(-size)

            try {
                try {
                    arena.close()
                } finally {
                    onUnmap?.close()
                }
            } catch (t: Throwable) {
                LOGGER.warn(t, "error unmapping $key")
            } finally {
                permits.release()
            }
        }
    }

    private inner class PageAllocation(
        val entry: FileEntry, val offset: Long, length: Long, address: Long
    ) : ForeignAllocation(length, address) {
        // Arrow 19's `wrapForeignAllocation` calls `release0` itself when it fails after reserving the bytes, but not when it fails before.
        private val released = AtomicBoolean()

        val isReleased get() = released.get()

        public override fun release0() {
            if (released.compareAndSet(false, true)) release(entry, this)
        }
    }

    private inner class Page(val allocation: PageAllocation, val buf: ArrowBuf) {
        // called outside any `compute`: Arrow calls `release0` holding the allocation manager's monitor, and `release0` computes
        fun retainOrNull(): ArrowBuf? {
            val ledger = buf.referenceManager as BufferLedger
            // Arrow releases the allocation under this monitor, so the check and the retain see it either alive or released
            synchronized(ledger.allocationManager) {
                return if (allocation.isReleased) null else ledger.retain(buf, al)
            }
        }
    }

    private class FileEntry(val key: Path) {
        val loaded = CompletableDeferred<Mapping>()

        @Volatile
        var mapping: Mapping? = null

        // readers counted from the moment they ask for the file, until their page is released;
        // changed only inside `cache.asMap().compute(key)`, which also re-weighs the entry
        @Volatile
        var liveCount = 0

        val pages = ConcurrentHashMap<Long, Page>()

        val isIdle get() = mapping != null && liveCount == 0
    }

    // An entry leaves the cache before its file is unmapped: with live pages it is unmapped at its last release, otherwise by whatever removed it.
    // Readers create a new entry for a key that has left, so a removed entry's `liveCount` only falls.
    private val cache: Cache<Path, FileEntry> = Caffeine.newBuilder()
        .maximumWeight(maxIdleBytes)
        .weigher<Path, FileEntry> { _, entry ->
            if (entry.liveCount > 0) 0 else entry.mapping?.size?.coerceAtMost(Int.MAX_VALUE.toLong())?.toInt() ?: 0
        }
        // so that maintenance and unmapping don't run on a releasing reader's thread, which holds Arrow's allocation-manager monitor
        .executor { r -> unmapScope.launch { r.run() } }
        .removalListener<Path, FileEntry> { _, entry, _ -> if (entry != null && entry.liveCount == 0) entry.mapping?.unmap() }
        .build()

    private fun closedFault(key: Path, cause: Throwable? = null) =
        Fault("Mapped data files closed", "xtdb.data-files/closed", mapOf("path" to key.toString()), cause)

    private fun failLoad(entry: FileEntry, cause: Throwable) {
        cache.asMap().remove(entry.key, entry)

        // a waiter's `await` would take a bare `CancellationException` for its own cancellation
        entry.loaded.completeExceptionally(
            when {
                cause !is CancellationException -> cause
                !scope.isActive -> closedFault(entry.key, cause)
                else -> Fault(
                    "Loading mapped data file cancelled", "xtdb.data-files/load-cancelled",
                    mapOf("path" to entry.key.toString()), cause
                )
            }
        )
    }

    private fun unmapIfIdle(key: Path): Mapping? {
        var evicted: Mapping? = null

        cache.asMap().compute(key) { _, cur ->
            if (cur != null && cur.isIdle) null.also { evicted = cur.mapping } else cur
        }

        return evicted?.also { it.unmap() }
    }

    private fun takePermit() {
        while (!permits.tryAcquire()) {
            // collected here and evicted outside, as the policy holds Caffeine's eviction lock while it walks the entries
            val coldestIdle = cache.policy().eviction().orElseThrow()
                .coldest { entries -> entries.filter { it.value.isIdle }.findFirst().map { it.key }.orElse(null) }
                ?: throw Busy(
                    "Every mapped data file is in use ($maxMappedFiles)",
                    "xtdb.data-files/mapping-cap-reached",
                    mapOf("max-mapped-files" to maxMappedFiles)
                )

            unmapIfIdle(coldestIdle)
        }
    }

    private suspend fun load(entry: FileEntry, fetch: MemoryCache.Fetch) {
        val mapping = try {
            takePermit()

            try {
                val (localPath, onUnmap) = fetch(entry.key)

                try {
                    val arena = Arena.ofShared()
                    try {
                        Mapping(entry.key, arena, pathLoader.load(localPath, arena), onUnmap)
                    } catch (t: Throwable) {
                        arena.close()
                        throw t
                    }
                } catch (t: Throwable) {
                    onUnmap?.close()
                    throw t
                }
            } catch (t: Throwable) {
                permits.release()
                throw t
            }
        } catch (t: Throwable) {
            failLoad(entry, t)
            return
        }

        entry.mapping = mapping
        entry.loaded.complete(mapping)

        var orphaned = false
        cache.asMap().compute(entry.key) { _, cur ->
            orphaned = cur !== entry && entry.liveCount == 0
            cur
        }

        if (orphaned) mapping.unmap()
    }

    private fun release(entry: FileEntry, allocation: PageAllocation? = null) {
        if (allocation != null)
            entry.pages.computeIfPresent(allocation.offset) { _, page -> page.takeUnless { it.allocation === allocation } }

        var orphaned = false
        cache.asMap().compute(entry.key) { _, cur ->
            entry.liveCount--
            orphaned = cur !== entry && entry.liveCount == 0
            cur
        }

        // `release0` calls this holding Arrow's allocation-manager monitor
        if (orphaned) entry.mapping?.let { mapping -> unmapScope.launch { mapping.unmap() } }
    }

    internal suspend fun awaitUnmaps() {
        cache.cleanUp()
        unmapScope.coroutineContext.job.children.toList().joinAll()
    }

    /**
     * Returns the file's mapping with one live page counted against it, which the caller owes a [release].
     */
    private suspend fun acquire(key: Path, fetch: MemoryCache.Fetch): Pair<FileEntry, Mapping> {
        var created: FileEntry? = null

        val entry = cache.asMap().compute(key) { _, cur ->
            if (closed) throw closedFault(key)
            (cur ?: FileEntry(key).also { created = it }).also { it.liveCount++ }
        }!!

        created?.let { newEntry ->
            scope.launch(CoroutineName("DataFiles-Load-$key")) { load(newEntry, fetch) }
                .invokeOnCompletion { cause -> if (cause != null) failLoad(newEntry, cause) }
        }

        return try {
            entry to entry.loaded.await()
        } catch (t: Throwable) {
            release(entry)
            throw t
        }
    }

    private suspend fun pageBuf(key: Path, fetch: MemoryCache.Fetch, offset: Long, length: Long): ArrowBuf {
        cache.getIfPresent(key)?.pages?.get(offset)?.retainOrNull()?.let { return it }

        val (entry, mapping) = acquire(key, fetch)

        val fileSize = mapping.size
        if (offset < 0 || length < 0 || offset > fileSize || length > fileSize - offset) {
            release(entry)
            throw Fault(
                "Slice out of bounds for $key: $offset+$length, file is $fileSize bytes",
                "xtdb.data-files/slice-out-of-bounds",
                mapOf("path" to key.toString(), "offset" to offset, "length" to length, "file-size" to fileSize)
            )
        }

        val allocation = PageAllocation(entry, offset, length, mapping.segment.address() + offset)

        val buf = try {
            al.wrapForeignAllocation(allocation)
        } catch (t: Throwable) {
            allocation.release0()
            throw t
        }

        entry.pages[offset] = Page(allocation, buf)

        return buf
    }

    fun open(key: Path, footer: ArrowFooter, fetch: MemoryCache.Fetch): DataFile = object : DataFile {
        override val footer = footer

        override suspend fun getRecordBatch(idx: Int): ArrowRecordBatch {
            val block = footer.recordBatches.getOrNull(idx)
                ?: throw Fault(
                    "Record batch index out of bounds of arrow file",
                    "xtdb.data-files/record-batch-out-of-bounds",
                    mapOf("path" to key.toString(), "idx" to idx, "record-batch-count" to footer.recordBatches.size)
                )

            return pageBuf(key, fetch, block.offset, block.metadataLength + block.bodyLength).use { buf ->
                buf.arrowBufToRecordBatch(
                    0, block.metadataLength, block.bodyLength,
                    "Failed opening record batch '$key' at block-idx $idx"
                )
            }
        }

        override fun close() = Unit
    }

    override fun close() {
        closed = true

        runBlocking { scope.coroutineContext.job.cancelAndJoin() }

        cache.invalidateAll()
        runBlocking { awaitUnmaps() }

        al.close()
    }
}
