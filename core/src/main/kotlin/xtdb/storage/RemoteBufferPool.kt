package xtdb.storage

import com.github.benmanes.caffeine.cache.AsyncCache
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.asExecutor
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.future.asDeferred
import kotlinx.coroutines.future.await
import kotlinx.coroutines.future.future
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.time.Duration.Companion.seconds
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import xtdb.ArrowWriter
import xtdb.IEvictBufferTest
import xtdb.api.storage.ObjectStore
import xtdb.api.storage.Storage.arrowFooterCache
import xtdb.arrow.ArrowUtil.arrowBufToRecordBatch
import xtdb.arrow.ArrowUtil.openArrowBufView
import xtdb.arrow.ArrowUtil.readArrowFooter
import xtdb.arrow.ArrowUtil.toByteArray
import xtdb.arrow.ArrowUtil.toByteBuffer
import xtdb.arrow.Relation
import xtdb.cache.DiskCache
import xtdb.cache.MemoryCache
import xtdb.multipart.SupportsMultipart
import xtdb.multipart.SupportsMultipart.Companion.uploadMultipartBuffers
import xtdb.trie.FileSize
import xtdb.util.*
import java.io.Closeable
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption.*
import kotlin.io.path.deleteIfExists
import kotlin.io.path.fileSize

internal class RemoteBufferPool(
    allocator: BufferAllocator,
    val objectStore: ObjectStore,
    private val memoryCache: MemoryCache.ForDatabase,
    private val diskCache: DiskCache.ForDatabase,
    meterRegistry: MeterRegistry? = null,
    override val epoch: StorageEpoch,
    private val ioDispatcher: CoroutineDispatcher = Dispatchers.IO,
    private val arrowFooterCache: AsyncCache<Path, ArrowFooter> = arrowFooterCache(),
) : BufferPool, IEvictBufferTest, Closeable {

    private val allocator = allocator.openChildAllocator("buffer-pool")

    private val scope = CoroutineScope(SupervisorJob() + ioDispatcher)

    private val recordBatchRequests: Counter? = meterRegistry?.counter("record-batch-requests")
    private val memCacheMisses: Counter? = meterRegistry?.counter("memory-cache-misses")
    private val diskCacheMisses: Counter? = meterRegistry?.counter("disk-cache-misses")
    private val networkWrite: Counter? = meterRegistry?.counter("buffer-pool.network.write")
    private val networkRead: Counter? = meterRegistry?.counter("buffer-pool.network.read")

    companion object {
        internal var minMultipartPartSize = 5 * 1024 * 1024

        private fun ArrowBuf.cuts(): List<Long> {
            val cuts = mutableListOf<Long>()
            var prevCut = 0L
            var cut = 0L

            for (block in this.readArrowFooter().recordBatches) {
                val offsetDelta = block.offset - cut
                val totalLength = offsetDelta + block.metadataLength + block.bodyLength
                val newCut = cut + totalLength
                val cutLen = newCut - prevCut

                if (cutLen >= minMultipartPartSize) {
                    cuts.add(newCut)
                    prevCut = newCut
                }

                cut = newCut
            }
            return cuts
        }

        private fun ArrowBuf.toParts(): List<ByteBuffer> {
            var prevCut = 0L
            val partBuffers = mutableListOf<ByteBuffer>()

            for (cut in cuts()) {
                partBuffers.add(toByteBuffer(prevCut, cut - prevCut))
                prevCut = cut
            }

            return partBuffers.also { it.add(toByteBuffer(prevCut, capacity() - prevCut)) }
        }
    }

    private suspend fun ObjectStore.uploadArrowFile(key: Path, tmpPath: Path) {
        val mmapBuffer = toMmapPath(tmpPath)

        if (this !is SupportsMultipart<*> || mmapBuffer.remaining() <= minMultipartPartSize) {
            withRequestTimeout("putObject $key") { putObject(key, mmapBuffer) }
        } else {
            mmapBuffer.openArrowBufView(allocator).use { uploadMultipartBuffers(key, it.toParts()) }
        }
    }

    // The one place object-store I/O crosses back out of coroutines: `DiskCache.Fetch` is a
    // future-returning functional interface, because the disk cache is a Caffeine `AsyncCache`.
    //
    // The timeout therefore has to go on the inside of the bridge. That's also the only correct place
    // for it: the future is shared between every concurrent reader of the key, so a bound owned by one
    // awaiter would tear down a fetch the others are still waiting on.
    private fun getObject(key: Path, tmpFile: Path) =
        scope.future {
            withRequestTimeout("getObject $key") { objectStore.getObject(key, tmpFile) }
                .also { path -> networkRead?.increment(path.fileSize().toDouble()) }
        }

    override fun getByteArray(key: Path): ByteArray = runBlocking {
        memoryCache.get(key) { k ->
            memCacheMisses?.increment()
            diskCache.get(k) { _, tmpFile ->
                diskCacheMisses?.increment()
                getObject(k, tmpFile)
            }.thenApply { entry -> Pair(entry.path, entry) }.await()
        }.use { it.toByteArray() }
    }

    // awaited outside the cache's bin lock: a loader that waits on the disk cache can deadlock the cache's own eviction.
    // Not a bare `await()`: on the caller's cancellation that cancels the future, which every caller for the key shares,
    // and a cancelled future never runs the `use` that unpins the disk-cache entry.
    override suspend fun getFooter(key: Path): ArrowFooter =
        arrowFooterCache.get(key) { _, _ ->
            diskCache
                .get(key) { k, tmpFile ->
                    diskCacheMisses?.increment()
                    getObject(k, tmpFile)
                }
                .thenApplyAsync(
                    { entry -> entry.use { it.path.openReadableChannel().use { ch -> ch.readArrowFooter() } } },
                    ioDispatcher.asExecutor()
                )
        }.asDeferred().await()

    override suspend fun getRecordBatch(key: Path, idx: Int): ArrowRecordBatch {
        recordBatchRequests?.increment()

        val footer = getFooter(key)
        val arrowBlock = footer.recordBatches.getOrNull(idx)
            ?: throw IndexOutOfBoundsException("Record batch index out of bounds of arrow file")

        return memoryCache.get(
            key,
            MemoryCache.Slice(arrowBlock.offset, arrowBlock.metadataLength + arrowBlock.bodyLength)
        ) { k ->
            memCacheMisses?.increment()
            diskCache.get(k) { _, tmpFile ->
                diskCacheMisses?.increment()
                getObject(k, tmpFile)
            }.thenApply { entry -> Pair(entry.path, entry) }.await()
        }.use { arrowBuf ->
            arrowBuf.arrowBufToRecordBatch(
                0, arrowBlock.metadataLength, arrowBlock.bodyLength,
                "Failed opening record batch '$key' at block-idx $idx"
            )
        }
    }

    override suspend fun openDataFile(key: Path): DataFile {
        val footer = getFooter(key)

        return object : DataFile {
            override val footer = footer

            override suspend fun getRecordBatch(idx: Int): ArrowRecordBatch {
                recordBatchRequests?.increment()

                val entry = diskCache.get(key) { k, tmpFile ->
                    diskCacheMisses?.increment()
                    getObject(k, tmpFile)
                }.awaitClosingIfCancelled()

                return entry.use { it.path.openReadableChannel().use { ch -> ch.readRecordBatch(allocator, footer, idx) } }
            }

            override fun close() = Unit
        }
    }

    override fun listAllObjects() = objectStore.listAllObjects()
    override fun listAllObjects(dir: Path) = objectStore.listAllObjects(dir)
    override fun listAfter(dir: Path, afterKey: Path) = objectStore.listAfter(dir, afterKey)
    override suspend fun copyObject(src: Path, dest: Path) =
        withRequestTimeout("copyObject $src -> $dest") { objectStore.copyObject(src, dest) }

    override suspend fun deleteIfExists(key: Path) =
        withRequestTimeout("deleteIfExists $key") { objectStore.deleteIfExists(key) }

    override fun openArrowWriter(key: Path, rel: Relation): ArrowWriter {
        val tmpPath = diskCache.createTempPath()

        return FileChannel.open(tmpPath, READ, WRITE, TRUNCATE_EXISTING)
            .closeOnCatch { fileChannel ->
                rel.startUnload(fileChannel).closeOnCatch { unloader ->
                    object : ArrowWriter {
                        override fun writePage() = unloader.writePage()

                        override suspend fun end(): FileSize {
                            unloader.end()
                            fileChannel.close()

                            val size = tmpPath.fileSize()
                            objectStore.uploadArrowFile(key, tmpPath)
                            networkWrite?.increment(size.toDouble())

                            diskCache.put(key, tmpPath)
                            return size
                        }

                        override fun close() {
                            unloader.close()
                            if (fileChannel.isOpen) fileChannel.close()
                            tmpPath.deleteIfExists()
                        }
                    }
                }
            }
    }

    override suspend fun putObject(key: Path, buffer: ByteBuffer) {
        networkWrite?.increment(buffer.capacity().toDouble())
        withRequestTimeout("putObject $key") { objectStore.putObject(key, buffer) }
    }

    override fun close() {
        runBlocking { withTimeout(5.seconds) { scope.coroutineContext.job.cancelAndJoin() } }
        objectStore.close()
        allocator.close()
    }
}
