package xtdb.storage

import com.github.benmanes.caffeine.cache.Cache
import com.github.benmanes.caffeine.cache.Caffeine
import kotlinx.coroutines.runBlocking
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import xtdb.ArrowWriter
import xtdb.api.storage.ObjectStore.StoredObject
import xtdb.arrow.Relation
import xtdb.arrow.unsupported
import xtdb.api.error.Fault
import xtdb.util.StringUtil.asLexHex
import xtdb.util.StringUtil.fromLexHex
import xtdb.util.asPath
import java.nio.ByteBuffer
import java.nio.file.Path
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toJavaDuration

typealias StorageEpoch = Int

interface BufferPool : AutoCloseable {

    val epoch: StorageEpoch

    /**
     * Get the whole file as an on-heap byte array.
     *
     * This should only be used for small files (metadata) or testing purposes.
     */
    fun getByteArray(key: Path): ByteArray

    /**
     * Returns the footer of the given arrow file.
     *
     * Throws if not an arrow file.
     */
    suspend fun getFooter(key: Path): ArrowFooter

    /**
     * Returns a record batch of the given arrow file.
     *
     * Throws if not an arrow file or the record batch is out of bounds.
     */
    fun getRecordBatchSync(key: Path, idx: Int): ArrowRecordBatch = runBlocking { getRecordBatch(key, idx) }

    suspend fun getRecordBatch(key: Path, idx: Int): ArrowRecordBatch

    /**
     * Opens the given arrow file to read its data pages, until the returned [DataFile] is closed.
     *
     * Throws if not an arrow file.
     */
    suspend fun openDataFile(key: Path): DataFile = PerPageDataFile(this, key, getFooter(key))

    /**
     * Opens the given arrow file to read its pages straight from storage, bypassing the memory cache.
     *
     * The pool holds what the file needs to stay readable until the caller closes the returned loader.
     * A page the pool has to copy out of storage is copied into [al].
     *
     * Throws if not an arrow file.
     */
    suspend fun openDataFileLoader(al: BufferAllocator, key: Path): Relation.Loader

    /**
     * Stores an object in the buffer pool.
     *
     * Suspends: for a remote pool this is a network write, and holding a dispatcher thread across it
     * is what let one stalled upload take a node down (#5857). [putObjectSync] is the blocking bridge.
     */
    suspend fun putObject(key: Path, buffer: ByteBuffer)

    /** For callers that aren't coroutine-native — see [putObject]. */
    fun putObjectSync(key: Path, buffer: ByteBuffer) = runBlocking { putObject(key, buffer) }

    /**
     * Recursively lists all objects in the buffer pool
     *
     * Objects are returned in lexicographic order of their path names.
     */
    fun listAllObjects(): Iterable<StoredObject>

    /**
     * Recursively lists all objects in the buffer pool, under the given directory.
     *
     * Objects are returned in lexicographic order of their path names.
     */
    fun listAllObjects(dir: Path): Iterable<StoredObject>

    fun listAfter(dir: Path, afterKey: Path): Iterable<StoredObject> =
        listAllObjects(dir).filter { it.key > afterKey }

    suspend fun copyObject(src: Path, dest: Path)

    /** For callers that aren't coroutine-native — see [copyObject]. */
    fun copyObjectSync(src: Path, dest: Path) = runBlocking { copyObject(src, dest) }

    suspend fun deleteIfExists(key: Path)

    /** For callers that aren't coroutine-native — see [deleteIfExists]. */
    fun deleteIfExistsSync(key: Path) = runBlocking { deleteIfExists(key) }

    fun openArrowWriter(key: Path, rel: Relation): ArrowWriter

    companion object {
        @JvmField
        val UNUSED = UnusedBufferPool

        object UnusedBufferPool : BufferPool {
            override val epoch: StorageEpoch get() = unsupported("epoch")
            override fun getByteArray(key: Path) = unsupported("getByteArray")
            override suspend fun getFooter(key: Path) = unsupported("getFooter")
            override suspend fun getRecordBatch(key: Path, idx: Int) = unsupported("getRecordBatch")
            override suspend fun openDataFileLoader(al: BufferAllocator, key: Path) = unsupported("openDataFileLoader")
            override suspend fun putObject(key: Path, buffer: ByteBuffer) = unsupported("putObject")
            override fun listAllObjects() = unsupported("listAllObjects")
            override fun listAllObjects(dir: Path) = unsupported("listAllObjects")
            override suspend fun copyObject(src: Path, dest: Path) = unsupported("copyObject")
            override suspend fun deleteIfExists(key: Path) = unsupported("deleteIfExists")
            override fun openArrowWriter(key: Path, rel: Relation) = unsupported("openArrowWriter")

            override fun close() = Unit
        }
    }

}

private fun Path.parseBlockIndex(): Long? =
    Regex("b(\\p{XDigit}+)\\.binpb")
        .matchEntire(toString())
        ?.groups?.get(1)
        ?.value?.fromLexHex

private val latestAvailableBlockCache: Cache<BufferPool, Long> =
    Caffeine.newBuilder()
        .expireAfterWrite(10.seconds.toJavaDuration())
        .build()

fun BufferPool.latestAvailableBlockIndex(afterBlockIndex: Long? = null): Long? {
    latestAvailableBlockCache.getIfPresent(this)?.let { return it }
    val result = computeLatestAvailableBlockIndex(afterBlockIndex)
    if (result != null) latestAvailableBlockCache.put(this, result)
    return result
}

fun BufferPool.invalidateLatestAvailableBlockCache() = latestAvailableBlockCache.invalidate(this)

private fun BufferPool.computeLatestAvailableBlockIndex(afterBlockIndex: Long?): Long? {
    val objects = if (afterBlockIndex != null) {
        val afterKey = "blocks/b${afterBlockIndex.asLexHex}.binpb".asPath
        listAfter("blocks".asPath, afterKey)
    } else {
        listAllObjects("blocks".asPath)
    }
    return objects.lastOrNull()?.key?.fileName?.parseBlockIndex()
        ?: afterBlockIndex
}

/**
 * A wrapper around a BufferPool that prevents write operations.
 * Used for read-only database attachments.
 */
class ReadOnlyBufferPool(private val delegate: BufferPool) : BufferPool {
    override val epoch: StorageEpoch get() = delegate.epoch

    override fun getByteArray(key: Path): ByteArray = delegate.getByteArray(key)

    override suspend fun getFooter(key: Path): ArrowFooter = delegate.getFooter(key)

    override suspend fun getRecordBatch(key: Path, idx: Int): ArrowRecordBatch = delegate.getRecordBatch(key, idx)

    override suspend fun openDataFile(key: Path): DataFile = delegate.openDataFile(key)

    override suspend fun openDataFileLoader(al: BufferAllocator, key: Path) = delegate.openDataFileLoader(al, key)

    override suspend fun putObject(key: Path, buffer: ByteBuffer) {
        throw Fault("Attempted write to read-only storage: $key")
    }

    override fun listAllObjects(): Iterable<StoredObject> = delegate.listAllObjects()

    override fun listAllObjects(dir: Path): Iterable<StoredObject> = delegate.listAllObjects(dir)

    override fun listAfter(dir: Path, afterKey: Path): Iterable<StoredObject> = delegate.listAfter(dir, afterKey)

    override suspend fun copyObject(src: Path, dest: Path) {
        throw Fault("Attempted copy in read-only storage: $src -> $dest")
    }

    override suspend fun deleteIfExists(key: Path) {
        throw Fault("Attempted delete from read-only storage: $key")
    }

    override fun openArrowWriter(key: Path, rel: Relation): ArrowWriter {
        throw Fault("Attempted write to read-only storage: $key")
    }

    override fun close() {
        delegate.close()
    }
}
