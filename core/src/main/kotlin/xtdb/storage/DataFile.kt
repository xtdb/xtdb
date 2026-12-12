package xtdb.storage

import io.micrometer.core.instrument.Counter
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import java.nio.file.Path

/**
 * An Arrow data file, opened to read its pages — see [BufferPool.openDataFile].
 */
interface DataFile : AutoCloseable {
    val footer: ArrowFooter

    /**
     * Returns the record batch of the given page; the caller closes it.
     *
     * Throws if the record batch is out of bounds.
     */
    suspend fun getRecordBatch(idx: Int): ArrowRecordBatch
}

internal class PerPageDataFile(
    private val bp: BufferPool, private val key: Path, override val footer: ArrowFooter
) : DataFile {
    override suspend fun getRecordBatch(idx: Int) = bp.getRecordBatch(key, idx)

    override fun close() = Unit
}

internal fun DataFile.countingReads(recordBatchRequests: Counter?): DataFile {
    if (recordBatchRequests == null) return this
    val dataFile = this

    return object : DataFile by dataFile {
        override suspend fun getRecordBatch(idx: Int): ArrowRecordBatch {
            recordBatchRequests.increment()
            return dataFile.getRecordBatch(idx)
        }
    }
}
