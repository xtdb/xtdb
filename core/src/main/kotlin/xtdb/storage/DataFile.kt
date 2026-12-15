package xtdb.storage

import io.micrometer.core.instrument.Counter
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import xtdb.arrow.ArrowUtil.arrowBufToRecordBatch
import xtdb.util.openReadableChannel
import xtdb.util.rethrowingChannelInterrupts
import java.io.EOFException
import java.nio.channels.FileChannel
import java.nio.file.Path

/**
 * An Arrow data file, opened to read its pages — see [BufferPool.openDataFile].
 */
interface DataFile : AutoCloseable {
    val footer: ArrowFooter

    /**
     * Returns the record batch of the given page; the caller closes it.
     */
    suspend fun getRecordBatch(idx: Int): ArrowRecordBatch
}

internal class PerPageDataFile(
    private val bp: BufferPool, private val key: Path, override val footer: ArrowFooter
) : DataFile {
    override suspend fun getRecordBatch(idx: Int) = bp.getRecordBatch(key, idx)

    override fun close() = Unit
}

internal fun ArrowFooter.block(idx: Int) =
    recordBatches.getOrNull(idx) ?: throw IndexOutOfBoundsException("Record batch index out of bounds of arrow file")

internal fun FileChannel.readRecordBatch(al: BufferAllocator, footer: ArrowFooter, idx: Int): ArrowRecordBatch {
    val block = footer.block(idx)
    val len = block.metadataLength + block.bodyLength

    return al.buffer(len).use { buf ->
        val nioBuf = buf.nioBuffer(0, Math.toIntExact(len))
        rethrowingChannelInterrupts {
            while (nioBuf.hasRemaining()) {
                if (read(nioBuf, block.offset + nioBuf.position()) < 0)
                    throw EOFException("Unexpected end of file reading record batch $idx")
            }
        }

        buf.arrowBufToRecordBatch(
            0, block.metadataLength, block.bodyLength,
            "Failed to deserialize record batch $idx, offset ${block.offset}"
        )
    }
}

internal class PathDataFile(
    private val al: BufferAllocator, private val path: Path, override val footer: ArrowFooter,
    private val recordBatchRequests: Counter?,
) : DataFile {
    override suspend fun getRecordBatch(idx: Int): ArrowRecordBatch {
        recordBatchRequests?.increment()
        return path.openReadableChannel().use { it.readRecordBatch(al, footer, idx) }
    }

    override fun close() = Unit
}
