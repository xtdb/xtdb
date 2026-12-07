package xtdb.arrow

import xtdb.api.error.Fault
import com.google.flatbuffers.FlatBufferBuilder
import com.google.protobuf.ByteString
import com.google.protobuf.UnsafeByteOperations
import org.apache.arrow.flatbuf.MessageHeader
import org.apache.arrow.flatbuf.RecordBatch
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.vector.ipc.WriteChannel
import org.apache.arrow.vector.ipc.message.ArrowBuffer
import org.apache.arrow.vector.ipc.message.ArrowFieldNode
import org.apache.arrow.vector.ipc.message.FBSerializables
import org.apache.arrow.vector.ipc.message.IpcOption
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.apache.arrow.vector.ipc.message.MessageSerializer.IPC_CONTINUATION_TOKEN
import org.apache.arrow.vector.types.pojo.Schema
import java.lang.invoke.MethodHandles
import java.lang.invoke.VarHandle
import java.nio.ByteBuffer
import java.nio.ByteOrder.LITTLE_ENDIAN

/**
 * A sink that a relation's vectors write one page into — see [VectorReader.write].
 *
 * A vector writes its node, then its own buffers, then its children (Arrow's depth-first order), declaring each
 * buffer's byte length up front and generating its bytes into a [ByteSink] only if this sink wants them.
 * So one traversal serves three sinks: [Layout] measures a page, [Channel] streams it, [Heap] gathers it.
 * The framing is Arrow's own (`MessageSerializer`, `ArrowRecordBatch`'s aligned layout), so any Arrow reader reads it.
 */
sealed class PageOutput private constructor() {
    private val nodes = ArrayList<ArrowFieldNode>()
    private val buffers = ArrayList<ArrowBuffer>()
    internal var bodyLength = 0L
        private set

    private var nodeCount = 0
    private var bufferCount = 0
    private var digest = 0L

    protected abstract val recordsMetadata: Boolean

    internal fun writeNode(length: Int, nullCount: Int) {
        nodeCount++
        digest = (digest * 31 + length) * 31 + nullCount
        if (recordsMetadata) nodes += ArrowFieldNode(length.toLong(), nullCount.toLong())
    }

    internal fun writeBuffer(byteLen: Long, gen: (ByteSink) -> Unit) {
        bufferCount++
        digest = (digest * 31 + bodyLength) * 31 + byteLen
        if (recordsMetadata) buffers += ArrowBuffer(bodyLength, byteLen)
        if (byteLen == 0L) return

        val paddedLen = byteLen.roundUpTo8()
        bodyLength += paddedLen
        val generated = emit(byteLen, paddedLen, gen)
        if (generated != byteLen) throw Fault("a buffer declared $byteLen bytes and generated $generated", "xtdb/page-buffer-length-mismatch")
    }

    internal fun writeBuffer(src: ArrowBuf, srcOffset: Long, byteLen: Long) =
        writeBuffer(byteLen) { it.put(src, srcOffset, byteLen) }

    internal fun writeEmptyBuffer() = writeBuffer(0) {}

    internal abstract fun emit(byteLen: Long, paddedLen: Long, gen: (ByteSink) -> Unit): Long

    internal fun sameLayoutAs(other: PageOutput): Boolean =
        bodyLength == other.bodyLength && nodeCount == other.nodeCount && bufferCount == other.bufferCount && digest == other.digest

    // Built in the order `ArrowRecordBatch.writeTo` builds it, so the bytes match Arrow's own writer.
    internal fun recordBatchMetadata(rowCount: Int): ByteBuffer {
        val builder = FlatBufferBuilder()

        RecordBatch.startNodesVector(builder, nodes.size)
        val nodesOffset = FBSerializables.writeAllStructsToVector(builder, nodes)
        RecordBatch.startBuffersVector(builder, buffers.size)
        val buffersOffset = FBSerializables.writeAllStructsToVector(builder, buffers)

        RecordBatch.startRecordBatch(builder)
        RecordBatch.addLength(builder, rowCount.toLong())
        RecordBatch.addNodes(builder, nodesOffset)
        RecordBatch.addBuffers(builder, buffersOffset)
        val batchOffset = RecordBatch.endRecordBatch(builder)

        return MessageSerializer.serializeMessage(
            builder, MessageHeader.RecordBatch, batchOffset, bodyLength, IpcOption.DEFAULT
        )
    }

    /** The sizing pass: records the page's nodes and buffer lengths, and never generates a byte. */
    class Layout internal constructor() : PageOutput() {
        override val recordsMetadata get() = true

        override fun emit(byteLen: Long, paddedLen: Long, gen: (ByteSink) -> Unit) = byteLen
    }

    /**
     * The write pass: streams each buffer to [ch] as it is generated, padded to 8 bytes.
     * Keeps the same summary of the page as [Layout], so the caller can check the two passes agreed.
     * [scratch] is the caller's, so that it is allocated once per file rather than once per page.
     */
    class Channel internal constructor(private val ch: WriteChannel, scratch: ByteArray) : PageOutput() {
        override val recordsMetadata get() = false

        private val sink = ByteSink(scratch, { arr, n -> ch.write(ByteBuffer.wrap(arr, 0, n)) }, { bb -> ch.write(bb) })

        override fun emit(byteLen: Long, paddedLen: Long, gen: (ByteSink) -> Unit): Long {
            sink.reset()
            gen(sink)
            sink.flush()
            ch.writeZeros(paddedLen - byteLen)
            return sink.total
        }
    }

    /**
     * Gathers the page on the heap.
     * Each buffer is copied out of Arrow memory as it is written, so the stream this yields owns its bytes and
     * may outlive the vectors it came from.
     */
    class Heap internal constructor() : PageOutput() {
        private val body = mutableListOf<ByteString>()

        override val recordsMetadata get() = true

        override fun emit(byteLen: Long, paddedLen: Long, gen: (ByteSink) -> Unit): Long {
            val bytes = ByteArray(Math.toIntExact(paddedLen))
            val sink = ByteSink(bytes, { _, _ -> throw Fault("a heap buffer is sized to hold its bytes", "xtdb/page-buffer-length-mismatch") }, null)
            gen(sink)
            body += UnsafeByteOperations.unsafeWrap(bytes)
            return sink.total
        }

        internal fun toArrowStream(schema: Schema, rowCount: Int): ByteString =
            ByteString.copyFrom(
                listOf(
                    frame(MessageSerializer.serializeMetadata(schema, IpcOption.DEFAULT)),
                    frame(recordBatchMetadata(rowCount))
                ) + body + listOf(END_OF_STREAM)
            )
    }

    internal companion object {
        const val SCRATCH_SIZE = 64 * 1024
        private val END_OF_STREAM = ByteString.copyFrom(ByteArray(Int.SIZE_BYTES))

        private fun Long.roundUpTo8() = (this + 7) and 7L.inv()

        // `MessageSerializer.writeMessageBuffer`'s framing: continuation token, then the metadata length padded
        // so that the message ends on an 8-byte boundary, then the metadata and its padding.
        private fun frame(metadata: ByteBuffer): ByteString {
            val paddedLen = Math.toIntExact((metadata.remaining() + 8L).roundUpTo8() - 8)

            return UnsafeByteOperations.unsafeWrap(
                ByteArray(8 + paddedLen).also { bytes ->
                    ByteBuffer.wrap(bytes).order(LITTLE_ENDIAN)
                        .putInt(IPC_CONTINUATION_TOKEN)
                        .putInt(paddedLen)
                        .put(metadata)
                }
            )
        }
    }
}

internal class ByteSink(
    private val scratch: ByteArray,
    private val drain: (ByteArray, Int) -> Unit,
    private val direct: ((ByteBuffer) -> Unit)?
) {
    private var pos = 0
    internal var total = 0L
        private set

    internal fun reset() {
        pos = 0
        total = 0
    }

    internal fun flush() {
        if (pos > 0) drain(scratch, pos)
        pos = 0
    }

    private fun room(n: Int) {
        if (pos + n > scratch.size) flush()
        total += n
    }

    fun putByte(v: Byte) {
        room(1); scratch[pos] = v; pos += 1
    }

    fun putShort(v: Short) {
        room(2); SHORT_LE.set(scratch, pos, v); pos += 2
    }

    fun putInt(v: Int) {
        room(4); INT_LE.set(scratch, pos, v); pos += 4
    }

    fun putLong(v: Long) {
        room(8); LONG_LE.set(scratch, pos, v); pos += 8
    }

    fun put(src: ArrowBuf, srcOffset: Long, len: Long) {
        if (direct != null && len >= DIRECT_THRESHOLD) {
            flush()
            total += len
            direct(src.nioBuffer(srcOffset, Math.toIntExact(len)))
            return
        }

        var off = srcOffset
        var remaining = len
        while (remaining > 0) {
            if (pos == scratch.size) flush()
            val n = minOf(remaining, (scratch.size - pos).toLong()).toInt()
            src.getBytes(off, scratch, pos, n)
            pos += n; off += n; remaining -= n; total += n
        }
    }

    private companion object {
        val SHORT_LE: VarHandle = MethodHandles.byteArrayViewVarHandle(ShortArray::class.java, LITTLE_ENDIAN)
        val INT_LE: VarHandle = MethodHandles.byteArrayViewVarHandle(IntArray::class.java, LITTLE_ENDIAN)
        val LONG_LE: VarHandle = MethodHandles.byteArrayViewVarHandle(LongArray::class.java, LITTLE_ENDIAN)
        const val DIRECT_THRESHOLD = 4096L
    }
}
