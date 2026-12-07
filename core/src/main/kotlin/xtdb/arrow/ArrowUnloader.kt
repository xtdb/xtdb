package xtdb.arrow

import xtdb.api.error.Fault
import org.apache.arrow.vector.ipc.WriteChannel
import org.apache.arrow.vector.ipc.message.ArrowBlock
import org.apache.arrow.vector.ipc.message.ArrowFooter
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import org.apache.arrow.vector.ipc.message.MessageSerializer
import org.apache.arrow.vector.types.pojo.Schema
import xtdb.InternalApi
import xtdb.trie.FileSize
import java.nio.channels.ClosedByInterruptException
import java.nio.channels.WritableByteChannel

internal val MAGIC = "ARROW1".toByteArray()

class ArrowUnloader private constructor(
    private val ch: WriteChannel, private val schema: Schema, private val mode: Mode
) : AutoCloseable {

    private val arrowBlocks = mutableListOf<ArrowBlock>()

    private val scratch by lazy(LazyThreadSafetyMode.NONE) { ByteArray(PageOutput.SCRATCH_SIZE) }

    init {
        try {
            mode.start(ch)
            MessageSerializer.serialize(ch, schema)
        } catch (_: ClosedByInterruptException) {
            throw InterruptedException()
        }

    }

    enum class Mode {
        STREAM {
            override fun start(ch: WriteChannel) {
            }

            override fun end(ch: WriteChannel, schema: Schema, recordBlocks: MutableList<ArrowBlock>) {
                ch.writeIntLittleEndian(0)
            }
        },

        FILE {
            override fun start(ch: WriteChannel) {
                ch.write(MAGIC)
                ch.align()
            }

            override fun end(ch: WriteChannel, schema: Schema, recordBlocks: MutableList<ArrowBlock>) {
                STREAM.end(ch, schema, recordBlocks)

                val footerStart = ch.currentPosition
                ch.write(ArrowFooter(schema, emptyList(), recordBlocks), false)

                val footerLength = ch.currentPosition - footerStart
                check(footerLength > 0) { "Footer length must be positive" }
                ch.writeIntLittleEndian(footerLength.toInt())
                ch.write(MAGIC)
            }
        };

        abstract fun start(ch: WriteChannel)
        abstract fun end(ch: WriteChannel, schema: Schema, recordBlocks: MutableList<ArrowBlock>)
    }

    fun writeBatch(batch: ArrowRecordBatch) {
        try {
            MessageSerializer.serialize(ch, batch).also { arrowBlocks.add(it) }
        } catch (_: ClosedByInterruptException) {
            throw InterruptedException()
        }
    }

    /**
     * Writes rows `[startIdx, startIdx + len)` of [src] as one record batch, streaming each buffer to the channel; a zero [len] writes a zero-row batch.
     * Nothing is copied into vectors first: a sizing pass over the columns lays the page out, because a batch's metadata precedes its body, and a second pass streams the body.
     *
     * [src] MUST have this unloader's schema: a page of any other shape would leave the file unreadable, so it faults instead.
     */
    @OptIn(InternalApi::class)
    fun writePage(src: Relation, startIdx: Int, len: Int) {
        if (startIdx < 0 || len < 0 || startIdx + len > src.rowCount)
            throw Fault("rows $startIdx..<${startIdx + len} aren't within the page's ${src.rowCount}", "xtdb/page-range-out-of-bounds")

        if (src.schema != schema)
            throw Fault("the page's schema isn't the file's", "xtdb/page-schema-mismatch", mapOf("page-schema" to src.schema, "file-schema" to schema))

        try {
            val layout = PageOutput.Layout().also { out -> for (v in src.vecs.values) v.write(out, startIdx, len) }

            val start = ch.currentPosition
            val metadata = layout.recordBatchMetadata(len)

            // `MessageSerializer.serialize`'s framing: the metadata is padded so that the body starts on an 8-byte boundary
            var metadataLen = metadata.remaining()
            val padding = ((start + metadataLen + 8) % 8).toInt()
            if (padding != 0) metadataLen += 8 - padding

            ch.writeIntLittleEndian(MessageSerializer.IPC_CONTINUATION_TOKEN)
            ch.writeIntLittleEndian(metadataLen)
            ch.write(metadata)
            ch.align()

            val bodyStart = ch.currentPosition
            val out = PageOutput.Channel(ch, scratch).also { out -> for (v in src.vecs.values) v.write(out, startIdx, len) }

            if (!out.sameLayoutAs(layout)) throw Fault("the write pass laid out a different page from the sizing pass", "xtdb/page-layout-mismatch")
            if (ch.currentPosition - bodyStart != layout.bodyLength) throw Fault("page body length differs from its layout", "xtdb/page-layout-mismatch")

            arrowBlocks.add(ArrowBlock(start, metadataLen + 8, layout.bodyLength))
        } catch (_: ClosedByInterruptException) {
            throw InterruptedException()
        }
    }

    fun end(): FileSize {
        mode.end(ch, schema, arrowBlocks)
        return ch.currentPosition
    }

    override fun close() {
        ch.close()
    }

    companion object {
        @JvmOverloads
        @JvmStatic
        fun open(ch: WritableByteChannel, schema: Schema, mode: Mode = Mode.FILE) =
            ArrowUnloader(WriteChannel(ch), schema, mode)
    }
}