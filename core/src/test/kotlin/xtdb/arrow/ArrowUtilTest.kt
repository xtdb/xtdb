package xtdb.arrow

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.ipc.message.ArrowBlock
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.arrow.ArrowUtil.arrowBufToRecordBatch
import xtdb.arrow.ArrowUtil.readArrowFooter
import xtdb.arrow.ArrowUtil.toArrowRecordBatchView
import xtdb.arrow.VectorType.Companion.ofType
import java.io.IOException

class ArrowUtilTest {

    private lateinit var allocator: BufferAllocator

    @BeforeEach
    fun setUp() {
        allocator = RootAllocator()
    }

    @AfterEach
    fun tearDown() {
        allocator.close()
    }

    private fun assertFailedReadKeepsSharedBuffer(read: ArrowBuf.(ArrowBlock) -> ArrowRecordBatch) {
        val bytes = Relation(allocator, "i32" ofType VectorType.I32).use { rel ->
            rel.writeRows(mapOf("i32" to 1))
            rel.asArrowFile
        }

        val block = bytes.asChannel.readArrowFooter().recordBatches.single()
        val truncated = ArrowBlock(block.offset, block.metadataLength, block.bodyLength - 8)

        allocator.buffer(bytes.size.toLong()).use { buf ->
            buf.writeBytes(bytes)

            assertThrows<IOException> { buf.read(truncated) }
            assertEquals(1, buf.refCnt())

            buf.read(block).use { assertEquals(1, it.length) }
            assertEquals(1, buf.refCnt())
        }
    }

    @Test
    fun `arrowBufToRecordBatch leaves a shared buffer's refcount alone when the page is corrupt`() =
        assertFailedReadKeepsSharedBuffer { arrowBufToRecordBatch(it.offset, it.metadataLength, it.bodyLength) }

    @Test
    fun `toArrowRecordBatchView leaves a shared buffer's refcount alone when the page is corrupt`() =
        assertFailedReadKeepsSharedBuffer { toArrowRecordBatchView(it) }
}
