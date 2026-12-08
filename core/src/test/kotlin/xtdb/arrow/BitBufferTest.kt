package xtdb.arrow

import io.kotest.assertions.throwables.shouldThrow
import io.kotest.core.tuple
import io.kotest.matchers.should
import io.kotest.matchers.shouldBe
import io.kotest.property.Arb
import io.kotest.property.arbitrary.*
import io.kotest.property.checkAll
import io.mockk.every
import io.mockk.mockk
import kotlinx.coroutines.test.runTest
import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.ReferenceManager
import org.apache.arrow.vector.util.DataSizeRoundingUtil.divideBy8Ceil
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.test.AllocatorResolver

@ExtendWith(AllocatorResolver::class)
class BitBufferTest {

    private fun BitBuffer.setBooleans(startIdx: Int, bits: List<Boolean>) {
        ensureCapacity(startIdx + bits.size)
        bits.forEachIndexed { i, bit -> setBit(startIdx + i, if (bit) 1 else 0) }
    }

    private fun BitBuffer.booleans(count: Int) = List(count) { getBoolean(it) }

    @Test
    fun testOpenSlice(al: BufferAllocator) = runTest {
        checkAll(
            arbitrary {
                val srcBits = Arb.list(Arb.boolean(), 0..128).bind()
                val split = Arb.nonNegativeInt(srcBits.size).bind()
                Pair(srcBits, split)
            }
        ) { (srcBits, split) ->
            BitBuffer(al).use { srcBuf ->
                val preSplit = srcBits.subList(0, split)
                srcBuf.setBooleans(0, preSplit)

                srcBuf.booleans(split) shouldBe preSplit

                srcBuf.openSlice(al).use { slice ->
                    slice.setBooleans(split, srcBits.subList(split, srcBits.size))

                    slice.booleans(srcBits.size) shouldBe srcBits
                }
            }
        }
    }

    @Test
    fun testUnloadReload(al: BufferAllocator) = runTest {
        checkAll(Arb.list(Arb.boolean(), 0..128)) { srcBits ->
            BitBuffer(al).use { srcBuf ->
                srcBuf.setBooleans(0, srcBits)

                val unloaded = mutableListOf<ArrowBuf>()
                srcBuf.unloadBuffer(unloaded, srcBits.size)
                BitBuffer(al).use { destBuf ->
                    val unloadedBuf = unloaded.first()
                    unloadedBuf.writerIndex() shouldBe divideBy8Ceil(srcBits.size)
                    destBuf.loadBuffer(unloadedBuf, srcBits.size)

                    destBuf.booleans(srcBits.size) shouldBe srcBits
                }
            }
        }
    }

    @Test
    fun testSetBitsProps(al: BufferAllocator) = runTest {
        checkAll(
            arbitrary {
                val srcBits = Arb.list(Arb.boolean(), 1..128).bind()
                val selection = Arb.intArray(Arb.int(0..64), Arb.nonNegativeInt(srcBits.size - 1)).bind()
                val destBits = Arb.list(Arb.boolean(), 0..16).bind()
                tuple(srcBits, selection, destBits)
            }
        ) { (srcBits, selection, destBits) ->
            BitBuffer(al).use { srcBuf ->
                srcBuf.setBooleans(0, srcBits)

                BitBuffer(al).use { dest ->
                    dest.setBooleans(0, destBits)
                    dest.ensureCapacity(destBits.size + selection.size)
                    dest.setBits(destBits.size, srcBuf, selection)

                    dest.booleans(destBits.size + selection.size) shouldBe destBits + selection.map { srcBits[it] }
                }
            }
        }
    }

    @Test
    fun testSetBitsRangeProps(al: BufferAllocator) = runTest {
        checkAll(
            arbitrary {
                val srcBits = Arb.list(Arb.boolean(), 1..128).bind()
                val startIdx = Arb.int(0..srcBits.size).bind()
                val len = Arb.int(0..srcBits.size - startIdx).bind()
                val destBits = Arb.list(Arb.boolean(), 0..16).bind()
                tuple(srcBits, startIdx, len, destBits)
            }
        ) { (srcBits, startIdx, len, destBits) ->
            BitBuffer(al).use { srcBuf ->
                srcBuf.setBooleans(0, srcBits)

                BitBuffer(al).use { dest ->
                    dest.setBooleans(0, destBits)
                    dest.ensureCapacity(destBits.size + len)
                    dest.setBits(destBits.size, srcBuf, startIdx, len)

                    dest.booleans(destBits.size + len) shouldBe destBits + srcBits.subList(startIdx, startIdx + len)
                }
            }
        }
    }

    @Test
    fun testSetOnes(al: BufferAllocator) = runTest {
        checkAll(Arb.list(Arb.boolean(), 0..32), Arb.nonNegativeInt(128)) { prefixBits, onesCount ->
            BitBuffer(al).use { buf ->
                buf.setBooleans(0, prefixBits)
                buf.ensureCapacity(prefixBits.size + onesCount)
                buf.setOnes(prefixBits.size, onesCount)

                val actual = buf.booleans(prefixBits.size + onesCount)
                actual.take(prefixBits.size) shouldBe prefixBits
                actual.drop(prefixBits.size).should { l -> l.all { it } }
            }
        }
    }

    @Test
    fun `a bulk set clears the bits past it in a byte it enters at bit 0`(al: BufferAllocator) {
        BitBuffer(al, 16).use { src ->
            src.setBooleans(0, List(16) { true })

            BitBuffer(al, 16).use { dest ->
                dest.setBooleans(0, List(16) { true })
                dest.setOnes(8, 3)
                dest.booleans(16) shouldBe List(8) { true } + List(3) { true } + List(5) { false }

                dest.setBooleans(0, List(16) { true })
                dest.setBits(8, src, 0, 3)
                dest.booleans(16) shouldBe List(8) { true } + List(3) { true } + List(5) { false }

                dest.setBooleans(0, List(16) { true })
                dest.setOnes(2, 3)
                dest.booleans(16) shouldBe List(16) { true }
            }
        }
    }

    private fun setWordOver(
        al: BufferAllocator, background: List<Boolean>, startBit: Int, word: Long, bitCount: Int
    ): Pair<List<Boolean>, List<Boolean>> =
        BitBuffer(al).use { buf ->
            buf.setBooleans(0, background)
            buf.setWord(startBit, word, bitCount)

            val expected = background.mapIndexed { i, bit ->
                if (i in startBit until startBit + bitCount) (word ushr (i - startBit)) and 1L == 1L else bit
            }

            buf.booleans(background.size) to expected
        }

    private val word = 0x0F0F00FFF0F0FF00L

    @Test
    fun `an aligned full word overwrites exactly its 64 bits`(al: BufferAllocator) {
        for (bg in listOf(true, false)) {
            val (actual, expected) = setWordOver(al, List(192) { bg }, 64, word, 64)
            actual shouldBe expected
        }
    }

    @Test
    fun `an unaligned word straddling a 64-bit boundary keeps the bits around it`(al: BufferAllocator) {
        for (bg in listOf(true, false)) {
            val (actual, expected) = setWordOver(al, List(192) { bg }, 37, word, 64)
            actual shouldBe expected
        }
    }

    @Test
    fun `a partial word writes only its low bitCount bits`(al: BufferAllocator) {
        for (bg in listOf(true, false)) {
            for (w in listOf(word, -1L, 0L)) {
                val (actual, expected) = setWordOver(al, List(32) { bg }, 3, w, 10)
                actual shouldBe expected
            }
        }
    }

    @Test
    fun testSetWordProps(al: BufferAllocator) = runTest {
        checkAll(
            Arb.list(Arb.boolean(), 192..192), Arb.int(0..128), Arb.int(0..64), Arb.long()
        ) { background, startBit, bitCount, word ->
            val (actual, expected) = setWordOver(al, background, startBit, word, bitCount)
            actual shouldBe expected
        }
    }

    @Test
    fun `a buffer whose load fails keeps the buffer it held`(al: BufferAllocator) {
        val refMgr = mockk<ReferenceManager>(relaxed = true)
        every { refMgr.transferOwnership(any(), any()) } throws OutOfMemoryError("Java heap space")

        BitBuffer(al).use { buf ->
            buf.setBooleans(0, listOf(true, false, true))

            shouldThrow<OutOfMemoryError> { buf.loadBuffer(ArrowBuf(refMgr, null, 8, 0), 8) }

            buf.booleans(3) shouldBe listOf(true, false, true)
        }
    }

    @Test
    fun `a zero-capacity load that fails while filling releases the buffer it replaced`(al: BufferAllocator) {
        val heldBuf = al.buffer(1)
        val loadedBuf = al.buffer(1)
        val fillingAl = mockk<BufferAllocator> {
            every { buffer(any()) } returns heldBuf andThen loadedBuf andThenThrows OutOfMemoryError("Java heap space")
            every { empty } returns al.empty
        }

        BitBuffer(fillingAl, 8).use { buf ->
            shouldThrow<OutOfMemoryError> { buf.loadBuffer(al.empty, 64) }

            heldBuf.refCnt() shouldBe 0
            buf.buf.refCnt() shouldBe 1
        }
    }

    @Test
    fun `a closed buffer releases its memory and can be loaded again`(al: BufferAllocator) {
        BitBuffer(al).use { buf ->
            buf.setBooleans(0, listOf(true, false, true))
            buf.close()

            al.allocatedMemory shouldBe 0

            BitBuffer(al).use { src ->
                src.setBooleans(0, listOf(false, true))
                buf.loadBuffer(mutableListOf<ArrowBuf>().also { src.unloadBuffer(it, 2) }.single(), 2)
            }

            buf.booleans(2) shouldBe listOf(false, true)
        }
    }
}
