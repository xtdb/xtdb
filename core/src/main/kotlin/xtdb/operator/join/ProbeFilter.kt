package xtdb.operator.join

import org.apache.arrow.memory.ArrowBuf
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.VectorReader
import xtdb.util.closeOnCatch

private const val BITS_PER_KEY = 12L

private const val BLOCK_MIX = -0x61c8864680b583ebL
private const val MASK_MIX = -0x3d4d51c2d82b14b1L

private fun Int.unsigned() = toLong() and 0xFFFFFFFFL

/**
 * A blocked Bloom filter over a build side's key hashes: each hash sets three bits inside one 64-bit word.
 *
 * Both the word and the bits come from the high bits of a multiplied hash, as a DiskHashJoin partition fixes the hash's low bits.
 */
internal class ProbeFilter private constructor(private val words: ArrowBuf, private val wordCount: Long) : AutoCloseable {

    private fun wordOffset(hash: Int): Long =
        (((hash.unsigned() * BLOCK_MIX) ushr 32) * wordCount ushr 32) shl 3

    private fun mask(hash: Int): Long {
        val mixed = hash.unsigned() * MASK_MIX
        return (1L shl (mixed ushr 58).toInt()) or
                (1L shl ((mixed ushr 52).toInt() and 63)) or
                (1L shl ((mixed ushr 46).toInt() and 63))
    }

    fun mayContain(hash: Int): Boolean {
        val mask = mask(hash)
        return (words.getLong(wordOffset(hash)) and mask) == mask
    }

    override fun close() = words.close()

    companion object {
        fun open(al: BufferAllocator, hashCol: VectorReader): ProbeFilter {
            val rowCount = hashCol.valueCount
            val wordCount = maxOf(1L, (rowCount * BITS_PER_KEY + 63) / 64)
            val words = al.buffer(wordCount shl 3).apply { setZero(0, capacity()) }

            return ProbeFilter(words, wordCount).closeOnCatch { filter ->
                repeat(rowCount) { idx ->
                    val hash = hashCol.getInt(idx)
                    val offset = filter.wordOffset(hash)
                    words.setLong(offset, words.getLong(offset) or filter.mask(hash))
                }
                filter
            }
        }
    }
}
