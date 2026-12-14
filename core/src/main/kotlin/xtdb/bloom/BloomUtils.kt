@file:JvmName("BloomUtils")

package xtdb.bloom

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.memory.util.ArrowBufPointer
import org.roaringbitmap.ImmutableBitmapDataProvider
import org.roaringbitmap.buffer.ImmutableRoaringBitmap
import xtdb.arrow.ArrowUtil.toByteBuffer
import xtdb.arrow.IntVector
import xtdb.arrow.VectorReader
import xtdb.util.Hasher
import java.nio.ByteOrder.LITTLE_ENDIAN

const val BLOOM_BITS = 22
const val BLOOM_K = 5

typealias BloomFilter = ImmutableBitmapDataProvider

fun bloomToBitmap(bloomRdr: VectorReader, idx: Int): BloomFilter {
    val pointer = ArrowBufPointer().apply {
        bloomRdr.getPointer(idx, this)
    }
    val nioBuffer = pointer.buf!!.toByteBuffer(pointer.offset, pointer.length).order(LITTLE_ENDIAN)
    return ImmutableRoaringBitmap(nioBuffer)
}

fun bloomContains(bloomRdr: VectorReader, idx: Int, hashes: IntArray) = bloomToBitmap(bloomRdr, idx).contains(hashes)

fun BloomFilter.contains(hashes: IntArray) = hashes.all { contains(it) }

/**
 * The bloom positions of each row of [sel], or else of each row of [col]: [BLOOM_K] per row, in row order.
 * Position `n` of a row is `xx + murmur3 * n`, masked to [BLOOM_BITS] bits, over the row's xxHash and Murmur3 hashes - the Kirsch-Mitzenmacher double hashing of
 * [Less Hashing, Same Performance](https://www.researchgate.net/publication/220770131_Less_Hashing_Same_Performance_Building_a_Better_Bloom_Filter), as Cassandra does.
 */
fun bloomPositions(col: VectorReader, al: BufferAllocator, sel: IntArray?): IntArray =
    IntVector.open(al, false).use { xxHashes ->
        IntVector.open(al, false).use { murmur3Hashes ->
            col.hashTo(xxHashes, al, Hasher.Xx(), sel)
            col.hashTo(murmur3Hashes, al, Hasher.Murmur3(), sel)

            val mask = (1 shl BLOOM_BITS) - 1
            val positions = IntArray(xxHashes.valueCount * BLOOM_K)

            repeat(xxHashes.valueCount) { row ->
                val hash1 = xxHashes.getInt(row)
                val hash2 = murmur3Hashes.getInt(row)
                repeat(BLOOM_K) { n -> positions[row * BLOOM_K + n] = mask and (hash1 + hash2 * n) }
            }

            positions
        }
    }

/**
 * The bloom positions of one value whose vector holds [bytes]: as [bloomPositions] gives them for a row of a vector that hashes its raw bytes.
 */
fun bloomPositions(bytes: ByteArray): IntArray {
    val hash1 = Hasher.Xx().hash(bytes)
    val hash2 = Hasher.Murmur3().hash(bytes)
    val mask = (1 shl BLOOM_BITS) - 1
    return IntArray(BLOOM_K) { n -> mask and (hash1 + hash2 * n) }
}
