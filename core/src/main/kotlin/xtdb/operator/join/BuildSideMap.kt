package xtdb.operator.join

import org.apache.arrow.memory.BufferAllocator
import org.roaringbitmap.RoaringBitmap
import xtdb.arrow.IntVector
import xtdb.arrow.VectorReader
import xtdb.util.closeOnCatch
import java.util.function.IntUnaryOperator

private const val DEFAULT_LOAD_FACTOR = 0.6

private fun homeIdx(hash: Int, hashShift: Int, hashMask: Int) = (hash ushr hashShift) and hashMask

class BuildSideMap private constructor(
    private val srcIdxs: IntVector,
    private val srcHashes: IntVector,
    private val hashShift: Int,
    private val hashMask: Int,
) : AutoCloseable {

    var tombstones: RoaringBitmap? = null

    fun findValue(hash: Int, cmp: IntUnaryOperator, removeOnMatch: Boolean): Int {
        var lookupIdx = homeIdx(hash, hashShift, hashMask)

        while (true) {
            if (srcIdxs.isNull(lookupIdx)) return -1
            val idx = srcIdxs.getInt(lookupIdx)
            if ((tombstones == null || !tombstones!!.contains(idx)) && srcHashes.getInt(lookupIdx) == hash && cmp.applyAsInt(idx) == 1) {
                if (removeOnMatch) {
                    if (tombstones == null) tombstones = RoaringBitmap()
                    tombstones!!.add(idx)
                }
                return idx
            }
            lookupIdx = lookupIdx.inc() and hashMask
        }
    }

    class Cursor {
        private lateinit var map: BuildSideMap
        private var hash = 0
        private var slot = 0

        fun seek(map: BuildSideMap, hash: Int) {
            this.map = map
            this.hash = hash
            slot = homeIdx(hash, map.hashShift, map.hashMask)
        }

        /** The next build row whose hash is the sought one, tombstoned or not; -1 once there are none. */
        fun next(): Int {
            val map = map
            while (!map.srcIdxs.isNull(slot)) {
                val idx = slot
                slot = idx.inc() and map.hashMask
                if (map.srcHashes.getInt(idx) == hash) return map.srcIdxs.getInt(idx)
            }
            return -1
        }
    }

    override fun close() {
        srcHashes.close()
        srcIdxs.close()
    }

    companion object {
        internal fun hashBits(rowCount: Int, loadFactor: Double = DEFAULT_LOAD_FACTOR) =
            Long.SIZE_BITS - (rowCount / loadFactor).toLong().countLeadingZeroBits()

        internal fun IntVector.insertionIdx(maskedHash: Int, hashMask: Int, skipIndex: IntArray): Int {
            var insertionIdx = skipIndex[maskedHash]

            while (true) {
                if (isNull(insertionIdx)) {
                    skipIndex[maskedHash] = skipIndex[insertionIdx.inc() and hashMask]
                    return insertionIdx
                }
                val newIdx = insertionIdx.inc() and hashMask
                skipIndex[insertionIdx] = skipIndex[newIdx]
                insertionIdx = skipIndex[newIdx]
            }
        }

        @JvmStatic
        @JvmOverloads
        fun from(
            al: BufferAllocator, hashCol: VectorReader, hashShift: Int, loadFactor: Double = DEFAULT_LOAD_FACTOR
        ): BuildSideMap {

            val rowCount = hashCol.valueCount

            val hashBits = hashBits(rowCount, loadFactor)
            val mapSize = 1 shl hashBits
            val hashMask = mapSize - 1
            val skipIndex = IntArray(mapSize) { it }

            return IntVector.open(al, true, mapSize).closeOnCatch { srcIdxs ->
                IntVector.open(al, true, mapSize).closeOnCatch { srcHashes ->
                    repeat(rowCount) { idx ->
                        val hash = hashCol.getInt(idx)
                        val insertionIdx = srcIdxs.insertionIdx(homeIdx(hash, hashShift, hashMask), hashMask, skipIndex)

                        srcIdxs[insertionIdx] = idx
                        srcHashes[insertionIdx] = hash
                    }
                    BuildSideMap(srcIdxs, srcHashes, hashShift, hashMask)
                }
            }
        }
    }
}
