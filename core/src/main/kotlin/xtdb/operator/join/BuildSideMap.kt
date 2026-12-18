package xtdb.operator.join

import org.apache.arrow.memory.BufferAllocator
import org.roaringbitmap.RoaringBitmap
import xtdb.arrow.IntVector
import xtdb.arrow.VectorReader
import xtdb.util.closeOnCatch
import java.util.function.IntUnaryOperator

private const val DEFAULT_LOAD_FACTOR = 0.6

// below this, the map's 8 B/slot fits a 32 KB L1d and a miss ends at its first empty slot, so filtering costs more than it saves
private const val PROBE_FILTER_MIN_SLOTS = 4096

private fun homeIdx(hash: Int, hashShift: Int, hashMask: Int) = (hash ushr hashShift) and hashMask

class BuildSideMap private constructor(
    private val srcIdxs: IntVector,
    private val srcHashes: IntVector,
    private val hashShift: Int,
    private val hashMask: Int,
    internal val probeFilter: ProbeFilter?,
) : AutoCloseable {

    var tombstones: RoaringBitmap? = null

    private fun rejects(hash: Int) = probeFilter?.mayContain(hash) == false

    fun findValue(hash: Int, cmp: IntUnaryOperator, removeOnMatch: Boolean): Int {
        if (rejects(hash)) return -1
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

    /** The build rows whose hash is the sought one, tombstoned or not. */
    inner class Cursor : IntIterator() {
        private var hash = 0
        private var slot = -1
        private var nextIdx = -1

        fun seek(hash: Int) {
            this.hash = hash
            slot = if (rejects(hash)) -1 else homeIdx(hash, hashShift, hashMask)
            nextIdx = -1
        }

        override fun hasNext(): Boolean {
            if (nextIdx >= 0) return true
            while (slot >= 0 && !srcIdxs.isNull(slot)) {
                val idx = slot
                slot = idx.inc() and hashMask
                if (srcHashes.getInt(idx) == hash) {
                    nextIdx = srcIdxs.getInt(idx)
                    return true
                }
            }
            slot = -1
            return false
        }

        override fun nextInt(): Int {
            if (!hasNext()) throw NoSuchElementException()
            return nextIdx.also { nextIdx = -1 }
        }
    }

    override fun close() {
        probeFilter?.close()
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
                    (if (mapSize >= PROBE_FILTER_MIN_SLOTS) ProbeFilter.open(al, hashCol) else null).closeOnCatch { probeFilter ->
                        BuildSideMap(srcIdxs, srcHashes, hashShift, hashMask, probeFilter)
                    }
                }
            }
        }
    }
}
