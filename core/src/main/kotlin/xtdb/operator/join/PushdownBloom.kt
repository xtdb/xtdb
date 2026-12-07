package xtdb.operator.join

import org.apache.arrow.memory.BufferAllocator
import org.roaringbitmap.buffer.ImmutableRoaringBitmap
import org.roaringbitmap.buffer.MutableRoaringBitmap
import xtdb.arrow.IntVector
import xtdb.arrow.VectorReader
import xtdb.bloom.BLOOM_BITS
import xtdb.bloom.BLOOM_K
import xtdb.bloom.bloomPositions
import xtdb.bloom.bloomToBitmap
import xtdb.util.Hasher
import kotlin.LazyThreadSafetyMode.NONE
import kotlin.math.exp
import kotlin.math.ln

private const val MIN_PRUNE_RATE = 0.02
private const val GIVE_UP_AFTER_TESTS = 128
private const val DISTINCT_SKETCH_BITS = 18

private enum class State { PENDING, ACTIVE, OFF }

/**
 * One build key column's bloom, pushed down to the probe side, where each scan asks it - through its own [forScan] - whether a page may hold a build key.
 *
 * A page whose bloom has `c` bits set is pruned by a build of `d` distinct non-null keys with probability ~ `exp(-d * K * c / 2^BLOOM_BITS)`,
 * so the bloom is filled, once, only when a page's `c` says it could prune - judged on the build's non-null row count, or failing that a linear-counting estimate of its distinct keys.
 *
 * Not thread-safe: a scan asks about its pages on one thread, and EXPLAIN ANALYZE reads the scans' filters on that thread once the query has run.
 *
 * @param buildCol borrowed from the build side, which outlives every probe scan.
 */
class PushdownBloom(private val al: BufferAllocator, private val buildCol: VectorReader) {

    private val buildKeys: Int by lazy(NONE) { (0 until buildCol.valueCount).count { !buildCol.isNull(it) } }

    // linear counting: Whang, Vander-Zanden & Taylor, "A Linear-Time Probabilistic Counting Algorithm for Database Applications" (1990)
    private val distinctKeys: Double by lazy(NONE) {
        val bits = 1 shl DISTINCT_SKETCH_BITS
        val sketch = LongArray(bits ushr 6)
        IntVector.open(al, false).use { hashes ->
            buildCol.hashTo(hashes, al, Hasher.Xx(), null)
            repeat(hashes.valueCount) { row ->
                if (!buildCol.isNull(row)) {
                    val bit = hashes.getInt(row) and (bits - 1)
                    sketch[bit ushr 6] = sketch[bit ushr 6] or (1L shl (bit and 63))
                }
            }
        }
        val zeros = bits - sketch.sumOf { it.countOneBits() }
        if (zeros == 0) buildKeys.toDouble() else minOf(-bits * ln(zeros.toDouble() / bits), buildKeys.toDouble())
    }

    private val bitmap: MutableRoaringBitmap by lazy(NONE) {
        MutableRoaringBitmap.bitmapOf(*bloomPositions(buildCol, al, null))
    }

    private fun prunes(pageCardinality: Int, keys: Double) =
        exp(-keys * BLOOM_K * pageCardinality / (1 shl BLOOM_BITS)) >= MIN_PRUNE_RATE

    private fun canPrune(pageCardinality: Int) =
        prunes(pageCardinality, buildKeys.toDouble()) || prunes(pageCardinality, distinctKeys)

    fun forScan() = ScanFilter()

    /**
     * One probe scan's use of the bloom.
     *
     * Pending until a page's cardinality says the bloom could prune it, keeping every page meanwhile; then active, testing each page against the filled bloom.
     * Turns off permanently, keeping every page, after [GIVE_UP_AFTER_TESTS] pending pages, or once at least [GIVE_UP_AFTER_TESTS] pages have been tested and fewer than [MIN_PRUNE_RATE] of them pruned.
     */
    inner class ScanFilter internal constructor() {
        private var state = State.PENDING
        private var pendingPages = 0L
        private var tested = 0L
        private var pruned = 0L

        /**
         * @param pageBloomRdr the page metadata's bloom vector, non-null at [idx]
         * @return false only if no build key can be in the page
         */
        fun mayContain(pageBloomRdr: VectorReader, idx: Int): Boolean {
            if (state == State.OFF) return true

            val page = bloomToBitmap(pageBloomRdr, idx) as ImmutableRoaringBitmap

            if (state == State.PENDING) {
                if (!canPrune(page.cardinality)) {
                    if (++pendingPages >= GIVE_UP_AFTER_TESTS) state = State.OFF
                    return true
                }
                state = State.ACTIVE
            }

            val hit = ImmutableRoaringBitmap.intersects(bitmap, page)
            tested++
            if (!hit) pruned++
            if (tested >= GIVE_UP_AFTER_TESTS && pruned < tested * MIN_PRUNE_RATE) state = State.OFF
            return hit
        }

        /**
         * For EXPLAIN ANALYZE: `state` is `pending`, `active` or `off`;
         * `pending-pages` were kept before the bloom could prune, `tested` were tested against the filled bloom and `pruned` of those pruned;
         * `cardinality` is the filled bloom's, while active.
         */
        fun explain(): Map<String, Any> =
            mapOf("state" to state.name.lowercase(), "pending-pages" to pendingPages, "tested" to tested, "pruned" to pruned) +
                (if (state == State.ACTIVE) mapOf("cardinality" to bitmap.cardinality) else emptyMap())
    }
}
