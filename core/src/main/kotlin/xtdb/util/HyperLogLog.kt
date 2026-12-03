@file:JvmName("HyperLogLog")
package xtdb.util

import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.IntVector
import xtdb.arrow.VectorReader
import xtdb.trie.ColumnName
import java.nio.ByteBuffer
import kotlin.math.ln
import kotlin.math.max
import kotlin.math.pow

typealias HLL = ByteBuffer

// http://dimacs.rutgers.edu/~graham/pubs/papers/cacm-sketch.pdf
// http://algo.inria.fr/flajolet/Publications/FlFuGaMe07.pdf

const val DEFAULT_BUFFER_SIZE: Int = Integer.BYTES * 1024

operator fun HLL.plusAssign(hash: Int) {
    val m = this.capacity() / Integer.BYTES
    val b = Integer.numberOfTrailingZeros(m)


    val j = (hash ushr (Integer.SIZE - b)) and (m - 1)
    val w = hash and ((1 shl (Integer.SIZE - b)) - 1)

    val position = j * Integer.BYTES
    val currentValue = this.getInt(position)
    val newValue = max(currentValue, (Integer.numberOfLeadingZeros(w) + 1) - b)

    this.putInt(position, newValue)
}

private const val TWO_TO_32 = 1L shl 32
private const val LARGEST_UNSIGNED_INT : Int = (TWO_TO_32 - 1).toInt()

@Suppress("unused")
fun HLL.estimate(): Double {
    val m = this.capacity() / Integer.BYTES

    var acc = 0.0
    for (i in 0 until this.capacity() step Integer.BYTES) {
        acc += 2.0.pow(-this.getInt(i))
    }

    val z = 1.0 / acc
    val alpha = 0.7213 / (1.0 + 1.079 / m)
    val e = alpha * m.toDouble().pow(2.0) * z

    // Small range correction
    if (e <= 2.5 * m) {
        var v = 0L
        for (i in 0 until this.capacity() step Integer.BYTES) {
            if (this.getInt(i) == 0) {
                v++
            }
        }

        return if (v == 0L) {
            e
        } else {
            m * ln(m.toDouble() / v)
        }
    }

    if (e > LARGEST_UNSIGNED_INT / 30.0 ) {
        return TWO_TO_32 * ln(1.0 - e / LARGEST_UNSIGNED_INT)
    }

    return e
}

fun HLL.combine(hll: HLL): HLL {
    require(this.capacity() == hll.capacity()) { "HyperLogLog buffers must have the same capacity" }

    val result = ByteBuffer.allocate(this.capacity())
    for (i in 0 until hll.capacity() step Integer.BYTES) {
        result.putInt(i, max(this.getInt(i), hll.getInt(i)))
    }
    return result
}

fun createHLL(bufferSize: Int = DEFAULT_BUFFER_SIZE): HLL = ByteBuffer.allocate(bufferSize)

fun toHLL(bytes: ByteArray): HLL = ByteBuffer.wrap(bytes)

// Nulls are excluded so that rows appended before a column entered the
// put schema (which read back as null at the column's vector position)
// don't inflate that column's cardinality.
fun VectorReader.computeHlls(al: BufferAllocator): Map<ColumnName, HLL> {
    val putVec = legForOrNull("put")?.vector ?: return emptyMap()

    return IntVector.open(al, false).use { hashes ->
        putVec.fieldNames.orEmpty().associateWith { colName ->
            createHLL().also { hll ->
                val vec = putVec.fieldVector(colName)
                hashes.clear()
                vec.hashTo(hashes, al, Hasher.Xx())

                for (i in 0..<vec.valueCount) {
                    if (!vec.isNull(i)) {
                        hll += hashes.getInt(i)
                    }
                }
            }
        }
    }
}
