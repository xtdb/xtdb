package xtdb.indexer

import xtdb.arrow.VectorReader
import xtdb.log.proto.TemporalMetadata

private inline fun setMinMax(vec: VectorReader, sel: IntArray?, set: (Long, Long) -> Unit) {
    var min = Long.MAX_VALUE
    var max = Long.MIN_VALUE

    if (sel == null) {
        for (rdr in vec.valueReader()) {
            val v = rdr.readLong()
            min = minOf(min, v)
            max = maxOf(max, v)
        }
    } else {
        for (idx in sel) {
            val v = vec.getLong(idx)
            min = minOf(min, v)
            max = maxOf(max, v)
        }
    }

    set(min, max)
}

/**
 * Widens the builder's bounds to cover the rows [sel] picks, or every row if [sel] is null.
 */
fun TemporalMetadata.Builder.update(validFrom: VectorReader, validTo: VectorReader, systemFrom: VectorReader, sel: IntArray?) = apply {
    setMinMax(validFrom, sel) { min, max ->
        minValidFrom = minOf(minValidFrom, min)
        maxValidFrom = maxOf(maxValidFrom, max)
    }

    setMinMax(validTo, sel) { min, max ->
        minValidTo = minOf(minValidTo, min)
        maxValidTo = maxOf(maxValidTo, max)
    }

    setMinMax(systemFrom, sel) { min, max ->
        minSystemFrom = minOf(minSystemFrom, min)
        maxSystemFrom = maxOf(maxSystemFrom, max)
    }
}
