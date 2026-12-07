package xtdb.test

import com.carrotsearch.hppc.ByteArrayList
import xtdb.TaggedValue
import java.nio.ByteBuffer

/**
 * This value with binary as [ByteArrayList], so that two reads of the same data compare equal:
 * a `ByteArray` compares by identity, and never equals a `ByteBuffer` of the same bytes.
 * Recurses through maps, lists, sets and tagged values.
 */
fun Any?.withBytesByValue(): Any? = when (this) {
    is ByteArray -> ByteArrayList.from(*this)
    is ByteBuffer -> ByteArrayList.from(*ByteArray(remaining()).also { duplicate().get(it) })
    is TaggedValue -> TaggedValue(tag, value.withBytesByValue())
    is Map<*, *> -> entries.associate { (k, v) -> k.withBytesByValue() to v.withBytesByValue() }
    is Set<*> -> mapTo(LinkedHashSet()) { it.withBytesByValue() }
    is List<*> -> map { it.withBytesByValue() }
    else -> this
}
