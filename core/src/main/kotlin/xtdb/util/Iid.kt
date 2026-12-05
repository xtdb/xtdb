@file:JvmName("Iid")
@file:OptIn(InternalApi::class)
package xtdb.util

import clojure.lang.Keyword
import xtdb.InternalApi
import xtdb.asBytes
import xtdb.api.error.Incorrect
import java.net.URI
import java.security.MessageDigest
import java.util.Arrays
import java.util.UUID

@JvmField
val IID_COMPARATOR: Comparator<ByteArray> = Comparator { l, r -> Arrays.compareUnsigned(l, r) }

private val messageDigest = ThreadLocal.withInitial { MessageDigest.getInstance("SHA-256") }

val Any?.asIid: ByteArray
    get() = when (this) {
        is UUID -> this.asBytes
        else -> {
            val eidBytes = when (this) {
                is String -> "s$this".toByteArray()
                is Keyword -> "k$this".toByteArray()
                is URI -> "u${Uris.normalise(this)}".toByteArray()
                is Int, is Long, is Short, is Byte -> "i$this".toByteArray()
                else -> throw Incorrect(
                    "Invalid ID type: ${this?.javaClass?.name}",
                    "xtdb/invalid-id",
                    mapOf("type" to this?.javaClass?.name, "eid" to this)
                )
            }
            messageDigest.get().digest(eidBytes).copyOfRange(0, 16)
        }
    }