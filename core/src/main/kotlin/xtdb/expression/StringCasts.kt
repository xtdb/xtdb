@file:JvmName("StringCasts")
@file:OptIn(InternalApi::class)

package xtdb.expression

import org.apache.commons.codec.DecoderException
import org.apache.commons.codec.binary.Hex
import xtdb.InternalApi
import xtdb.asByteBuffer
import xtdb.api.error.Incorrect
import xtdb.util.Uris
import java.nio.ByteBuffer
import java.util.UUID

private fun String.toUtf8Buffer(): ByteBuffer = ByteBuffer.wrap(toByteArray(Charsets.UTF_8))

private fun ByteBuffer.decodeUtf8(): String = Charsets.UTF_8.decode(duplicate()).toString()

private fun invalidInput(s: String, type: String, errorCode: String, cause: Exception) =
    Incorrect("data exception - invalid input for :$type: \"$s\"", errorCode, mapOf("value" to s, "type" to type), cause)

fun parseUuid(s: String): ByteBuffer =
    try {
        UUID.fromString(s).asByteBuffer
    } catch (e: IllegalArgumentException) {
        throw invalidInput(s, "uuid", "xtdb.expression/invalid-uuid", e)
    }

fun uuidToUtf8(buf: ByteBuffer): ByteBuffer = UUID(buf.getLong(0), buf.getLong(Long.SIZE_BYTES)).toString().toUtf8Buffer()

fun parseHex(s: String): ByteBuffer =
    try {
        ByteBuffer.wrap(Hex.decodeHex(s))
    } catch (e: DecoderException) {
        throw invalidInput(s, "varbinary", "xtdb.expression/invalid-hex", e)
    }

fun bytesToHex(bytes: ByteArray): ByteBuffer = "\\x${Hex.encodeHexString(bytes)}".toUtf8Buffer()

fun keywordToUtf8(buf: ByteBuffer): ByteBuffer = ":${buf.decodeUtf8()}".toUtf8Buffer()

fun utf8ToKeyword(buf: ByteBuffer): ByteBuffer = buf.decodeUtf8().removePrefix(":").toUtf8Buffer()

fun parseUri(s: String): ByteBuffer = Uris.normalise(Uris.parse(s)).toString().toUtf8Buffer()
