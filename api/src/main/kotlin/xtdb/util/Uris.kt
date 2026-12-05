package xtdb.util

import xtdb.InternalApi
import xtdb.api.error.Incorrect
import java.net.URI
import java.net.URISyntaxException

// `@InternalApi` rather than `internal` because `xtdb-core`, and Clojure in both modules, call it.
/** @suppress */
@InternalApi
object Uris {
    @JvmStatic
    fun parse(s: String): URI =
        try {
            URI(s)
        } catch (e: URISyntaxException) {
            throw Incorrect("Cannot parse uri: $s - ${e.message}", "xtdb/malformed-uri", cause = e)
        }

    private fun isUnreserved(c: Char) =
        c in 'A'..'Z' || c in 'a'..'z' || c in '0'..'9' || c == '-' || c == '.' || c == '_' || c == '~'

    private fun isHexDigit(c: Char) = c in '0'..'9' || c in 'a'..'f' || c in 'A'..'F'

    private fun isUcsChar(cp: Int) =
        cp in 0xA0..0xD7FF || cp in 0xF900..0xFDCF || cp in 0xFDF0..0xFFEF
            || (cp in 0x10000..0xEFFFD && (cp and 0xFFFF) <= 0xFFFD && cp !in 0xE0000..0xE0FFF)

    private fun isPrivateUse(cp: Int) = cp in 0xE000..0xF8FF || cp in 0xF0000..0xFFFFD || cp in 0x100000..0x10FFFD

    private fun isBidiFormatting(cp: Int) = cp == 0x200E || cp == 0x200F || cp in 0x202A..0x202E

    /**
     * RFC 3987 §3.2 step 3: `ucschar` (§2.2), or `iprivate` in a query; not a bidi formatting character (§4.1).
     * `java.net.URI` also rejects ISO controls and space characters raw, so those stay escaped too.
     */
    private fun isDecodable(cp: Int, inQuery: Boolean) =
        (isUcsChar(cp) || (inQuery && isPrivateUse(cp)))
            && !isBidiFormatting(cp)
            && !Character.isISOControl(cp) && !Character.isSpaceChar(cp)

    private class Utf8Char(val codePoint: Int, val byteCount: Int)

    private fun decodeUtf8(bytes: List<Int>, start: Int): Utf8Char? {
        val b0 = bytes[start]
        val (byteCount, min) = when (b0) {
            in 0xC2..0xDF -> 2 to 0x80
            in 0xE0..0xEF -> 3 to 0x800
            in 0xF0..0xF4 -> 4 to 0x10000
            else -> return null
        }
        if (start + byteCount > bytes.size) return null

        var cp = b0 and (0x7F shr byteCount)
        for (i in start + 1 until start + byteCount) {
            val b = bytes[i]
            if (b and 0xC0 != 0x80) return null
            cp = (cp shl 6) or (b and 0x3F)
        }

        return if (cp < min || cp > 0x10FFFF || cp in 0xD800..0xDFFF) null else Utf8Char(cp, byteCount)
    }

    private fun StringBuilder.appendRun(run: List<Int>, inQuery: Boolean, decoded: (Char) -> Char) {
        var i = 0
        while (i < run.size) {
            val b = run[i]
            val c = b.toChar()
            val utf8 = decodeUtf8(run, i)

            when {
                isUnreserved(c) -> append(decoded(c)).also { i++ }
                utf8 != null && isDecodable(utf8.codePoint, inQuery) -> appendCodePoint(utf8.codePoint).also { i += utf8.byteCount }
                else -> append('%').append(HEX[b shr 4]).append(HEX[b and 0xF]).also { i++ }
            }
        }
    }

    private const val HEX = "0123456789ABCDEF"

    private fun normaliseEscapes(s: String, inQuery: Boolean = false, decoded: (Char) -> Char = { it }) = buildString {
        var i = 0
        while (i < s.length) {
            val run = ArrayList<Int>()
            while (i + 2 < s.length && s[i] == '%' && isHexDigit(s[i + 1]) && isHexDigit(s[i + 2])) {
                run.add(s.substring(i + 1, i + 3).toInt(16))
                i += 3
            }

            if (run.isEmpty()) append(s[i++]) else appendRun(run, inQuery, decoded)
        }
    }

    private fun lowercaseAscii(c: Char) = if (c in 'A'..'Z') c + ('a' - 'A') else c
    private fun lowercaseAscii(s: String) = String(CharArray(s.length) { lowercaseAscii(s[it]) })

    private fun normaliseHostPort(hostPort: String): String {
        if (!hostPort.startsWith('[')) return normaliseEscapes(lowercaseAscii(hostPort), decoded = ::lowercaseAscii)

        val address = hostPort.substringBefore(']').substringBefore('%')
        return lowercaseAscii(address) + hostPort.substring(address.length)
    }

    private fun normaliseAuthority(authority: String): String {
        val at = authority.indexOf('@')
        val userInfo = if (at < 0) "" else normaliseEscapes(authority.substring(0, at + 1))
        return userInfo + normaliseHostPort(authority.substring(at + 1))
    }

    /**
     * RFC 3986 §5.2.4 `remove_dot_segments`, for a path starting with `/`.
     */
    private fun removeDotSegments(path: String): String {
        val segments = path.substring(1).split('/')
        val out = ArrayList<String>(segments.size)

        segments.forEachIndexed { idx, seg ->
            val last = idx == segments.lastIndex
            when (seg) {
                "." -> if (last) out.add("")
                ".." -> {
                    out.removeLastOrNull()
                    if (last) out.add("")
                }
                else -> out.add(seg)
            }
        }

        return out.joinToString("/", prefix = "/")
    }

    /**
     * The form a URI takes once it's a value: RFC 3986 §6.2.2 syntax-based normalisation, then RFC 3987 §3.2's conversion from a URI to an IRI.
     *
     * - Percent-escapes of unreserved characters (`A-Z a-z 0-9 - . _ ~`) are decoded, in every component.
     * - A run of percent-escapes that is well-formed UTF-8 for a non-ASCII character is decoded to the character, in every component, where RFC 3987 admits it:
     *   a `ucschar`, or a private-use character (`iprivate`) only in the query; never a bidi formatting character (U+200E, U+200F, U+202A–U+202E).
     *   Characters `java.net.URI` rejects unescaped — ISO controls and space characters such as U+3000 — stay escaped too.
     *   Invalid, truncated or overlong UTF-8 and encoded surrogates stay escaped.
     * - Every other escape stays, its hex upper-cased.
     * - The scheme and the host are lower-cased, ASCII letters only; user info, path, query and fragment keep their case.
     *   An IPv6 literal's scope id (`[fe80::1%eth0]`) is kept as written: neither lower-cased nor escape-decoded.
     * - A path starting with `/` has its dot segments removed by `remove_dot_segments` (RFC 3986 §5.2.4), after decoding: empty segments are kept, and `..` above the root is dropped.
     *   A relative-path reference (`a/../b`) keeps its path as written.
     *   A path that would start `//` without an authority is written `/.//`, so that it doesn't parse as one.
     * - Nothing scheme-based (§6.2.3): a port is kept as written, an empty path stays empty, and `file:/a` stays `file:/a`.
     * - No Unicode normalisation (RFC 3987 §5.3.2.2): a precomposed `é` and `e` followed by a combining acute accent stay different.
     * - Non-ASCII characters are kept as characters, not percent-encoded.
     */
    @JvmStatic
    fun normalise(uri: URI): URI {
        val s = buildString {
            uri.scheme?.let { append(lowercaseAscii(it)).append(':') }

            if (uri.isOpaque) {
                val ssp = uri.rawSchemeSpecificPart
                append(normaliseEscapes(ssp.substringBefore('?')))
                if ('?' in ssp) append('?').append(normaliseEscapes(ssp.substringAfter('?'), inQuery = true))
            } else {
                val hasAuthority = uri.rawSchemeSpecificPart.startsWith("//")
                if (hasAuthority) append("//").append(normaliseAuthority(uri.rawAuthority ?: ""))

                val path = normaliseEscapes(uri.rawPath).let { if (it.startsWith('/')) removeDotSegments(it) else it }
                if (!hasAuthority && path.startsWith("//")) append("/.")
                append(path)

                uri.rawQuery?.let { append('?').append(normaliseEscapes(it, inQuery = true)) }
            }

            uri.rawFragment?.let { append('#').append(normaliseEscapes(it)) }
        }

        return URI(s)
    }
}
