package xtdb.arrow

import java.time.ZoneId
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.ValueVector
import org.apache.arrow.vector.VarCharVector
import xtdb.api.query.IKeyFn
import xtdb.arrow.VectorType.Scalar
import xtdb.arrow.extensions.UriType
import xtdb.arrow.extensions.XtExtensionVector
import xtdb.api.error.Incorrect
import java.net.URI
import java.net.URISyntaxException

class UriVector(override val inner: Utf8Vector) : ExtensionVector() {

    override val arrowType = UriType
    override val monoType = Scalar(arrowType)

    override fun getObject0(idx: Int, keyFn: IKeyFn<*>) =
        URI.create(inner.getObject0(idx, keyFn))

    override fun writeObject0(value: Any) = when (value) {
        is URI -> inner.writeObject(normalise(value).toString())
        else -> throw InvalidWriteObjectException(this, value)
    }

    override fun loadFromArrow(vec: ValueVector) {
        require(vec is XtExtensionVector<*>)
        val src = vec.underlyingVector as VarCharVector
        clear()
        repeat(src.valueCount) { idx ->
            if (src.isNull(idx)) writeNull() else writeObject(parse(src.getObject(idx).toString()))
        }
    }

    private fun normaliseInPlace() {
        val strs = List(valueCount) { idx -> inner.getObject(idx) as String? }
        clear()
        strs.forEach { if (it == null) writeNull() else writeObject(parse(it)) }
    }

    override fun writeValue0(v: ValueReader) = writeObject(v.readObject())

    override fun openSlice(al: BufferAllocator) = UriVector(inner.openSlice(al))

    override fun equiRows(other: Vector, zone: ZoneId) = if (other is UriVector) equiBytes(this, other) else null
    override fun compareRows(other: Vector, zone: ZoneId) = if (other is UriVector) compareBytes(this, other) else null

    companion object {
        private fun parse(s: String) =
            try {
                URI(s)
            } catch (e: URISyntaxException) {
                throw Incorrect("Cannot parse uri: $s - ${e.message}", "xtdb/malformed-uri", cause = e)
            }

        /**
         * Re-writes every URI in [vec], at any depth, in its normal form - for a vector whose buffers were loaded from Arrow that XTDB didn't write.
         *
         * @throws Incorrect `xtdb/malformed-uri` if a value isn't a URI.
         */
        @JvmStatic
        fun normaliseUris(vec: Vector) {
            if (vec is UriVector) vec.normaliseInPlace() else vec.vectors.forEach(::normaliseUris)
        }

        private val PERCENT_ESCAPE = Regex("%[0-9a-f]{2}", RegexOption.IGNORE_CASE)

        /**
         * The form a URI takes once it's a value: its scheme and host lower-cased, its percent-escapes' hex upper-cased, and the dot segments of an absolute path removed.
         * Two URIs [URI.equals] considers equal have the same normal form, so a stored URI's bytes decide its equality, hash and order.
         *
         * - Dot segments are removed as RFC 3986 §5.2.4's `remove_dot_segments` removes them: `..` above the root is dropped, and empty segments are kept, so `/a//b` stays as it is.
         * - A relative-path reference (`a/../b`) keeps its path as written: its dot segments mean something until it is resolved against a base.
         * - An opaque URI has no host or path to touch: only its scheme and escapes change.
         * - A host is written from its parsed parts, so a port written as `:080` or `:` is `:80` or absent.
         * - A hierarchical URI with a scheme and an absolute path but no authority is written with an empty one: `file:/a` is `file:///a`.
         */
        @JvmStatic
        fun normalise(uri: URI): URI {
            val s = buildString {
                uri.scheme?.let { append(it.lowercase()).append(':') }

                when {
                    uri.isOpaque -> append(uri.rawSchemeSpecificPart)

                    else -> {
                        val host = uri.host
                        val path = uri.rawPath.let { if (it.startsWith('/')) removeDotSegments(it) else it }

                        when {
                            host != null -> {
                                append("//")
                                uri.rawUserInfo?.let { append(it).append('@') }
                                append(host.lowercase())
                                if (uri.port != -1) append(':').append(uri.port)
                            }

                            uri.rawAuthority != null -> append("//").append(uri.rawAuthority)

                            uri.scheme != null && path.startsWith('/') -> append("//")

                            // `//a` would parse as an authority
                            path.startsWith("//") -> append("/.")
                        }

                        append(path)
                        uri.rawQuery?.let { append('?').append(it) }
                    }
                }

                uri.rawFragment?.let { append('#').append(it) }
            }

            return URI(PERCENT_ESCAPE.replace(s) { it.value.uppercase() })
        }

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
    }
}
