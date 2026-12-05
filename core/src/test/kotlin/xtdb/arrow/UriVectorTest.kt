package xtdb.arrow

import org.apache.arrow.memory.BufferAllocator
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.ExtendWith
import xtdb.arrow.UriVector.Companion.normalise
import xtdb.arrow.VectorType.Companion.URI as URI_TYPE
import xtdb.test.AllocatorResolver
import java.net.URI

@ExtendWith(AllocatorResolver::class)
class UriVectorTest {

    private fun norm(s: String) = normalise(URI(s)).toString()

    @Test
    fun `scheme and host are lower-cased, percent-escape hex upper-cased, dot segments removed`() {
        assertEquals("http://example.com/b?q=%2F#F%3A", norm("HTTP://Example.COM/a/../b?q=%2f#F%3a"))
        assertEquals("http://example.com/A/B", norm("http://example.com/./A/B"))
    }

    @Test
    fun `user info, path, query and fragment keep their case`() {
        assertEquals("https://User:Pass@example.com:8080/P?Q=R#S", norm("HTTPS://User:Pass@EXAMPLE.com:8080/P?Q=R#S"))
    }

    @Test
    fun `an opaque URI has only its scheme lower-cased and its escapes upper-cased`() {
        assertEquals("mailto:A@B.COM", norm("MAILTO:A@B.COM"))
        assertEquals("urn:isbn:A%2F", norm("URN:isbn:A%2f"))
    }

    @Test
    fun `an IPv6 host is lower-cased`() {
        assertEquals("http://[fe80::a]:80/a", norm("http://[FE80::A]:80/a"))
    }

    @Test
    fun `a registry-based authority is kept as written, as URI equality compares it case-sensitively`() {
        assertEquals("http://Ex_ample.com/a", norm("HTTP://Ex_ample.com/a"))
    }

    @Test
    fun `non-ASCII characters are kept, not percent-encoded`() {
        assertEquals("http://example.com/a%C3%A9é", norm("HTTP://EXAMPLE.com/a%c3%a9é"))
        assertEquals("http://Exämple.com/ä", norm("http://Exämple.com/ä"))
    }

    @Test
    fun `a port is written from its value`() {
        assertEquals("http://example.com:80/", norm("http://example.com:080/"))
        assertEquals("http://example.com/", norm("http://example.com:/"))
    }

    @Test
    fun `a scheme and an absolute path without an authority take an empty one`() {
        assertEquals("file:///a/b", norm("file:/a/b"))
        assertEquals("file:///a/b", norm("FILE:///a/b"))
    }

    @Test
    fun `dot segments are removed as RFC 3986 removes them, keeping empty segments`() {
        assertEquals("http://h/a//b", norm("http://h/a//b"))
        assertEquals("http://h/a/b", norm("http://h/a//../b"))
        assertEquals("http://h/a/", norm("http://h/a/b/.."))
        assertEquals("http://h/a/", norm("http://h/a/."))
        assertEquals("file:////server/share", norm("file:////server/share"))
    }

    @Test
    fun `dot segments above the root are dropped`() {
        assertEquals("http://h/", norm("http://h/a/b/../../.."))
        assertEquals("http://h/a", norm("http://h/../a"))
        assertEquals("/a", norm("/../a"))
    }

    @Test
    fun `a relative-path reference keeps its dot segments`() {
        assertEquals("a/../b/c", norm("a/../b/c"))
        assertEquals("../a", norm("../a"))
        assertEquals("./a:b", norm("./a:b"))
    }

    @Test
    fun `a relative reference is normalised without gaining a scheme or an authority`() {
        assertEquals("/a", norm("/a"))
        assertEquals("/b", norm("/a/../b"))
        assertEquals("//example.com/a", norm("//EXAMPLE.com/a"))
        assertEquals("/.//a", norm("/b/..//a"))
    }

    @Test
    fun `URIs that URI-equals considers equal have the same normal form`() {
        val pairs = listOf(
            "HTTP://Example.com/a%2f" to "http://example.com/a%2F",
            "http://example.com:080/" to "http://example.com:80/",
            "http://example.com:/" to "http://example.com/",
            "file:/a" to "file:///a",
            "http://[FE80::A]/" to "http://[fe80::a]/",
            "MAILTO:a%2fb" to "mailto:a%2Fb",
            "HTTP://h/a//%2e/b" to "http://h/a//%2E/b",
        )

        for ((l, r) in pairs) {
            assertEquals(URI(l), URI(r), "$l equals $r")
            assertEquals(norm(l), norm(r), "$l normalises as $r")
        }
    }

    @Test
    fun `the normal form is a fixed point`() {
        val cases = listOf(
            "HTTP://Example.COM/a/../b?q=%2f#F%3a" to "http://example.com/b?q=%2F#F%3A",
            "HTTPS://User:Pass@EXAMPLE.com:8080/P?Q=R#S" to "https://User:Pass@example.com:8080/P?Q=R#S",
            "MAILTO:A@B.COM" to "mailto:A@B.COM",
            "URN:isbn:A%2f" to "urn:isbn:A%2F",
            "http://[FE80::A]:80/a" to "http://[fe80::a]:80/a",
            "http://u@[::1]:8/" to "http://u@[::1]:8/",
            "HTTP://Ex_ample.com/a" to "http://Ex_ample.com/a",
            "HTTP://EXAMPLE.com/a%c3%a9é" to "http://example.com/a%C3%A9é",
            "http://Exämple.com/ä" to "http://Exämple.com/ä",
            "http://example.com:080/" to "http://example.com:80/",
            "http://example.com:/" to "http://example.com/",
            "file:/a/b" to "file:///a/b",
            "file:////a" to "file:////a",
            "file:/.//a" to "file:////a",
            "http:///a" to "http:///a",
            "http://h/a//b" to "http://h/a//b",
            "http://h/a//../b" to "http://h/a/b",
            "http://h/a/b/../../.." to "http://h/",
            "a/../b/c" to "a/../b/c",
            "./a:b" to "./a:b",
            "/a" to "/a",
            "/b/..//a" to "/.//a",
            "?q" to "?q",
            "#f" to "#f",
            "//EXAMPLE.com/a" to "//example.com/a",
            "http://a.com?q" to "http://a.com?q",
            "http://a.com#f" to "http://a.com#f",
        )

        for ((input, expected) in cases) {
            assertEquals(expected, norm(input), input)
            assertEquals(expected, norm(expected), "$expected is its own normal form")
        }
    }

    @Test
    fun `a URI is stored in its normal form`(al: BufferAllocator) {
        Vector.fromList(al, URI_TYPE, listOf(URI("HTTP://Example.com/a/../b"), null)).use { v ->
            assertEquals(listOf(URI("http://example.com/b"), null), v.asList)
        }
    }
}
