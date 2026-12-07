package xtdb.util

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import xtdb.InternalApi
import xtdb.util.Uris.normalise
import java.net.URI

@OptIn(InternalApi::class)
class UrisTest {

    private fun norm(s: String) = normalise(URI(s)).toString()

    @Test
    fun `escapes of unreserved characters are decoded, in every component`() {
        assertEquals("http://example.com/~a-._?q=~#~", norm("http://ex%61mple.com/%7Ea%2D%2E%5F?q=%7e#%7E"))
        assertEquals("http://u~@h/", norm("http://u%7E@h/"))
        assertEquals("mailto:a~b", norm("mailto:a%7Eb"))
    }

    @Test
    fun `other escapes stay encoded, with their hex upper-cased`() {
        assertEquals("http://h/a%2Fb?q=%2F#%3A", norm("http://h/a%2fb?q=%2f#%3a"))
        assertEquals("urn:isbn:A%2F", norm("URN:isbn:A%2f"))
    }

    @Test
    fun `scheme and host are lower-cased, user info, path, query and fragment keep their case`() {
        assertEquals("https://User:Pass@example.com:8080/P?Q=R#S", norm("HTTPS://User:Pass@EXAMPLE.com:8080/P?Q=R#S"))
        assertEquals("mailto:A@B.COM", norm("MAILTO:A@B.COM"))
    }

    @Test
    fun `a decoded escape in the host is lower-cased with it`() {
        assertEquals("http://example.com/", norm("http://EX%41MPLE.com/"))
    }

    @Test
    fun `an IPv6 host is lower-cased`() {
        assertEquals("http://[fe80::a]:80/a", norm("http://[FE80::A]:80/a"))
    }

    @Test
    fun `an IPv6 literal's address is lower-cased, its scope id kept as written`() {
        assertEquals("http://[::1%41]/", norm("http://[::1%41]/"))
        assertEquals("http://[fe80::1%4a]/", norm("http://[fe80::1%4a]/"))
        assertEquals("http://[fe80::1%dead]/", norm("http://[fe80::1%dead]/"))
        assertEquals("http://[fe80::1%ETH0]/", norm("http://[fe80::1%ETH0]/"))
        assertEquals("http://U@[fe80::1%ETH0]:8080/", norm("HTTP://U@[FE80::1%ETH0]:8080/"))
    }

    @Test
    fun `a registry-based authority's host is lower-cased, its user info isn't`() {
        assertEquals("http://ex_ample.com/a", norm("HTTP://Ex_ample.COM/a"))
        assertEquals("s://U@h@x/p", norm("s://U@H@X/p"))
    }

    @Test
    fun `non-ASCII characters are kept as characters, and not case-mapped`() {
        assertEquals("http://example.com/aÉé", norm("HTTP://EXAMPLE.com/aÉé"))
        assertEquals("http://exÄmple.com/ä", norm("http://ExÄmple.com/ä"))
    }

    @Test
    fun `an escaped non-ASCII character is the same value as the character`() {
        assertEquals("http://h/café", norm("http://h/café"))
        assertEquals("http://h/café", norm("http://h/caf%C3%A9"))
        assertEquals("http://h/café", norm("http://h/caf%c3%a9"))
    }

    @Test
    fun `an escaped non-ASCII character is decoded in every component`() {
        assertEquals("http://é@é.com/é?é#é", norm("http://%C3%A9@%C3%A9.com/%C3%A9?%C3%A9#%C3%A9"))
        assertEquals("mailto:é?é", norm("mailto:%C3%A9?%C3%A9"))
    }

    @Test
    fun `a four-byte character is decoded`() {
        assertEquals("http://h/😀", norm("http://h/%F0%9F%98%80"))
    }

    @Test
    fun `invalid UTF-8 stays encoded`() {
        assertEquals("http://h/%C3A", norm("http://h/%c3%41"))
        assertEquals("http://h/%A9", norm("http://h/%a9"))
        assertEquals("http://h/%FF%FE", norm("http://h/%ff%fe"))
    }

    @Test
    fun `truncated UTF-8 stays encoded`() {
        assertEquals("http://h/%C3", norm("http://h/%c3"))
        assertEquals("http://h/%E2%82", norm("http://h/%e2%82"))
        assertEquals("http://h/%E2%82é", norm("http://h/%e2%82%c3%a9"))
        assertEquals("http://h/%C3/é", norm("http://h/%C3/%C3%A9"))
    }

    @Test
    fun `overlong UTF-8 stays encoded`() {
        assertEquals("http://h/%C0%AF", norm("http://h/%c0%af"))
        assertEquals("http://h/%E0%80%AF", norm("http://h/%e0%80%af"))
        assertEquals("http://h/%F0%80%80%AF", norm("http://h/%f0%80%80%af"))
        assertEquals("http://h/%E0%83%A9", norm("http://h/%e0%83%a9"))
        assertEquals("http://h/%F0%80%83%A9", norm("http://h/%f0%80%83%a9"))
    }

    @Test
    fun `an encoded surrogate stays encoded`() {
        assertEquals("http://h/%ED%A0%80", norm("http://h/%ed%a0%80"))
        assertEquals("http://h/%ED%A0%BD%ED%B8%80", norm("http://h/%ed%a0%bd%ed%b8%80"))
    }

    @Test
    fun `a code point above U+10FFFF stays encoded`() {
        assertEquals("http://h/%F4%90%80%80", norm("http://h/%f4%90%80%80"))
    }

    @Test
    fun `a private-use character stays encoded outside the query, and is decoded in it`() {
        assertEquals("http://h/%EE%80%80?\uE000#%EE%80%80", norm("http://h/%ee%80%80?%ee%80%80#%ee%80%80"))
        assertEquals("http://h/?\uDBC0\uDC00", norm("http://h/?%F4%80%80%80"))
        assertEquals("mailto:%EE%80%80?\uE000", norm("mailto:%ee%80%80?%ee%80%80"))
    }

    @Test
    fun `a non-character stays encoded`() {
        assertEquals("http://h/%EF%B7%90", norm("http://h/%ef%b7%90"))
        assertEquals("http://h/%EF%BF%BE", norm("http://h/%ef%bf%be"))
        assertEquals("http://h/%F0%9F%BF%BF", norm("http://h/%f0%9f%bf%bf"))
    }

    @Test
    fun `a bidi formatting character stays encoded`() {
        assertEquals("http://h/%E2%80%8F", norm("http://h/%e2%80%8f"))
        assertEquals("http://h/%E2%80%AE?%E2%80%AA", norm("http://h/%e2%80%ae?%e2%80%aa"))
    }

    @Test
    fun `a character java_net_URI rejects raw stays encoded`() {
        assertEquals("http://h/%E3%80%80", norm("http://h/%e3%80%80"))
        assertEquals("http://h/%C2%85", norm("http://h/%c2%85"))
        assertEquals("http://h/%C2%A0", norm("http://h/%c2%a0"))
        assertEquals("http://h/%E2%80%A8", norm("http://h/%e2%80%a8"))
    }

    @Test
    fun `a reserved escape beside a decoded character stays encoded`() {
        assertEquals("http://h/%2Fé%3F", norm("http://h/%2f%c3%a9%3f"))
    }

    @Test
    fun `dot segments are removed from an absolute path, after decoding`() {
        assertEquals("http://h/b", norm("http://h/a/../b"))
        assertEquals("http://h/b", norm("http://h/a/%2E%2E/b"))
        assertEquals("/b", norm("/a/%2e%2e/b"))
        assertEquals("http://h/a/", norm("http://h/a/b/.."))
        assertEquals("http://h/a/", norm("http://h/a/."))
        assertEquals("http://example.com/A/B", norm("http://example.com/./A/B"))
    }

    @Test
    fun `empty segments are kept`() {
        assertEquals("http://h/a//b", norm("http://h/a//b"))
        assertEquals("http://h/a/b", norm("http://h/a//../b"))
        assertEquals("file:////server/share", norm("file:////server/share"))
    }

    @Test
    fun `dot segments above the root are dropped`() {
        assertEquals("/a", norm("/../a"))
        assertEquals("http://h/a", norm("http://h/../a"))
        assertEquals("http://h/", norm("http://h/a/b/../../.."))
    }

    @Test
    fun `a relative-path reference keeps its path as written`() {
        assertEquals("a/../b", norm("a/../b"))
        assertEquals("../a", norm("../a"))
        assertEquals("./a:b", norm("./a:b"))
        assertEquals("a/../~", norm("a/../%7E"))
    }

    @Test
    fun `a path reduced to a leading empty segment without an authority doesn't parse as one`() {
        assertEquals("/.//a", norm("/.//a"))
        assertEquals("file:/.//a", norm("file:/.//a"))
        assertEquals("/.//a", norm("/b/..//a"))
    }

    @Test
    fun `scheme-based normalisation is not done`() {
        assertEquals("http://example.com:080/", norm("http://example.com:080/"))
        assertEquals("http://example.com:/", norm("http://example.com:/"))
        assertEquals("http://example.com", norm("HTTP://example.com"))
        assertEquals("file:/a", norm("file:/a"))
        assertEquals("file:///a", norm("FILE:///a"))
    }

    @Test
    fun `the normal form is a fixed point`() {
        val cases = listOf(
            "HTTP://Example.COM/a/../b?q=%2f#F%3a" to "http://example.com/b?q=%2F#F%3A",
            "HTTPS://User:Pass@EXAMPLE.com:8080/P?Q=R#S" to "https://User:Pass@example.com:8080/P?Q=R#S",
            "http://ex%61mple.com/%7Ea%2D%2E%5F?q=%7e#%7E" to "http://example.com/~a-._?q=~#~",
            "http://EX%41MPLE.com/" to "http://example.com/",
            "MAILTO:A@B.COM" to "mailto:A@B.COM",
            "URN:isbn:A%2f" to "urn:isbn:A%2F",
            "http://[FE80::A]:80/a" to "http://[fe80::a]:80/a",
            "http://u@[::1]:8/" to "http://u@[::1]:8/",
            "http://[::1%41]/" to "http://[::1%41]/",
            "http://[FE80::1%4a]:80/" to "http://[fe80::1%4a]:80/",
            "http://[FE80::1%ETH0]/" to "http://[fe80::1%ETH0]/",
            "HTTP://Ex_ample.COM/a" to "http://ex_ample.com/a",
            "s://U@H@X/p" to "s://U@h@x/p",
            "HTTP://EXAMPLE.com/a%c3%a9é" to "http://example.com/aéé",
            "http://h/caf%C3%A9" to "http://h/café",
            "http://h/%F0%9F%98%80" to "http://h/😀",
            "http://h/%C3%41%C3" to "http://h/%C3A%C3",
            "http://h/%E2%82%c3%a9" to "http://h/%E2%82é",
            "http://h/%c0%af%ED%A0%80" to "http://h/%C0%AF%ED%A0%80",
            "http://h/%EE%80%80?%EE%80%80#%EE%80%80" to "http://h/%EE%80%80?\uE000#%EE%80%80",
            "mailto:%EE%80%80?%EE%80%80" to "mailto:%EE%80%80?\uE000",
            "http://h/%E2%80%8F%E3%80%80%C2%85" to "http://h/%E2%80%8F%E3%80%80%C2%85",
            "http://h/%2F%C3%A9" to "http://h/%2Fé",
            "http://caf%C3%A9.com/" to "http://café.com/",
            "http://ExÄmple.com/ä" to "http://exÄmple.com/ä",
            "http://example.com:080/" to "http://example.com:080/",
            "http://example.com:/" to "http://example.com:/",
            "file:/a/b" to "file:/a/b",
            "file:////a" to "file:////a",
            "file:/.//a" to "file:/.//a",
            "file:///a/./b" to "file:///a/b",
            "http:///a" to "http:///a",
            "http://h/a//b" to "http://h/a//b",
            "http://h/a/%2E%2E/b" to "http://h/b",
            "http://h/a/b/../../.." to "http://h/",
            "a/../b/c" to "a/../b/c",
            "./a:b" to "./a:b",
            "/a" to "/a",
            "/../a" to "/a",
            "/b/..//a" to "/.//a",
            "?q" to "?q",
            "#f" to "#f",
            "//EXAMPLE.com/a" to "//example.com/a",
            "http://a.com?q" to "http://a.com?q",
            "http://a.com#f" to "http://a.com#f",
            "http://a/?" to "http://a/?",
            "http://a/#" to "http://a/#",
            "mailto:A%7eb?x#y" to "mailto:A~b?x#y",
        )

        for ((input, expected) in cases) {
            assertEquals(expected, norm(input), input)
            assertEquals(expected, norm(expected), "$expected is its own normal form")
        }
    }
}
