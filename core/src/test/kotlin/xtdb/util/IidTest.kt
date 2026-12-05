package xtdb.util

import clojure.lang.Keyword
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Test
import java.net.URI
import java.util.HexFormat
import java.util.UUID

class IidTest {
    private val Any.iidHex get() = HexFormat.of().formatHex(asIid)

    @Test
    fun `existing ID types keep their IIDs`() {
        assertEquals("d9c7fae2a04e047164936265ba33cf80", "foo".iidHex)
        assertEquals("42c0f75d39d8b401f9fa32a5f6c7ae5b", Keyword.intern("foo").iidHex)
        assertEquals("ebc35dc1b8e2602b72beb8d8e5bcdb2b", 42L.iidHex)
        assertEquals("ebc35dc1b8e2602b72beb8d8e5bcdb2b", 42.iidHex)
        assertEquals("97a392d55e3f406f9651a828ee79b156", UUID.fromString("97a392d5-5e3f-406f-9651-a828ee79b156").iidHex)
    }

    @Test
    fun `a URI is hashed under its own type tag`() {
        assertEquals("a8e62998012c7803663ffcae262ae75e", URI("https://example.org/alice").iidHex)
        assertNotEquals("https://example.org/alice".iidHex, URI("https://example.org/alice").iidHex)
    }

    @Test
    fun `a URI is hashed in its normal form`() {
        assertEquals(URI("https://example.org/alice").iidHex, URI("HTTPS://Example.ORG/x/../alice").iidHex)
        assertEquals("06de1eae8c66b55d0780962bd87f1785", URI("https://example.org/café").iidHex)
    }
}
