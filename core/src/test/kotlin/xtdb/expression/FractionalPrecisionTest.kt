package xtdb.expression

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZonedDateTime

class FractionalPrecisionTest {

    @Test
    fun `truncation keeps the first fractionalPrecision digits of the second`() {
        val d = Duration.parse("PT13M56.123456789S")
        assertEquals(Duration.parse("PT13M56.123S"), d.truncateFraction(3))
        assertEquals(Duration.parse("PT13M56S"), d.truncateFraction(0))
        assertEquals(d, d.truncateFraction(9))

        assertEquals(LocalDateTime.parse("2020-01-01T12:34:56.123"), LocalDateTime.parse("2020-01-01T12:34:56.123456789").truncateFraction(3))
        assertEquals(ZonedDateTime.parse("2020-01-01T12:34:56.123Z[UTC]"), ZonedDateTime.parse("2020-01-01T12:34:56.123456789Z[UTC]").truncateFraction(3))
        assertEquals(LocalTime.parse("12:34:56.123"), LocalTime.parse("12:34:56.123456789").truncateFraction(3))
    }

    @Test
    fun `a negative duration truncates towards negative infinity`() {
        assertEquals(Duration.ofSeconds(-2), Duration.parse("PT-1.5S").truncateFraction(0))
    }
}
