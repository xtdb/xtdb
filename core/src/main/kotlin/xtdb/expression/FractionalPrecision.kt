package xtdb.expression

import java.time.Duration
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZonedDateTime

private val POWERS_OF_TEN = intArrayOf(1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000)

private fun truncateNanoOfSecond(nanoOfSecond: Int, fractionalPrecision: Int): Int {
    val factor = POWERS_OF_TEN[9 - fractionalPrecision.coerceIn(0, 9)]
    return nanoOfSecond - nanoOfSecond % factor
}

internal fun Duration.truncateFraction(fractionalPrecision: Int): Duration =
    withNanos(truncateNanoOfSecond(nano, fractionalPrecision))

internal fun LocalDateTime.truncateFraction(fractionalPrecision: Int): LocalDateTime =
    withNano(truncateNanoOfSecond(nano, fractionalPrecision))

internal fun ZonedDateTime.truncateFraction(fractionalPrecision: Int): ZonedDateTime =
    withNano(truncateNanoOfSecond(nano, fractionalPrecision))

internal fun LocalTime.truncateFraction(fractionalPrecision: Int): LocalTime =
    withNano(truncateNanoOfSecond(nano, fractionalPrecision))
