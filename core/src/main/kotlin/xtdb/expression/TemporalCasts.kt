@file:JvmName("TemporalCasts")

package xtdb.expression

import xtdb.api.error.Incorrect
import xtdb.time.asSqlTimestamp
import java.time.Duration
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZonedDateTime
import java.time.format.DateTimeParseException
import java.time.temporal.TemporalAccessor

private fun invalidFormat(s: String, typeName: String) =
    Incorrect(
        "String '$s' has invalid format for type $typeName",
        "xtdb.expression/invalid-temporal-string",
        mapOf("s" to s, "date-type" to typeName)
    )

private inline fun <T> parseOrInvalid(s: String, typeName: String, parse: () -> T): T =
    try {
        parse()
    } catch (_: DateTimeParseException) {
        throw invalidFormat(s, typeName)
    }

private fun parseSqlTimestamp(s: String): TemporalAccessor =
    try {
        s.asSqlTimestamp()
    } catch (e: DateTimeParseException) {
        throw Incorrect("invalid timestamp: ${e.message}", "xtdb/invalid-date-time", mapOf("timestamp" to s), e)
    }

fun parseTimestampLocal(s: String): LocalDateTime =
    when (val ts = parseSqlTimestamp(s)) {
        is LocalDateTime -> ts
        is ZonedDateTime -> ts.toLocalDateTime()
        else -> throw invalidFormat(s, "timestamp without timezone")
    }

fun parseTimestampLocal(s: String, fractionalPrecision: Int): LocalDateTime =
    parseTimestampLocal(s).truncateFraction(fractionalPrecision)

fun parseTimestampTz(s: String): ZonedDateTime =
    parseSqlTimestamp(s) as? ZonedDateTime ?: throw invalidFormat(s, "timestamp with timezone")

fun parseTimestampTz(s: String, fractionalPrecision: Int): ZonedDateTime =
    parseTimestampTz(s).truncateFraction(fractionalPrecision)

fun parseDateToEpochDay(s: String): Long =
    parseOrInvalid(s, "date") { LocalDate.parse(s) }.toEpochDay()

private fun parseTime(s: String): LocalTime =
    parseOrInvalid(s, "time without timezone") { LocalTime.parse(s) }

fun parseTimeToNanoOfDay(s: String): Long = parseTime(s).toNanoOfDay()

fun parseTimeToNanoOfDay(s: String, fractionalPrecision: Int): Long =
    parseTime(s).truncateFraction(fractionalPrecision).toNanoOfDay()

private val DURATION_WITH_UNIT =
    Regex("""^'?(?i)([0-9.]+)\s+(microsecond|millisecond|second|minute|hour|day|week|month|year)s?'?$""")

private fun parseDurationWithUnit(s: String): Duration? {
    val (amountStr, unit) = DURATION_WITH_UNIT.matchEntire(s)?.destructured ?: return null
    val amount = amountStr.toDouble()
    val millis = when (unit.lowercase()) {
        "microsecond" -> amount / 1000
        "millisecond" -> amount
        "second" -> 1_000 * amount
        "minute" -> 60_000 * amount
        "hour" -> 3_600_000 * amount
        "day" -> 86_400_000 * amount
        "week" -> 604_800_000 * amount
        "month" -> 2_628_000_000 * amount
        "year" -> 31_536_000_000 * amount
        else -> error("unreachable: $unit")
    }
    return Duration.ofMillis(millis.toLong())
}

private fun parseDuration(s: String): Duration =
    try {
        Duration.parse(s)
    } catch (_: DateTimeParseException) {
        parseDurationWithUnit(s) ?: throw invalidFormat(s, "duration")
    }

fun parseDurationToNanos(s: String): Long = parseDuration(s).toNanos()

fun parseDurationToNanos(s: String, fractionalPrecision: Int): Long =
    parseDuration(s).truncateFraction(fractionalPrecision).toNanos()
