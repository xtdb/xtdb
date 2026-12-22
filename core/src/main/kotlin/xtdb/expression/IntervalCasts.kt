@file:JvmName("IntervalCasts")

package xtdb.expression

import xtdb.api.error.Incorrect
import xtdb.time.Interval
import java.lang.Math.floorMod
import java.lang.Math.toIntExact
import java.time.Duration
import java.time.Period
import java.time.format.DateTimeParseException

private fun requireNoMonths(interval: Interval) {
    if (interval.months > 0)
        throw Incorrect(
            "Cannot normalize month-day-micro/nano interval with non-zero month component",
            "xtdb.expression/cannot-normalize-md*-interval-with-months"
        )
}

private val Interval.wholeDays: Period get() = Period.ofDays(toIntExact(days + duration.toDays()))

private val Interval.totalDuration: Duration get() = duration.plusDays(days.toLong())

fun toDayInterval(interval: Interval): Interval {
    requireNoMonths(interval)
    return Interval(interval.wholeDays, Duration.ZERO)
}

fun toDayHourInterval(interval: Interval): Interval {
    requireNoMonths(interval)
    return Interval(interval.wholeDays, Duration.ofHours(interval.duration.toHours() % 24))
}

fun toDayMinuteInterval(interval: Interval): Interval {
    requireNoMonths(interval)
    return Interval(interval.wholeDays, Duration.ofMinutes(interval.duration.toMinutes() % 1440))
}

fun toDaySecondInterval(interval: Interval, fractionalPrecision: Int): Interval {
    requireNoMonths(interval)
    val duration = interval.duration
    return Interval(interval.wholeDays, duration.truncateFraction(fractionalPrecision).minusDays(duration.toDays()))
}

fun toHourInterval(interval: Interval): Interval {
    requireNoMonths(interval)
    return Interval(Period.ZERO, Duration.ofHours(interval.duration.toHours()).plusDays(interval.days.toLong()))
}

fun toMinuteInterval(interval: Interval): Interval {
    requireNoMonths(interval)
    return Interval(Period.ZERO, Duration.ofMinutes(interval.duration.toMinutes()).plusDays(interval.days.toLong()))
}

fun toSecondInterval(interval: Interval, fractionalPrecision: Int): Interval {
    requireNoMonths(interval)
    return Interval(Period.ZERO, interval.totalDuration.truncateFraction(fractionalPrecision))
}

fun toYearInterval(interval: Interval) = Interval(interval.months / 12 * 12, 0, 0)

fun toYearMonthInterval(interval: Interval) = Interval(interval.months / 12 * 12 + floorMod(interval.months, 12), 0, 0)

fun toMonthInterval(interval: Interval) = Interval(interval.months, 0, 0)

fun mdIntervalToDuration(interval: Interval): Duration {
    if (interval.months > 0)
        throw Incorrect(
            "Cannot cast month-day-micro/nano intervals when month component is non-zero.",
            "xtdb.expression/cannot-cast-mdn-interval-with-months"
        )
    return interval.totalDuration
}

fun mdIntervalToDuration(interval: Interval, fractionalPrecision: Int): Duration =
    mdIntervalToDuration(interval).truncateFraction(fractionalPrecision)

private val ISO_INTERVAL = Regex("""P((?:-?\d+Y)?(?:-?\d+M)?(?:-?\d+W)?(?:-?\d+D)?)?T?((?:-?\d+H)?(?:-?\d+M)?(?:-?\d+\.?\d*?S)?)?""")

fun parseIsoInterval(s: String): Interval {
    val groupValues = ISO_INTERVAL.find(s)?.groupValues
    val periodPart = groupValues?.get(1).orEmpty()
    val durationPart = groupValues?.get(2).orEmpty()
    return try {
        Interval(
            if (periodPart.isEmpty()) Period.ZERO else Period.parse("P$periodPart"),
            if (durationPart.isEmpty()) Duration.ZERO else Duration.parse("PT$durationPart").truncateFraction(6)
        )
    } catch (e: DateTimeParseException) {
        throw Incorrect(
            "Invalid ISO 8601 string '$s' for interval",
            "xtdb.expression/invalid-iso-interval-string",
            cause = e
        )
    }
}
