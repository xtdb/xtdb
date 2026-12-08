package xtdb.pgwire

import org.apache.arrow.vector.types.FloatingPointPrecision.DOUBLE
import org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE
import org.apache.arrow.vector.types.pojo.ArrowType
import org.apache.arrow.vector.types.pojo.ArrowType.ArrowTypeVisitor
import org.apache.commons.codec.binary.Hex
import xtdb.api.error.Incorrect
import xtdb.arrow.RowValueReader
import xtdb.arrow.VectorReader
import xtdb.arrow.VectorType
import xtdb.arrow.VectorType.Companion.BOOL
import xtdb.arrow.VectorType.Companion.F32
import xtdb.arrow.VectorType.Companion.F64
import xtdb.arrow.VectorType.Companion.I16
import xtdb.arrow.VectorType.Companion.I32
import xtdb.arrow.VectorType.Companion.I64
import xtdb.arrow.VectorType.Companion.KEYWORD
import xtdb.arrow.VectorType.Companion.OID
import xtdb.arrow.VectorType.Companion.REG_CLASS
import xtdb.arrow.VectorType.Companion.REG_PROC
import xtdb.arrow.VectorType.Companion.TSTZ_RANGE
import xtdb.arrow.VectorType.Companion.URI as URI_TYPE
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.UUID
import xtdb.arrow.VectorType.Companion.VAR_BINARY
import xtdb.arrow.extensions.IntervalMDMType
import xtdb.arrow.extensions.KeywordType
import xtdb.arrow.extensions.OidType
import xtdb.arrow.extensions.RegClassType
import xtdb.arrow.extensions.RegProcType
import xtdb.arrow.extensions.SetType
import xtdb.arrow.extensions.TransitType
import xtdb.arrow.extensions.TsTzRangeType
import xtdb.arrow.extensions.UriType
import xtdb.arrow.extensions.UuidType
import xtdb.arrow.unsupported
import xtdb.decode as jsonDecode
import xtdb.encode as jsonEncode
import xtdb.encodeJsonLd
import xtdb.pg.codec.decode
import xtdb.pg.codec.encode
import xtdb.pgwire.TypCategory.*
import xtdb.time.InstantUtil
import xtdb.time.LocalDateTimeUtil
import xtdb.time.Interval
import xtdb.time.asInterval
import xtdb.time.asSqlTimestamp
import xtdb.time.microsAsInstant
import xtdb.types.Oid as OidValue
import xtdb.types.ZonedDateTimeRange
import xtdb.util.TransitFormat
import xtdb.util.readTransit
import xtdb.util.writeTransit
import java.io.ByteArrayInputStream
import java.math.BigDecimal
import java.net.URI
import java.nio.ByteBuffer
import java.time.*
import java.time.format.DateTimeFormatter

internal typealias Oid = Int

enum class TypCategory(val chr: Char) {
    NUMERIC('N'),
    STRING('S'),
    BOOLEAN('B'),
    DATE('D'),
    TIMESPAN('T'),
    USER_DEFINED('U'),
    ARRAY('A'),
    RANGE('R'),
}

internal typealias PgSessionEnv = Map<String, String>

sealed class PgType(
    val typname: String,
    val xtType: VectorType?,
    val oid: Oid,
    val typlen: Int = -1,
    val typcategory: TypCategory,
    val typsend: String,
    val typreceive: String,
    val typarray: Oid? = null,
    val typelem: Oid? = null,
    val typinput: String? = null,
    val typoutput: String? = null,
) {
    /**
     * Postgres's spelling of this type, as `format_type(oid, NULL)` renders it.
     * The types Postgres has no name for (keyword, uri, transit, duration) keep their `typname`.
     */
    val formatName: String
        get() = when (this) {
            Default -> typname
            Null, Text -> "text"
            Int8 -> "bigint"
            Int4 -> "integer"
            Int2 -> "smallint"
            Float4 -> "real"
            Float8 -> "double precision"
            Bool -> "boolean"
            VarChar -> "character varying"
            Numeric -> "numeric"
            Timestamp -> "timestamp without time zone"
            TimestampTz -> "timestamp with time zone"
            Date -> "date"
            Time -> "time without time zone"
            PgInterval -> "interval"
            PgDuration -> typname
            TsTzRange -> "tstzrange"
            Bytes -> "bytea"
            Int4s -> "integer[]"
            Int8s -> "bigint[]"
            Oids -> "oid[]"
            Texts -> "text[]"
            Uuid -> "uuid"
            Keyword, Uri -> typname
            PgOid -> "oid"
            RegClass -> "regclass"
            RegProc -> "regproc"
            Json, JsonLd -> "json"
            Jsonb -> "jsonb"
            Transit -> typname
        }

    /**
     * `information_schema.columns.data_type`: `ARRAY` for arrays, [formatName] for Postgres's own types,
     * `USER-DEFINED` for the rest - which `udt_name` then identifies.
     */
    val dataType: String
        get() = when (this) {
            Int4s, Int8s, Oids, Texts -> "ARRAY"
            Default, PgDuration, Keyword, Uri, Transit -> "USER-DEFINED"
            else -> formatName
        }

    /**
     * `format_type(oid, typmod)`: [formatName] plus the modifier Postgres packs into `typmod` -
     * `varchar(n)` stores n + 4, `numeric(p, s)` stores ((p << 16) | s) + 4, the temporal types store their precision.
     * A negative `typmod` means no modifier.
     */
    fun formatType(typmod: Int): String {
        if (typmod < 0) return formatName

        return when (this) {
            VarChar -> if (typmod >= 4) "character varying(${typmod - 4})" else formatName
            Numeric -> if (typmod >= 4) "numeric(${((typmod - 4) shr 16) and 0xffff},${(typmod - 4) and 0xffff})" else formatName
            Timestamp -> "timestamp($typmod) without time zone"
            TimestampTz -> "timestamp($typmod) with time zone"
            Time -> "time($typmod) without time zone"
            PgInterval -> if ((typmod and 0xffff) != 0xffff) "interval(${typmod and 0xffff})" else formatName
            else -> formatName
        }
    }

    open fun readBinary(data: ByteArray): Any? = unsupported("readBinary")
    open fun readText(data: ByteArray): Any? = unsupported("readText")
    protected open fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray? = unsupported("writeBinary")
    protected open fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray? = unsupported("writeText")

    /** Writes the cell [rdr] is on, null meaning SQL NULL. */
    fun interface CellWriter {
        fun write(env: PgSessionEnv, rdr: RowValueReader): ByteArray?
    }

    /** Writes [col]'s non-null cells in this type's binary format, read through [col]'s value reader. */
    open fun binaryWriter(col: VectorReader) = CellWriter { env, rdr -> writeBinary(env, col, rdr) }

    /** Writes [col]'s non-null cells in this type's text format, read through [col]'s value reader. */
    open fun textWriter(col: VectorReader) = CellWriter { env, rdr -> writeText(env, col, rdr) }

    // Default type for unknown parameters
    data object Default : PgType(
        typname = "default",
        xtType = UTF8,
        oid = 0,
        typcategory = STRING,
        typsend = "",
        typreceive = "",
    ) {
        override fun readBinary(data: ByteArray): String = readUtf8(data)

        override fun readText(data: ByteArray): String = readUtf8(data)
    }

    // Null type - delegates to Text for OID/serialization, but distinct for comparison purposes
    data object Null : PgType(
        typname = "null",
        xtType = VectorType.Null,
        oid = 25, // same as Text
        typcategory = STRING,
        typsend = "textsend",
        typreceive = "textrecv",
    ) {
        override fun readBinary(data: ByteArray): String = Text.readBinary(data)
        override fun readText(data: ByteArray): String = Text.readText(data)
        override fun binaryWriter(col: VectorReader) = Text.binaryWriter(col)
        override fun textWriter(col: VectorReader) = Text.textWriter(col)
    }

    data object Int8 : PgType(
        typname = "int8",
        xtType = I64,
        oid = 20,
        typlen = 8,
        typcategory = NUMERIC,
        typsend = "int8send",
        typreceive = "int8recv",
        typarray = 1016,
    ) {
        override fun readBinary(data: ByteArray): Long = ByteBuffer.wrap(data).long

        override fun readText(data: ByteArray): Long = readUtf8(data).toLong()

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            ByteBuffer.allocate(typlen).putLong(rdr.readAsLong()).array()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = utf8(rdr.readAsLong())
    }

    data object Int4 : PgType(
        typname = "int4",
        xtType = I32,
        oid = 23,
        typlen = 4,
        typcategory = NUMERIC,
        typsend = "int4send",
        typreceive = "int4recv",
        typarray = 1007,
    ) {
        override fun readBinary(data: ByteArray): Int = ByteBuffer.wrap(data).int

        override fun readText(data: ByteArray): Int = readUtf8(data).toInt()

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            ByteBuffer.allocate(typlen).putInt(rdr.readInt()).array()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = utf8(rdr.readInt())
    }

    data object Int2 : PgType(
        typname = "int2",
        xtType = I16,
        oid = 21,
        typlen = 2,
        typcategory = NUMERIC,
        typsend = "int2send",
        typreceive = "int2recv",
    ) {
        override fun readBinary(data: ByteArray): Short = ByteBuffer.wrap(data).short

        override fun readText(data: ByteArray): Short = readUtf8(data).toShort()

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            ByteBuffer.allocate(typlen).putShort(rdr.readShort()).array()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = utf8(rdr.readShort())
    }

    data object Float4 : PgType(
        typname = "float4",
        xtType = F32,
        oid = 700,
        typlen = 4,
        typcategory = NUMERIC,
        typsend = "float4send",
        typreceive = "float4recv",
    ) {
        override fun readBinary(data: ByteArray): Float = ByteBuffer.wrap(data).float

        override fun readText(data: ByteArray): Float = readUtf8(data).toFloat()

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            ByteBuffer.allocate(typlen).putFloat(rdr.readFloat()).array()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = utf8(rdr.readFloat())
    }

    data object Float8 : PgType(
        typname = "float8",
        xtType = F64,
        oid = 701,
        typlen = 8,
        typcategory = NUMERIC,
        typsend = "float8send",
        typreceive = "float8recv",
    ) {
        override fun readBinary(data: ByteArray): Double = ByteBuffer.wrap(data).double

        override fun readText(data: ByteArray): Double = readUtf8(data).toDouble()

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            ByteBuffer.allocate(typlen).putDouble(rdr.readAsDouble()).array()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = utf8(rdr.readAsDouble())
    }

    data object Bool : PgType(
        typname = "bool",
        xtType = BOOL,
        oid = 16,
        typlen = 1,
        typcategory = BOOLEAN,
        typsend = "boolsend",
        typreceive = "boolrecv",
    ) {
        override fun readBinary(data: ByteArray): Boolean = when (ByteBuffer.wrap(data).get().toInt()) {
            1 -> true
            0 -> false
            else -> throw IllegalArgumentException("Invalid binary boolean value")
        }

        override fun readText(data: ByteArray): Boolean =
            when (readUtf8(data).trim().lowercase()) {
                "tr", "yes", "tru", "true", "on", "ye", "t", "y", "1" -> true
                "f", "fa", "fal", "fals", "false", "no", "n", "off", "0" -> false
                else -> throw IllegalArgumentException("Invalid boolean value")
            }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            byteArrayOf(if (rdr.readBoolean()) 1 else 0)

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(if (rdr.readBoolean()) "t" else "f")
    }

    data object Text : PgType(
        typname = "text",
        xtType = UTF8,
        oid = 25,
        typcategory = STRING,
        typsend = "textsend",
        typreceive = "textrecv",
        typarray = 1009,
    ) {
        override fun readBinary(data: ByteArray): String = readUtf8(data)

        override fun readText(data: ByteArray): String = readUtf8(data)

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            rdr.readBytes().let { bb -> ByteArray(bb.remaining()).also { bb.get(it) } }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = writeBinary(env, col, rdr)
    }

    data object VarChar : PgType(
        typname = "varchar",
        xtType = UTF8,
        oid = 1043,
        typcategory = STRING,
        typsend = "varcharsend",
        typreceive = "varcharrecv",
    ) {
        override fun readBinary(data: ByteArray): String = readUtf8(data)

        override fun readText(data: ByteArray): String = readUtf8(data)

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            rdr.readBytes().let { bb -> ByteArray(bb.remaining()).also { bb.get(it) } }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = writeBinary(env, col, rdr)
    }

    data object Numeric : PgType(
        typname = "numeric",
        xtType = VectorType.Scalar(ArrowType.Decimal(32, 0, 128)), // precision and scale aren't on the wire, so this is a placeholder for describing
        oid = 1700,
        typcategory = NUMERIC,
        typsend = "numeric_send",
        typreceive = "numeric_recv",
    ) {
        override fun readBinary(data: ByteArray): BigDecimal = decode(ByteBuffer.wrap(data))

        override fun readText(data: ByteArray): BigDecimal = BigDecimal(readUtf8(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            encode(col.getObject(rdr.pos) as BigDecimal).array()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(col.getObject(rdr.pos)!!)
    }

    data object Timestamp : PgType(
        typname = "timestamp",
        xtType = VectorType.TIMESTAMP_MICRO,
        oid = 1114,
        typlen = 8,
        typcategory = DATE,
        typsend = "timestamp_send",
        typreceive = "timestamp_recv",
    ) {
        override fun readBinary(data: ByteArray): LocalDateTime {
            val micros = ByteBuffer.wrap(data).long + UNIX_PG_EPOCH_DIFF_MICROS
            return LocalDateTime.ofInstant(micros.microsAsInstant, ZoneId.of("UTC"))
        }

        override fun readText(data: ByteArray): LocalDateTime {
            val text = readUtf8(data)
            val res = text.asSqlTimestamp()
            return res as? LocalDateTime
                ?: throw IllegalArgumentException("Cannot parse '$text' as timestamp")
        }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val ldt = col.getObject(rdr.pos) as LocalDateTime
            val micros = with(LocalDateTimeUtil) { ldt.asMicros } - UNIX_PG_EPOCH_DIFF_MICROS
            return ByteBuffer.allocate(8).putLong(micros).array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val ldt = col.getObject(rdr.pos) as LocalDateTime
            return utf8(
                if (env["datestyle"] == "iso8601") ldt.toString()
                else ldt.format(ISO_OFFSET_DATE_TIME_FORMATTER_WITH_SPACE)
            )
        }
    }

    data object TimestampTz : PgType(
        typname = "timestamptz",
        xtType = VectorType.INSTANT,
        oid = 1184,
        typlen = 8,
        typcategory = DATE,
        typsend = "timestamptz_send",
        typreceive = "timestamptz_recv",
    ) {
        override fun readBinary(data: ByteArray): OffsetDateTime {
            val micros = ByteBuffer.wrap(data).long + UNIX_PG_EPOCH_DIFF_MICROS
            return OffsetDateTime.ofInstant(micros.microsAsInstant, ZoneId.of("UTC"))
        }

        override fun readText(data: ByteArray): Any {
            val text = readUtf8(data)
            val res = text.asSqlTimestamp()
            return when (res) {
                is ZonedDateTime, is OffsetDateTime -> res
                else -> throw IllegalArgumentException("Cannot parse '$text' as timestamptz")
            }
        }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray? {
            val zdt = col.getObject(rdr.pos) as? ZonedDateTime ?: return null
            val unixMicros = with(InstantUtil) { zdt.toInstant().asMicros }
            val micros = unixMicros - UNIX_PG_EPOCH_DIFF_MICROS
            return ByteBuffer.allocate(8).putLong(micros).array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray? {
            val zdt = col.getObject(rdr.pos) as? ZonedDateTime ?: return null
            return utf8(
                if (env["datestyle"] == "iso8601") zdt.toString()
                else zdt.format(ISO_OFFSET_DATE_TIME_FORMATTER_WITH_SPACE)
            )
        }
    }

    data object Date : PgType(
        typname = "date",
        xtType = VectorType.DATE_DAY,
        oid = 1082,
        typlen = 4,
        typcategory = DATE,
        typsend = "date_send",
        typreceive = "date_recv",
    ) {
        override fun readBinary(data: ByteArray): LocalDate {
            val days = ByteBuffer.wrap(data).int + UNIX_PG_EPOCH_DIFF_DAYS
            return LocalDate.ofEpochDay(days.toLong())
        }

        override fun readText(data: ByteArray): LocalDate = LocalDate.parse(readUtf8(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val date = col.getObject(rdr.pos) as LocalDate
            val days = Math.toIntExact(date.toEpochDay() - UNIX_PG_EPOCH_DIFF_DAYS)
            return ByteBuffer.allocate(4).putInt(days).array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val date = col.getObject(rdr.pos) as LocalDate
            return utf8(date.format(DateTimeFormatter.ISO_LOCAL_DATE))
        }
    }

    data object Time : PgType(
        typname = "time",
        xtType = VectorType.TIME_MICRO,
        oid = 1083,
        typlen = 8,
        typcategory = DATE,
        typsend = "time_send",
        typreceive = "time_recv",
    ) {
        override fun readBinary(data: ByteArray): LocalTime {
            val micros = ByteBuffer.wrap(data).long
            return LocalTime.ofNanoOfDay(micros * 1000)
        }

        override fun readText(data: ByteArray): LocalTime = LocalTime.parse(readUtf8(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val time = col.getObject(rdr.pos) as LocalTime
            val micros = time.toNanoOfDay() / 1000
            return ByteBuffer.allocate(8).putLong(micros).array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val time = col.getObject(rdr.pos) as LocalTime
            return utf8(time.format(DateTimeFormatter.ISO_LOCAL_TIME))
        }
    }

    data object PgInterval : PgType(
        typname = "interval",
        xtType = VectorType.INTERVAL_MDM,
        oid = 1186,
        typlen = 16,
        typcategory = TIMESPAN,
        typsend = "interval_send",
        typreceive = "interval_recv",
    ) {
        override fun readBinary(data: ByteArray): Interval {
            val bb = ByteBuffer.wrap(data)
            val micros = bb.long
            val days = bb.int
            val months = bb.int
            return Interval(months, days, Math.multiplyExact(micros, 1000L))
        }

        override fun readText(data: ByteArray): Interval =
            readUtf8(data).asInterval()

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            col.intervalToIsoMicroBytes(rdr.pos)

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            col.intervalToIsoMicroBytes(rdr.pos)
    }

    data object PgDuration : PgType(
        typname = "duration",
        xtType = VectorType.DURATION_MICRO,
        oid = 11112,
        typlen = 8,
        typcategory = TIMESPAN,
        typsend = "duration_send",
        typreceive = "duration_recv",
    ) {
        override fun readText(data: ByteArray): Duration =
            Duration.parse(readUtf8(data))

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(col.getObject(rdr.pos)!!)
    }

    data object TsTzRange : PgType(
        typname = "tstz-range",
        xtType = TSTZ_RANGE,
        oid = 3910,
        typcategory = RANGE,
        typsend = "range_send",
        typreceive = "range_recv",
    ) {
        private fun parseDateTime(s: String?): ZonedDateTime? {
            if (s.isNullOrEmpty()) return null
            return when (val ts = s.asSqlTimestamp()) {
                is ZonedDateTime -> ts
                is OffsetDateTime -> ts.toZonedDateTime()
                else -> null
            }
        }

        override fun readBinary(data: ByteArray): ZonedDateTimeRange? = readText(data)

        override fun readText(data: ByteArray): ZonedDateTimeRange? {
            val s = readUtf8(data)
            val match = Regex("\\[([^,]*),([^)]*)\\)").matchEntire(s) ?: return null
            val from = parseDateTime(match.groupValues[1])
            val to = parseDateTime(match.groupValues[2])
            return ZonedDateTimeRange(from, to)
        }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val range = col.getObject(rdr.pos) as ZonedDateTimeRange
            return ("[${range.from?.format(ISO_OFFSET_DATE_TIME_FORMATTER_WITH_SPACE) ?: ""}" +
                    ",${range.to?.format(ISO_OFFSET_DATE_TIME_FORMATTER_WITH_SPACE) ?: ""})").toByteArray()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val range = col.getObject(rdr.pos) as ZonedDateTimeRange
            return utf8(
                "[${range.from?.format(ISO_OFFSET_DATE_TIME_FORMATTER_WITH_SPACE) ?: ""}" +
                        ",${range.to?.format(ISO_OFFSET_DATE_TIME_FORMATTER_WITH_SPACE) ?: ""})"
            )
        }
    }

    data object Bytes : PgType(
        typname = "bytea",
        xtType = VAR_BINARY,
        oid = 17,
        typcategory = USER_DEFINED,
        typsend = "byteasend",
        typreceive = "bytearecv",
    ) {
        override fun readBinary(data: ByteArray): ByteArray = data

        override fun readText(data: ByteArray): ByteArray {
            val s = readUtf8(data)
            return if (s.startsWith("\\x")) Hex.decodeHex(s.substring(2)) else data
        }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            rdr.readBytes().let { bb -> ByteArray(bb.remaining()).also { bb.get(it) } }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val bb = rdr.readBytes()
            val ba = ByteArray(bb.remaining())
            bb.get(ba)
            return utf8("\\x" + Hex.encodeHexString(ba))
        }
    }

    // Array types

    data object Int4s : PgType(
        typname = "_int4",
        xtType = VectorType.listTypeOf(VectorType.I32),
        oid = 1007,
        typcategory = ARRAY,
        typsend = "array_send",
        typreceive = "array_recv",
        typelem = 23,
        typinput = "array_in",
        typoutput = "array_out",
    ) {
        private const val TYPLEN = 4

        override fun readBinary(data: ByteArray): List<Int> = readBinaryIntArray(data).map { it.toInt() }

        override fun readText(data: ByteArray): List<Int?> = parsePgArray(readUtf8(data)).map { it?.toInt() }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            val bb = binaryListHeader(list.size, typelem!!, TYPLEN)
            for (elem in list) {
                bb.putInt(TYPLEN)
                bb.putInt(elem as Int)
            }
            return bb.array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            val sb = StringBuilder("{")
            for (elem in list) {
                sb.append(elem ?: "NULL")
                sb.append(",")
            }
            if (list.isNotEmpty()) sb.setCharAt(sb.length - 1, '}') else sb.append("}")
            return utf8(sb.toString())
        }
    }

    data object Int8s : PgType(
        typname = "_int8",
        xtType = VectorType.listTypeOf(VectorType.I64),
        oid = 1016,
        typcategory = ARRAY,
        typsend = "array_send",
        typreceive = "array_recv",
        typelem = 20,
        typinput = "array_in",
        typoutput = "array_out",
    ) {
        private const val TYPLEN = 8

        override fun readBinary(data: ByteArray): List<Long> = readBinaryIntArray(data)

        override fun readText(data: ByteArray): List<Long?> = parsePgArray(readUtf8(data)).map { it?.toLong() }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            val bb = binaryListHeader(list.size, typelem!!, TYPLEN)
            for (elem in list) {
                bb.putInt(TYPLEN)
                bb.putLong(elem as Long)
            }
            return bb.array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            val sb = StringBuilder("{")
            for (elem in list) {
                sb.append(elem ?: "NULL")
                sb.append(",")
            }
            if (list.isNotEmpty()) sb.setCharAt(sb.length - 1, '}') else sb.append("}")
            return utf8(sb.toString())
        }
    }

    data object Oids : PgType(
        typname = "_oid",
        xtType = VectorType.listTypeOf(OID),
        oid = 1028,
        typcategory = ARRAY,
        typsend = "array_send",
        typreceive = "array_recv",
        typelem = 26,
        typinput = "array_in",
        typoutput = "array_out",
    ) {
        private const val TYPLEN = 4

        private fun parseOid(s: String): OidValue {
            val n = s.trim().toLong()
            require(n in Int.MIN_VALUE..0xFFFFFFFFL) { "value \"$s\" is out of range for type oid" }
            return OidValue(n.toInt())
        }

        override fun readBinary(data: ByteArray): List<OidValue> = readBinaryIntArray(data).map { OidValue(it.toInt()) }

        override fun readText(data: ByteArray): List<OidValue?> = parsePgArray(readUtf8(data)).map { it?.let(::parseOid) }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            val nonNullCount = list.count { it != null }
            val hasNulls = nonNullCount < list.size
            val bb = ByteBuffer.allocate(20 + 4 * list.size + TYPLEN * nonNullCount).apply {
                putInt(1)
                putInt(if (hasNulls) 1 else 0)
                putInt(typelem!!)
                putInt(list.size)
                putInt(1)
            }
            for (elem in list) {
                if (elem == null) {
                    bb.putInt(-1)
                } else {
                    bb.putInt(TYPLEN)
                    bb.putInt((elem as OidValue).oid)
                }
            }
            return bb.array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            return utf8(list.joinToString(",", "{", "}") { if (it == null) "NULL" else Integer.toUnsignedString((it as OidValue).oid) })
        }
    }

    data object Texts : PgType(
        typname = "_text",
        xtType = VectorType.listTypeOf(VectorType.UTF8),
        oid = 1009,
        typcategory = ARRAY,
        typsend = "array_send",
        typreceive = "array_recv",
        typelem = 25,
        typinput = "array_in",
        typoutput = "array_out",
    ) {
        override fun readBinary(data: ByteArray): List<String> = readBinaryTextArray(data)

        override fun readText(data: ByteArray): List<String?> = parsePgArray(readUtf8(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            val elemBytes = list.map { if (it == null) null else utf8(it) }
            val totalLen = elemBytes.sumOf { it?.size ?: 0 }
            val bb = binaryVariableSizeArrayHeader(list.size, typelem!!, totalLen)
            for (bytes in elemBytes) {
                if (bytes == null) {
                    bb.putInt(-1)
                } else {
                    bb.putInt(bytes.size)
                    bb.put(bytes)
                }
            }
            return bb.array()
        }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray {
            val list = col.getObject(rdr.pos) as List<*>
            val sb = StringBuilder("{")
            for (elem in list) {
                if (elem == null) {
                    sb.append("NULL")
                } else {
                    sb.append(escapePgArrayElement(elem.toString()))
                }
                sb.append(",")
            }
            if (list.isNotEmpty()) sb.setCharAt(sb.length - 1, '}') else sb.append("}")
            return utf8(sb.toString())
        }
    }

    // Extension types

    data object Uuid : PgType(
        typname = "uuid",
        xtType = UUID,
        oid = 2950,
        typlen = 16,
        typcategory = USER_DEFINED,
        typsend = "uuid_send",
        typreceive = "uuid_recv",
        typinput = "uuid_in",
        typoutput = "uuid_out",
    ) {
        private fun ByteBuffer.toUuid(): java.util.UUID =
            java.util.UUID(long, long)

        override fun readBinary(data: ByteArray): java.util.UUID =
            ByteBuffer.wrap(data).toUuid()

        override fun readText(data: ByteArray): java.util.UUID =
            java.util.UUID.fromString(readUtf8(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            ByteArray(16).also { rdr.readBytes().get(it) }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(rdr.readBytes().toUuid())
    }

    data object Keyword : PgType(
        typname = "keyword",
        xtType = KEYWORD,
        oid = 11111,
        typcategory = STRING,
        typsend = "keywordsend",
        typreceive = "keywordrecv",
    ) {
        override fun readBinary(data: ByteArray): String = readUtf8(data)

        override fun readText(data: ByteArray): String = readUtf8(data)

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            rdr.readBytes().let { bb -> ByteArray(bb.remaining()).also { bb.get(it) } }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = writeBinary(env, col, rdr)
    }

    data object Uri : PgType(
        typname = "uri",
        xtType = URI_TYPE,
        oid = 11113,
        typcategory = STRING,
        typsend = "urisend",
        typreceive = "urirecv",
    ) {
        override fun readBinary(data: ByteArray): URI = URI(readUtf8(data))

        override fun readText(data: ByteArray): URI = URI(readUtf8(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            rdr.readBytes().let { bb -> ByteArray(bb.remaining()).also { bb.get(it) } }

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray = writeBinary(env, col, rdr)
    }

    data object PgOid : PgType(
        typname = "oid",
        xtType = OID,
        oid = 26,
        typlen = 4,
        typcategory = NUMERIC,
        typsend = "oidsend",
        typreceive = "oidrecv",
        typarray = 1028,
    ) {
        // an integer leg is read over oid's input range, as `oidin` reads digits: a negative keeps its 32 bits
        private fun RowValueReader.readOid(): Int {
            val v = readAsLong()
            if (v < Int.MIN_VALUE || v > 0xFFFF_FFFFL)
                throw Incorrect("OID out of range: $v", "xtdb.pgwire/oid-out-of-range", mapOf("value" to v))
            return v.toInt()
        }

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            ByteBuffer.allocate(typlen).putInt(rdr.readOid()).array()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(Integer.toUnsignedString(rdr.readOid()))
    }

    data object RegClass : PgType(
        typname = "regclass",
        xtType = REG_CLASS,
        oid = 2205,
        typcategory = NUMERIC,
        typsend = "regclasssend",
        typreceive = "regclassrecv",
    ) {
        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(Integer.toUnsignedString(rdr.readInt()))

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(Integer.toUnsignedString(rdr.readInt()))
    }

    data object RegProc : PgType(
        typname = "regproc",
        xtType = REG_PROC,
        oid = 24,
        typcategory = NUMERIC,
        typsend = "regprocsend",
        typreceive = "regprocrecv",
    ) {
        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(Integer.toUnsignedString(rdr.readInt()))

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            utf8(Integer.toUnsignedString(rdr.readInt()))
    }

    data object Json : PgType(
        typname = "json",
        xtType = null,
        oid = 114,
        typcategory = USER_DEFINED,
        typsend = "json_send",
        typreceive = "json_recv",
    ) {
        override fun readBinary(data: ByteArray): Any? = jsonDecode(ByteArrayInputStream(data))

        override fun readText(data: ByteArray): Any? = jsonDecode(ByteArrayInputStream(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader) =
            jsonEncode(col.getObject(rdr.pos)!!).toByteArray()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader) =
            jsonEncode(col.getObject(rdr.pos)!!).toByteArray()
    }

    data object JsonLd : PgType(
        typname = "json",
        xtType = null,
        oid = 114,
        typcategory = USER_DEFINED,
        typsend = "json_send",
        typreceive = "json_recv",
    ) {
        override fun readBinary(data: ByteArray): Any? = jsonDecode(ByteArrayInputStream(data))

        override fun readText(data: ByteArray): Any? = jsonDecode(ByteArrayInputStream(data))

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader) =
            encodeJsonLd(col.getObject(rdr.pos)!!).toByteArray()

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader) =
            encodeJsonLd(col.getObject(rdr.pos)!!).toByteArray()
    }

    data object Jsonb : PgType(
        typname = "jsonb",
        xtType = null,
        oid = 3802,
        typcategory = USER_DEFINED,
        typsend = "jsonb_send",
        typreceive = "jsonb_recv",
    ) {
        private const val JSONB_VERSION: Byte = 1

        override fun readBinary(data: ByteArray): Any? {
            val version = data.firstOrNull()
            if (version != JSONB_VERSION)
                throw Incorrect(
                    "Unsupported binary jsonb version: $version", "xtdb.pgwire/unsupported-jsonb-version",
                    mapOf("version" to version)
                )
            return jsonDecode(ByteArrayInputStream(data, 1, data.size - 1))
        }

        override fun readText(data: ByteArray): Any? = jsonDecode(ByteArrayInputStream(data))
    }

    data object Transit : PgType(
        typname = "transit",
        xtType = null,
        oid = TRANSIT_OID.toInt(),
        typcategory = USER_DEFINED,
        typsend = "transit_send",
        typreceive = "transit_recv",
    ) {
        override fun readBinary(data: ByteArray): Any? = readTransit(data, TransitFormat.JSON)

        override fun readText(data: ByteArray): Any? = readTransit(data, TransitFormat.JSON)

        override fun writeBinary(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            writeTransit(col.getObject(rdr.pos)!!, TransitFormat.JSON)

        override fun writeText(env: PgSessionEnv, col: VectorReader, rdr: RowValueReader): ByteArray =
            writeTransit(col.getObject(rdr.pos)!!, TransitFormat.JSON)
    }

    companion object {
        @JvmField val PG_DEFAULT = Default
        @JvmField val PG_NULL = Null
        @JvmField val PG_TEXT = Text
        @JvmField val PG_VARCHAR = VarChar
        @JvmField val PG_TIMESTAMP = Timestamp
        @JvmField val PG_TIMESTAMPTZ = TimestampTz
        @JvmField val PG_DATE = Date
        @JvmField val PG_JSON = Json
        @JvmField val PG_JSON_LD = JsonLd
        @JvmField val PG_TRANSIT = Transit
        @JvmField val PG_UUID = Uuid

        // All concrete PgTypes (excluding Default and Null which are special)
        @JvmField
        val values: List<PgType> = listOf(
            Int8, Int4, Int2, Float4, Float8, Bool, Text, VarChar, Numeric,
            Timestamp, TimestampTz, Date, Time, PgInterval, PgDuration, TsTzRange,
            Bytes, Int4s, Int8s, Oids, Texts,
            Uuid, Keyword, Uri, PgOid, RegClass, RegProc, Json, Jsonb, Transit,
        )

        private val byOid: Map<Oid, PgType> = (values + Default).associateBy { it.oid }

        @JvmStatic
        fun fromOid(oid: Oid): PgType? = byOid[oid]

        /** `format_type(oid, typmod)`, including Postgres's `-` for the zero oid and `???` for an oid it doesn't know. */
        @JvmStatic
        fun formatType(oid: Oid, typmod: Int): String =
            if (oid == 0) "-" else fromOid(oid)?.formatType(typmod) ?: "???"

        @JvmStatic
        fun fromXtType(xtType: VectorType): PgType = xtType.arrowType.accept(object : ArrowTypeVisitor<PgType> {
            override fun visit(type: ArrowType.Null) = Null
            override fun visit(type: ArrowType.Struct) = Default
            override fun visit(type: ArrowType.List) = listPgType(xtType)
            override fun visit(type: ArrowType.LargeList) = unsupported("LargeList")
            override fun visit(type: ArrowType.FixedSizeList) = listPgType(xtType)
            override fun visit(type: ArrowType.ListView) = unsupported("ListView")
            override fun visit(type: ArrowType.LargeListView) = unsupported("LargeListView")
            override fun visit(type: ArrowType.Union) = error("union should be resolved before here")
            override fun visit(type: ArrowType.Map) = Default

            override fun visit(type: ArrowType.Int) = when (type.bitWidth) {
                16 -> Int2
                32 -> Int4
                64 -> Int8
                else -> error("unexpected bit-width: ${type.bitWidth}")
            }

            override fun visit(type: ArrowType.FloatingPoint) = when (type.precision) {
                SINGLE -> Float4
                DOUBLE -> Float8
                else -> error("unexpected precision: ${type.precision}")
            }

            override fun visit(type: ArrowType.Utf8) = Text
            override fun visit(type: ArrowType.Utf8View) = Text
            override fun visit(type: ArrowType.LargeUtf8) = Text
            override fun visit(type: ArrowType.Binary) = Bytes
            override fun visit(type: ArrowType.BinaryView) = Bytes
            override fun visit(type: ArrowType.LargeBinary) = Bytes
            override fun visit(type: ArrowType.FixedSizeBinary) = Bytes
            override fun visit(type: ArrowType.Bool) = Bool
            override fun visit(type: ArrowType.Decimal) = Numeric
            override fun visit(type: ArrowType.Date) = Date
            override fun visit(type: ArrowType.Time) = Time
            override fun visit(type: ArrowType.Timestamp) = if (type.timezone == null) Timestamp else TimestampTz
            override fun visit(type: ArrowType.Interval) = PgInterval
            override fun visit(type: ArrowType.Duration) = PgDuration
            override fun visit(type: ArrowType.RunEndEncoded) = Default

            override fun visit(type: ArrowType.ExtensionType) = when (type) {
                is UuidType -> Uuid
                is KeywordType -> Keyword
                is OidType -> PgOid
                is RegClassType -> RegClass
                is RegProcType -> RegProc
                is TsTzRangeType -> TsTzRange
                is TransitType -> Transit
                is IntervalMDMType -> PgInterval
                is UriType -> Uri
                is SetType -> Default
                else -> error("unknown extension type: $type")
            }
        })

        private fun listPgType(xtType: VectorType): PgType {
            val elType = xtType.asMono.firstChildOrNull?.arrowType ?: return Default

            return when (elType) {
                is ArrowType.Int -> when (elType.bitWidth) {
                    32 -> Int4s
                    64 -> Int8s
                    else -> Default
                }
                is ArrowType.Utf8 -> Texts
                OidType -> Oids
                else -> Default
            }
        }

        private val INTS = setOf(Int2, Int4, Int8)
        private val FLOATS = setOf(Float4, Float8)
        private val INT_ARRAYS = setOf(Int4s, Int8s)

        private fun unifyPgTypes(pgTypes: Set<PgType>): PgType = when {
            pgTypes.isEmpty() -> Null
            pgTypes.size == 1 -> pgTypes.first()
            pgTypes.all { it in INTS } -> Int8
            pgTypes.all { it == PgOid || it in INTS } -> PgOid
            pgTypes.all { it in FLOATS } -> Float8
            pgTypes.all { it in INT_ARRAYS } -> Int8s
            else -> Default
        }

        @JvmStatic
        fun fromVectorType(type: VectorType): PgType {
            val pgTypes = type.legs.mapTo(mutableSetOf()) { fromXtType(it) }.minus(Null)
            return unifyPgTypes(pgTypes)
        }
    }
}
