package xtdb.metadata

import org.apache.arrow.vector.types.pojo.ArrowType
import xtdb.InternalApi
import xtdb.arrow.UNION_TYPE
import xtdb.arrow.VectorType

/**
 * The column of a leaf's column metadata that values of a type are summarised in.
 */
enum class MetaCol(val colName: String) {
    NUMBER("numbers"),
    DATE_TIME("date-times"),
    TIME_OF_DAY("times-of-day"),
    DURATION("durations"),
    BYTES("bytes"),
    STRUCT("structs"),
    LIST("lists"),
    SET("sets"),
    PRESENCE("other");

    companion object {
        private fun ArrowType.unsupported(): Nothing =
            throw UnsupportedOperationException(this::class.java.simpleName)

        private val ArrowType.metaCol
            get() = accept(object : ArrowType.ArrowTypeVisitor<MetaCol> {

                override fun visit(type: ArrowType.Null) = PRESENCE

                override fun visit(type: ArrowType.Struct) = STRUCT

                override fun visit(type: ArrowType.List) = LIST
                override fun visit(type: ArrowType.LargeList) = type.unsupported()
                override fun visit(type: ArrowType.FixedSizeList) = LIST
                override fun visit(type: ArrowType.ListView) = type.unsupported()
                override fun visit(type: ArrowType.LargeListView) = type.unsupported()

                override fun visit(type: ArrowType.Union) = error("Union should have already been handled")
                override fun visit(type: ArrowType.Map) = type.unsupported()

                override fun visit(type: ArrowType.Int) = NUMBER
                override fun visit(type: ArrowType.FloatingPoint) = NUMBER

                override fun visit(type: ArrowType.Utf8) = BYTES
                override fun visit(type: ArrowType.Utf8View) = type.unsupported()
                override fun visit(type: ArrowType.LargeUtf8) = type.unsupported()

                override fun visit(type: ArrowType.Binary) = BYTES
                override fun visit(type: ArrowType.BinaryView) = type.unsupported()
                override fun visit(type: ArrowType.LargeBinary) = type.unsupported()
                override fun visit(type: ArrowType.FixedSizeBinary) = BYTES

                override fun visit(type: ArrowType.Bool) = PRESENCE
                override fun visit(type: ArrowType.Decimal) = type.unsupported()
                override fun visit(type: ArrowType.Date) = DATE_TIME
                override fun visit(type: ArrowType.Time) = TIME_OF_DAY
                override fun visit(type: ArrowType.Timestamp) = DATE_TIME
                override fun visit(type: ArrowType.Interval) = PRESENCE
                override fun visit(type: ArrowType.Duration) = DURATION

                override fun visit(type: ArrowType.RunEndEncoded) = type.unsupported()
            })

        // `@InternalApi` rather than `internal` because Clojure (`xtdb.expression.metadata`) calls it.
        /** @suppress */
        @InternalApi
        @JvmStatic
        val VectorType.metaCol: MetaCol?
            get() = when (this) {
                VectorType.Nothing -> null // bottom: no values, hence no column
                is VectorType.Mono -> arrowType.metaCol
                is VectorType.Maybe -> mono.metaCol
                is VectorType.Poly -> UNION_TYPE.unsupported()
            }
    }
}
