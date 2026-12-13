package xtdb.metadata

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
}
