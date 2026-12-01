@file:JvmName("TxWriter")

package xtdb.tx

import com.google.protobuf.ByteString
import org.apache.arrow.memory.BufferAllocator
import xtdb.arrow.*
import xtdb.arrow.IID_TYPE
import xtdb.arrow.INSTANT_TYPE
import xtdb.arrow.LIST_TYPE
import xtdb.arrow.STRUCT_TYPE
import xtdb.arrow.UTF8_TYPE
import xtdb.arrow.VAR_BINARY_TYPE
import xtdb.arrow.VectorType.*
import xtdb.arrow.VectorType.Companion.INSTANT
import xtdb.arrow.VectorType.Companion.UTF8
import xtdb.arrow.VectorType.Companion.listTypeOf
import xtdb.arrow.VectorType.Companion.maybe
import xtdb.arrow.VectorType.Companion.ofType
import xtdb.arrow.VectorType.Companion.fromLegs
import xtdb.database.DatabaseName
import xtdb.api.error.Incorrect
import xtdb.api.SchemaName
import xtdb.api.TableName
import xtdb.util.asIid
import java.nio.channels.Channels
import java.time.Instant
import java.time.ZoneId

private val legacyTxSchema = schema(
    "tx-ops" ofType listTypeOf(fromLegs()),
    "system-time" ofType maybe(INSTANT),
    "default-tz" ofType UTF8,
    "user" ofType maybe(UTF8),
    "user-metadata" ofType Maybe(Struct(emptyMap()))
)

private val flatTxOpsSchema = schema("tx-ops" ofType fromLegs())

private val userMetadataSchema = schema("user-metadata" ofType Maybe(Struct(emptyMap())))

private val FORBIDDEN_SCHEMAS = setOf("xt", "information_schema", "pg_catalog")

private fun checkNotForbidden(schema: SchemaName, table: TableName) {
    if (schema in FORBIDDEN_SCHEMAS) {
        throw Incorrect(
            "Cannot write to table: $schema.$table",
            "xtdb/forbidden-table",
            mapOf("schema" to schema, "table" to table)
        )
    }
}

private fun interface TxOpWriter<O : TxOp> {
    fun writeOp(op: O)
}

private class SqlWriter(val al: BufferAllocator, private val ops: DenseUnionVector) {
    private val sqlVec = ops.vectorFor("sql", STRUCT_TYPE, false).inner
    private val queryVec = sqlVec.vectorFor("query", UTF8_TYPE, false)
    private val argsVec = sqlVec.vectorFor("args", VAR_BINARY_TYPE, false)

    fun writeOp(op: TxOp.Sql) {
        queryVec.writeObject(op.sql)
        op.args?.let { args ->
            args.openDirectSlice(al).use { argsVec.writeObject(it.toArrowStream().toByteArray()) }
        }
        sqlVec.endStruct()
        ops.endLeg(sqlVec)
    }

    fun writeOp(op: TxOp.SqlBytes) {
        queryVec.writeObject(op.sql)
        if (op.argBytes.isNotEmpty()) argsVec.writeObject(op.argBytes)
        sqlVec.endStruct()
        ops.endLeg(sqlVec)
    }
}

private class PutDocsWriter(private val ops: DenseUnionVector) : TxOpWriter<TxOp.PutDocs> {
    private val putVec = ops.vectorFor("put-docs", STRUCT_TYPE, false).inner
    private val iidsVec = putVec.vectorFor("iids", LIST_TYPE, false)
    private val iidWriter = iidsVec.getListElements(IID_TYPE, false)
    private val docsVec = putVec.vectorFor("documents", UNION_TYPE, false) as DenseUnionVector
    private val validFromVec = putVec.vectorFor("_valid_from", INSTANT_TYPE, true)
    private val validToVec = putVec.vectorFor("_valid_to", INSTANT_TYPE, true)
    private val tableDocWriters = mutableMapOf<String, VectorWriter>()

    override fun writeOp(op: TxOp.PutDocs) {
        checkNotForbidden(op.schema, op.table)

        val schemaAndTable = "${op.schema}/${op.table}"
        val tableDocsWriter = tableDocWriters.getOrPut(schemaAndTable) {
            docsVec.vectorFor(schemaAndTable, LIST_TYPE, false).inner
        }

        val tableDocWriter = tableDocsWriter.getListElements(STRUCT_TYPE, false)

        val idVec = op.docs["_id"]
        for (idx in 0 until op.docs.rowCount) {
            val eid = idVec.getObject(idx)
            iidWriter.writeBytes(eid.asIid)
        }
        iidsVec.endList()

        tableDocWriter.appendStructRows(op.docs)
        tableDocsWriter.endList()
        docsVec.endLeg(tableDocsWriter)

        op.validFrom?.let { validFromVec.writeObject(it) } ?: validFromVec.writeNull()
        op.validTo?.let { validToVec.writeObject(it) } ?: validToVec.writeNull()

        putVec.endStruct()
        ops.endLeg(putVec)
    }
}

private class PatchDocsWriter(private val ops: DenseUnionVector) : TxOpWriter<TxOp.PatchDocs> {
    private val patchVec = ops.vectorFor("patch-docs", STRUCT_TYPE, false).inner
    private val iidsVec = patchVec.vectorFor("iids", LIST_TYPE, false)
    private val iidWriter = iidsVec.getListElements(IID_TYPE, false)
    private val docsVec = patchVec.vectorFor("documents", UNION_TYPE, false) as DenseUnionVector
    private val validFromVec = patchVec.vectorFor("_valid_from", INSTANT_TYPE, true)
    private val validToVec = patchVec.vectorFor("_valid_to", INSTANT_TYPE, true)
    private val tableDocWriters = mutableMapOf<String, VectorWriter>()

    override fun writeOp(op: TxOp.PatchDocs) {
        checkNotForbidden(op.schema, op.table)

        val schemaAndTable = "${op.schema}/${op.table}"
        val tableDocsWriter = tableDocWriters.getOrPut(schemaAndTable) {
            docsVec.vectorFor(schemaAndTable, LIST_TYPE, false).inner
        }

        val tableDocWriter = tableDocsWriter.getListElements(STRUCT_TYPE, false)

        val idVec = op.patches["_id"]
        for (idx in 0 until op.patches.rowCount) {
            val eid = idVec.getObject(idx)
            iidWriter.writeBytes(eid.asIid)
        }
        iidsVec.endList()

        tableDocWriter.appendStructRows(op.patches)
        tableDocsWriter.endList()
        docsVec.endLeg(tableDocsWriter)

        op.validFrom?.let { validFromVec.writeObject(it) } ?: validFromVec.writeNull()
        op.validTo?.let { validToVec.writeObject(it) } ?: validToVec.writeNull()

        patchVec.endStruct()
        ops.endLeg(patchVec)
    }
}

private class DeleteDocsWriter(private val ops: DenseUnionVector) : TxOpWriter<TxOp.DeleteDocs> {
    private val deleteVec = ops.vectorFor("delete-docs", STRUCT_TYPE, false).inner
    private val tableVec = deleteVec.vectorFor("table", UTF8_TYPE, false)
    private val iidsVec = deleteVec.vectorFor("iids", LIST_TYPE, false)
    private val iidWriter = iidsVec.getListElements(IID_TYPE, false)
    private val validFromVec = deleteVec.vectorFor("_valid_from", INSTANT_TYPE, true)
    private val validToVec = deleteVec.vectorFor("_valid_to", INSTANT_TYPE, true)

    override fun writeOp(op: TxOp.DeleteDocs) {
        checkNotForbidden(op.schema, op.table)

        if (op.ids.valueCount == 0) return

        tableVec.writeObject("${op.schema}/${op.table}")

        for (idx in 0 until op.ids.valueCount) {
            val docId = op.ids.getObject(idx)
            iidWriter.writeBytes(docId.asIid)
        }
        iidsVec.endList()

        op.validFrom?.let { validFromVec.writeObject(it) } ?: validFromVec.writeNull()
        op.validTo?.let { validToVec.writeObject(it) } ?: validToVec.writeNull()

        deleteVec.endStruct()
        ops.endLeg(deleteVec)
    }
}

private class EraseDocsWriter(private val ops: DenseUnionVector) : TxOpWriter<TxOp.EraseDocs> {
    private val eraseVec = ops.vectorFor("erase-docs", STRUCT_TYPE, false).inner
    private val tableVec = eraseVec.vectorFor("table", UTF8_TYPE, false)
    private val iidsVec = eraseVec.vectorFor("iids", LIST_TYPE, false)
    private val iidWriter = iidsVec.getListElements(IID_TYPE, false)

    override fun writeOp(op: TxOp.EraseDocs) {
        checkNotForbidden(op.schema, op.table)

        if (op.ids.valueCount == 0) return

        tableVec.writeObject("${op.schema}/${op.table}")

        for (idx in 0 until op.ids.valueCount) {
            val docId = op.ids.getObject(idx)
            iidWriter.writeBytes(docId.asIid)
        }
        iidsVec.endList()

        eraseVec.endStruct()
        ops.endLeg(eraseVec)
    }
}

data class TxOpts @JvmOverloads constructor(
    val defaultTz: ZoneId? = null, val systemTime: Instant? = null,
    val user: String? = null, val userMetadata: Map<*, *>? = null,
    // the database to submit to; null means the connection's own database (or the default for a node-level helper).
    // Only meaningful for the autonomous submitTx/executeTx entries - within an open transaction the db is already fixed.
    val dbName: DatabaseName? = null
) {
    fun withFallbackTz(defaultTz: ZoneId?) = if (this.defaultTz != null) this else copy(defaultTz = defaultTz)
}

private fun List<TxOp>.writeOpsInto(al: BufferAllocator, rel: Relation) {
    val txOpVec = rel.vectorFor("tx-ops", UNION_TYPE, false) as DenseUnionVector

    val sqlWriter by lazy { SqlWriter(al, txOpVec) }
    val putDocsWriter by lazy { PutDocsWriter(txOpVec) }
    val patchDocsWriter by lazy { PatchDocsWriter(txOpVec) }
    val deleteDocsWriter by lazy { DeleteDocsWriter(txOpVec) }
    val eraseDocsWriter by lazy { EraseDocsWriter(txOpVec) }

    for (op in this) {
        when (op) {
            is TxOp.PutDocs -> putDocsWriter.writeOp(op)
            is TxOp.PatchDocs -> patchDocsWriter.writeOp(op)
            is TxOp.DeleteDocs -> deleteDocsWriter.writeOp(op)
            is TxOp.EraseDocs -> eraseDocsWriter.writeOp(op)
            is TxOp.Sql -> sqlWriter.writeOp(op)
            is TxOp.SqlBytes -> sqlWriter.writeOp(op)
        }

        if (txOpVec.valueCount > rel.rowCount) rel.endRow()
    }
}

fun List<TxOp>.toArrowBytes(al: BufferAllocator): ByteString =
    Relation(al, flatTxOpsSchema).use { rel ->
        writeOpsInto(al, rel)
        rel.toArrowStream()
    }

@Deprecated("legacy format - use toArrowBytes for the flat protobuf Tx format")
@JvmName("serializeTxOps")
fun List<TxOp>.toLegacyBytes(al: BufferAllocator, opts: TxOpts): ByteArray =
    Relation(al, legacyTxSchema).use { rel ->
        val txOpsVec = rel["tx-ops"]
        val txOpVec = txOpsVec.getListElements(UNION_TYPE, false) as DenseUnionVector

        val sqlWriter by lazy { SqlWriter(al, txOpVec) }
        val putDocsWriter by lazy { PutDocsWriter(txOpVec) }
        val patchDocsWriter by lazy { PatchDocsWriter(txOpVec) }
        val deleteDocsWriter by lazy { DeleteDocsWriter(txOpVec) }
        val eraseDocsWriter by lazy { EraseDocsWriter(txOpVec) }

        for (op in this) {
            when (op) {
                is TxOp.PutDocs -> putDocsWriter.writeOp(op)
                is TxOp.PatchDocs -> patchDocsWriter.writeOp(op)
                is TxOp.DeleteDocs -> deleteDocsWriter.writeOp(op)
                is TxOp.EraseDocs -> eraseDocsWriter.writeOp(op)
                is TxOp.Sql -> sqlWriter.writeOp(op)
                is TxOp.SqlBytes -> sqlWriter.writeOp(op)
            }
        }

        txOpsVec.endList()

        val sysTimeVec = rel["system-time"]
        opts.systemTime?.let { sysTimeVec.writeObject(it) } ?: sysTimeVec.writeNull()

        val defaultTz = checkNotNull(opts.defaultTz) { "missing defaultTz" }
        rel["default-tz"].writeObject(defaultTz.id)

        val userVec = rel["user"]
        opts.user?.let { userVec.writeObject(it) } ?: userVec.writeNull()

        rel["user-metadata"].writeObject(opts.userMetadata)

        rel.endRow()

        rel.toArrowStream().toByteArray()
    }

fun serializeUserMetadata(al: BufferAllocator, metadata: Map<*, *>): ByteString =
    Relation(al, userMetadataSchema).use { rel ->
        rel["user-metadata"].writeObject(metadata)
        rel.endRow()
        rel.toArrowStream()
    }

fun deserializeUserMetadata(al: BufferAllocator, bytes: ByteString): Any? =
    Channels.newChannel(bytes.newInput()).use { ch ->
        Relation.StreamLoader(al, ch).use { loader ->
            Relation(al, loader.schema).use { rel ->
                loader.loadNextPage(rel)
                rel["user-metadata"].getObject(0)
            }
        }
    }