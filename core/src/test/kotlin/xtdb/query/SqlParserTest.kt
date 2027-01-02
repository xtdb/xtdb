package xtdb.query

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import xtdb.api.error.Incorrect
import xtdb.query.ParsedStatement.*

class SqlParserTest {

    private fun one(sql: String): ParsedStatement = parseStatements(sql).single()

    @Test
    fun `classifies queries and SQL-answered shows`() {
        assertTrue(one("SELECT 1") is Query)
        assertTrue(one("SHOW TIME ZONE") is Query)
        assertTrue(one("SHOW SNAPSHOT_TOKEN") is Query)
    }

    @Test
    fun `classifies dml by statement type`() {
        assertTrue(one("INSERT INTO foo (a) VALUES (1)") is Dml.Insert)
        assertTrue(one("UPDATE foo SET a = 1") is Dml.Update)
        assertTrue(one("DELETE FROM foo") is Dml.Delete)
        assertTrue(one("ERASE FROM foo") is Dml.Erase)
        assertTrue(one("ASSERT 1 = 1") is Dml.Assert)
    }

    @Test
    fun `grant and revoke carry user and role`() {
        val grant = one("GRANT r TO u") as Dml.GrantRole
        assertEquals("u", grant.user)
        assertEquals("r", grant.role)

        val revoke = one("REVOKE r FROM u") as Dml.RevokeRole
        assertEquals("u", revoke.user)
        assertEquals("r", revoke.role)
    }

    @Test
    fun `create table carries name parts and columns`() {
        val ct = one("CREATE TABLE my_schema.foo (a, b)") as Dml.CreateTable
        assertEquals("my_schema", ct.schema)
        assertEquals("foo", ct.table)
        assertEquals(listOf("a", "b"), ct.colNames)
    }

    private val TxOptionValue?.text get() = (this as? TxOptionValue.Expr)?.expr?.text

    private fun setTx(sql: String) = (one(sql) as SetTransaction).txOptions

    @Test
    fun `transaction lifecycle and access mode`() {
        assertTrue((one("BEGIN READ ONLY") as Begin).txOptions.accessMode is TxOptions.ReadOnly)
        assertTrue((one("BEGIN READ WRITE") as Begin).txOptions.accessMode is TxOptions.ReadWrite)
        assertTrue(one("COMMIT") is Commit)
        assertTrue(one("ROLLBACK") is Rollback)
    }

    @Test
    fun `SET TRANSACTION takes the access mode and its options as a list of modes`() {
        val ro = setTx("SET TRANSACTION READ ONLY, SNAPSHOT_TOKEN = 'tok', AWAIT_TOKEN = \$1, TIMEZONE = 'UTC'")
        val roMode = ro.accessMode as TxOptions.ReadOnly
        assertEquals("'tok'", roMode.snapshotToken.text)
        assertEquals("\$1", roMode.awaitToken.text)
        assertNull(roMode.clockTime)
        assertEquals("'UTC'", ro.timeZone.text)

        val rw = setTx("SET TRANSACTION READ WRITE, ASYNC = TRUE, SYSTEM_TIME = DEFAULT").accessMode as TxOptions.ReadWrite
        assertEquals("TRUE", rw.async.text)
        assertEquals(TxOptionValue.Default, rw.systemTime)
        assertNull(rw.userMetadata)
    }

    @Test
    fun `the access mode may come anywhere in the list`() {
        val opts = setTx("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, CLOCK_TIME = TIMESTAMP '2020-01-01Z', READ ONLY")
        assertTrue((opts.accessMode as TxOptions.ReadOnly).clockTime is TxOptionValue.Expr)
    }

    @Test
    fun `SET TRANSACTION without an access mode takes only an isolation level and a time zone`() {
        assertNull(setTx("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE").accessMode)

        val tz = setTx("SET TRANSACTION TIMEZONE = 'Europe/London'")
        assertNull(tz.accessMode)
        assertEquals("'Europe/London'", tz.timeZone.text)
    }

    @Test
    fun `SET TRANSACTION rejects options without their access mode, mixed modes and WITH`() {
        listOf(
            "SET TRANSACTION SNAPSHOT_TOKEN = 'tok'",
            "SET TRANSACTION READ WRITE, SNAPSHOT_TOKEN = 'tok'",
            "SET TRANSACTION READ ONLY, SYSTEM_TIME = TIMESTAMP '2020-01-01Z'",
            "SET TRANSACTION READ ONLY, READ WRITE",
            "SET TRANSACTION READ ONLY SNAPSHOT_TOKEN = 'tok'",
            "SET TRANSACTION READ ONLY WITH (SNAPSHOT_TOKEN = 'tok')",
            "SET TRANSACTION DIAGNOSTICS SIZE 1",
        ).forEach { sql ->
            assertThrows<Incorrect>(sql) { parseStatements(sql) }
        }
    }

    @Test
    fun `BEGIN takes the list of modes, and its WITH form`() {
        val list = (one("START TRANSACTION READ WRITE, SYSTEM_TIME = TIMESTAMP '2020-01-01Z'") as Begin).txOptions
        assertTrue((list.accessMode as TxOptions.ReadWrite).systemTime is TxOptionValue.Expr)

        val with = (one("BEGIN READ ONLY WITH (SNAPSHOT_TOKEN = 'tok', TIMEZONE = 'UTC')") as Begin).txOptions
        assertEquals("'tok'", (with.accessMode as TxOptions.ReadOnly).snapshotToken.text)
        assertEquals("'UTC'", with.timeZone.text)

        assertNull((one("BEGIN") as Begin).txOptions.accessMode)
    }

    @Test
    fun `session setters carry their values`() {
        assertTrue(one("SET TIME ZONE 'UTC'") is SetTimeZone)
        assertTrue(one("SET AWAIT_TOKEN = 'tok'") is SetAwaitToken)
        assertEquals("my_var", (one("SET my_var = 1") as SetSessionParameter).name)
        assertTrue(one("SET ROLE NONE") is SetRole)
    }

    @Test
    fun `show variables answered from session state`() {
        assertEquals("my_var", (one("SHOW my_var") as ShowVariable).variable)
        assertEquals("await_token", (one("SHOW AWAIT_TOKEN") as ShowVariable).variable)
    }

    @Test
    fun `copy-in parses table and format enum`() {
        val copy = one("COPY foo FROM STDIN WITH (FORMAT 'arrow-stream')") as CopyIn
        assertEquals("foo", copy.table)
        assertEquals(CopyFormat.ARROW_STREAM, copy.format)

        assertNull((one("COPY foo FROM STDIN WITH (FORMAT 'bogus')") as CopyIn).format)
    }

    @Test
    fun `attach carries db name and config yaml text`() {
        assertEquals("mydb", (one("ATTACH DATABASE mydb") as AttachDatabase).dbName)
        assertEquals("k: v", (one("ATTACH DATABASE mydb WITH 'k: v'") as AttachDatabase).configYaml)
        assertEquals("mydb", (one("DETACH DATABASE mydb") as DetachDatabase).dbName)
    }

    @Test
    fun `prepare nests its inner statement, execute names it`() {
        val p = one("PREPARE p AS SELECT 1") as Prepare
        assertEquals("p", p.name)
        assertTrue(p.inner is Query)
        assertEquals("p", (one("EXECUTE p") as Execute).name)
    }

    @Test
    fun `a doubled quote within a delimited identifier reads as one`() {
        for ((sql, name) in listOf(
            "\"a\"\"b\"" to "a\"b",
            "\"\"\"A b\"\"\"" to "\"A b\"",
            "\"\"\"\"\"\"" to "\"\"",
            "`a``b`" to "a`b",
            "\"a``b\"" to "a``b",
            "`a\"\"b`" to "a\"\"b",
        )) {
            val grant = one("GRANT $sql TO $sql") as Dml.GrantRole
            assertEquals(name, grant.role, sql)
            assertEquals(name, grant.user, sql)

            val createTable = one("CREATE TABLE $sql.$sql ($sql)") as Dml.CreateTable
            assertEquals(name, createTable.schema, sql)
            assertEquals(name, createTable.table, sql)
            assertEquals(listOf(name), createTable.colNames, sql)

            assertEquals(name.lowercase(), (one("SHOW $sql") as ShowVariable).variable, sql)
        }
    }

    @Test
    fun `originalSql is the per-statement source slice`() {
        val stmts = parseStatements("SELECT 1; INSERT INTO foo (a) VALUES (1)")
        assertEquals(2, stmts.size)
        assertTrue(stmts[0] is Query)
        assertTrue(stmts[1] is Dml.Insert)
        assertEquals("SELECT 1", stmts[0].originalSql)
        assertEquals("INSERT INTO foo (a) VALUES (1)", stmts[1].originalSql)
    }
}
