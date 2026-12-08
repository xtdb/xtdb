(ns xtdb.expression.pg-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.error]
            [xtdb.test-util :as tu])
  (:import (xtdb.types Oid RegClass RegProc)))

(t/use-fixtures :each tu/with-mock-clock tu/with-node)

(defn- ->table-oid
  "The oid pg_class reports for a table. Resolved rather than hardcoded: it is allocated when the
   catalog first sees the table, so a literal would pin the order the tests happened to create them in."
  [relname]
  (-> (xt/q tu/*node* (format "SELECT oid::int AS oid FROM pg_catalog.pg_class WHERE relname = '%s'" relname))
      first :oid))

(t/deftest test-oid
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])

  (t/is (= [{:v (Oid. 12345)}]
           (xt/q tu/*node* "SELECT 12345::oid v"))
        "int -> oid")

  (t/is (= [{:v 12345}]
           (xt/q tu/*node* "SELECT 12345::oid::int v"))
        "oid -> int")

  (t/is (= [{:v (Oid. (->table-oid "foo"))}]
           (xt/q tu/*node* "SELECT 'foo'::regclass::oid v"))
        "regclass -> oid")

  (t/is (= [{:v (Oid. 1989914641)}]
           (xt/q tu/*node* "SELECT 'array_in'::regproc::oid v"))
        "regproc -> oid")

  (t/is (= [{:v true}]
           (xt/q tu/*node* "SELECT 12345::oid = 12345::oid v"))
        "oid equality"))

(t/deftest test-oid-matches-int-and-orders
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, n) VALUES (1, 1), (2, 2), (3, 3)"]])

  (t/is (= #{{:n 1} {:n 3}}
           (set (xt/q tu/*node* "SELECT n FROM foo WHERE n = ANY (ARRAY[1, 3]::oid[])")))
        "= ANY an oid array")

  (t/is (= [{:n 2}]
           (xt/q tu/*node* "SELECT foo.n FROM foo JOIN (SELECT 2::oid AS o) x ON foo.n = x.o"))
        "join on an oid and an int")

  (t/is (= [{:v (Oid. 1)} {:v (Oid. 3)} {:v (Oid. -1)}]
           (xt/q tu/*node* "SELECT v FROM (VALUES (3::oid), ((-1)::oid), (1::oid)) t (v) ORDER BY v"))
        "oids order unsigned")

  (t/is (= [{:v 1} {:v (Oid. 2)} {:v 3}]
           (xt/q tu/*node* "SELECT n AS v FROM foo WHERE n <> 2 UNION ALL SELECT 2::oid AS v ORDER BY v"))
        "oids order among ints")

  (t/is (= [{:v (Oid. 3)} {:v -1}]
           (xt/q tu/*node* "SELECT CAST(-1 AS INTEGER) AS v UNION ALL SELECT 3::oid AS v ORDER BY v"))
        "an integer orders against an oid as the oid with its bits")

  (t/is (= []
           (xt/q tu/*node* "SELECT x.n FROM (VALUES (-1)) x (n) JOIN (SELECT (-1)::oid AS o) y ON x.n = y.o"))
        "a bigint joins an oid as a bigint"))

(t/deftest test-oid-comparison-operators
  (t/is (= [{:oid-oid true, :oid-bigint true, :bigint-oid true, :oid-int true, :int-oid true
             :neg-bigint-eq false, :neg-bigint-ne true, :int-eq true, :bigint-eq true}]
           (xt/q tu/*node* "SELECT (-1294967296)::oid > 5::oid AS oid_oid,
                                   (-1294967296)::oid >= 16384 AS oid_bigint,
                                   16384 <= (-1294967296)::oid AS bigint_oid,
                                   (-1294967296)::oid > CAST(5 AS INTEGER) AS oid_int,
                                   CAST(-1 AS INTEGER) > 3::oid AS int_oid,
                                   (-1)::oid = -1 AS neg_bigint_eq,
                                   (-1)::oid <> -1 AS neg_bigint_ne,
                                   (-1)::oid = CAST(-1 AS INTEGER) AS int_eq,
                                   (-1)::oid = 4294967295 AS bigint_eq"))))

(t/deftest test-catalog-oid-columns-are-oids
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])

  (let [oid (->table-oid "foo")]
    (t/is (= [{:oid (Oid. oid), :relam (Oid. 2)}]
             (xt/q tu/*node* "SELECT oid, relam FROM pg_catalog.pg_class WHERE relname = 'foo'")))

    (t/is (= [{:nspname "public"}]
             (xt/q tu/*node* "SELECT n.nspname FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relname = 'foo'"))
          "oid joins oid")

    (t/is (= [{:oid (Oid. oid)}]
             (xt/q tu/*node* (format "SELECT c.oid FROM pg_catalog.pg_class c WHERE c.oid = ANY (ARRAY[%d]::oid[])" oid)))
          "= ANY an oid array (#6597)")

    (t/is (= [{:v (RegClass. oid), :name "foo"}]
             (xt/q tu/*node* "SELECT c.oid::pg_catalog.regclass v, c.oid::pg_catalog.regclass::pg_catalog.text name
                              FROM pg_catalog.pg_class c WHERE c.relname = 'foo'"))
          "psql's \\d spells a table's name this way"))

  (t/is (= [{:v (RegProc. 1989914641), :name "array_in"}]
           (xt/q tu/*node* "SELECT p.oid::regproc v, p.oid::regproc::text name FROM pg_catalog.pg_proc p WHERE p.proname = 'array_in'")))

  (t/is (= [{:v (Oid. 1)}]
           (xt/q tu/*node* "SELECT (ARRAY[1]::oid[])[1] v"))
        "an element of an oid array (#6597)")

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT pg_indexam_has_property(relam, 'can_order') v FROM pg_catalog.pg_class WHERE relname = 'foo'"))))

(t/deftest test-oid-compares-with-a-digit-string
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])

  (let [oid (->table-oid "foo")]
    (t/is (= [{:relname "foo"}]
             (xt/q tu/*node* (format "SELECT c.relname FROM pg_catalog.pg_class c WHERE c.oid = '%d'" oid))
             (xt/q tu/*node* (format "SELECT c.relname FROM pg_catalog.pg_class c WHERE '%d' = c.oid" oid)))
          "psql's describe-table filter")

    (t/is (= [{:relname "foo"}]
             (xt/q tu/*node* (format "SELECT c.relname FROM pg_catalog.pg_class c WHERE c.oid IN ('%d', '1')" oid))))

    (t/is (= [{:v (Oid. oid)}]
             (xt/q tu/*node* (format "SELECT '%d'::oid v" oid))))

    (t/is (= [{:v (RegClass. oid)}]
             (xt/q tu/*node* (format "SELECT '%d'::regclass v" oid)))
          "a digit string is a regclass's oid, not a relation name")

    (t/is (= [{:relname "foo"}]
             (xt/q tu/*node* (format "SELECT c.relname FROM pg_catalog.pg_class c WHERE c.oid >= '%s' AND '%s' >= c.oid"
                                     (Integer/toUnsignedString oid) (Integer/toUnsignedString oid))))))

  (t/is (= [{:gt true, :ge true, :lt true, :le true, :lt-eq false, :neg false}]
           (xt/q tu/*node* "SELECT (-1)::oid > '16384' AS gt,
                                   '4294967295' >= 3::oid AS ge,
                                   '16384' < (-1294967296)::oid AS lt,
                                   (-1294967296)::oid <= '3000000000' AS le,
                                   (-1294967296)::oid < '3000000000' AS lt_eq,
                                   3::oid > '-1' AS neg"))
        "an oid orders against a digit string unsigned, as against another oid")

  (t/is (= [{:v true, :neg (Oid. -1)}]
           (xt/q tu/*node* "SELECT '4294967295' = (-1)::oid v, '-1'::oid neg"))
        "the oid's 32 bits, as oidin reads them")

  (t/is (anomalous? [:incorrect nil #"invalid input syntax for type oid: \"abc\""]
                    (xt/q tu/*node* "SELECT 1::oid = 'abc' v")))

  (t/is (anomalous? [:incorrect nil #"value \"4294967296\" is out of range for type oid"]
                    (xt/q tu/*node* "SELECT '4294967296'::oid v")))

  (t/is (= []
           (xt/q tu/*node* "SELECT _id FROM foo WHERE _id = '1'"))
        "an int doesn't compare with a string")

  (t/is (= [{:v false}]
           (xt/q tu/*node* "SELECT 'foo'::regclass = 'foo' v"))
        "a regclass doesn't resolve a string it's compared with"))

(t/deftest test-col-description
  (t/testing "col_description returns NULL (stub - XTDB doesn't support comments yet)"
    (t/is (= [{}]
             (xt/q tu/*node* "SELECT COL_DESCRIPTION(12345, 1) AS descr")))
    (t/is (= [{}]
             (xt/q tu/*node* "SELECT COL_DESCRIPTION(12345::oid, 1) AS descr"))
          "with explicit cast to oid")))

(t/deftest test-regclass
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])

  (t/testing "regclass uses search path to resolve unqualified names"
    (t/is (= [{:v (RegClass. (->table-oid "foo"))}]
             (xt/q tu/*node* "SELECT 'public.foo'::regclass v")
             (xt/q tu/*node* "SELECT 'foo'::regclass v"))
          "text -> regclass"))

  (t/testing "regclass name is returned qualified only if the schema does not appear in search path"
    (t/is (= [{:v "foo"}]
             (xt/q tu/*node* "SELECT 'public.foo'::regclass::varchar v"))
          "text -> regclass -> text")

    (t/is (= [{:v "information_schema.columns"}]
             (xt/q tu/*node* "SELECT 'information_schema.columns'::regclass::varchar v"))
          "text -> regclass -> text"))

  (t/is (= [{:v (->table-oid "foo")}]
           (xt/q tu/*node* "SELECT 'public.foo'::regclass::int v"))
        "text -> regclass -> int")

  (t/is (= [{:v (RegClass. 1151209360)}]
           (xt/q tu/*node* "SELECT 1151209360::regclass v"))
        "int -> regclass")

  (t/is (anomalous? [:incorrect nil
                     #"Relation public.baz does not exist"]
                    (xt/q tu/*node* "SELECT 'public.baz'::regclass")))

  (t/testing "regclass that doesn't match a known table"
    (t/is (= [{:v "999999"}]
             (xt/q tu/*node* "SELECT 999999::regclass::varchar v"))
          "returns a stringified oid/int"))

  (t/is (= '[_id _system_from _system_to _valid_from _valid_to]
           (->> (xt/q tu/*node* "SELECT attname FROM pg_attribute WHERE attrelid = 'public.foo'::regclass ORDER BY attname")
                (mapv (comp symbol :attname)))))

  (t/is (= [{:v true}]
           (xt/q tu/*node* (format "SELECT %s::regclass = 'foo'::regclass v" (->table-oid "foo"))))
        "regclass with identical oid are equal")

  (t/testing "testing non-literal cast"
    (xt/submit-tx tu/*node* [[:sql "INSERT INTO bar RECORDS {_id: 1, tn: 'foo'}"]])

    (t/is (= [{:v (RegClass. (->table-oid "foo"))}]
             (xt/q tu/*node* "SELECT tn::regclass v FROM bar"))
          "text -> regclass")))

(t/deftest test-regclass-where-expr
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO bar RECORDS {_id: 1}"]
                           [:sql "INSERT INTO bar RECORDS {_id: 2}"]])

  (t/is (= [{:xt/id 2} {:xt/id 1}]
           (xt/q tu/*node* (format "SELECT _id FROM bar WHERE 'bar'::regclass = %s" (->table-oid "bar"))))))

(t/deftest test-regproc
  (t/is (= [{:v (RegProc. 1989914641)}]
           (xt/q tu/*node* "SELECT 'pg_catalog.array_in'::regproc v")
           (xt/q tu/*node* "SELECT 'array_in'::regproc v"))
        "text -> regproc")

  (t/is (= [{:v (RegProc. 1989914641)}]
           (xt/q tu/*node* "SELECT 1989914641::regproc v"))
        "int -> regproc")

  (t/is (anomalous? [:incorrect nil
                     #"Procedure public.baz does not exist"]
                    (xt/q tu/*node* "SELECT 'public.baz'::regproc")))

  (t/is (= [{:v "999999"}]
           (xt/q tu/*node* "SELECT 999999::regproc::varchar v"))
        "returns a stringified oid/int")

  (t/is (= [{:v true}]
           (xt/q tu/*node* "SELECT 1989914641::regproc = 'array_in'::regproc v"))
        "regproc with identical oid are equal"))

(t/deftest test-regtype-and-regnamespace-cast-to-their-names
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id, a) VALUES (1, 'x')"]])

  (t/is (= [{:v "text"}]
           (xt/q tu/*node* "SELECT a.atttypid::pg_catalog.regtype::pg_catalog.text v
                            FROM pg_catalog.pg_attribute a JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
                            WHERE c.relname = 'foo' AND a.attname = 'a'"))
        "psql's \\d spells a column's type this way")

  (t/is (= [{:v "public"}]
           (xt/q tu/*node* "SELECT c.relnamespace::pg_catalog.regnamespace::pg_catalog.text v
                            FROM pg_catalog.pg_class c WHERE c.relname = 'foo'"))
        "psql's \\d spells a table's schema this way")

  (t/is (= [{:int8 "bigint", :oid "oid", :invalid "-", :missing "999999", :high "4294967295"}]
           (xt/q tu/*node* "SELECT 20::regtype int8, 26::oid::regtype oid, 0::regtype invalid, 999999::regtype missing,
                                   4294967295::regtype high"))
        "as format_type(oid, NULL), but an oid that names no type spells its digits, unsigned")

  (t/is (= [{:v "4294967295"}]
           (xt/q tu/*node* "SELECT 4294967295::regnamespace v"))
        "an i64 up to 2^32 - 1 is an oid")

  (doseq [cast ["regtype" "regnamespace"]
          n ["4294967296" "(-2147483649)"]]
    (t/is (anomalous? [:incorrect nil #"OID out of range"]
                      (xt/q tu/*node* (format "SELECT %s::%s" n cast)))
          (str n "::" cast)))

  (t/is (= [{:pg-catalog "pg_catalog", :invalid "-", :missing "999999", :high "4294967295"}]
           (xt/q tu/*node* "SELECT (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 'pg_catalog')::regnamespace pg_catalog,
                                   0::regnamespace invalid, 999999::oid::regnamespace missing, (-1)::regnamespace high"))
        "an oid with no namespace spells its digits, unsigned")

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT NULL::oid::regtype t, NULL::oid::regnamespace n")))

  (t/is (anomalous? [:unsupported nil #"Casting text to regtype isn't supported"]
                    (xt/q tu/*node* "SELECT 'text'::regtype")))

  (t/is (anomalous? [:unsupported nil #"Casting text to regnamespace isn't supported"]
                    (xt/q tu/*node* "SELECT 'public'::regnamespace"))))

(t/deftest test-a-plain-table-has-no-constraint-statistics-or-partition-definitions
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])

  (let [foo-oid (->table-oid "foo")]
    (t/is (= [{}]
             (xt/q tu/*node* (format "SELECT pg_get_constraintdef(%d) a, pg_catalog.pg_get_constraintdef(%d::oid, true) b,
                                             pg_get_statisticsobjdef_columns(%d::oid) c,
                                             pg_partition_ancestors('foo') d, pg_partition_ancestors('%d') e, pg_partition_ancestors(%d::oid) f"
                                     foo-oid foo-oid foo-oid foo-oid foo-oid))))

    (t/is (= [{}] (xt/q tu/*node* (format "SELECT relid FROM pg_partition_ancestors('%d') AS a (relid)" foo-oid)))
          "one NULL row, where PostgreSQL lists none")

    (t/is (= []
             (xt/q tu/*node* (format "SELECT conname, conrelid::pg_catalog.regclass AS ontable, pg_catalog.pg_get_constraintdef(oid, true) AS condef
                                      FROM pg_catalog.pg_constraint c
                                      WHERE confrelid IN (SELECT pg_catalog.pg_partition_ancestors('%d')
                                                          UNION ALL VALUES ('%d'::pg_catalog.regclass))
                                        AND contype = 'f' AND conparentid = 0
                                      ORDER BY conname"
                                     foo-oid foo-oid)))
          "psql's \\d lists the foreign keys referencing a table this way"))

  (t/is (anomalous? [:incorrect nil #"Relation nosuch does not exist"]
                    (xt/q tu/*node* "SELECT pg_partition_ancestors('nosuch')"))))

(t/deftest test-pg-relation-is-publishable
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])

  (let [foo-oid (->table-oid "foo")]
    (t/is (= [{:by-name true, :by-digits true, :by-oid true}]
             (xt/q tu/*node* (format "SELECT pg_relation_is_publishable('foo') by_name,
                                             pg_catalog.pg_relation_is_publishable('%d') by_digits,
                                             pg_relation_is_publishable(%d::oid) by_oid"
                                     foo-oid foo-oid)))
          "a user table is publishable, as in PostgreSQL"))

  (t/is (= [{:pg-class false, :tables false, :txs false}]
           (xt/q tu/*node* "SELECT pg_relation_is_publishable('pg_catalog.pg_class') pg_class,
                                   pg_relation_is_publishable('information_schema.tables') tables,
                                   pg_relation_is_publishable('xt.txs') txs"))
        "a system table isn't")

  (t/is (= [{}] (xt/q tu/*node* "SELECT pg_relation_is_publishable(999999::oid) v"))
        "an oid that identifies no table gives NULL")

  (t/is (anomalous? [:incorrect nil #"Relation nosuch does not exist"]
                    (xt/q tu/*node* "SELECT pg_relation_is_publishable('nosuch')"))))

(t/deftest test-regclass-search-path-precedence
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO pg_class RECORDS {_id: 1}"]])

  (t/is (= [{:v (RegClass. 529124840)}]
           (xt/q tu/*node* "SELECT 'pg_class'::regclass v")
           (xt/q tu/*node* "SELECT 'pg_catalog.pg_class'::regclass v"))
        "matches pg_catalog.pg_class over public.pg_class as the former comes first in the search path"))

(t/deftest test-json-arrow-operator
  (xt/submit-tx tu/*node* [[:put-docs :json_data {:xt/id 1 :data {:age 25 :name "Alice" :nested {:inner 42}}}]])

  (t/is (= [{:v 25}]
           (xt/q tu/*node* "SELECT data->'age' AS v FROM json_data"))
        "-> with string literal field access")

  (t/is (= [{:v 42}]
           (xt/q tu/*node* "SELECT data->'nested'->'inner' AS v FROM json_data"))
        "nested field access with chained ->")

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT data->'nonexistent' AS v FROM json_data"))
        "non-existent field returns NULL")

  (t/is (= Long (type (:v (first (xt/q tu/*node* "SELECT data->'age' AS v FROM json_data")))))
        "preserves type (returns integer, not string)"))

(t/deftest test-json-arrow-text-operator
  (xt/submit-tx tu/*node* [[:put-docs :json_data {:xt/id 1 :data {:age 25 :name "Alice" :nested {:inner 42}}}]])

  (t/is (= [{:v "25"}]
           (xt/q tu/*node* "SELECT data->>'age' AS v FROM json_data"))
        "->> with string literal field access returns text")

  (t/is (= [{:v "42"}]
           (xt/q tu/*node* "SELECT data->'nested'->>'inner' AS v FROM json_data"))
        "nested field access with chained ->> returns text")

  (t/is (= [{:v "Alice"}]
           (xt/q tu/*node* "SELECT data->>'name' AS v FROM json_data"))
        "string field returns string value")

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT data->>'nonexistent' AS v FROM json_data"))
        "non-existent field returns NULL"))

(t/deftest test-json-path-operator
  (xt/submit-tx tu/*node* [[:put-docs :json_data {:xt/id 1 :data {:age 25 :name "Alice" :nested {:inner 42}}}]])

  (t/is (= [{:v 42}]
           (xt/q tu/*node* "SELECT data #> ARRAY['nested', 'inner'] AS v FROM json_data"))
        "#> with path array accesses nested fields")

  (t/is (= [{:v 25}]
           (xt/q tu/*node* "SELECT data #> ARRAY['age'] AS v FROM json_data"))
        "#> with single element path")

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT data #> ARRAY['nonexistent'] AS v FROM json_data"))
        "non-existent path returns NULL")

  (t/is (= Long (type (:v (first (xt/q tu/*node* "SELECT data #> ARRAY['nested', 'inner'] AS v FROM json_data")))))
        "preserves type (returns integer, not string)"))

(t/deftest test-json-path-text-operator
  (xt/submit-tx tu/*node* [[:put-docs :json_data {:xt/id 1 :data {:age 25 :name "Alice" :nested {:inner 42}}}]])

  (t/is (= [{:v "42"}]
           (xt/q tu/*node* "SELECT data #>> ARRAY['nested', 'inner'] AS v FROM json_data"))
        "#>> with path array accesses nested fields as text")

  (t/is (= [{:v "25"}]
           (xt/q tu/*node* "SELECT data #>> ARRAY['age'] AS v FROM json_data"))
        "#>> with single element path returns text")

  (t/is (= [{:v "Alice"}]
           (xt/q tu/*node* "SELECT data #>> ARRAY['name'] AS v FROM json_data"))
        "string field returns string value")

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT data #>> ARRAY['nonexistent'] AS v FROM json_data"))
        "non-existent path returns NULL"))

(t/deftest test-transit-field-access
  (xt/submit-tx tu/*node* [[:sql "INSERT INTO foo (_id) VALUES (1)"]])
  (try
    (xt/execute-tx tu/*node* [[:sql "INSERT INTO bar SELECT * FROM nonexistent"]])
    (catch Exception _))

  (t/testing "-> operator returns transit"
    (t/is (seq (xt/q tu/*node*
                     "SELECT error->'sql' AS v FROM xt.txs WHERE error IS NOT NULL"))))

  (t/testing "->> operator returns text"
    (t/is (= [{:v "INSERT INTO bar SELECT * FROM nonexistent"}]
             (xt/q tu/*node*
                   "SELECT error->>'sql' AS v FROM xt.txs WHERE error IS NOT NULL"))))

  (t/testing "#> path access"
    (t/is (seq (xt/q tu/*node*
                     "SELECT error #> ARRAY['tx-key'] AS v FROM xt.txs WHERE error IS NOT NULL"))))

  (t/testing "#>> path access returns text"
    (let [result (xt/q tu/*node*
                       "SELECT error #>> ARRAY['tx-key', 'tx-id'] AS v FROM xt.txs WHERE error IS NOT NULL")]
      (t/is (string? (:v (first result))))))

  (t/testing "chained access"
    (t/is (seq (xt/q tu/*node*
                     "SELECT (error->'tx-key')->>'tx-id' AS v FROM xt.txs WHERE error IS NOT NULL"))))

  (t/testing "cast to decimal"
    (let [result (xt/q tu/*node*
                       "SELECT (error->>'tx-op-idx')::decimal AS v FROM xt.txs WHERE error IS NOT NULL")]
      (t/is (decimal? (:v (first result)))))))

(t/deftest test-format-type
  (t/is (= [{:int8 "bigint", :int4 "integer", :int2 "smallint", :float4 "real", :float8 "double precision"
             :bool "boolean", :text "text", :varchar "character varying", :numeric "numeric"
             :ts "timestamp without time zone", :tstz "timestamp with time zone", :date "date"
             :time "time without time zone", :interval "interval", :bytea "bytea", :int4s "integer[]"
             :int8s "bigint[]", :oids "oid[]", :texts "text[]", :uuid "uuid", :oid "oid", :json "json", :jsonb "jsonb"}]
           (xt/q tu/*node* "SELECT format_type(20, NULL) int8, format_type(23, NULL) int4, format_type(21, NULL) int2,
                                   format_type(700, NULL) float4, format_type(701, NULL) float8, format_type(16, NULL) bool,
                                   format_type(25, NULL) text, format_type(1043, NULL) varchar, format_type(1700, NULL) numeric,
                                   format_type(1114, NULL) ts, format_type(1184, NULL) tstz, format_type(1082, NULL) date,
                                   format_type(1083, NULL) time, format_type(1186, NULL) interval, format_type(17, NULL) bytea,
                                   format_type(1007, NULL) int4s, format_type(1016, NULL) int8s, format_type(1028, NULL) oids, format_type(1009, NULL) texts,
                                   format_type(2950, NULL) uuid, format_type(26, NULL) oid, format_type(114, NULL) json,
                                   format_type(3802, NULL) jsonb"))
        "format_type spells each oid as Postgres does")

  (t/is (= [{:a "character varying(10)", :b "numeric(10,2)", :c "timestamp(3) without time zone"
             :d "timestamp(6) with time zone", :e "text", :f "bigint"}]
           (xt/q tu/*node* "SELECT format_type(1043, 14) a, format_type(1700, ((10 * 65536) + 2) + 4) b, format_type(1114, 3) c,
                                   format_type(1184, 6) d, format_type(25, 14) e, format_type(20, -1) f"))
        "typmod is applied where the type takes one")

  (t/is (= [{:a "-", :b "???"}]
           (xt/q tu/*node* "SELECT format_type(0, NULL) a, format_type(999999, NULL) b")))

  (t/is (= [{}] (xt/q tu/*node* "SELECT format_type(NULL, NULL) a"))
        "a NULL oid gives NULL")

  (t/is (= [{:v "timestamp with time zone"}]
           (xt/q tu/*node* "SELECT pg_catalog.format_type(atttypid, atttypmod) v FROM pg_attribute WHERE attname = '_system_from' LIMIT 1"))
        "composes with pg_attribute, as psql's describe-result does"))

(t/deftest test-pg-type-is-visible-and-pg-is-other-temp-schema
  (t/is (= [{:int-visible true, :oid-visible true, :int-other-temp false, :oid-other-temp false}]
           (xt/q tu/*node* "SELECT pg_type_is_visible(23) int_visible, pg_type_is_visible(23::oid) oid_visible,
                                   pg_is_other_temp_schema(11) int_other_temp, pg_is_other_temp_schema(11::oid) oid_other_temp")))

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT pg_type_is_visible(NULL) visible, pg_is_other_temp_schema(NULL) other_temp")
           (xt/q tu/*node* "SELECT pg_type_is_visible(NULL::oid) visible, pg_is_other_temp_schema(NULL::oid) other_temp"))
        "a NULL oid gives NULL, as Postgres' strict functions do")

  (t/is (= [{:typname "int4"}]
           (xt/q tu/*node* "SELECT typname FROM pg_catalog.pg_type
                            WHERE typname = 'int4' AND NOT pg_catalog.pg_is_other_temp_schema(typnamespace)
                            ORDER BY pg_catalog.pg_type_is_visible(pg_type.oid) DESC, pg_type.oid DESC LIMIT 1"))
        "composes with pg_type, as pgjdbc's type-by-name lookup does"))
