(ns xtdb.information-schema-test
  (:require [clojure.set :as set]
            [clojure.string :as str]
            [clojure.test :as t :refer [deftest]]
            [next.jdbc :as jdbc]
            [xtdb.api :as xt]
            [xtdb.compactor :as c]
            [xtdb.information-schema :as i-s]
            [xtdb.pgwire-test :as pgw-test]
            [xtdb.test-util :as tu]
            [xtdb.time :as time])
  (:import xtdb.api.Xtdb
           xtdb.arrow.Relation
           xtdb.types.Oid))

(t/use-fixtures :each tu/with-mock-clock tu/with-allocator tu/with-node)

(def test-data [[:put-docs :beanie {:xt/id :foo, :col1 "foo1"}]
                [:put-docs :beanie {:xt/id :bar, :col1 123}]
                [:put-docs :baseball {:xt/id :baz, :col1 123 :col2 456}]])

(deftest test-info-schema-columns
  (xt/submit-tx tu/*node* test-data)

  (t/is (= (into '#{[xtdb public/baseball _id :keyword]
                    [xtdb public/baseball col1 :i64]
                    [xtdb public/baseball col2 :i64]
                    [xtdb public/beanie _id :keyword]
                    [xtdb public/beanie col1 #{:utf8 :i64}]
                    [xtdb xt/txs _id :i64]
                    [xtdb xt/txs committed :bool]
                    [xtdb xt/txs error [:? :transit]]
                    [xtdb xt/txs system_time :instant]
                    [xtdb xt/txs user_metadata [:? :struct {}]]
                    ;; seeded but unused - declared columns read as the lattice bottom `Nothing`
                    [xtdb xt/role_membership user :nothing]
                    [xtdb xt/role_membership role :nothing]}
                 (for [table '[public/baseball public/beanie xt/txs]
                       [col xt-type] '[[_system_from :instant]
                                         [_system_to [:? :instant]]
                                         [_valid_from :instant]
                                         [_valid_to [:? :instant]]]]
                   ['xtdb table col xt-type]))
           (into #{} (map (juxt (comp symbol :table-catalog)
                                (fn [{:keys [table-schema table-name]}]
                                  (symbol table-schema table-name))
                                (comp symbol :column-name)
                                (comp read-string :xt-type)))
                 (xt/q tu/*node*
                       "SELECT table_catalog, table_schema, table_name, column_name, xt_type
                        FROM information_schema.columns
                        WHERE table_schema = 'public' OR table_schema = 'xt'")))))

(deftest test-info-schema-tables
  (xt/submit-tx tu/*node* test-data)

  (t/is (= #{{:table-catalog "xtdb",
              :table-schema "public",
              :table-name "beanie",
              :table-type "BASE TABLE"}
             {:table-catalog "xtdb",
              :table-schema "xt",
              :table-name "txs",
              :table-type "BASE TABLE"}
             {:table-catalog "xtdb",
              :table-schema "xt",
              :table-name "role_membership",
              :table-type "BASE TABLE"}
             {:table-catalog "xtdb",
              :table-schema "public",
              :table-name "baseball",
              :table-type "BASE TABLE"}}
           (set (xt/q tu/*node*
                      "SELECT table_catalog, table_schema, table_name, table_type
                       FROM information_schema.tables
                       WHERE table_schema = 'public' OR table_schema = 'xt'")))))

(deftest system-tables-seeded-on-fresh-node
  (let [xt-tables (into #{} (map :table-name)
                       (xt/q tu/*node* "SELECT table_name FROM information_schema.tables WHERE table_schema = 'xt'"))]
    (t/is (contains? xt-tables "txs")
          "xt.txs is seeded into the catalog at startup, resolvable before any transaction")
    (t/is (contains? xt-tables "role_membership")
          "xt.role_membership is seeded too"))

  (t/is (= [] (xt/q tu/*node* "SELECT _id, committed, system_time FROM xt.txs"))
        "xt.txs declared columns resolve and the empty table returns no rows")
  (t/is (= [] (xt/q tu/*node* "SELECT \"user\", role FROM xt.role_membership"))
        "xt.role_membership declared columns resolve"))

(deftest seed-columns-match-write-path
  ;; the seeded column set must equal what a real transaction writes: if `writeTxRow` gains a column
  ;; the seed doesn't declare, a fresh node is missing it until the first tx - the very inconsistency
  ;; the seed exists to prevent. Temporal columns are injected for display, so exclude them.
  (letfn [(txs-data-cols []
            (into #{} (comp (map :column-name)
                            (remove #{"_system_from" "_system_to" "_valid_from" "_valid_to"}))
                  (xt/q tu/*node* "SELECT column_name FROM information_schema.columns
                                   WHERE table_schema = 'xt' AND table_name = 'txs'")))]
    (let [seeded (txs-data-cols)]
      (t/is (= #{"_id" "system_time" "committed" "user_metadata" "error"} seeded)
            "fresh-node xt.txs exposes exactly the seeded data columns")
      (xt/submit-tx tu/*node* [[:put-docs :foo {:xt/id 1}]])
      (t/is (= seeded (txs-data-cols))
            "a real transaction writes exactly the seeded columns - no drift between seed and writeTxRow"))))

(defn- ->table-oids
  "`{relname oid}` as pg_class reports it — resolved rather than hardcoded, because an allocated oid
   depends on the order tables were first seen, and a new seeded system table would shift every literal."
  []
  (into {} (map (juxt :relname :oid))
        (xt/q tu/*node* "SELECT relname, oid FROM pg_catalog.pg_class")))

(deftest test-pg-attribute
  (xt/submit-tx tu/*node* test-data)

  (let [{beanie "beanie", baseball "baseball", txs "txs"} (->table-oids)]
    (t/is (= (set (for [[attrelid attname attnum atttypeid attlen] [[beanie "_id" 1 11111 -1]
                                                                  [beanie "_system_from" 2 1184 8]
                                                                  [beanie "_system_to" 3 1184 8]
                                                                  [beanie "_valid_from" 4 1184 8]
                                                                  [beanie "_valid_to" 5 1184 8]
                                                                  [beanie "col1" 6 114 -1]

                                                                  [baseball "_id" 1 11111 -1]
                                                                  [baseball "_system_from" 2 1184 8]
                                                                  [baseball "_system_to" 3 1184 8]
                                                                  [baseball "_valid_from" 4 1184 8]
                                                                  [baseball "_valid_to" 5 1184 8]
                                                                  [baseball "col1" 6 20 8]
                                                                  [baseball "col2" 7 20 8]

                                                                  [txs "_id" 1 20 8]
                                                                  [txs "_system_from" 2 1184 8]
                                                                  [txs "_system_to" 3 1184 8]
                                                                  [txs "_valid_from" 4 1184 8]
                                                                  [txs "_valid_to" 5 1184 8]
                                                                  [txs "committed" 6 16 1]
                                                                  [txs "error" 7 16384 -1]
                                                                  [txs "system_time" 8 1184 8]]]
                  {:atttypmod -1,
                   :attrelid attrelid,
                   :attidentity "",
                   :attgenerated "",
                   :attnotnull false,
                   :attlen attlen,
                   :atttypid (Oid. atttypeid),
                   :attnum attnum,
                   :attname attname,
                   :attisdropped false}))

           (set (xt/q tu/*node*
                      "SELECT attrelid, attname, atttypid, attlen, attnum, attisdropped,
                              attnotnull, atttypmod, attidentity, attgenerated
                       FROM pg_catalog.pg_attribute
                       WHERE attname IN ('_id', '_valid_from', '_valid_to', '_system_from', '_system_to',
                                         'col1', 'col2', 'error', 'system_time', 'committed')"))))))

(deftest an-oid-columns-attlen-is-4
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO docs (_id, o) VALUES (1, 16386::oid)"]])

  (t/is (= [{:atttypid (Oid. 26), :attlen 4}]
           (xt/q tu/*node* "SELECT atttypid, attlen FROM pg_attribute WHERE attname = 'o'"))))

(deftest test-pg-tables
  (xt/submit-tx tu/*node* test-data)

  (t/is (= #{{:schemaname "xt",
              :tableowner "xtdb",
              :tablename "txs"}
             {:schemaname "xt",
              :tableowner "xtdb",
              :tablename "role_membership"}
             {:schemaname "public",
              :tableowner "xtdb",
              :tablename "baseball"}
             {:schemaname "public",
              :tableowner "xtdb",
              :tablename "beanie"}}
           (set (xt/q tu/*node*
                      "SELECT schemaname, tablename, tableowner, tablespace
                       FROM pg_catalog.pg_tables
                       WHERE schemaname = 'public' OR schemaname = 'xt'")))))

(deftest test-pg-class
  (xt/submit-tx tu/*node* test-data)

  (let [{beanie "beanie", baseball "baseball", txs "txs"} (->table-oids)]
    (t/is (= #{{:relkind "r",
              :relnamespace (Oid. 1106696632),
              :oid baseball,
              :relname "baseball",
              :relam (Oid. 2),
              :relchecks 0,
              :relhasindex true,
              :relhasrules false,
              :relhastriggers false,
              :relrowsecurity false,
              :relforcerowsecurity false,
              :relispartition false,
              :reltablespace (Oid. 0),
              :reloftype (Oid. 0),
              :relpersistence "p",
              :relreplident "d",
              :reltoastrelid (Oid. 0)}
             {:relkind "r",
              :relnamespace (Oid. 683075021),
              :oid txs,
              :relname "txs",
              :relam (Oid. 2),
              :relchecks 0,
              :relhasindex true,
              :relhasrules false,
              :relhastriggers false,
              :relrowsecurity false,
              :relforcerowsecurity false,
              :relispartition false,
              :reltablespace (Oid. 0),
              :reloftype (Oid. 0),
              :relpersistence "p",
              :relreplident "d",
              :reltoastrelid (Oid. 0)}
             {:relkind "r",
              :relnamespace (Oid. 1106696632),
              :oid beanie,
              :relname "beanie",
              :relam (Oid. 2),
              :relchecks 0,
              :relhasindex true,
              :relhasrules false,
              :relhastriggers false,
              :relrowsecurity false,
              :relforcerowsecurity false,
              :relispartition false,
              :reltablespace (Oid. 0),
              :reloftype (Oid. 0),
              :relpersistence "p",
              :relreplident "d",
              :reltoastrelid (Oid. 0)}}
           (set (xt/q tu/*node*
                      "SELECT reltablespace, reloftype, relhastriggers, relchecks, relpersistence, relhasrules, relispartition, relname, relforcerowsecurity, oid, relnamespace, relreplident, relhasindex, reltoastrelid, relkind, relam, relrowsecurity
                       FROM pg_catalog.pg_class
                       WHERE relname IN ('beanie', 'baseball', 'txs')"))))))

(deftest test-pg-type
  (xt/submit-tx tu/*node* test-data)

  (let [results (xt/q tu/*node* "SELECT * FROM pg_catalog.pg_type")]
    (t/is (= (set (for [[oid typname] [[114 "json"] [3802 "jsonb"] [16384 "transit"]
                                       [2950 "uuid"]
                                       [1043 "varchar"] [25 "text"]
                                       [16 "bool"] [21 "int2"] [23 "int4"] [20 "int8"]
                                       [700 "float4"] [701 "float8"] [1700 "numeric"]
                                       [1082 "date"] [1083 "time"] [1114 "timestamp"] [1184 "timestamptz"] [3910 "tstz-range"] [1186 "interval"]
                                       [26 "oid"] [2205 "regclass"] [24 "regproc"]
                                       [1007 "_int4"] [1016 "_int8"] [1028 "_oid"]
                                       [17 "bytea"]
                                       [1009 "_text"]
                                       [11111 "keyword"]
                                       [11112 "duration"]
                                       [11113 "uri"]]]
                    {:typtypmod -1,
                     :oid (Oid. oid),
                     :typtype "b",
                     :typowner (Oid. 1376455703),
                     :typnotnull false,
                     :typname typname,
                     :typnamespace (Oid. 2125819141),
                     :typbasetype (Oid. 0)}))
             (set (->> results
                    (map #(select-keys % [:oid :typname :typnamespace :typowner :typtype :typbasetype :typnotnull :typtypmod]))))))

    (t/is (= #{"A" "B" "D" "N" "R" "S" "T" "U"}
             (->> results (map :typcategory) set)))

    (t/testing "typarray roundtrips through typelem"
      (let [array-elem-types (remove (comp #{(Oid. 0)} :typarray) results)
            types-by-oid (-> (group-by :oid results)
                           (update-vals first))]
        (t/is (seq array-elem-types))
        (t/is (= (map :oid array-elem-types)
                 (map #(-> % :typarray types-by-oid :typelem) array-elem-types)))))))

(deftest test-pg-description
  (t/is (= []
           (xt/q tu/*node*
                 "SELECT objoid, classoid, objsubid, description
                  FROM pg_catalog.pg_description"))))

(deftest test-pg-views
  (t/is (= []
           (xt/q tu/*node*
                 "SELECT schemaname, viewname, viewowner
                  FROM pg_catalog.pg_views"))))

(deftest test-mat-views
  (t/is (= []
           (xt/q tu/*node*
                 "SELECT schemaname, matviewname, matviewowner
                  FROM pg_catalog.pg_matviews"))))

(deftest test-sql-query
  (xt/submit-tx tu/*node* [[:put-docs :beanie {:xt/id :foo, :col1 "foo1"}]
                           [:put-docs :beanie {:xt/id :bar, :col1 123}]
                           [:put-docs :baseball {:xt/id :baz, :col1 123 :col2 456}]])

  (t/is (= [{:column-name "_id"}]
           (xt/q tu/*node* "SELECT column_name FROM information_schema.columns ORDER BY column_name LIMIT 1")))

  (t/is (= [{:attname "_id", :attrelid (Oid. (apply min (map #(.-oid ^Oid %) (vals (->table-oids)))))}]
           (xt/q tu/*node* "SELECT attname, attrelid FROM pg_attribute ORDER BY attname, attrelid LIMIT 1")))

  (t/is (= [{:table-name "baseball",
             :xt-type ":keyword",
             :column-name "_id",
             :table-catalog "xtdb",
             :table-schema "public"}]
           (xt/q tu/*node* "SELECT table_catalog, table_schema, table_name, column_name, xt_type FROM information_schema.columns ORDER BY table_name, column_name LIMIT 1"))))

(deftest test-selection-and-projection
  (xt/submit-tx tu/*node* [[:put-docs :beanie {:xt/id :foo, :col1 "foo1"}]
                           [:put-docs :beanie {:xt/id :bar, :col1 123}]
                           [:put-docs :baseball {:xt/id :baz, :col1 123 :col2 456}]])

  (t/is (= #{{:table-name "txs", :table-schema "xt"}
             {:table-name "role_membership", :table-schema "xt"}
             {:table-name "beanie", :table-schema "public"}
             {:table-name "baseball", :table-schema "public"}}
           (set (xt/q tu/*node*
                      "SELECT table_name, table_schema
                       FROM information_schema.tables
                       WHERE table_schema = 'public' OR table_schema = 'xt'")))
        "Only requested cols are projected")

  (t/is (= #{{:table-name "baseball", :table-schema "public"}}
           (set (xt/q tu/*node*
                      "SELECT table_schema, table_name
                       FROM information_schema.tables
                       WHERE table_name = 'baseball'")))
        "col-preds work")

  (t/is (= #{{:table-name "beanie", :table-schema "public"}}
           (set (xt/q tu/*node*
                      "SELECT table_schema, table_name
                       FROM information_schema.tables
                       WHERE table_name = 'beanie'")))
        "col-preds with params work")


  ;;TODO although this doesn't error, not sure this exctly works, adding a unknown col = null didn't work
  ;;I think another complication could be that these tables don't necesasrily have a primary/unique key due to
  ;;lack of xtid
  (t/is (= #{{:table-name "baseball" :table-schema "public"}
             {:table-name "beanie" :table-schema "public"}
             {:table-name "txs" :table-schema "xt"}
             {:table-name "role_membership" :table-schema "xt"}}
           (set (xt/q tu/*node*
                      "SELECT table_name, null AS unknown_col, table_schema
                       FROM information_schema.tables
                       WHERE table_schema = 'public' OR table_schema = 'xt'")))
        "cols that don't exist don't error/projected as nulls/absents"))

(deftest test-pg-namespace
  (t/is (= #{{:nspowner (Oid. 1376455703),
              :oid (Oid. 1980112537),
              :nspname "information_schema"}
             {:nspowner (Oid. 1376455703),
              :oid (Oid. 2125819141),
              :nspname "pg_catalog"}
             {:nspowner (Oid. 1376455703),
              :oid (Oid. 1106696632),
              :nspname "public"}
             {:oid (Oid. 683075021),
              :nspname "xt",
              :nspowner (Oid. 1376455703)}}
           (set (xt/q tu/*node*
                      "SELECT oid, nspname, nspowner, nspacl
                       FROM pg_catalog.pg_namespace")))))
(deftest test-schemata
  (t/is (= #{{:catalog-name "xtdb", :schema-name "information_schema", :schema-owner "xtdb"}
             {:catalog-name "xtdb", :schema-name "pg_catalog", :schema-owner "xtdb"}
             {:catalog-name "xtdb", :schema-name "public", :schema-owner "xtdb"}
             {:catalog-name "xtdb", :schema-name "xt", :schema-owner "xtdb"}}
           (set (xt/q tu/*node*
                      "SELECT catalog_name, schema_name, schema_owner
                       FROM information_schema.schemata")))))

(deftest test-composite-columns
  (xt/submit-tx tu/*node* [[:put-docs :composite-docs {:xt/id 1 :set-column #{"hello world"}}]])

  (t/is (= [{:xt-type "[:set :utf8]"}]
           (xt/q tu/*node*
                 "SELECT xt_type FROM information_schema.columns
                  WHERE column_name = 'set_column'"))))

(deftest test-pg-user
  (t/testing "pg_user is a read-only view with the single xtdb root user"
    (t/is (= [{:usename "xtdb", :usesuper true}]
             (xt/q tu/*node* "SELECT usename, usesuper FROM pg_user")))

    (t/is (= [{:usename "xtdb", :usesuper true, :passwd-null true}]
             (xt/q tu/*node* "SELECT usename, usesuper, passwd IS NULL AS passwd_null FROM pg_user"))
          "passwd is always NULL — credentials live in the authn config, not the table")))

(deftest unknown-internal-table-strict
  ;; #5804: internal-schema tables resolve strictly, exactly like user tables - an unmodelled one is a
  ;; hard error, not a warning that silently resolves to the empty `xt.not_found` sentinel. Both the
  ;; qualified-internal-schema and `pg_`-prefixed paths (the two former tolerances) now error.
  (t/is (thrown-with-msg? Exception #"Table not found"
                          (xt/q tu/*node* "SELECT * FROM information_schema.no_such_table"))
        "an unmodelled information_schema table errors, even for SELECT *")

  (t/is (thrown-with-msg? Exception #"Table not found"
                          (xt/q tu/*node* "SELECT some_col FROM pg_catalog.pg_not_a_table"))
        "an unmodelled pg_ table errors too - no more silent empty probe"))

;; required for Postgrex
(deftest test-pg-range-3737
  (let [types (set
               (map
                (fn [typ]
                  (-> typ
                      (select-keys [:oid :typname :typoutput :typreceive :typsend :typinput])
                      (update :oid #(Oid. %))
                      (assoc :xt/column-9 []
                             :xt/column-7 (Oid. (:typelem typ))
                             ;; nasty hack to get this exception to work
                             :xt/column-8 (if (= "tstz-range" (:typname typ)) (Oid. 1184) 0))))
                (i-s/pg-type)))
        results (set
                 (xt/q tu/*node* "
   SELECT t.oid, t.typname, t.typsend, t.typreceive, t.typoutput, t.typinput,
          COALESCE(d.typelem, t.typelem), COALESCE(r.rngsubtype, 0),
          ARRAY (
            SELECT a.atttypid
            FROM pg_attribute AS a
            WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped
            ORDER BY a.attnum
          )

   FROM pg_type AS t
   LEFT JOIN pg_type AS d ON t.typbasetype = d.oid
   LEFT JOIN pg_range AS r ON r.rngtypid = t.oid OR r.rngmultitypid = t.oid OR (t.typbasetype <> 0 AND r.rngtypid = t.typbasetype)
   WHERE (t.typrelid = 0)
     AND (t.typelem = 0 OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_type s WHERE s.typrelid != 0 AND s.oid = t.typelem))"))]
    (t/is (= (count types)
             (count results)))
    (t/is (= types
             results))))

(deftest schema-for-meta-tables-3550
  (t/is (= [{:table-catalog "xtdb",
             :table-schema "information_schema",
             :table-name "tables",
             :table-type "VIEW"}
            {:table-catalog "xtdb",
             :table-schema "pg_catalog",
             :table-name "pg_user",
             :table-type "VIEW"}]
           (xt/q tu/*node*
                 "SELECT table_catalog, table_schema, table_name, table_type
                  FROM information_schema.tables
                  WHERE (table_schema = 'information_schema' AND table_name = 'tables')
                     OR (table_schema = 'pg_catalog' AND table_name = 'pg_user')
                  ORDER BY table_schema, table_name"))))

(t/deftest trie-stats
  (xt/execute-tx tu/*node* [[:put-docs :foo
                             {:xt/id 1, :xt/valid-from #inst "2020-01-01", :xt/valid-to #inst "2020-01-02"}
                             {:xt/id 1, :xt/valid-from #inst "2020-01-04", :xt/valid-to #inst "2020-01-05"}]])

  (tu/flush-block! tu/*node*)
  (c/compact-all! tu/*node* #xt/duration "PT1S")

  ;; L0 entries leave the catalog when their L1C lands, so they don't appear in xt.trie_stats.
  ;; The L0 *files* on the object store are kept as the recovery substrate for `reset-compactor!`.
  (t/is (= [{:schema-name "public", :table-name "foo", :trie-key "l01-r20200106-b00",
             :level 1, :trie-state "live", :row-count 2, :data-file-size 1966, :recency #xt/date "2020-01-06",
             :temporal-metadata {:min-valid-from (time/->zdt #inst "2020-01-01")
                                 :max-valid-from (time/->zdt #inst "2020-01-04")
                                 :min-valid-to (time/->zdt #inst "2020-01-02")
                                 :max-valid-to (time/->zdt #inst "2020-01-05")
                                 :min-system-from (time/->zdt #inst "2020-01-01")
                                 :max-system-from (time/->zdt #inst "2020-01-01")}}

            {:schema-name "public", :table-name "foo", :trie-key "l01-rc-b00",
             :level 1, :trie-state "live", :data-file-size 1382}

            {:schema-name "xt", :table-name "txs", :trie-key "l01-rc-b00",
             :level 1, :trie-state "live", :row-count 1, :data-file-size 2894,
             :temporal-metadata {:min-valid-from (time/->zdt #inst "2020-01-01")
                                 :max-valid-from (time/->zdt #inst "2020-01-01")
                                 :min-valid-to (time/->zdt time/end-of-time)
                                 :max-valid-to (time/->zdt time/end-of-time)
                                 :min-system-from (time/->zdt #inst "2020-01-01")
                                 :max-system-from (time/->zdt #inst "2020-01-01")}}]

           (xt/q tu/*node* "SELECT * FROM xt.trie_stats ORDER BY table_name, trie_key"))))

(t/deftest test-live-tables
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1, :a 1} {:xt/id 2, :b 2}]
                            [:put-docs :bar {:xt/id 1, :a 1} {:xt/id 2, :b 2}]])

  (tu/flush-block! tu/*node*)

  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 3, :a "hello"} {:xt/id 4, :a "world"}]])

  (t/is (= [["public" "foo" 2] ["xt" "txs" 1]]
           (->> (xt/q tu/*node* "SELECT * FROM xt.live_tables ORDER BY schema_name, table_name")
                (mapv (juxt :schema-name :table-name :row-count)))))

  (t/is (= [["public" "foo" "_id" :i64]
            ["public" "foo" "a" :utf8]
            ["xt" "txs" "_id" :i64]
            ["xt" "txs" "committed" :bool]
            ["xt" "txs" "error" [:? :transit]]
            ["xt" "txs" "system_time" :instant]
            ["xt" "txs" "user_metadata" [:? :struct {}]]]
           (->> (xt/q tu/*node* "SELECT * FROM xt.live_columns ORDER BY schema_name, table_name, col_name")
                (mapv (juxt :schema-name :table-name :col-name (comp read-string :col-type)))))))

(t/deftest test-metrics
  (let [res (xt/q tu/*node* "SELECT * FROM xt.metrics_timers")]
    (t/is (every? #(set/subset? #{:name :tags :count} (set (keys %))) res))

    (t/is (empty? (set/difference #{"tx.op.timer", "query.timer", "compactor.job.timer"}
                                  (into #{} (map :name) res)))
          "at least has these ones, maybe others"))

  (let [res (xt/q tu/*node* "SELECT * FROM xt.metrics_gauges")]
    (t/is (= #{:tags :name :value}
             (set (keys (first res)))))
    (t/is (empty? (set/difference #{"system.cpu.count"
                                    "xtdb.allocator.memory.allocated"
                                    "jvm.memory.used"
                                    "node.tx.latestSubmittedMsgId"}
                                  (into #{} (map :name) res)))
          "at least has these ones, maybe others"))

  (let [res (xt/q tu/*node* "SELECT * FROM xt.metrics_counters")]
    (t/is (= #{:tags :name :count}
             (set (keys (first res)))))
    (t/is (empty? (set/difference #{"tx.error"
                                    "query.error" "query.warning"
                                    "pgwire.total_connections"}
                                  (into #{} (map :name) res)))
          "at least has these ones, maybe others")))

(defn- arrow-rows [sql]
  ;; `xt/q` reduces the page `RelationReader` directly, so it never checks the declared types against
  ;; the relation the info-schema cursor actually built. Only the Arrow-schema path does.
  (with-open [conn (.connect ^Xtdb tu/*node*)
              stmt (.createStatement conn)]
    (.setSqlQuery stmt sql)
    (with-open [rdr (.getReader (.executeQuery stmt))]
      (let [root (.getVectorSchemaRoot rdr)
            !res (atom [])]
        ;; nothing wraps `root` while `loadNextBatch` runs - a load that throws part-way leaves the
        ;; root's vectors referencing freed buffers, and reading them then segfaults the JVM
        (while (.loadNextBatch rdr)
          (with-open [rel (Relation/fromRoot tu/*allocator* root)]
            (swap! !res into (.getAsMaps rel))))

        @!res))))

(t/deftest metrics-tags-stream-as-arrow
  (doseq [table ["xt.metrics_counters" "xt.metrics_gauges" "xt.metrics_timers"]]
    (let [rows (arrow-rows (str "SELECT * FROM " table))]
      (t/is (seq rows) table)

      (t/is (every? #(contains? % "node-id") (map (comp #(into {} %) :tags) rows))
            (str table ".tags carries the registry's tag keys verbatim - `node-id`, not `:node-id`")))))

(t/deftest trie-stats-temporal-metadata-streams-as-arrow
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1}]])
  (tu/flush-block! tu/*node*)
  (c/compact-all! tu/*node* #xt/duration "PT1S")

  (let [rows (arrow-rows "SELECT * FROM xt.trie_stats")]
    (t/is (some :temporal-metadata rows)
          "a compacted trie carries temporal metadata, so the declared struct's keys have to match it")

    (t/is (every? #(= #{:min-valid-from :max-valid-from :min-valid-to :max-valid-to
                        :min-system-from :max-system-from}
                      (set (keys %)))
                  (keep :temporal-metadata rows))
          "every key the producer writes is declared, and every declared key is written")))

(t/deftest test-multi-db
  (pgw-test/with-playground
    (fn []
      (with-open [xt-conn (pgw-test/jdbc-conn {:dbname "xtdb"})]
        (xt/submit-tx xt-conn [[:put-docs :foo {:xt/id "xtdb"}]])

        (with-open [new-db-conn (pgw-test/jdbc-conn {:dbname "new-db"})]
          (xt/execute-tx new-db-conn [[:put-docs :foo {:xt/id :new-db}]])
          (t/is (= [{:xt/id "xtdb"}] (xt/q xt-conn ["SELECT * FROM foo"])))
          (t/is (= [{:xt/id :new-db}] (xt/q new-db-conn ["SELECT * FROM foo"])))

          (t/testing "adds database to pg_database"
            (t/is (= [{:datname "new-db"} {:datname "xtdb"}]
                     (jdbc/execute! xt-conn ["SELECT datname FROM pg_catalog.pg_database ORDER BY datname"])))

            (t/is (= [{:datname "new-db"} {:datname "xtdb"}]
                     (jdbc/execute! new-db-conn ["SELECT datname FROM pg_catalog.pg_database ORDER BY datname"]))))

          (t/testing "information_schema queries"
            (t/is (= #{{:table-catalog "new-db", :table-schema "information_schema"}
                       {:table-catalog "new-db", :table-schema "pg_catalog"}
                       {:table-catalog "new-db", :table-schema "public"}
                       {:table-catalog "new-db", :table-schema "xt"}}
                     (set (xt/q new-db-conn "FROM information_schema.columns SELECT DISTINCT table_catalog, table_schema")))
                  "query information_schema from new-db")

            (t/is (= [{:table-catalog "new-db", :table-schema "public", :table-name "foo", :column-name "_id", :xt-type ":keyword"}]
                     (xt/q new-db-conn "SELECT table_catalog, table_schema, table_name, column_name, xt_type FROM information_schema.columns WHERE table_schema = 'public' AND column_name = '_id'"))
                  "query information_schema from new-db")

            (t/is (= [{:table-catalog "xtdb", :table-schema "public", :table-name "foo", :column-name "_id", :xt-type ":utf8"}]
                     (xt/q xt-conn "SELECT table_catalog, table_schema, table_name, column_name, xt_type FROM information_schema.columns WHERE table_schema = 'public' AND column_name = '_id'"))
                  "query information_schema from xtdb"))

          (t/testing "cross-database information_schema queries"
            (t/is (= [{:table-catalog "new-db", :table-schema "public", :table-name "foo", :column-name "_id", :xt-type ":keyword"}]
                     (xt/q xt-conn "SELECT table_catalog, table_schema, table_name, column_name, xt_type FROM \"new-db\".information_schema.columns WHERE table_schema = 'public' AND column_name = '_id'"))
                  "query other db's information_schema from xtdb connection")))))))

(deftest a-tables-oid-does-not-change-when-its-first-block-is-written
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1}]])

  (let [->oid #(-> (xt/q tu/*node* "SELECT oid FROM pg_catalog.pg_class WHERE relname = 'docs'")
                   first :oid)
        before (->oid)]
    (t/is (not= (i-s/name->oid 'public/docs) before)
          "pg_class reports the allocated oid, not a hash of the name, before any block records it")

    (tu/flush-block! tu/*node*)
    (xt/execute-tx tu/*node* [[:put-docs :unrelated {:xt/id 1}]])

    (t/is (= before (->oid)))))

(deftest columns-data-type-follows-postgres-spelling
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :i32 (int 1), :f64 1.5, :s "a", :b true
                                              :ts #xt/zdt "2020-01-01T00:00Z[UTC]", :ldt #xt/ldt "2020-01-01T00:00"
                                              :d #xt/date "2020-01-01", :bytes (byte-array 2)
                                              :ints [1 2], :strs ["a"], :uuid #uuid "00000000-0000-0000-0000-000000000001"
                                              :nested {:a 1}, :kw :foo, :uri #xt/uri "http://example.com"}]])

  (t/is (= {"_id" ["bigint" "int8" 64 2 0]
            "i32" ["integer" "int4" 32 2 0]
            "f64" ["double precision" "float8" 53 2 nil]
            "s" ["text" "text" nil nil nil]
            "b" ["boolean" "bool" nil nil nil]
            "ts" ["timestamp with time zone" "timestamptz" nil nil nil]
            "ldt" ["timestamp without time zone" "timestamp" nil nil nil]
            "d" ["date" "date" nil nil nil]
            "bytes" ["bytea" "bytea" nil nil nil]
            "ints" ["ARRAY" "_int8" nil nil nil]
            "strs" ["ARRAY" "_text" nil nil nil]
            "uuid" ["uuid" "uuid" nil nil nil]
            "nested" ["json" "json" nil nil nil]
            "kw" ["USER-DEFINED" "keyword" nil nil nil]
            "uri" ["USER-DEFINED" "uri" nil nil nil]}
           (->> (xt/q tu/*node* "SELECT column_name, data_type, udt_name, numeric_precision, numeric_precision_radix, numeric_scale
                                 FROM information_schema.columns
                                 WHERE table_name = 'docs' AND column_name NOT IN ('_system_from', '_system_to', '_valid_from', '_valid_to')")
                (into {} (map (juxt :column-name (juxt :data-type :udt-name :numeric-precision :numeric-precision-radix :numeric-scale)))))))

  (t/is (= [{}]
           (xt/q tu/*node* "SELECT character_set_catalog, character_set_schema, character_set_name, collation_catalog
                            FROM information_schema.columns WHERE table_name = 'docs' AND column_name = 's'"))
        "Postgres reports these as NULL"))

(deftest npgsql-get-schema-columns-query
  (xt/execute-tx tu/*node* [[:put-docs :docs {:xt/id 1, :s "a", :ts #xt/zdt "2020-01-01T00:00Z[UTC]", :ints [1 2]}]])

  (t/is (= #{["_id" "bigint"] ["s" "text"] ["ts" "timestamp with time zone"] ["ints" "bigint[]"]}
           (->> (xt/q tu/*node* "SELECT column_name,
                                        CASE WHEN udt_schema is NULL THEN udt_name ELSE format_type(typ.oid, NULL) END AS data_type,
                                        numeric_precision_radix, character_set_catalog, character_set_schema, character_set_name, collation_catalog
                                 FROM information_schema.columns
                                 JOIN pg_namespace AS ns ON ns.nspname = udt_schema
                                 JOIN pg_type AS typ ON typ.typnamespace = ns.oid AND typname = udt_name
                                 WHERE table_name = 'docs' AND column_name NOT IN ('_system_from', '_system_to', '_valid_from', '_valid_to')")
                (into #{} (map (juxt :column-name :data-type)))))
        "every column joins to pg_type, and format_type spells it as Postgres does"))

(deftest pg-depend-is-empty
  (t/is (= [] (xt/q tu/*node* "SELECT classid, objid, objsubid, refclassid, refobjid, refobjsubid, deptype FROM pg_catalog.pg_depend")))

  (t/is (= [{:n 0}]
           (xt/q tu/*node* "SELECT count(*) AS n FROM pg_class AS cls
                            WHERE EXISTS (SELECT 1 FROM pg_depend
                                          WHERE classid = (SELECT oid FROM pg_class WHERE relname = 'pg_class')
                                            AND objid = cls.oid AND deptype IN ('e', 'x'))"))
        "the EF Core scaffolder's extension-member exclusion plans"))

(deftest psql-describes-no-policies-statistics-publications-or-inheritance
  (xt/execute-tx tu/*node* [[:put-docs :foo {:xt/id 1}]])

  (let [foo-oid (-> (xt/q tu/*node* "SELECT oid::int AS oid FROM pg_class WHERE relname = 'foo'") first :oid)
        q (fn [sql] (xt/q tu/*node* (str/replace sql "%s" (str foo-oid))))]

    (t/is (= [] (q "SELECT pol.polname, pol.polpermissive,
                      CASE WHEN pol.polroles = '{0}' THEN NULL ELSE pg_catalog.array_to_string(array(select rolname from pg_catalog.pg_roles where oid = any (pol.polroles) order by 1),',') END,
                      pg_catalog.pg_get_expr(pol.polqual, pol.polrelid),
                      pg_catalog.pg_get_expr(pol.polwithcheck, pol.polrelid),
                      CASE pol.polcmd
                        WHEN 'r' THEN 'SELECT'
                        WHEN 'a' THEN 'INSERT'
                        WHEN 'w' THEN 'UPDATE'
                        WHEN 'd' THEN 'DELETE'
                        END AS cmd
                    FROM pg_catalog.pg_policy pol
                    WHERE pol.polrelid = '%s' ORDER BY 1"))
          "row-security policies")

    (t/is (= [] (q "SELECT oid, stxrelid::pg_catalog.regclass, stxnamespace::pg_catalog.regnamespace::pg_catalog.text AS nsp, stxname,
                    pg_catalog.pg_get_statisticsobjdef_columns(oid) AS columns,
                      'd' = any(stxkind) AS ndist_enabled,
                      'f' = any(stxkind) AS deps_enabled,
                      'm' = any(stxkind) AS mcv_enabled,
                    stxstattarget
                    FROM pg_catalog.pg_statistic_ext
                    WHERE stxrelid = '%s'
                    ORDER BY nsp, stxname"))
          "extended statistics objects")

    (t/is (= [] (q "SELECT pubname, NULL, NULL
                    FROM pg_catalog.pg_publication p
                         JOIN pg_catalog.pg_publication_namespace pn ON p.oid = pn.pnpubid
                         JOIN pg_catalog.pg_class pc ON pc.relnamespace = pn.pnnspid
                    WHERE pc.oid ='%s' and pg_catalog.pg_relation_is_publishable('%s')
                    UNION
                    SELECT pubname, NULL, NULL
                    FROM pg_catalog.pg_publication p
                    WHERE p.puballtables AND pg_catalog.pg_relation_is_publishable('%s')
                    ORDER BY 1"))
          "publications of the table's schema, and of all tables")

    (t/is (= [] (q "SELECT pubname, pr.prqual, pr.prattrs
                    FROM pg_catalog.pg_publication p
                         JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid
                         JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid
                    WHERE pr.prrelid = '%s'"))
          "publications of the table itself")

    (t/is (= [] (q "SELECT pubname
                         , pg_get_expr(pr.prqual, c.oid)
                         , (CASE WHEN pr.prattrs IS NOT NULL THEN
                             (SELECT string_agg(attname, ', ')
                               FROM pg_catalog.generate_series(0, pg_catalog.array_upper(pr.prattrs::pg_catalog.int2[], 1)) s,
                                    pg_catalog.pg_attribute
                              WHERE attrelid = pr.prrelid AND attnum = prattrs[s])
                            ELSE NULL END) FROM pg_catalog.pg_publication p
                         JOIN pg_catalog.pg_publication_rel pr ON p.oid = pr.prpubid
                         JOIN pg_catalog.pg_class c ON c.oid = pr.prrelid
                    WHERE pr.prrelid = '%s'"))
          "publications of the table itself, with their row filters and column lists")

    (t/is (= [] (q "SELECT c.oid::pg_catalog.regclass
                    FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i
                    WHERE c.oid = i.inhparent AND i.inhrelid = '%s'
                      AND c.relkind != 'p' AND c.relkind != 'I'
                    ORDER BY inhseqno"))
          "parent tables")

    (t/is (= [] (q "SELECT c.oid::pg_catalog.regclass, c.relkind, inhdetachpending, pg_catalog.pg_get_expr(c.relpartbound, c.oid)
                    FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i
                    WHERE c.oid = i.inhrelid AND i.inhparent = '%s'
                    ORDER BY pg_catalog.pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT', c.oid::pg_catalog.regclass::pg_catalog.text"))
          "child tables")))
