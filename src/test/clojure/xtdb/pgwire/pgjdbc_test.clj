(ns xtdb.pgwire.pgjdbc-test
  (:require [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.test-util :as tu]))

(t/use-fixtures :each tu/with-node)

(t/deftest get-columns-test
  ;; pgjdbc's DatabaseMetaData.getColumns - what a driver runs to sync a table's columns.
  ;; The LEFT JOIN onto pg_attrdef (adrelid/adnum) fetches column defaults; we model no
  ;; defaults, so pg_attrdef is empty, but the probe must plan for schema sync to work.
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO foo (_id, name) VALUES (1, 'test')"]])
  (t/is (= #{"_id" "_system_from" "_system_to" "_valid_from" "_valid_to" "name"}
           (into #{} (map :attname)
                 (xt/q tu/*node*
                       "SELECT * FROM (
                          SELECT n.nspname, c.relname, a.attname, a.atttypid,
                                 a.attnotnull OR (t.typtype = 'd' AND t.typnotnull) AS attnotnull,
                                 a.atttypmod, a.attlen, t.typtypmod,
                                 row_number() OVER (PARTITION BY a.attrelid ORDER BY a.attnum) AS attnum,
                                 nullif(a.attidentity, '') AS attidentity,
                                 nullif(a.attgenerated, '') AS attgenerated,
                                 pg_catalog.pg_get_expr(def.adbin, def.adrelid) AS adsrc,
                                 dsc.description, t.typbasetype, t.typtype
                          FROM pg_catalog.pg_namespace n
                          JOIN pg_catalog.pg_class c ON (c.relnamespace = n.oid)
                          JOIN pg_catalog.pg_attribute a ON (a.attrelid = c.oid)
                          JOIN pg_catalog.pg_type t ON (a.atttypid = t.oid)
                          LEFT JOIN pg_catalog.pg_attrdef def ON (a.attrelid = def.adrelid AND a.attnum = def.adnum)
                          LEFT JOIN pg_catalog.pg_description dsc ON (c.oid = dsc.objoid AND a.attnum = dsc.objsubid)
                          LEFT JOIN pg_catalog.pg_class dc ON (dc.oid = dsc.classoid AND dc.relname = 'pg_class')
                          LEFT JOIN pg_catalog.pg_namespace dn ON (dc.relnamespace = dn.oid AND dn.nspname = 'pg_catalog')
                          WHERE c.relkind IN ('r','p','v','f','m') AND a.attnum > 0 AND NOT a.attisdropped
                            AND n.nspname LIKE 'public' AND c.relname LIKE '%') c
                        WHERE true
                        ORDER BY nspname, c.relname, attnum")))
        "pgjdbc getColumns probe plans, including the LEFT JOIN onto pg_attrdef"))

(t/deftest get-tables-test
  ;; pgjdbc 42.7.15's getTables for types TABLE and VIEW, verbatim: it schema-qualifies its operators.
  (xt/execute-tx tu/*node* [[:sql "INSERT INTO foo (_id, name) VALUES (1, 'test')"]])
  (t/is (contains? (->> (xt/q tu/*node*
                              "SELECT current_database() AS \"TABLE_CAT\", n.nspname AS \"TABLE_SCHEM\", c.relname AS \"TABLE_NAME\",  CASE n.nspname OPERATOR(pg_catalog.~) '^pg_' OR n.nspname = 'information_schema'  WHEN true THEN CASE  WHEN n.nspname = 'pg_catalog' OR n.nspname = 'information_schema' THEN CASE c.relkind   WHEN 'r' THEN 'SYSTEM TABLE'   WHEN 'v' THEN 'SYSTEM VIEW'   WHEN 'i' THEN 'SYSTEM INDEX'   ELSE NULL   END  WHEN n.nspname = 'pg_toast' THEN CASE c.relkind   WHEN 'r' THEN 'SYSTEM TOAST TABLE'   WHEN 'i' THEN 'SYSTEM TOAST INDEX'   ELSE NULL   END  ELSE CASE c.relkind   WHEN 'r' THEN 'TEMPORARY TABLE'   WHEN 'p' THEN 'TEMPORARY TABLE'   WHEN 'i' THEN 'TEMPORARY INDEX'   WHEN 'S' THEN 'TEMPORARY SEQUENCE'   WHEN 'v' THEN 'TEMPORARY VIEW'   ELSE NULL   END  END  WHEN false THEN CASE c.relkind  WHEN 'r' THEN 'TABLE'  WHEN 'p' THEN 'PARTITIONED TABLE'  WHEN 'i' THEN 'INDEX'  WHEN 'P' then 'PARTITIONED INDEX'  WHEN 'S' THEN 'SEQUENCE'  WHEN 'v' THEN 'VIEW'  WHEN 'c' THEN 'TYPE'  WHEN 'f' THEN 'FOREIGN TABLE'  WHEN 'm' THEN 'MATERIALIZED VIEW'  ELSE NULL  END  ELSE NULL  END  AS \"TABLE_TYPE\", d.description AS \"REMARKS\",  '' as \"TYPE_CAT\", '' as \"TYPE_SCHEM\", '' as \"TYPE_NAME\", '' AS \"SELF_REFERENCING_COL_NAME\", '' AS \"REF_GENERATION\"  FROM pg_catalog.pg_namespace n, pg_catalog.pg_class c  LEFT JOIN pg_catalog.pg_description d ON (c.oid = d.objoid AND d.objsubid = 0  and d.classoid OPERATOR(pg_catalog.=) 'pg_class'::regclass)  WHERE c.relnamespace = n.oid  AND (false  OR ( c.relkind = 'r' AND n.nspname OPERATOR(pg_catalog.!~) '^pg_' AND n.nspname <> 'information_schema' )  OR ( c.relkind = 'v' AND n.nspname <> 'pg_catalog' AND n.nspname <> 'information_schema' ) )  ORDER BY \"TABLE_TYPE\",\"TABLE_SCHEM\",\"TABLE_NAME\""
                              {:key-fn :snake-case-keyword})
                        (into #{} (map #(select-keys % [:TABLE_SCHEM :TABLE_NAME :TABLE_TYPE]))))
                   {:TABLE_SCHEM "public", :TABLE_NAME "foo", :TABLE_TYPE "TABLE"})
        "pgjdbc getTables plans and lists the user table"))
