(ns xtdb.tx-ops
  (:require [clojure.string :as str]
            [hugsql.core :as hugsql]
            [xtdb.error :as err]
            [xtdb.time :as time])
  (:import xtdb.util.NormalForm))

(defmulti parse-tx-op
  (fn [tx-op]
    (cond
      (string? tx-op) :sql-str

      (not (vector? tx-op))
      (throw (err/incorrect :xtql/malformed-tx-op "expected SQL string/vector" {:tx-op tx-op}))

      :else (let [[op] tx-op]
              (cond
                (string? op) :sql+args

                (not (keyword? op))
                (throw (err/incorrect :xtql/malformed-tx-op "expected SQL string/keyword" {:tx-op tx-op, :op op}))

                :else op))))

  :default ::default)

(defmethod parse-tx-op ::default [[op]]
  (throw (err/incorrect :xtql/unknown-tx-op "Unknown tx-op" {:op op})))

(def ^:private eid? (some-fn uuid? integer? string? keyword? uri?))

(def ^:private table? keyword?)

(defn- expect-table-name [table-name]
  (when-not (table? table-name)
    (throw (err/incorrect :xtdb.tx/invalid-table "expected table name" {:table table-name})))

  (NormalForm/normalTableName table-name))

(defn- expect-eid [eid]
  (if-not (eid? eid)
    (throw (err/incorrect :xtdb.tx/invalid-eid "expected :xt/id or \"_id\""))
    eid))

(defn- expect-doc [doc]
  (when-not (map? doc)
    (throw (err/incorrect :xtdb.tx/expected-doc "expected doc map" {:doc doc})))

  (expect-eid (or (:xt/id doc) (get doc "_id")
                  (throw (err/incorrect :missing-id "expected :xt/id or \"_id\" in doc" {:doc doc}))))

  doc)

(defmethod parse-tx-op :sql [[_ sql & arg-rows]]
  (if-not (string? sql)
    (throw (err/incorrect :xtdb.tx/expected-sql "Expected SQL query" {:sql sql}))

    {:op :sql, :sql sql, :arg-rows (when (seq arg-rows) (vec arg-rows))}))

(defmethod parse-tx-op :sql-str [sql]
  (parse-tx-op [:sql sql]))

(defmethod parse-tx-op :sql+args [[sql & args]]
  (parse-tx-op [:sql sql (vec args)]))

(defmethod parse-tx-op :put-docs [[_ table-or-opts & docs]]
  (let [{table :into, :keys [valid-from valid-to]} (cond
                                                     (map? table-or-opts) table-or-opts
                                                     (keyword? table-or-opts) {:into table-or-opts})]
    {:op :put-docs
     :table-name (expect-table-name table)
     :docs (mapv expect-doc docs)
     :valid-from (some-> valid-from time/expect-instant)
     :valid-to (some-> valid-to time/expect-instant)}))

(defmethod parse-tx-op :put-fn [_]
  (throw (err/unsupported :xtdb/tx-fns-removed
                          (str/join ["tx-fns are no longer supported, as of 2.0.0-beta7. "
                                     "Please use ASSERTs and SQL DML statements instead - "
                                     "see the release notes for more information."]))))

(defmethod parse-tx-op :patch-docs [[_ table-or-opts & docs]]
  (let [{table :into, :keys [valid-from valid-to]} (cond
                                                     (map? table-or-opts) table-or-opts
                                                     (keyword? table-or-opts) {:into table-or-opts})]
    (when (or valid-from valid-to)
      (throw (UnsupportedOperationException. "valid-from and valid-to are not yet supported for patch-docs")))

    {:op :patch-docs
     :table-name (expect-table-name table)
     :docs (mapv expect-doc docs)
     :valid-from (some-> valid-from time/expect-instant)
     :valid-to (some-> valid-to time/expect-instant)}))

(defmethod parse-tx-op :insert-into [_]
  (throw (err/unsupported :xtdb/xtql-dml-removed
                          (str/join ["XTQL DML is no longer supported, as of 2.0.0-beta7. "
                                     "Please use SQL DML statements instead - "
                                     "see the release notes for more information."]))))

(defmethod parse-tx-op :update [_]
  (throw (err/unsupported :xtdb/xtql-dml-removed
                          (str/join ["XTQL DML is no longer supported, as of 2.0.0-beta7. "
                                     "Please use SQL DML statements instead - "
                                     "see the release notes for more information."]))))

(defmethod parse-tx-op :delete [_]
  (throw (err/unsupported :xtdb/xtql-dml-removed
                          (str/join ["XTQL DML is no longer supported, as of 2.0.0-beta7. "
                                     "Please use SQL DML statements instead - "
                                     "see the release notes for more information."]))))

(defmethod parse-tx-op :delete-docs [[_ table-or-opts & doc-ids]]
  (let [{table :from, :keys [valid-from valid-to]} (cond
                                                     (map? table-or-opts) table-or-opts
                                                     (keyword? table-or-opts) {:from table-or-opts})]
    {:op :delete-docs
     :table-name (expect-table-name table)
     :doc-ids (mapv expect-eid doc-ids)
     :valid-from (some-> valid-from time/expect-instant)
     :valid-to (some-> valid-to time/expect-instant)}))

(defmethod parse-tx-op :erase [_]
  (throw (err/unsupported :xtdb/xtql-dml-removed
                          (str/join ["XTQL DML is no longer supported, as of 2.0.0-beta7. "
                                     "Please use SQL DML statements instead - "
                                     "see the release notes for more information."]))))

(defmethod parse-tx-op :erase-docs [[_ table & doc-ids]]
  {:op :erase-docs
   :table-name (expect-table-name table)
   :doc-ids (mapv expect-eid doc-ids)})

(defmethod parse-tx-op :assert-exists [_]
  (throw (err/unsupported :xtdb/xtql-dml-removed
                          (str/join ["XTQL DML is no longer supported, as of 2.0.0-beta7. "
                                     "Please use SQL DML statements instead - "
                                     "see the release notes for more information."]))))

(defmethod parse-tx-op :assert-not-exists [_]
  (throw (err/unsupported :xtdb/xtql-dml-removed
                          (str/join ["XTQL DML is no longer supported, as of 2.0.0-beta7. "
                                     "Please use SQL DML statements instead - "
                                     "see the release notes for more information."]))))

(defmethod parse-tx-op :call [_]
  (throw (err/unsupported :xtdb/tx-fns-removed
                          (str/join ["tx-fns are no longer supported, as of 2.0.0-beta7. "
                                     "Please use ASSERTs and SQL DML statements instead - "
                                     "see the release notes for more information."]))))

;; `:no-dot-split` is undocumented in HugSQL: without it, a name holding a dot renders as several identifiers.
(hugsql/def-sqlvec-fns "xtdb/tx_ops.sql" {:quoting :ansi, :no-dot-split true})

(defn- sql-params [{:keys [table-name valid-from valid-to]}]
  {:schema (namespace table-name)
   :table (name table-name)
   :for-valid-time (when (or valid-from valid-to)
                     (for-valid-time))})

(defn put-docs-sql ^String [tx-op]
  (first (put-docs-sqlvec (sql-params tx-op))))

(defn patch-docs-sql ^String [tx-op]
  (first (patch-docs-sqlvec (sql-params tx-op))))

(defn delete-docs-sql ^String [tx-op]
  (first (delete-docs-sqlvec (sql-params tx-op))))

(defn erase-docs-sql ^String [tx-op]
  (first (erase-docs-sqlvec (sql-params tx-op))))

(defn- record-params [tx-op cols]
  (assoc (sql-params tx-op)
         :fields [(str/join ", " (map #(first (record-field {:col %})) cols))]))

(defn insert-records-sql ^String [tx-op cols]
  (first (insert-records-sqlvec (record-params tx-op cols))))

(defn patch-records-sql ^String [tx-op cols]
  (first (patch-records-sqlvec (record-params tx-op cols))))
