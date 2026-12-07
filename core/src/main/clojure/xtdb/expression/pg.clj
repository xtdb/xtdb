(ns xtdb.expression.pg
  (:require [clojure.string :as str]
            [xtdb.error :as err]
            [xtdb.expression :as expr]
            [xtdb.information-schema :as info]
            [xtdb.table :as table])
  (:import xtdb.pgwire.PgType))

(defn symbol-names
  "returns possible symbol names based on search path for unqualified names"
  [needle]
  (let [needle-sym (symbol (str/replace needle #"\." "/"))]
    (if (qualified-symbol? needle-sym)
      [needle-sym]
      (for [schema expr/search-path]
        (symbol schema needle)))))

(defn- schema-key->table [k]
  ;; table-info / schema keys are `[db-name table-ref]` qualified pairs; tolerate a bare ref/symbol too
  (table/ref->schema+table (if (vector? k) (second k) k)))

(defn table-oids
  "Every relation the query can see, as `{schema-qualified-symbol oid}`.

   The oid is the one the table's block records, resolved through `info/table-oid` so that a
   `::regclass` and the `pg_class` row for the same table come out equal — pgjdbc and Metabase resolve
   a name through the cast and then join on `pg_class.oid`."
  ;; TODO multi-db - a name present in two databases resolves to whichever the map happened to hold
  [schema]
  (-> (into {} (map (fn [k] (let [table (schema-key->table k)]
                              [table (info/table-oid nil table)])))
            (keys (info/table-info "xtdb")))
      (into (map (fn [[k {:keys [oid]}]] (let [table (schema-key->table k)]
                                           [table (info/table-oid oid table)])))
            schema)))

(defn parse-oid
  "PostgreSQL's `oidin`: an integer in [-2^31, 2^32), returned as the oid's 32 bits read as a signed int."
  ^long [^String s]
  (let [trimmed (str/trim s)]
    (when-not (re-matches #"[+-]?\d+" trimmed)
      (throw (err/incorrect ::invalid-oid (format "invalid input syntax for type oid: \"%s\"" s))))
    (let [n (bigint trimmed)]
      (when-not (<= Integer/MIN_VALUE n 0xFFFFFFFF)
        (throw (err/incorrect ::oid-out-of-range (format "value \"%s\" is out of range for type oid" s))))
      (unchecked-int (long n)))))

(defn find-table [schema ^String table-name]
  (or (when (re-matches #"\d+" table-name)
        (parse-oid table-name))
      (some (table-oids schema) (symbol-names table-name))
      (throw (err/incorrect ::unknown-relation (format "Relation %s does not exist" table-name)))))

(defmethod expr/codegen-cast [:utf8 :regclass] [_]
  {:return-type #xt/type :regclass
   :->call-code (fn [[utf8-code]]
                  `(find-table ~expr/schema-sym (expr/buf->str ~utf8-code)))})

(defn oid->table [schema oid]
  (->> (table-oids schema)
       (some (fn [[table oid']] (when (= oid oid') table)))))

(defn string-name [fq-name]
  (when fq-name
    (if (contains? (set expr/search-path) (namespace fq-name))
      (name fq-name)
      (str (namespace fq-name) "." (name fq-name)))))

(defmethod expr/codegen-cast [:regclass :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[regclass-code]]
                  `(let [oid# ~regclass-code]
                     (expr/resolve-utf8-buf (or (some-> (oid->table ~expr/schema-sym oid#) table/ref->schema+table string-name)
                                                (str oid#)))))})

(defmethod expr/codegen-cast [:regclass :int] [_]
  {:return-type #xt/type :i32
   :->call-code first})

(doseq [oid-type [:int :oid]]
  (defmethod expr/codegen-cast [oid-type :regclass] [_]
    {:return-type #xt/type :regclass
     :->call-code first}))

(defn find-proc [proc-name]
  (or (some (comp :oid info/procs) (symbol-names proc-name))
      (throw (err/incorrect ::unknown-proc (format "Procedure %s does not exist" proc-name)))))

(defmethod expr/codegen-cast [:utf8 :regproc] [_]
  {:return-type #xt/type :regproc
   :->call-code (fn [[utf8-code]]
                  `(find-proc (expr/buf->str ~utf8-code)))})

(defmethod expr/codegen-cast [:regproc :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[regproc-code]]
                  `(let [oid# ~regproc-code]
                     (expr/resolve-utf8-buf (or (string-name (info/oid->proc oid#))
                                                (str oid#)))))})

(defmethod expr/codegen-cast [:regproc :int] [_]
  {:return-type #xt/type :i32
   :->call-code first})

(doseq [oid-type [:int :oid]]
  (defmethod expr/codegen-cast [oid-type :regproc] [_]
    {:return-type #xt/type :regproc
     :->call-code first}))

;;; oid casts

(defmethod expr/codegen-cast [:int :oid] [_]
  {:return-type #xt/type :oid
   :->call-code first})

(defmethod expr/codegen-cast [:oid :int] [_]
  {:return-type #xt/type :i32
   :->call-code first})

(defmethod expr/codegen-cast [:regclass :oid] [_]
  {:return-type #xt/type :oid
   :->call-code first})

(defmethod expr/codegen-cast [:regproc :oid] [_]
  {:return-type #xt/type :oid
   :->call-code first})

(defmethod expr/codegen-cast [:utf8 :oid] [_]
  {:return-type #xt/type :oid
   :->call-code (fn [[utf8-code]]
                  `(parse-oid (expr/buf->str ~utf8-code)))})

;; As PostgreSQL resolves the operators: an integer of up to 32 bits or a string is cast to an oid, an oid to a bigint.

(defn- oid->long [oid-code] `(Integer/toUnsignedLong ~oid-code))
(defn- int->long [int-code] (oid->long `(int ~int-code)))
(defn- utf8->long [utf8-code] (int->long `(parse-oid (expr/buf->str ~utf8-code))))

(doseq [[l-type r-type ->l ->r] [[:oid :oid oid->long oid->long]
                                 [:oid :int oid->long int->long]
                                 [:int :oid int->long oid->long]
                                 [:oid :i64 oid->long identity]
                                 [:i64 :oid identity oid->long]
                                 [:oid :utf8 oid->long utf8->long]
                                 [:utf8 :oid utf8->long oid->long]]
        f [:== :< :<= :> :>=]]
  (defmethod expr/codegen-call [f l-type r-type] [_]
    {:return-type #xt/type :bool
     :->call-code (fn [[l-code r-code]]
                    `(~(symbol "clojure.core" (name f)) ~(->l l-code) ~(->r r-code)))}))

;; regclass and regproc derive from oid: without these, the overloads above would parse a relation or proc name as an oid.
(doseq [reg-type [:regclass :regproc]
        f [:== :< :<= :> :>=]
        arg-types [[reg-type :utf8] [:utf8 reg-type]]]
  (defmethod expr/codegen-call (into [f] arg-types) [expr]
    ((get-method expr/codegen-call [f :any :any]) expr)))

;;; col_description

(defmethod expr/codegen-call [:col_description :int :int] [expr]
  (expr/codegen-call (-> expr
                         (assoc-in [:arg-types 0] #xt/type :oid))))

(defmethod expr/codegen-call [:col_description :oid :int] [_]
  {:return-type #xt/type :null
   :->call-code (fn [[_regoid-code _int-code]]
                  nil)})


;; not strict, unlike most functions: a NULL typmod means "no modifier", and only a NULL oid gives NULL.

(defn format-type [oid typmod]
  (PgType/formatType (int oid) (int typmod)))

(doseq [oid-type [:int :oid]
        typmod-type [:int :null]]
  (defmethod expr/codegen-call [:format_type oid-type typmod-type] [_]
    {:return-type #xt/type :utf8
     :->call-code (fn [[oid-code typmod-code]]
                    `(expr/resolve-utf8-buf (format-type ~oid-code ~(if (= typmod-type :null) -1 typmod-code))))}))

(doseq [typmod-type [:int :null]]
  (defmethod expr/codegen-call [:format_type :null typmod-type] [_]
    {:return-type #xt/type :null
     :->call-code (constantly nil)}))

(def ^:private namespace-names
  (into {} (map (juxt :oid :schema-name)) info/pg-namespaces))

(defn- long->oid
  "An integer in [-2^31, 2^32), the range `oidin` reads, as the oid's 32 bits read as a signed int."
  ^long [^long n]
  (when-not (<= Integer/MIN_VALUE n 0xFFFFFFFF)
    (throw (err/incorrect ::oid-out-of-range (format "OID out of range: %d" n))))
  (unchecked-int n))

(defn regtype-out [^long oid]
  (let [oid (int (long->oid oid))]
    (if (or (zero? oid) (PgType/fromOid oid))
      (PgType/formatType oid -1)
      (Integer/toUnsignedString oid))))

(defn regnamespace-out [^long oid]
  (let [oid (int (long->oid oid))]
    (if (zero? oid)
      "-"
      (or (namespace-names oid) (Integer/toUnsignedString oid)))))

(doseq [oid-type [:int :oid]]
  (defmethod expr/codegen-call [:regtypeout oid-type] [_]
    {:return-type #xt/type :utf8
     :->call-code (fn [[oid-code]]
                    `(expr/resolve-utf8-buf (regtype-out ~oid-code)))})

  (defmethod expr/codegen-call [:regnamespaceout oid-type] [_]
    {:return-type #xt/type :utf8
     :->call-code (fn [[oid-code]]
                    `(expr/resolve-utf8-buf (regnamespace-out ~oid-code)))}))

(doseq [[f type-name] {:regtypeout "regtype", :regnamespaceout "regnamespace"}]
  (defmethod expr/codegen-call [f :utf8] [_]
    (throw (err/unsupported ::text-to-reg-type
                            (format "Casting text to %s isn't supported: only an oid casts to %s" type-name type-name)))))

;;; constraints, statistics objects, partitions and publications: XTDB has none

(doseq [oid-type [:int :oid]]
  (defmethod expr/codegen-call [:pg_get_constraintdef oid-type] [_]
    {:return-type #xt/type :null, :->call-code (constantly nil)})

  (defmethod expr/codegen-call [:pg_get_constraintdef oid-type :bool] [_]
    {:return-type #xt/type :null, :->call-code (constantly nil)})

  (defmethod expr/codegen-call [:pg_get_statisticsobjdef_columns oid-type] [_]
    {:return-type #xt/type :null, :->call-code (constantly nil)})

  (defmethod expr/codegen-call [:pg_partition_ancestors oid-type] [_]
    {:return-type #xt/type :null, :->call-code (constantly nil)}))

(defmethod expr/codegen-call [:pg_partition_ancestors :utf8] [_]
  {:return-type #xt/type :null
   :->call-code (fn [[utf8-code]]
                  `(do (find-table ~expr/schema-sym (expr/buf->str ~utf8-code))
                       nil))})

(defn relation-publishable?
  "PostgreSQL's `pg_relation_is_publishable`: nil where no table has the oid."
  [schema oid]
  (when-let [table (oid->table schema oid)]
    (not (contains? info/internal-schemas (namespace table)))))

(defn- codegen-publishable [->oid-code]
  {:return-type #xt/type [:? :bool]
   :continue-call (fn [f [arg-code]]
                    (let [res-sym (gensym 'publishable)]
                      `(let [~res-sym (relation-publishable? ~expr/schema-sym ~(->oid-code arg-code))]
                         (if (nil? ~res-sym)
                           ~(f #xt/type :null nil)
                           ~(f #xt/type :bool `(boolean ~res-sym))))))})

(doseq [oid-type [:int :oid]]
  (defmethod expr/codegen-call [:pg_relation_is_publishable oid-type] [_]
    (codegen-publishable identity)))

(defmethod expr/codegen-call [:pg_relation_is_publishable :utf8] [_]
  (codegen-publishable (fn [utf8-code] `(find-table ~expr/schema-sym (expr/buf->str ~utf8-code)))))

;;; pg_indexam_has_property

(doseq [oid-type [:int :oid]]
  (defmethod expr/codegen-call [:pg_indexam_has_property oid-type :utf8] [_]
    {:return-type #xt/type :null
     :->call-code (fn [[_am-code _property-code]]
                    nil)}))

;; one search path and no temp schemas: every type is visible, and no schema is another session's temp schema.
(doseq [oid-type [:int :oid]]
  (defmethod expr/codegen-call [:pg_type_is_visible oid-type] [_]
    {:return-type #xt/type :bool
     :->call-code (constantly true)})

  (defmethod expr/codegen-call [:pg_is_other_temp_schema oid-type] [_]
    {:return-type #xt/type :bool
     :->call-code (constantly false)}))
