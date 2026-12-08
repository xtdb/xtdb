(ns xtdb.information-schema
  (:require [clojure.string :as str]
            [xtdb.block-tables :as block-tables]
            [xtdb.log-tables :as log-tables]
            [xtdb.serde.types :as st]
            [xtdb.table :as table]
            [xtdb.trie-catalog :as trie-cat]
            [xtdb.types :as types]
            [xtdb.util :as util]
            [xtdb.vector.reader :as vr])
  (:import (com.github.benmanes.caffeine.cache Cache Caffeine)
           (io.micrometer.core.instrument Counter Gauge MeterRegistry Tag Timer)
           (io.micrometer.core.instrument.distribution ValueAtPercentile)
           [java.time Duration]
           [java.util Map]
           (org.apache.arrow.memory BufferAllocator)
           (xtdb.api ICursor)
           xtdb.api.Authenticator$Factory
           xtdb.api.query.IKeyFn
           xtdb.authz.RoleMembership
           (xtdb.arrow Relation RelationReader VectorType VectorReader)
           xtdb.pgwire.PgType
           (xtdb.indexer Snapshot TableSnapshot)
           xtdb.operator.SelectionSpec
           xtdb.operator.SelectionSpec$Factory
           (xtdb.query IQuerySource IQuerySource$QueryCatalog IQuerySource$QueryDatabase)
           xtdb.api.TableRef
           xtdb.table.TableEntry
           xtdb.arrow.extensions.OidType
           xtdb.types.Oid
           xtdb.trie.TrieCatalog$State))

(defn name->oid [s]
  (Math/abs ^Integer (hash s)))

(defn table-oid
  "The oid `pg_class` reports for a table, given the one its block records — or nil where no block does.

   The virtual catalog relations never reach a block, so they have no allocated oid and keep a hash of
   their name. `::regclass` resolves through here too, so both populations agree across the join."
  [oid table]
  (int (or oid (name->oid (table/ref->schema+table table)))))

(defn- ints->oids
  "The row builders emit oids as ints; an `oid` column's vector takes `Oid`s."
  [table-schema]
  (let [oid-cols (into [] (keep (fn [[col ^VectorType vec-type]]
                                  (when (= OidType/INSTANCE (.getArrowType vec-type))
                                    (keyword (str col)))))
                       table-schema)]
    (fn [row]
      (reduce (fn [row col]
                (cond-> row
                  (some? (get row col)) (update col #(Oid. (int %)))))
              row oid-cols))))

(defn- map->vec-types [m]
  (update-vals m types/->type))

(defn schema-info->col-rows [schema-info]
  (for [[^TableRef table cols] schema-info
        :let [cols (into (when-not (and (contains? #{"pg_catalog" "information_schema" "xt"} (.getSchemaName table))
                                        (not= 'xt/txs (table/ref->schema+table table)))
                           (-> '{"_valid_from" :instant
                                 "_valid_to" [:? :instant]
                                 "_system_from" :instant
                                 "_system_to" [:? :instant]}
                               map->vec-types))
                         cols)
              {xt-cols true, user-cols false} (group-by (comp #(str/starts-with? % "_") key) cols)
              cols (concat (sort-by key xt-cols)
                           (sort-by key user-cols))]
        [idx col] (map-indexed #(vector %1 %2) cols)
        :let [name (key col)
              vec-type (val col)]]

    {:idx (inc idx) ;; no guarantee of stability of idx for a given col
     :table table
     :name name
     :vec-type vec-type}))

(do
  (def info-tables
    (-> '{information_schema/tables {table_catalog :utf8, table_schema :utf8, table_name :utf8, table_type :utf8}
          information_schema/columns {table_catalog :utf8, table_schema :utf8, table_name :utf8, column_name :utf8, data_type :utf8,
                                      udt_schema :utf8, udt_name :utf8,
                                      ordinal_position :i32, column_default [:? :utf8], is_nullable :utf8, is_identity :utf8,
                                      is_generated :utf8, generation_expression [:? :utf8],
                                      character_maximum_length [:? :i32], character_octet_length [:? :i32],
                                      numeric_precision [:? :i32], numeric_scale [:? :i32], datetime_precision [:? :i32],
                                      numeric_precision_radix [:? :i32],
                                      character_set_catalog [:? :utf8], character_set_schema [:? :utf8], character_set_name [:? :utf8],
                                      collation_catalog [:? :utf8], collation_name [:? :utf8],
                                      xt_type :utf8}
          information_schema/schemata {catalog_name :utf8, schema_name :utf8, schema_owner :utf8}

          ;; empty views - tools probe these during schema sync; we don't model constraints yet
          information_schema/table_constraints {constraint_catalog [:? :utf8], constraint_schema [:? :utf8], constraint_name [:? :utf8],
                                                table_catalog [:? :utf8], table_schema [:? :utf8], table_name [:? :utf8],
                                                constraint_type [:? :utf8], is_deferrable [:? :utf8], initially_deferred [:? :utf8]}
          information_schema/key_column_usage {constraint_catalog [:? :utf8], constraint_schema [:? :utf8], constraint_name [:? :utf8],
                                               table_catalog [:? :utf8], table_schema [:? :utf8], table_name [:? :utf8],
                                               column_name [:? :utf8], ordinal_position [:? :i32], position_in_unique_constraint [:? :i32]}
          information_schema/constraint_column_usage {table_catalog [:? :utf8], table_schema [:? :utf8], table_name [:? :utf8],
                                                      column_name [:? :utf8], constraint_catalog [:? :utf8],
                                                      constraint_schema [:? :utf8], constraint_name [:? :utf8]}}
        (update-vals map->vec-types)))

  (def ^:private pg-catalog-tables
    ;; unpopulated columns (declared `[:? …]`) always read as null - tools probe the full catalog
    ;; surface, and modelling it lets column-not-found be a hard error like on user tables.
    (-> '{pg_catalog/pg_tables {schemaname :utf8, tablename :utf8, tableowner :utf8, tablespace :null}
          pg_catalog/pg_type {oid :oid, typname :utf8, typnamespace :oid, typowner :oid
                              typcategory :utf8, typtype :utf8, typbasetype :oid, typnotnull :bool, typtypmod :i32
                              typsend :utf8, typreceive :utf8, typinput :utf8, typoutput :utf8
                              typrelid :oid, typelem :oid, typarray :oid
                              typlen [:? :i32], typbyval [:? :bool], typalign [:? :utf8], typstorage [:? :utf8]
                              typcollation [:? :oid], typdefault [:? :utf8], typndims [:? :i32], typdelim [:? :utf8]
                              typispreferred [:? :bool], typisdefined [:? :bool]}
          pg_catalog/pg_class {oid :oid, relname :utf8, relnamespace :oid, relowner :oid, relkind :utf8, relam :oid, relchecks :i32
                               relhasindex :bool, relhasrules :bool, relhastriggers :bool, relrowsecurity :bool
                               relforcerowsecurity :bool, relispartition :bool, reltablespace :oid, reloftype :oid
                               relpersistence :utf8, relreplident :utf8, reltoastrelid :oid
                               reltype [:? :oid], reltuples [:? :f64], relpages [:? :i32], relallvisible [:? :i32]
                               relnatts [:? :i32], relhassubclass [:? :bool], relpartbound [:? :utf8], reloptions [:? :list :utf8]}
          pg_catalog/pg_description {objoid :oid, classoid :oid, objsubid :i16, description :utf8}
          pg_catalog/pg_views {schemaname :utf8, viewname :utf8, viewowner :utf8}
          pg_catalog/pg_matviews {schemaname :utf8, matviewname :utf8, matviewowner :utf8}
          pg_catalog/pg_attribute {attrelid :oid, attname :utf8, atttypid :oid
                                   attlen :i32, attnum :i32
                                   attisdropped :bool, attnotnull :bool
                                   atttypmod :i32, attidentity :utf8, attgenerated :utf8, attcompression :utf8
                                   attstorage [:? :utf8], attalign [:? :utf8], atthasdef [:? :bool], attcollation [:? :oid]
                                   attislocal [:? :bool], attinhcount [:? :i32], atthasmissing [:? :bool], attndims [:? :i32]}
          pg_catalog/pg_namespace {oid :oid, nspname :utf8, nspowner :oid, nspacl :null}
          pg_catalog/pg_proc {oid :oid, proname :utf8, pronamespace :oid}
          pg_catalog/pg_database {oid :oid, datname :utf8, datallowconn :bool, datistemplate :bool, datcollate :utf8}

          pg_catalog/pg_stat_user_tables {relid :oid
                                          schemaname :utf8
                                          relname :utf8
                                          n_live_tup :i64}

          pg_catalog/pg_settings {name :utf8, setting :utf8}

          pg_catalog/pg_range {rngtypid :oid, rngsubtype :oid, rngmultitypid :oid
                               rngcollation :oid, rngsubopc :oid, rngcanonical :utf8, rngsubdiff :utf8}
          pg_catalog/pg_am {oid :oid, amname :utf8, amhandler :utf8, amtype :utf8}

          pg_catalog/pg_user {usename :utf8, usesuper :bool, passwd [:? :utf8]}

          pg_catalog/pg_roles {oid :oid, rolname :utf8, rolsuper :bool, rolcanlogin :bool}
          pg_catalog/pg_auth_members {roleid :oid, member :oid, grantor [:? :oid], admin_option :bool}

          pg_catalog/pg_depend {classid :oid, objid :oid, objsubid :i32, refclassid :oid, refobjid :oid, refobjsubid :i32, deptype :utf8}

          ;; empty tables - tools probe these during schema sync; we don't model their contents yet
          pg_catalog/pg_enum {oid :oid, enumtypid :oid, enumsortorder :f64, enumlabel :utf8}
          pg_catalog/pg_constraint {oid :oid, conname :utf8, connamespace :oid, contype :utf8
                                    condeferrable :bool, condeferred :bool, convalidated :bool
                                    conrelid :oid, contypid :oid, conindid :oid, conparentid :oid, confrelid :oid
                                    confupdtype :utf8, confdeltype :utf8, confmatchtype :utf8
                                    conislocal :bool, coninhcount :i32, connoinherit :bool
                                    conkey [:? :list :i32], confkey [:? :list :i32]}
          pg_catalog/pg_policy {oid :oid, polname :utf8, polrelid :oid, polcmd :utf8, polpermissive :bool
                                polroles [:list :oid], polqual [:? :utf8], polwithcheck [:? :utf8]}
          pg_catalog/pg_statistic_ext {oid :oid, stxrelid :oid, stxname :utf8, stxnamespace :oid
                                       stxkind [:list :utf8], stxstattarget [:? :i16]}
          pg_catalog/pg_inherits {inhrelid :oid, inhparent :oid, inhseqno :i32, inhdetachpending :bool}
          pg_catalog/pg_publication {oid :oid, pubname :utf8, puballtables :bool}
          pg_catalog/pg_publication_namespace {oid :oid, pnpubid :oid, pnnspid :oid}
          pg_catalog/pg_publication_rel {oid :oid, prpubid :oid, prrelid :oid, prqual [:? :utf8], prattrs [:? :list :i16]}
          pg_catalog/pg_extension {oid :oid, extname :utf8, extowner :oid, extnamespace :oid
                                   extrelocatable :bool, extversion :utf8, extconfig [:? :list :i32], extcondition [:? :list :utf8]}
          pg_catalog/pg_attrdef {oid :oid, adrelid :oid, adnum :i32, adbin [:? :utf8]}
          pg_catalog/pg_sequence {seqrelid :oid, seqtypid :oid, seqstart :i64, seqincrement :i64
                                  seqmax :i64, seqmin :i64, seqcache :i64, seqcycle :bool}
          pg_catalog/pg_collation {oid :oid, collname :utf8, collnamespace :oid, collowner :oid
                                   collprovider :utf8, collisdeterministic :bool, collencoding :i32
                                   collcollate [:? :utf8], collctype [:? :utf8]
                                   colliculocale [:? :utf8], collversion [:? :utf8]}
          pg_catalog/pg_opclass {oid :oid, opcmethod :oid, opcname :utf8, opcnamespace :oid, opcowner :oid
                                 opcfamily :oid, opcintype :oid, opcdefault :bool, opckeytype :oid}
          pg_catalog/pg_index {indexrelid :oid, indrelid :oid, indnatts :i32, indnkeyatts :i32
                               indisunique :bool, indnullsnotdistinct :bool, indisprimary :bool, indisexclusion :bool
                               indimmediate :bool, indisclustered :bool, indisvalid :bool, indcheckxmin :bool
                               indisready :bool, indislive :bool, indisreplident :bool
                               indkey [:? :list :i32], indcollation [:? :list :i32], indclass [:? :list :i32]
                               indoption [:? :list :i32], indexprs [:? :utf8], indpred [:? :utf8]}}
        (update-vals map->vec-types)))

  ;; A declared type must determine the Arrow layout on its own: ADBC/FlightSQL publish a schema
  ;; before the first page, then load each page into a root built from it - so a struct declared
  ;; without its keys is fatal as soon as a producer writes any (#5881).
  (def ^:private xt-derived-tables
    (-> '{xt/trie_stats {schema_name :utf8, table_name :utf8, trie_key :utf8, level :i32, recency [:? :date :day],
                         trie_state :utf8, data_file_size :i64, row_count [:? :i64],
                         temporal_metadata [:? :struct {min_valid_from :instant, max_valid_from :instant,
                                                        min_valid_to :instant, max_valid_to :instant,
                                                        min_system_from :instant, max_system_from :instant}]}

          xt/live_tables {schema_name :utf8, table_name :utf8, row_count :i64}

          xt/live_columns {schema_name :utf8, table_name :utf8, col_name :utf8, col_type :utf8}

          xt/metrics_timers {name :utf8, tags [:map [:struct {key :utf8, value :utf8}]]
                             count :i64,
                             mean_time [:? :duration :nano],
                             p75_time [:? :duration :nano]
                             p95_time [:? :duration :nano]
                             p99_time [:? :duration :nano]
                             p999_time [:? :duration :nano]
                             max_time [:? :duration :nano]}

          xt/metrics_gauges {name :utf8, tags [:map [:struct {key :utf8, value :utf8}]], value :f64}
          xt/metrics_counters {name :utf8, tags [:map [:struct {key :utf8, value :utf8}]], count :f64}}
        (update-vals map->vec-types)))

  (def derived-tables
    (merge info-tables pg-catalog-tables xt-derived-tables log-tables/log-tables block-tables/block-tables))

  (defn derived-table [table-ref]
    (get derived-tables (table/ref->schema+table table-ref)))

  (def ^:private ^Cache table-info-cache
    (-> (Caffeine/newBuilder)
        (.maximumSize 1024)
        (.build)))

  (defn table-info [db-names]
    (.get table-info-cache (into (sorted-set) db-names)
          (fn [db-names]
            (->> (for [db-name db-names
                       [table fields] derived-tables]
                   [[db-name (table/->ref table)] (set (keys fields))])
                 (into {})))))

  (def ^:private ^Cache table-chains-cache
    (-> (Caffeine/newBuilder)
        (.maximumSize 1024)
        (.build)))

  (defn table-chains [db-names default-db]
    (.get table-chains-cache [(into (sorted-set) db-names) default-db]
          (fn [[db-names default-db]]
            (->> (for [db-name db-names
                       [table _fields] derived-tables
                       :let [^TableRef table-ref (table/->ref table)
                             qualified [db-name table-ref]
                             db-sym (symbol db-name)
                             schema-name (symbol (.getSchemaName table-ref))
                             table-name (symbol (.getTableName table-ref))
                             default? (= db-name default-db)]]
                   (cond-> [[[db-sym schema-name table-name] qualified]]
                     default? (conj [[schema-name table-name] qualified])
                     (and default? (= 'pg_catalog schema-name)) (conj [[table-name] qualified])))
                 (into [] cat)))))
  (def meta-table-schemas
    (merge info-tables pg-catalog-tables))

  (def ^:private views
    (set (keys meta-table-schemas))))

(do
  (def internal-schemas
    #{"xt" "pg_catalog" "information_schema"})

  (def pg-namespaces
    (->> (conj internal-schemas "public")
         (mapv (fn [schema-name]
                 (-> {:schema-name schema-name}
                     (assoc :nspowner (name->oid "xtdb"))
                     (assoc :oid (name->oid schema-name)))))))

  (defn schemas [db-name]
    ;; TODO add other user schemas
    (->> (conj internal-schemas "public")
         (mapv (fn [schema-name]
                 {:catalog-name db-name
                  :schema-name schema-name
                  :schema-owner "xtdb"})))))

(defn tables [db-name table-refs]
  (for [^TableRef table table-refs]
    {:table-catalog db-name
     :table-name (.getTableName table)
     :table-schema (.getSchemaName table)
     :table-type (if (views (table/ref->schema+table table)) "VIEW" "BASE TABLE")}))

(defn pg-tables [table-refs]
  (for [^TableRef table table-refs
        :let [schema-name (.getSchemaName table)]]
    {:schemaname schema-name
     :tablename (.getTableName table)
     :tableowner "xtdb"
     :tablespace nil}))

(defn pg-class [oid-by-table table-refs]
  (for [^TableRef table table-refs]
    {:oid (table-oid (get oid-by-table table) table)
     :relname (.denormalize ^IKeyFn (identity #xt/key-fn :snake-case-string) (.getTableName table))
     :relnamespace (name->oid (.getSchemaName table))
     :relowner (name->oid "xtdb")
     :relkind "r"
     :relam (int 2)
     :relchecks (int 0)
     :relhasindex true
     :relhasrules false
     :relhastriggers false
     :relrowsecurity false
     :relforcerowsecurity false
     :relispartition false
     :reltablespace (int 0)
     :reloftype (int 0)
     :relpersistence "p"
     :relreplident "d"
     :reltoastrelid (int 0)}))

(defn pg-type []
  (for [^PgType typ PgType/values]
    {:oid (int (.getOid typ))
     :typname (.getTypname typ)
     :typnamespace (name->oid "pg_catalog")
     :typowner (name->oid "xtdb")
     :typtype "b"
     :typcategory (some-> (.getTypcategory typ) .getChr str)
     :typbasetype (int 0)
     :typnotnull false
     :typtypmod (int -1)
     :typrelid (int 0) ; zero for non composite types (or pg_class ref for composite types)
     :typelem (int (or (.getTypelem typ) 0))
     :typarray (int (or (.getTyparray typ) 0))
     :typsend (.getTypsend typ)
     :typreceive (.getTypreceive typ)
     :typinput (or (.getTypinput typ) "")
     :typoutput (or (.getTypoutput typ) "")}))

(def pg-ranges
  {:tstz-range
   {:rngtypid 3910
    :rngsubtype 1184
    :rngmultitypid 4534
    :rngcollation 0
    :rngsubopc 3127
    :rngcanonical ""
    :rngsubdiff "tstzrange_subdiff"}})

(defn pg-range []
  (for [{:keys [rngtypid rngsubtype rngmultitypid rngcollation rngsubopc rngcanonical rngsubdiff]} (vals pg-ranges)]
    {:rngtypid (int rngtypid)
     :rngsubtype (int rngsubtype)
     :rngmultitypid (int rngmultitypid)
     :rngcollation (int rngcollation)
     :rngsubopc (int rngsubopc)
     :rngcanonical rngcanonical
     :rngsubdiff rngsubdiff}))

(defn- column-pg-type
  ^PgType [^VectorType vec-type]
  (let [pg-type (PgType/fromVectorType vec-type)]
    (cond
      (identical? pg-type PgType/PG_DEFAULT) PgType/PG_JSON
      (identical? pg-type PgType/PG_NULL) PgType/PG_TEXT
      :else pg-type)))

;; Postgres's numeric_precision for the fixed-width numeric types, by oid; both radix 2.
(def ^:private numeric-precision-by-oid
  {21 16, 23 32, 20 64, 700 24, 701 53})

(def ^:private int-oids #{21 23 20})

(defn columns [db-name col-rows]
  (for [{:keys [^TableRef table, ^VectorType vec-type, idx], col-name :name} col-rows
        :let [pg-type (column-pg-type vec-type)
              oid (.getOid pg-type)
              precision (numeric-precision-by-oid oid)]]
    {:table-catalog db-name
     :table-name (.getTableName table)
     :table-schema (.getSchemaName table)
     :column-name (.denormalize ^IKeyFn (identity #xt/key-fn :snake-case-string) (str col-name))
     :data-type (.getDataType pg-type)
     :xt-type (pr-str (st/render-type vec-type))
     :udt-schema "pg_catalog"
     :udt-name (.getTypname pg-type)
     :ordinal-position (int idx)
     :column-default nil
     :is-nullable (if (types/nullable-vec-type? vec-type) "YES" "NO")
     :is-identity "NO"
     :is-generated "NEVER"
     :numeric-precision (some-> precision int)
     :numeric-precision-radix (when precision (int 2))
     :numeric-scale (when (int-oids oid) (int 0))}))

(defn pg-attribute [oid-by-table col-rows]
  (for [{:keys [idx table name ^VectorType vec-type]} col-rows
        :let [pg-type (column-pg-type vec-type)]]
    {:attrelid (table-oid (get oid-by-table table) table)
     :attname (.denormalize ^IKeyFn (identity #xt/key-fn :snake-case-string) (str name))
     :atttypid (.getOid pg-type)
     :attlen (int (or (.getTyplen pg-type) -1))
     :attnum (int idx)
     :attisdropped false
     :attnotnull false
     :atttypmod (int -1)
     :attidentity ""
     :attgenerated ""
     :attcompression ""}))

(defn pg-namespace []
  (for [{:keys [oid schema-name nspowner]} pg-namespaces]
    {:oid oid
     :nspname schema-name
     :nspowner nspowner
     :nspacl nil}))

(def pg-ams
  [{:oid 2, :amname "heap", :amhandler "heap_tableam_handler", :amtype "t"}
   {:oid 403, :amname "btree", :amhandler "bthandler", :amtype "i"}
   {:oid 405, :amname "hash", :amhandler "hashhandler", :amtype "i"}])

(defn pg-am []
  (for [{:keys [oid amname amhandler amtype]} pg-ams]
    {:oid (int oid), :amname amname, :amhandler amhandler, :amtype amtype}))

(do ; to eval them both
  (def procs
    {'pg_catalog/array_in {:oid (name->oid "array_in")
                           :proname "array_in"
                           :pronamespace (name->oid "pg_catalog")}})

  (def oid->proc
    (into {} (map (juxt (comp :oid val) key) procs))))

(defn pg-proc []
  (for [{:keys [oid proname pronamespace]} (vals procs)]
    {:oid oid, :proname proname, :pronamespace pronamespace}))

(defn pg-database [db-names]
  (for [db-name db-names]
    {:oid (name->oid db-name)
     :datname db-name
     :datallowconn true
     :datistemplate false
     :datcollate "C"}))

(defn pg-stat-user-tables [oid-by-table table-refs]
  (for [^TableRef table table-refs]
    {:relid (table-oid (get oid-by-table table) table)
     :relname (.getTableName table)
     :schemaname (.getSchemaName table)
     :n-live-tup 0}))

(defn pg-settings []
  (for [[setting-name setting] {"max_index_keys" "32"}]
    {:name setting-name
     :setting setting}))

(defn pg-user [^Authenticator$Factory authn]
  ;; Read-only view of the configured users.
  ;; `passwd` is NULL — Postgres redacts stored credentials from pg_user too, and the
  ;; authenticator holds the hashes in config, not here.
  (for [username (.knownUsers authn)]
    {:usename username, :usesuper (.isSuperuser authn username), :passwd nil}))

(defn pg-roles [^Authenticator$Factory authn ^IQuerySource query-source ^IQuerySource$QueryCatalog db-cat]
  ;; Users (which can log in) and granted roles (which can't) share pg_roles, as in Postgres. A
  ;; membership user needn't be a configured user (e.g. an OIDC subject), but still gets a row so
  ;; pg_auth_members joins resolve. One memberships snapshot feeds both halves, so a concurrent
  ;; GRANT can't yield a role row whose member user is missing from the same scan.
  (let [memberships (RoleMembership/scanMemberships query-source db-cat)
        member-users (into #{} (map first) memberships)
        login-users (into (set (.knownUsers authn)) member-users)
        granted-roles (into #{} (map second) memberships)]
    (concat (for [username (sort login-users)]
              {:oid (name->oid username), :rolname username,
               :rolsuper (.isSuperuser authn username), :rolcanlogin true})
            ;; a granted role that is also a login user gets a single (login) row, as in Postgres'
            ;; shared role/user namespace — otherwise the two rows share an oid and the
            ;; pg_auth_members join resolves a membership to both.
            (for [role (sort (remove login-users granted-roles))]
              {:oid (name->oid role), :rolname role, :rolsuper false, :rolcanlogin false}))))

(defn pg-auth-members [^IQuerySource query-source ^IQuerySource$QueryCatalog db-cat]
  ;; Membership at the node watermark; for as-of-system-time history query xt.role_membership directly.
  (for [[user role] (RoleMembership/scanMemberships query-source db-cat)]
    {:roleid (name->oid role), :member (name->oid user), :grantor nil, :admin-option false}))

(defn trie-stats [^TrieCatalog$State trie-cat-state]
  (for [^TableRef table (.getTables trie-cat-state)
        :let [trie-state (.tableState trie-cat-state table)]
        {:keys [trie-key level recency state data-file-size trie-metadata]} (trie-cat/all-tries trie-state)
        :let [{:keys [row-count] :as trie-meta} (some-> trie-metadata trie-cat/<-trie-metadata)]]
    {:schema-name (.getSchemaName table), :table-name (.getTableName table)
     :trie-key trie-key, :level (int level), :recency recency, :data-file-size data-file-size
     :trie-state (name state), :row-count row-count, :temporal-metadata (some-> trie-meta (dissoc :row-count))}))

(defn live-tables [^Snapshot snap]
  (for [^TableRef table (.getTables snap)]
    {:schema-name (.getSchemaName table)
     :table-name (.getTableName table)
     :row-count (long (transduce (map (fn [^TableSnapshot ts]
                                        (.getRowCount (.getRelation ts))))
                                 + 0
                                 (.table snap table)))}))

(defn live-columns [^Snapshot snap]
  (for [^TableRef table (.getTables snap)
        ^TableSnapshot ts (.table snap table)
        [col-name col-type] (.getTypes ts)]
    {:schema-name (.getSchemaName table)
     :table-name (.getTableName table)
     :col-name col-name
     :col-type (pr-str (st/render-type col-type))}))

(defn metrics-timers [^MeterRegistry reg]
  (->> (.getMeters reg)
       (filter #(instance? Timer %))
       (mapv (fn [^Timer timer]
               (let [snapshot (.takeSnapshot timer)
                     id (.getId timer)]
                 (into {:name (.getName id)
                        :tags (->> (.getTags id)
                                   (into {} (map (juxt #(.getKey ^Tag %) #(.getValue ^Tag %)))))
                        :count (.count snapshot)
                        :mean-time (Duration/ofNanos (.mean snapshot))
                        :max-time (Duration/ofNanos (.max snapshot))}
                       (keep (fn [^ValueAtPercentile pv]
                               (case (.percentile pv)
                                 0.75 [:p75-time (Duration/ofNanos (.value pv))]
                                 0.95 [:p95-time (Duration/ofNanos (.value pv))]
                                 0.99 [:p99-time (Duration/ofNanos (.value pv))]
                                 0.999 [:p999-time (Duration/ofNanos (.value pv))]
                                 nil)))
                       (.percentileValues snapshot)))))))

(defn metrics-gauges [^MeterRegistry reg]
  (->> (.getMeters reg)
       (filter #(instance? Gauge %))
       (mapv (fn [^Gauge gauge]
               (let [id (.getId gauge)]
                 {:name (.getName id)
                  :tags (->> (.getTags id)
                             (into {} (map (juxt #(.getKey ^Tag %) #(.getValue ^Tag %)))))
                  :value (.value gauge)})))))

(defn metrics-counters [^MeterRegistry reg]
  (->> (.getMeters reg)
       (filter #(instance? Counter %))
       (mapv (fn [^Counter counter]
               (let [id (.getId counter)]
                 {:name (.getName id)
                  :tags (->> (.getTags id)
                             (into {} (map (juxt #(.getKey ^Tag %) #(.getValue ^Tag %)))))
                  :count (.count counter)})))))

(deftype InformationSchemaCursor [^:unsynchronized-mutable ^RelationReader out-rel-view,
                                  ^:unsynchronized-mutable out-rel]
  ICursor
  (getCursorType [_] "information-schema")
  (getChildCursors [_] [])

  (tryAdvance [this c]
    (boolean
     (when-let [^RelationReader out-rel-view (.out-rel-view this)]
       (try
         (set! (.out-rel-view this) nil)
         (set! (.out-rel this) nil)
         (.accept c out-rel-view)
         true
         (finally
           (util/close out-rel))))))

  (close [_]
    (some-> out-rel util/close)))

(defprotocol InfoSchema
  (->cursor [info-schema allocator db db-cat query-source snapshot derived-table-schema
             table col-names col-preds
             schema params]))

(defn ->info-schema [_allocator metrics-registry ^Authenticator$Factory authn]
  (reify InfoSchema
    (->cursor [_ allocator db db-cat query-source snap derived-table-schema
               table col-names col-preds
               schema params]
      ;; TODO should use the schema passed to it
      (let [^IQuerySource$QueryDatabase db db
            ^IQuerySource$QueryCatalog db-cat db-cat
            db-state (.getQueryState db)
            db-name (.getName db)
            trie-catalog (.getTrieCatalog db-state)

            ;; Same key set `schema-info` has, without deriving a single type: `allColumnTypes` is
            ;; `tableInfo.keys.associateWith { … }`, so their key sets are equal by construction.
            table-refs (into (set (keys (.getTableInfo ^Snapshot snap)))
                             (map table/->ref)
                             (keys meta-table-schemas))

            oid-by-table (->> (.getEntries (.getTableCatSnap ^Snapshot snap))
                              (into {} (map (juxt #(.getTable ^TableEntry %) #(.getOid ^TableEntry %)))))

            ;; delayed: only `columns` and `pg_attribute` need types, and this is bound ahead of the
            ;; dispatch — eagerly, the other 32 tables would each derive every column of every table.
            ;; Values stay as the Kotlin maps `allColumnTypes` returns; every consumer reads them as
            ;; entry seqs, and only the outer map has to be Clojure for `merge` to take a `conj`.
            schema-info (delay (-> (into {} (.getAllColumnTypes ^Snapshot snap))
                                   (merge meta-table-schemas)
                                   (update-keys table/->ref)))]

        (util/with-close-on-catch [out-rel (Relation. ^BufferAllocator allocator
                                                      ^Map (update-keys derived-table-schema str))]

          (.writeRows out-rel (->> (case (table/ref->schema+table table)
                                     information_schema/tables (tables db-name table-refs)
                                     information_schema/columns (columns db-name (schema-info->col-rows @schema-info))
                                     information_schema/schemata (schemas db-name)
                                     information_schema/table_constraints nil
                                     information_schema/key_column_usage nil
                                     information_schema/constraint_column_usage nil
                                     pg_catalog/pg_tables (pg-tables table-refs)
                                     pg_catalog/pg_type (pg-type)
                                     pg_catalog/pg_class (pg-class oid-by-table table-refs)
                                     pg_catalog/pg_description nil
                                     pg_catalog/pg_views nil
                                     pg_catalog/pg_matviews nil
                                     pg_catalog/pg_attribute (pg-attribute oid-by-table (schema-info->col-rows @schema-info))
                                     pg_catalog/pg_namespace (pg-namespace)
                                     pg_catalog/pg_proc (pg-proc)
                                     pg_catalog/pg_database (pg-database (.getDatabaseNames db-cat))
                                     pg_catalog/pg_stat_user_tables (pg-stat-user-tables oid-by-table table-refs)
                                     pg_catalog/pg_settings (pg-settings)
                                     pg_catalog/pg_range (pg-range)
                                     pg_catalog/pg_am (pg-am)
                                     pg_catalog/pg_enum nil
                                     pg_catalog/pg_constraint nil
                                     pg_catalog/pg_policy nil
                                     pg_catalog/pg_statistic_ext nil
                                     pg_catalog/pg_inherits nil
                                     pg_catalog/pg_publication nil
                                     pg_catalog/pg_publication_namespace nil
                                     pg_catalog/pg_publication_rel nil
                                     pg_catalog/pg_extension nil
                                     pg_catalog/pg_attrdef nil
                                     pg_catalog/pg_sequence nil
                                     pg_catalog/pg_collation nil
                                     pg_catalog/pg_opclass nil
                                     pg_catalog/pg_index nil
                                     pg_catalog/pg_user (pg-user authn)
                                     pg_catalog/pg_roles (pg-roles authn query-source db-cat)
                                     pg_catalog/pg_auth_members (pg-auth-members query-source db-cat)
                                     pg_catalog/pg_depend nil
                                     xt/trie_stats (trie-stats (.getState trie-catalog))
                                     xt/live_tables (live-tables snap)
                                     xt/live_columns (live-columns snap)
                                     xt/metrics_timers (metrics-timers metrics-registry)
                                     xt/metrics_gauges (metrics-gauges metrics-registry)
                                     xt/metrics_counters (metrics-counters metrics-registry)
                                     (throw (UnsupportedOperationException. (str "Information Schema table does not exist: " table))))
                                   (map (ints->oids derived-table-schema))
                                   (into-array java.util.Map)))

          ;;TODO reuse relation selector code from trie cursor
          (InformationSchemaCursor. (util/with-open [col-preds (util/safe-update-vals col-preds #(.open ^SelectionSpec$Factory % allocator schema params))]
                                      (reduce (fn [^RelationReader rel ^SelectionSpec col-pred]
                                                (.select rel (.toSelection (.select col-pred rel))))
                                              (-> out-rel
                                                  (vr/select-cols (set col-names))
                                                  (vr/with-absent-cols allocator col-names))
                                              (vals col-preds)))
                                    out-rel))))))

