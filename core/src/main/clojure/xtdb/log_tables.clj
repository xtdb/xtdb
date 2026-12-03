(ns xtdb.log-tables
  (:require [clojure.tools.logging :as log]
            [xtdb.error :as err]
            [xtdb.expression :as expr]
            [xtdb.expression.constraints :as constraints]
            [xtdb.table :as table]
            [xtdb.types :as types]
            [xtdb.util :as util]
            [xtdb.vector.reader :as vr])
  (:import (java.util Base64 Map)
           (org.apache.arrow.memory BufferAllocator)
           (xtdb.api ICursor)
           (xtdb.api.log Log Log$Record SourceMessage SourceMessage$Tx
                         SourceMessage$FlushBlock SourceMessage$TriesAdded
                         SourceMessage$AttachDatabase SourceMessage$DetachDatabase
                         SourceMessage$LegacyTx
                         ReplicaMessage ReplicaMessage$ResolvedTx
                         ReplicaMessage$TriesAdded ReplicaMessage$BlockBoundary
                         ReplicaMessage$BlockUploaded ReplicaMessage$NoOp
                         ReplicaMessage$TriesDeleted ReplicaMessage$OversizedMessage)
           (xtdb.arrow Relation RelationReader VectorReader)
           (xtdb.database Database)
           (xtdb.log.proto TrieDetails)
           (xtdb.operator SelectionSpec SelectionSpec$Factory)
           (xtdb.api TableRef)))

(set! *unchecked-math* :warn-on-boxed)

(defn- map->vec-types [m]
  (update-vals m types/->type))

(def log-tables
  (-> '{xt/source_log_msgs {msg_id :i64, log_offset :i64,
                            log_timestamp [:timestamp-tz :micro "UTC"],
                            msg_type :utf8, msg :utf8, tx_ops [:? :utf8]}
        xt/replica_log_msgs {msg_id :i64, log_offset :i64,
                             log_timestamp [:timestamp-tz :micro "UTC"],
                             term_id :i64, term_seq [:? :i64],
                             msg_type :utf8, msg :utf8}}
      (update-vals map->vec-types)))

(defn log-table
  "Returns the table schema if this is a log table, nil otherwise."
  [table-ref]
  (get log-tables (table/ref->schema+table table-ref)))

(defn- source-msg-type ^String [^SourceMessage msg]
  (condp instance? msg
    SourceMessage$Tx "tx"
    SourceMessage$FlushBlock "flush-block"
    SourceMessage$TriesAdded "tries-added"
    SourceMessage$AttachDatabase "attach-database"
    SourceMessage$DetachDatabase "detach-database"
    SourceMessage$LegacyTx "legacy-tx"
    "unknown"))

(defn- trie-details->edn [tries]
  (mapv (fn [^TrieDetails td]
          {:table-name (.getTableName td)
           :trie-key (.getTrieKey td)
           :data-file-size (.getDataFileSize td)})
        tries))

(defn- source-msg->edn [^SourceMessage msg]
  (pr-str
   (condp instance? msg
     SourceMessage$Tx
     (let [^SourceMessage$Tx tx msg]
       {:type :tx
        :default-tz (str (.getDefaultTz tx))
        :user (.getUser tx)
        :system-time (.getSystemTime tx)})

     SourceMessage$FlushBlock
     {:type :flush-block
      :expected-block-idx (.getExpectedBlockIdx ^SourceMessage$FlushBlock msg)}

     SourceMessage$TriesAdded
     (let [^SourceMessage$TriesAdded m msg]
       {:type :tries-added
        :storage-version (.getStorageVersion m)
        :storage-epoch (.getStorageEpoch m)
        :tries (trie-details->edn (.getTries m))})

     SourceMessage$AttachDatabase
     (let [^SourceMessage$AttachDatabase m msg]
       {:type :attach-database
        :db-name (.getDbName m)
        :config (str (.getConfig m))})

     SourceMessage$DetachDatabase
     {:type :detach-database
      :db-name (.getDbName ^SourceMessage$DetachDatabase msg)}

     SourceMessage$LegacyTx
     {:type :legacy-tx}

     {:type :unknown})))

(defn- decode-tx-ops
  "Decodes Arrow-encoded tx-ops bytes into an EDN string."
  [^BufferAllocator allocator ^bytes tx-ops-bytes]
  (when tx-ops-bytes
    (try
      (with-open [rel (Relation/openFromArrowStream allocator tx-ops-bytes)]
        (pr-str (util/->clj (.getAsMaps rel))))
      (catch Exception e
        (log/warn e "Failed to decode tx-ops from source log message")
        "<error decoding tx-ops>"))))

(defn- token->edn [^bytes token]
  (some->> token (.encodeToString (Base64/getEncoder))))

(defn- replica-msg->edn [^ReplicaMessage msg]
  (condp instance? msg
    ReplicaMessage$ResolvedTx
    (let [^ReplicaMessage$ResolvedTx m msg]
      (cond-> {:type :resolved-tx
               :tx-id (.getTxId m)
               :system-time (.getSystemTime m)
               :committed (.getCommitted m)
               :error (some-> (.getError m) str)
               :table-names (vec (keys (.getTableData m)))
               :external-source-token (token->edn (.getExternalSourceToken m))
               :src-msg-id (.getSrcMsgId m)}
        (.getDbOp m) (assoc :db-op (let [op (.getDbOp m)]
                                     (condp instance? op
                                       xtdb.api.log.DbOp$Attach
                                       {:op :attach
                                        :db-name (.getDbName ^xtdb.api.log.DbOp$Attach op)}
                                       xtdb.api.log.DbOp$Detach
                                       {:op :detach
                                        :db-name (.getDbName ^xtdb.api.log.DbOp$Detach op)})))))

    ReplicaMessage$TriesAdded
    (let [^ReplicaMessage$TriesAdded m msg]
      {:type :tries-added
       :storage-version (.getStorageVersion m)
       :storage-epoch (.getStorageEpoch m)
       :source-msg-id (.getSourceMsgId m)
       :tries (trie-details->edn (.getTries m))})

    ReplicaMessage$BlockBoundary
    (let [^ReplicaMessage$BlockBoundary m msg]
      {:type :block-boundary
       :block-index (.getBlockIndex m)
       :latest-processed-msg-id (.getLatestProcessedMsgId m)
       :external-source-token (token->edn (.getExternalSourceToken m))})

    ReplicaMessage$BlockUploaded
    (let [^ReplicaMessage$BlockUploaded m msg]
      {:type :block-uploaded
       :block-index (.getBlockIndex m)
       :latest-processed-msg-id (.getLatestProcessedMsgId m)
       :storage-version (.getStorageVersion m)
       :storage-epoch (.getStorageEpoch m)
       :tries (trie-details->edn (.getTries m))
       :external-source-token (token->edn (.getExternalSourceToken m))})

    ReplicaMessage$NoOp
    {:type :no-op
     :src-msg-id (.getSrcMsgId ^ReplicaMessage$NoOp msg)}

    ReplicaMessage$TriesDeleted
    (let [^ReplicaMessage$TriesDeleted m msg]
      {:type :tries-deleted
       :table-name (.getTableName m)
       :trie-keys (vec (sort (.getTrieKeys m)))})

    ReplicaMessage$OversizedMessage
    (let [^ReplicaMessage$OversizedMessage m msg]
      {:type :oversized-message
       :storage-version (.getStorageVersion m)
       :storage-epoch (.getStorageEpoch m)
       :block-index (.getBlockIndex m)
       :payload-id (.getPayloadId m)})

    {:type :unknown}))

(def ^:private ^:const batch-size 1024)

(defn- take-batch
  "Takes up to `n` elements from an Iterator, returning a vector."
  [^java.util.Iterator iter ^long n]
  (loop [acc (transient []), i 0]
    (if (and (< i n) (.hasNext iter))
      (recur (conj! acc (.next iter)) (inc i))
      (persistent! acc))))

(defn- records->rows [records source? decode-tx-ops? allocator]
  (if source?
    (mapv (fn [^Log$Record rec]
            (let [msg (.getMessage rec)]
              {"msg_id" (.getMsgId rec)
               "log_offset" (.getLogOffset rec)
               "log_timestamp" (.getLogTimestamp rec)
               "msg_type" (source-msg-type msg)
               "msg" (source-msg->edn msg)
               "tx_ops" (when (and decode-tx-ops? (instance? SourceMessage$Tx msg))
                          (decode-tx-ops allocator (.toByteArray (.getTxOps ^SourceMessage$Tx msg))))}))
          records)
    (mapv (fn [^Log$Record rec]
            (let [^ReplicaMessage msg (.getMessage rec)
                  edn (replica-msg->edn msg)]
              {"msg_id" (.getMsgId rec)
               "log_offset" (.getLogOffset rec)
               "log_timestamp" (.getLogTimestamp rec)
               "term_id" (.getTermId msg)
               "term_seq" (.getTermSeq msg)
               "msg_type" (name (:type edn))
               "msg" (pr-str edn)}))
          records)))

(defn- emit-batch
  "Writes a batch of row maps into a Relation, applies col-preds, and yields to the consumer."
  [^BufferAllocator allocator derived-table-schema col-names col-preds rows c]
  (util/with-open [out-rel (Relation. allocator ^Map (update-keys derived-table-schema str))]
    (.writeRows out-rel (into-array java.util.Map rows))
    (let [out-rel-view (reduce (fn [^RelationReader rel ^SelectionSpec col-pred]
                                 (.select rel (.toSelection (.select col-pred rel))))
                               (-> out-rel
                                   (vr/select-cols (set col-names))
                                   (vr/with-absent-cols allocator col-names))
                               (vals col-preds))]
      (.accept c out-rel-view))))

(defn ->cursor
  "Creates a streaming cursor for log table queries.
  Pulls records from the log in batches of ~1024, converting each batch to a Relation."
  [^Database db ^BufferAllocator allocator ^TableRef table
   col-names col-preds selects schema args]
  (let [table-sym (table/ref->schema+table table)
        source? (= 'xt/source_log_msgs table-sym)
        ^Log log (if source? (.getSourceLog db) (.getReplicaLog db))
        derived-table-schema (log-table table)
        env {:var-types derived-table-schema
             :param-types (if args (expr/->param-types args) {})}
        bounds (when-let [msg-id-form (get selects "msg_id")]
                 (constraints/extract-range msg-id-form env args))]

    (when-not bounds
      (throw (err/incorrect :xtdb/missing-log-bounds
                            "Queries on log tables require msg_id bounds (e.g. WHERE msg_id = N or WHERE msg_id BETWEEN x AND y)")))

    (let [{[lower-op lower-val] :lower, [upper-op upper-val] :upper} bounds
          from-msg-id (long (let [v (long lower-val)]
                              (case lower-op :>= v, :> (inc v))))
          to-msg-id (long (let [v (long upper-val)]
                            (case upper-op :<= (inc v), :< v)))
          record-seq (.readRecords log 0 from-msg-id to-msg-id)
          record-iter (.iterator record-seq)
          decode-tx-ops? (and source? (contains? col-names "tx_ops"))
          col-preds (util/safe-update-vals col-preds #(.open ^SelectionSpec$Factory % allocator schema args))]

      (reify ICursor
        (getCursorType [_] "log-table")
        (getChildCursors [_] [])
        (tryAdvance [_ c]
          (boolean
           (when (.hasNext record-iter)
             (let [batch (take-batch record-iter batch-size)
                   rows (records->rows batch source? decode-tx-ops? allocator)]
               (emit-batch allocator derived-table-schema col-names col-preds rows c)
               true))))
        (close [_] (util/close col-preds))))))
