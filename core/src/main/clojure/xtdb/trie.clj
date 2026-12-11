(ns xtdb.trie
  (:require [xtdb.table :as table]
            [xtdb.time :as time]
            [xtdb.util :as util])
  (:import com.carrotsearch.hppc.ByteArrayList
           (java.nio.file Path)
           (java.time LocalDate)
           (xtdb.log.proto TrieDetails TrieMetadata TrieState)
           (xtdb.trie MemoryHashTrie MemoryHashTrie$Branch MemoryHashTrie$Leaf MemoryHashTrie$Node Trie Trie$Key)))

(defn ->trie-details ^TrieDetails
  ([table {:keys [trie-key, ^long data-file-size, ^TrieMetadata trie-metadata state garbage-as-of]}]
   (-> (TrieDetails/newBuilder)
       (.setTableName (str (table/ref->schema+table table)))
       (.setTrieKey trie-key)
       (.setDataFileSize data-file-size)
       (cond-> trie-metadata (.setTrieMetadata trie-metadata))
       (cond-> state (.setTrieState (case state
                                      :live TrieState/LIVE
                                      :nascent TrieState/NASCENT
                                      :garbage TrieState/GARBAGE)))
       (cond-> garbage-as-of (.setGarbageAsOf (time/instant->micros garbage-as-of)))
       (.build)))
  ([table, trie-key, data-file-size]
   (->trie-details table trie-key data-file-size nil))
  ([table, trie-key, data-file-size, ^TrieMetadata trie-metadata]
   (->trie-details table trie-key data-file-size trie-metadata nil))
  ([table, trie-key, data-file-size, ^TrieMetadata trie-metadata state]
   (->trie-details table {:trie-key trie-key
                          :data-file-size data-file-size
                          :trie-metadata trie-metadata
                          :state state})))

(defn ->table-block-trie-details ^TrieDetails
  ;; In-block companion to ->trie-details. Builds a TrieDetails without table_name,
  ;; since inside a block the table is already fixed by the file path. Saves the
  ;; per-trie name bytes on garbage-heavy tables — see #5512.
  [{:keys [trie-key, ^long data-file-size, ^TrieMetadata trie-metadata state garbage-as-of]}]
  (-> (TrieDetails/newBuilder)
      (.setTrieKey trie-key)
      (.setDataFileSize data-file-size)
      (cond-> trie-metadata (.setTrieMetadata trie-metadata))
      (cond-> state (.setTrieState (case state
                                     :live TrieState/LIVE
                                     :nascent TrieState/NASCENT
                                     :garbage TrieState/GARBAGE)))
      (cond-> garbage-as-of (.setGarbageAsOf (time/instant->micros garbage-as-of)))
      (.build)))

(declare parse-trie-key)

(defn <-trie-details [^TrieDetails trie-details]
  (merge
   {:live (), :garbage ()}
   (cond-> {:table-name (.getTableName trie-details)
            :data-file-size (.getDataFileSize trie-details)}

     (.hasTrieMetadata trie-details)
     ;; temporarily (remove after 2.2): clear existing IID blooms (#5355)
     (assoc :trie-metadata (-> (.getTrieMetadata trie-details) .toBuilder .clearIidBloom .build))

     (.hasTrieState trie-details)
     (assoc :state (condp = (.getTrieState trie-details)
                     TrieState/LIVE :live
                     TrieState/NASCENT :nascent
                     TrieState/GARBAGE :garbage))

     (.hasGarbageAsOf trie-details)
     (assoc :garbage-as-of (time/micros->instant (.getGarbageAsOf trie-details))))
   (parse-trie-key (.getTrieKey trie-details))))

(defn ->trie-key [^long level, ^LocalDate recency, ^bytes part, ^long block-idx]
  (str (Trie$Key. level recency (some-> part ByteArrayList/from) block-idx)))

(defn ->l0-trie-key ^java.lang.String [^long block-idx]
  (->trie-key 0 nil nil block-idx))

(defn ->l1-trie-key ^java.lang.String [^LocalDate recency, ^long block-idx]
  (->trie-key 1 recency nil block-idx))

(defn parse-trie-key [trie-key]
  (try
    (let [k (Trie/parseKey trie-key)]
      {:trie-key trie-key
       :level (.getLevel k)
       :recency (.getRecency k)
       :part (or (some-> (.getPart k) (.toArray) vec) [])
       :block-idx (.getBlockIndex k)})
    (catch IllegalArgumentException _)
    (catch IllegalStateException _)))

(defn ->live-trie ^MemoryHashTrie [log-limit page-limit iid-rdr]
  (-> (doto (MemoryHashTrie/builder iid-rdr)
        (.setLogLimit log-limit)
        (.setPageLimit page-limit))
      (.build)))

(defn- <-MemoryHashTrieNode [^MemoryHashTrie$Node node]
  (when node
    (condp instance? node
      MemoryHashTrie$Leaf
      [:leaf (vec (.getData ^MemoryHashTrie$Leaf node))]

      MemoryHashTrie$Branch
      (into [:branch] (map <-MemoryHashTrieNode) (.getHashChildren ^MemoryHashTrie$Branch node)))))

(defn <-MemoryHashTrie [^MemoryHashTrie trie]
  {:log-limit (.getLogLimit trie)
   :page-limit (.getPageLimit trie)
   :tree (<-MemoryHashTrieNode (.getRootNode trie))})
