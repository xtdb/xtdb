(ns xtdb.bench.scan-perf
  (:require [clojure.string :as str]
            [clojure.tools.logging :as log]
            [hugsql.core :as hugsql]
            [taoensso.tufte :as tufte :refer [p]]
            [xtdb.api :as xt]
            [xtdb.bench :as b]
            [xtdb.compactor :as c]
            [xtdb.datasets.scan-items :as scan-items]
            [xtdb.error :as err]
            [xtdb.hugsql :as xt-hugsql]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import (java.time Duration)))

(defn- get-conn ^java.sql.Connection [^xtdb.api.DataSource node]
  (.build (.createConnectionBuilder node)))

(hugsql/def-sqlvec-fns "xtdb/bench/scan_perf.sql" xt-hugsql/quoted-identifiers)

(defn- in-query [col vals]
  (item-ids-in-sqlvec {:col col, :vals vals}))

(defn- or-query [col n vals]
  (into (item-ids-or-sqlvec {:predicate [(str/join " OR " (repeat n (first (col-equals {:col col}))))]}) vals))

(defn- query-fn
  "Takes the query already rendered, so that the rendering stays out of the measurement."
  [query]
  #(xt/q % query))

(defn get-distributed-items
  "Fetch 1000 spread and 1000 clustered items for scan benchmarking."
  [conn]
  (let [n 1000
        cnt (:cnt (first (xt/q conn ["SELECT count(*) as cnt FROM items"])))
        step (max (quot cnt n) 1)
        mid (quot cnt 2)

        cols ["_id" "item$content_key" "item$lang" "item$length" "item$published_at" "item$author_name"]

        spread-1000 (vec (xt/q conn (conj (spread-items-sqlvec {:cols cols}) step n)))

        clustered-1000 (vec (xt/q conn (conj (clustered-items-sqlvec {:cols cols}) mid (+ mid n -1))))]
    {:spread-10 (vec (take-nth 100 spread-1000))
     :spread-100 (vec (take-nth 10 spread-1000))
     :spread-1000 spread-1000
     :clustered-10 (vec (take 10 clustered-1000))
     :clustered-100 (vec (take 100 clustered-1000))
     :clustered-1000 clustered-1000
     :langs (vec (distinct (map :item/lang spread-1000)))}))

(defn scan-items-point-benchmark-queries
  "Individual point lookups at each 10% position in the index."
  [{:keys [spread-10]}]
  (for [[i {id :xt/id}] (map-indexed vector spread-10)]
    {:id (keyword (str "scan-p" (* i 10)))
     :expected-rows 1
     :f #(xt/q % ["SELECT _id FROM items WHERE _id = ?" id])}))

(defn scan-items-set-benchmark-queries
  [{:keys [spread-10 spread-100 spread-1000 clustered-10 clustered-100 clustered-1000]}]
  (let [ids #(mapv :xt/id %)]
    [{:id :scan-spread-in-10
      :expected-rows (count spread-10)
      :f (query-fn (in-query "_id" (ids spread-10)))}
     {:id :scan-clustered-in-10
      :expected-rows (count clustered-10)
      :f (query-fn (in-query "_id" (ids clustered-10)))}
     {:id :scan-spread-or-10
      :expected-rows (count spread-10)
      :f (query-fn (or-query "_id" 10 (ids spread-10)))}
     {:id :scan-clustered-or-10
      :expected-rows (count clustered-10)
      :f (query-fn (or-query "_id" 10 (ids clustered-10)))}

     {:id :scan-spread-in-100
      :expected-rows (count spread-100)
      :f (query-fn (in-query "_id" (ids spread-100)))}
     {:id :scan-clustered-in-100
      :expected-rows (count clustered-100)
      :f (query-fn (in-query "_id" (ids clustered-100)))}

     {:id :scan-spread-in-1000
      :expected-rows (count spread-1000)
      :f (query-fn (in-query "_id" (ids spread-1000)))}
     {:id :scan-clustered-in-1000
      :expected-rows (count clustered-1000)
      :f (query-fn (in-query "_id" (ids clustered-1000)))}]))

(defn scan-items-by-content-key-queries
  [{:keys [spread-10 spread-100 spread-1000 clustered-10 clustered-100 clustered-1000]}]
  (let [ckeys #(mapv :item/content-key %)]
    ;; content_key is a random uuid per item, so an IN over n of them matches n rows just as an _id IN does
    [{:id :content-key-spread-in-10
      :expected-rows (count spread-10)
      :f (query-fn (in-query "item$content_key" (ckeys spread-10)))}
     {:id :content-key-clustered-in-10
      :expected-rows (count clustered-10)
      :f (query-fn (in-query "item$content_key" (ckeys clustered-10)))}
     {:id :content-key-spread-or-10
      :expected-rows (count spread-10)
      :f (query-fn (or-query "item$content_key" 10 (ckeys spread-10)))}
     {:id :content-key-clustered-or-10
      :expected-rows (count clustered-10)
      :f (query-fn (or-query "item$content_key" 10 (ckeys clustered-10)))}

     {:id :content-key-spread-in-100
      :expected-rows (count spread-100)
      :f (query-fn (in-query "item$content_key" (ckeys spread-100)))}
     {:id :content-key-clustered-in-100
      :expected-rows (count clustered-100)
      :f (query-fn (in-query "item$content_key" (ckeys clustered-100)))}

     {:id :content-key-spread-in-1000
      :expected-rows (count spread-1000)
      :f (query-fn (in-query "item$content_key" (ckeys spread-1000)))}
     {:id :content-key-clustered-in-1000
      :expected-rows (count clustered-1000)
      :f (query-fn (in-query "item$content_key" (ckeys clustered-1000)))}]))

(defn scan-items-filter-queries
  "Selective filter queries across different types and selectivities.
   Targets ~0.05-12% selectivity so results reflect actual filter/pushdown behaviour
   rather than full table scan I/O."
  [{:keys [spread-1000 langs]}]
  (let [lengths (sort (mapv :item/length spread-1000))
        n-samples (count lengths)
        ;; Pick a length value at the 99th percentile for a narrow BETWEEN (~1%)
        len-p99 (nth lengths (int (* 0.99 n-samples)))
        len-p98 (nth lengths (int (* 0.98 n-samples)))
        len-median (nth lengths (quot n-samples 2))

        timestamps (sort (mapv :item/published-at spread-1000))
        ;; Narrow timestamp window: top ~1% of the range
        ts-p99 (nth timestamps (int (* 0.99 n-samples)))
        ts-p98 (nth timestamps (int (* 0.98 n-samples)))
        ts-median (nth timestamps (quot n-samples 2))

        ;; Pick a single lang for equality (~12.5%)
        lang-single (first langs)

        ;; Pick a single author_name for equality (~1.5%, from pool of 64)
        author-name-single (:item/author-name (first spread-1000))]

    [;; String equality — single lang (~12.5%)
     {:id :lang-eq
      :f #(xt/q % ["SELECT _id FROM items WHERE item$lang = ?" lang-single])}

     ;; String equality — single author_name (~1.5%)
     {:id :author-name-eq
      :f #(xt/q % ["SELECT _id FROM items WHERE item$author_name = ?" author-name-single])}

     ;; Integer point equality (~0.05%)
     {:id :length-eq
      :f #(xt/q % ["SELECT _id FROM items WHERE item$length = ?" len-median])}

     ;; Integer narrow range (~1%)
     {:id :length-range-1pct
      :f #(xt/q % ["SELECT _id FROM items WHERE item$length BETWEEN ? AND ?" len-p98 len-p99])}

     ;; Timestamp narrow range (~1%)
     {:id :published-range-1pct
      :f #(xt/q % ["SELECT _id FROM items WHERE item$published_at BETWEEN ? AND ?" ts-p98 ts-p99])}

     ;; Compound: string + integer (~6%)
     {:id :lang-eq-and-length-gt
      :f #(xt/q % ["SELECT _id FROM items WHERE item$lang = ? AND item$length > ?" lang-single len-median])}

     ;; Compound: string + timestamp (~0.75%)
     {:id :author-and-published-gt
      :f #(xt/q % ["SELECT _id FROM items WHERE item$author_name = ? AND item$published_at > ?" author-name-single ts-median])}

     ;; Sparse column (~0.1%)
     {:id :doc-type-not-null
      :f #(xt/q % ["SELECT _id FROM items WHERE item$doc_type IS NOT NULL"])}]))

(defn- profile-data [pstats row-counts]
  (let [rows (for [[id {:keys [n min p50 p90 p95 p99 max mean mad sum]}]
                   (get pstats :stats {})]
               {:id id :n n :rows (get row-counts id)
                :min min :p50 p50 :p90 p90 :p95 p95 :p99 p99
                :max max :mean mean :mad mad :sum sum})]
    (sort-by :sum > rows)))

(defn- check-row-counts!
  "Runs each query once and returns its row count by id, throwing where that contradicts `:expected-rows`.
   Doubles as the JIT warm-up, and MUST stay outside `tufte/profiled` so that neither the count nor the check lands in a measurement."
  [conn suite]
  (into {} (for [{:keys [id f expected-rows]} suite]
             (let [n (count (f conn))]
               (when (and expected-rows (not= expected-rows n))
                 (throw (err/fault ::unexpected-row-count
                                   (format "%s matched %d rows, expected %d — it is not querying what its id says, so timing it would measure the wrong thing" id n expected-rows)
                                   {:query id, :expected expected-rows, :actual n})))
               [id n]))))

(defn- profile [node iterations suite]
  (with-open [conn (get-conn node)]
    (let [row-counts (check-row-counts! conn suite)
          [_ pstats] (tufte/profiled
                      {}
                      (doseq [{:keys [id f]} suite
                              _ (range iterations)]
                        (p id (f conn))))]
      {:profile (profile-data @pstats row-counts)
       ;; tufte owns the stats table and can't carry a rows column, so the counts follow it —
       ;; the log is where a human reads this stage, and a count nobody sees checks nothing
       :formatted (str (tufte/format-pstats pstats)
                       \newline
                       "rows  " (str/join "  " (for [{:keys [id]} suite]
                                                 (str id "=" (get row-counts id)))))})))

(defmethod b/cli-flags :scan-perf [_]
  [["-n" "--n-items N_ITEMS" "Number of items to generate"
    :parse-fn parse-long
    :default 10000000]
   ["-t" "--id-type ID_TYPE" "ID type: uuid, string, keyword"
    :parse-fn keyword
    :default :uuid]
   b/no-load-flag
   ["-h" "--help"]])

(defmethod b/->benchmark :scan-perf [_ {:keys [n-items id-type seed no-load?]
                                         :or {n-items 10000000 id-type :uuid seed 0}}]
  (log/info {:n-items n-items :id-type id-type :seed seed :no-load? no-load?})

  {:title "Scan Perf"
   :benchmark-type :scan-perf
   :seed seed
   :parameters {:n-items n-items :id-type id-type :seed seed :no-load? no-load?}
   :->state #(do {:!state (atom {})})
   :tasks [(when-not no-load?
             {:t :do
              :stage :ingest
              :tasks [{:t :call
                       :stage :submit-docs
                       :f (fn [{:keys [node random]}]
                            (with-open [conn (get-conn node)]
                              (scan-items/load-data! conn random n-items id-type)))}
                      {:t :call
                       :stage :await-transactions
                       :f (fn [{:keys [node]}] (b/sync-node node (Duration/ofMinutes 5)))}
                      {:t :call
                       :stage :flush-block
                       :f (fn [{:keys [node]}] (tu/flush-block! node))}
                      {:t :call
                       :stage :compact
                       :f (fn [{:keys [node]}] (c/compact-all! node nil))}
                      (b/settle-stage)]})

           {:t :call
            :stage :get-query-data
            :f (fn [{:keys [node !state]}]
                 (with-open [conn (get-conn node)]
                   (swap! !state assoc :distributed-items (get-distributed-items conn))))}

           {:t :call
            :stage :profile-scan-points
            :f (fn [{:keys [node !state]}]
                 (let [{:keys [distributed-items]} @!state
                       {:keys [profile formatted]} (profile node 50 (scan-items-point-benchmark-queries distributed-items))]
                   (swap! !state update :profiles assoc :scan-points profile)
                   (println formatted)))}

           {:t :call
            :stage :profile-scan-sets
            :f (fn [{:keys [node !state]}]
                 (let [{:keys [distributed-items]} @!state
                       {:keys [profile formatted]} (profile node 50 (scan-items-set-benchmark-queries distributed-items))]
                   (swap! !state update :profiles assoc :scan-sets profile)
                   (println formatted)))}

           {:t :call
            :stage :profile-scan-content-key
            :f (fn [{:keys [node !state]}]
                 (let [{:keys [distributed-items]} @!state
                       {:keys [profile formatted]} (profile node 10 (scan-items-by-content-key-queries distributed-items))]
                   (swap! !state update :profiles assoc :scan-content-key profile)
                   (println formatted)))}

           {:t :call
            :stage :profile-scan-filters
            :f (fn [{:keys [node !state]}]
                 (let [{:keys [distributed-items]} @!state
                       {:keys [profile formatted]} (profile node 5 (scan-items-filter-queries distributed-items))]
                   (swap! !state update :profiles assoc :scan-filters profile)
                   (println formatted)))}

           {:t :call
            :stage :output-profile-data
            :f (fn [{:keys [!state] :as worker}]
                 (let [{:keys [profiles]} @!state]
                   (b/log-report worker {:profiles profiles})))}]})

(comment
  (try
    (let [random (java.util.Random. 0)
          n-items (* 10 1000 1000)
          id-type :uuid
          dir (util/->path "tmp/scan-perf")
          clear-dir (fn [^java.nio.file.Path path]
                      (when (util/path-exists path)
                        (log/info "Clearing directory" path)
                        (util/delete-dir path)))]
      (println "Clear dir")
      (clear-dir dir)
      (with-open [node (tu/->local-node {:node-dir dir
                                         :instant-src (java.time.InstantSource/system)})
                  conn (get-conn node)]
        (println "Load data")
        (scan-items/load-data! conn random n-items id-type)
        (println "Flush block")
        (b/sync-node node (Duration/ofMinutes 5))
        (tu/flush-block! node)
        (println "Compact")
        (c/compact-all! node nil)
        (println "Get Query Data")
        (let [distributed-items (get-distributed-items conn)]
          (println "Profile Point Lookups")
          (println (:formatted (profile node 50 (scan-items-point-benchmark-queries distributed-items))))
          (println "Profile Scan Sets")
          (println (:formatted (profile node 50 (scan-items-set-benchmark-queries distributed-items))))
          (println "Profile Content Key")
          (println (:formatted (profile node 10 (scan-items-by-content-key-queries distributed-items))))
          (println "Profile Filters")
          (println (:formatted (profile node 5 (scan-items-filter-queries distributed-items)))))))
    (catch Exception e
      (log/error e)))

)
