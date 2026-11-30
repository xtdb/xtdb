(ns xtdb.bench.cloud.scripts.summary
  "Summary formatting for benchmark results (table, slack, github)."
  (:require [cheshire.core :as json]
            [clojure.pprint :as pprint]
            [clojure.string :as str]
            [xtdb.bench.cloud.scripts.util :as util]))

;; Row transformation helpers

(defn tpch-stage->query-row
  [idx {:keys [stage time-taken-ms]}]
  (when-let [[_ hot-cold query-num name] (re-find #"^((?:hot|cold))-queries-q(\d+)-(.*)$" stage)]
    (let [friendly-name (util/title-case name)
          query-index (Long/parseLong query-num)
          duration-pt (util/format-duration :millis time-taken-ms)
          temp (str/capitalize hot-cold)
          q (str "Q" query-num)]
      {:query-order idx
       :query-index query-index
       :temp temp
       :q q
       :query (str temp " " q " " friendly-name)
       :query-name friendly-name
       :stage stage
       :time-taken-ms time-taken-ms
       :duration duration-pt})))

(defn tpch-summary->query-rows
  [summary]
  (let [rows (->> (:query-stages summary)
                  (map-indexed tpch-stage->query-row)
                  (remove nil?)
                  (sort-by :query-order)
                  vec)
        total-ms (reduce + (map :time-taken-ms rows))
        rows-with-percent (mapv (fn [row]
                                  (let [ms (:time-taken-ms row)
                                        pct (if (pos? total-ms)
                                              (* 100.0 (/ ms total-ms))
                                              0.0)]
                                    (-> row
                                        (assoc :percent-of-total (format "%.2f%%" pct))
                                        (dissoc :query-order :query-index))))
                                rows)]
    {:rows rows-with-percent
     :total-ms total-ms}))

(defn tpch-totals->string [{{{:keys [hot-query-time-ms cold-query-time-ms ingest-time-ms]} :stage-totals} :benchmark-summary}]
  (str/join "\n" [(util/time-line "Hot query" hot-query-time-ms)
                  (util/time-line "Cold query" cold-query-time-ms)
                  (util/time-line "Ingest" ingest-time-ms)]))

(defn yakbench-query->query-row
  [profile {:keys [id mean p50 p90 p99 n rows sum]}]
  {:query (str (name profile) "/" id)
   :mean (util/format-duration :nanos mean)
   :p50 (util/format-duration :nanos p50)
   :p90 (util/format-duration :nanos p90)
   :p99 (util/format-duration :nanos p99)
   :n n
   :rows rows
   :sum sum})

(defn yakbench-summary->query-rows
  [{:keys [profiles]}]
  (let [rows (mapcat (fn [[profile-name queries]]
                       (map (partial yakbench-query->query-row profile-name) queries))
                     profiles)
        total-nanos (reduce + 0 (keep :sum rows))
        rows-with-percent (mapv (fn [row]
                                  (let [sum-nanos (:sum row)
                                        pct (if (and sum-nanos (pos? total-nanos))
                                              (* 100.0 (/ sum-nanos total-nanos))
                                              0.0)]
                                    (assoc row :percent-of-total (format "%.2f%%" pct))))
                                rows)]
    {:rows rows-with-percent
     :total-ms (* total-nanos 1e-6)}))

(defn clickbench-stage->row
  [idx {:keys [stage time-taken-ms]}]
  {:stage-order idx
   :stage (util/title-case stage)
   :time-taken-ms time-taken-ms
   :duration (util/format-duration :millis time-taken-ms)})

(defn clickbench-stage->query-row
  [idx {:keys [stage time-taken-ms]}]
  (when-let [[_ query-num name] (re-find #"^query-q(\d+)-(.*)$" stage)]
    (let [q (str "Q" query-num)
          friendly-name (util/title-case name)
          duration-pt (util/format-duration :millis time-taken-ms)]
      {:query-order idx
       :query-index (Long/parseLong query-num)
       :q q
       :query (str q " " friendly-name)
       :query-name friendly-name
       :stage stage
       :time-taken-ms time-taken-ms
       :duration duration-pt})))

(defn clickbench-summary->query-rows
  [summary]
  (let [rows (->> (:query-stages summary)
                  (map-indexed clickbench-stage->query-row)
                  (remove nil?)
                  (sort-by :query-index)
                  vec)
        total-ms (reduce + 0 (map :time-taken-ms rows))
        rows-with-percent (mapv (fn [row]
                                  (let [ms (:time-taken-ms row)
                                        pct (if (pos? total-ms)
                                              (* 100.0 (/ ms total-ms))
                                              0.0)]
                                    (-> row
                                        (assoc :percent-of-total (format "%.2f%%" pct))
                                        (dissoc :query-order :query-index))))
                                rows)]
    {:rows rows-with-percent
     :total-ms total-ms}))

(defn ingest-tx-overhead-stage->row
  [idx {:keys [stage time-taken-ms]}]
  (when-let [[_ batch-size] (re-find #"^ingest-batch-(\d+)$" (name stage))]
    {:stage-order idx
     :batch-size (Long/parseLong batch-size)
     :stage (str "Batch " batch-size)
     :time-taken-ms time-taken-ms
     :duration (util/format-duration :millis time-taken-ms)}))

(defn clickbench-summary->stage-rows
  [summary]
  (let [rows (->> (:ingest-stages summary)
                  (map-indexed clickbench-stage->row)
                  (sort-by :stage-order)
                  vec)
        total-ms (reduce + (map :time-taken-ms rows))
        rows-with-percent (mapv (fn [row]
                                  (let [ms (:time-taken-ms row)
                                        pct (if (pos? total-ms)
                                              (* 100.0 (/ ms total-ms))
                                              0.0)]
                                    (-> row
                                        (assoc :percent-of-total (format "%.2f%%" pct))
                                        (dissoc :stage-order))))
                                rows)]
    {:rows rows-with-percent
     :total-ms total-ms}))

(defn adjusted-total-ms
  [sum-ms benchmark-total-time-ms]
  (if (and benchmark-total-time-ms
           (pos? benchmark-total-time-ms)
           (> sum-ms benchmark-total-time-ms))
    benchmark-total-time-ms
    sum-ms))

(defn ingest-tx-overhead-summary->stage-rows
  [summary]
  (let [rows (->> (:batch-stages summary)
                  (map-indexed ingest-tx-overhead-stage->row)
                  (remove nil?)
                  (sort-by :batch-size >)
                  vec)
        sum-ms (reduce + (map :time-taken-ms rows))
        total-ms (adjusted-total-ms sum-ms (:benchmark-total-time-ms summary))
        rows-with-percent (mapv (fn [row]
                                  (let [ms (:time-taken-ms row)
                                        pct (if (pos? total-ms)
                                              (* 100.0 (/ ms total-ms))
                                              0.0)]
                                    (-> row
                                        (assoc :percent-of-total (format "%.2f%%" pct))
                                        (dissoc :stage-order :batch-size))))
                                rows)]
    {:rows rows-with-percent
     :total-ms total-ms}))

(defn products-summary->stage-rows
  [summary]
  (let [rows (->> (:ingest-stages summary)
                  (map-indexed clickbench-stage->row)
                  (sort-by :stage-order)
                  vec)
        sum-ms (reduce + (map :time-taken-ms rows))
        total-ms (adjusted-total-ms sum-ms (:benchmark-total-time-ms summary))
        rows-with-percent (mapv (fn [row]
                                  (let [ms (:time-taken-ms row)
                                        pct (if (pos? total-ms)
                                              (* 100.0 (/ ms total-ms))
                                              0.0)]
                                    (-> row
                                        (assoc :percent-of-total (format "%.2f%%" pct))
                                        (dissoc :stage-order))))
                                rows)]
    {:rows rows-with-percent
     :total-ms total-ms}))

(defn patch-stage->row
  [idx {:keys [stage time-taken-ms]}]
  (let [stage-name (name stage)
        friendly-name (cond
                        (= stage-name "patch-existing-docs") "Patch Existing"
                        (= stage-name "patch-multiple-docs") "Patch Multiple"
                        (= stage-name "patch-non-existing-docs") "Patch Non-Existing"
                        :else (util/title-case stage-name))]
    {:stage-order idx
     :stage friendly-name
     :time-taken-ms time-taken-ms
     :duration (util/format-duration :millis time-taken-ms)}))

(defn patch-summary->stage-rows
  [summary]
  (let [rows (->> (:patch-stages summary)
                  (map-indexed patch-stage->row)
                  (sort-by :stage-order)
                  vec)
        total-ms (reduce + (map :time-taken-ms rows))
        rows-with-percent (mapv (fn [row]
                                  (let [ms (:time-taken-ms row)
                                        pct (if (pos? total-ms)
                                              (* 100.0 (/ ms total-ms))
                                              0.0)]
                                    (-> row
                                        (assoc :percent-of-total (format "%.2f%%" pct))
                                        (dissoc :stage-order))))
                                rows)]
    {:rows rows-with-percent
     :total-ms total-ms}))

(defn kafka-source-drain-rate
  "Headline rows/sec for the kafka-source drain stage, when derivable from the log."
  [summary]
  (let [message-count (get-in summary [:benchmark-summary :parameters :message-count])
        drain-ms (->> (:ingest-stages summary)
                      (filter #(= "drain" (name (:stage %))))
                      first
                      :time-taken-ms)]
    (when (and message-count drain-ms (pos? drain-ms))
      (format "Drain: %,d rows in %s (%.1f rows/sec)"
              (long message-count)
              (util/format-duration :millis drain-ms)
              (/ (* 1000.0 message-count) drain-ms)))))

(defn tsbs-ingest-duration-ms
  [ingest-stages]
  (reduce + 0 (map :time-taken-ms ingest-stages)))

(defn tsbs-summary->query-rows
  [{:keys [query-stages]}]
  (let [stats-by-type (:stats-by-type (first query-stages))
        rows (mapv (fn [[query-type stats]]
                     (let [{:keys [count p50-ms p90-ms p99-ms mean-ms total-ms]} stats]
                       {:query (name query-type)
                        :n count
                        :p50 (util/format-duration :millis p50-ms)
                        :p90 (util/format-duration :millis p90-ms)
                        :p99 (util/format-duration :millis p99-ms)
                        :mean (util/format-duration :millis mean-ms)
                        :total-ms total-ms}))
                   (sort-by key stats-by-type))
        total-ms (reduce + 0 (map :total-ms rows))
        rows-with-percent (mapv (fn [row]
                                  (let [ms (:total-ms row)
                                        pct (if (pos? total-ms)
                                              (* 100.0 (/ ms total-ms))
                                              0.0)]
                                    (-> row
                                        (assoc :percent-of-total (format "%.2f%%" pct))
                                        (dissoc :total-ms))))
                                rows)]
    {:rows rows-with-percent
     :total-ms total-ms}))

;; Columns

(def time-taken-columns
  [{:key :time-taken-ms :header "Time (ms)"}
   {:key :duration :header "Duration"}
   {:key :percent-of-total :header "% of total"}])

(def stage-columns
  (into [{:key :stage :header "Stage"}] time-taken-columns))

(def latency-columns
  [{:key :p50 :header "P50"}
   {:key :p90 :header "P90"}
   {:key :p99 :header "P99"}
   {:key :mean :header "Mean"}
   {:key :percent-of-total :header "% of total"}])

(def query-latency-columns
  (into [{:key :query :header "Query"}
         {:key :n :header "N"}]
        latency-columns))

;; summary->doc multimethod
;;
;; A summary renders to a document: a vector of blocks, each one of
;;   [:text "..."]
;;   [:table columns rows] - columns as `{:key :header}` maps, rows as maps

(defmulti summary->doc :benchmark-type)

(defmethod summary->doc "tpch" [summary]
  (let [{:keys [rows]} (tpch-summary->query-rows summary)]
    [[:text (tpch-totals->string summary)]
     [:table (into [{:key :temp :header "Temp"}
                    {:key :q :header "Query"}
                    {:key :query-name :header "Query Name"}]
                   time-taken-columns)
      rows]]))

(defmethod summary->doc "yakbench" [summary]
  (let [{:keys [rows total-ms]} (yakbench-summary->query-rows summary)]
    [[:text (util/totals->string total-ms (:benchmark-total-time-ms summary))]
     [:table query-latency-columns rows]]))

(defmethod summary->doc "auctionmark" [{:keys [benchmark-total-time-ms]}]
  [[:text (util/time-line "Total benchmark" benchmark-total-time-ms)]])

(defmethod summary->doc "clickbench" [summary]
  (let [{ingest-rows :rows ingest-ms :total-ms} (clickbench-summary->stage-rows summary)
        {query-rows :rows query-ms :total-ms} (clickbench-summary->query-rows summary)]
    (cond-> [[:text (util/totals->string ingest-ms (:benchmark-total-time-ms summary) "ingest")]
             [:table stage-columns ingest-rows]]
      (seq query-rows)
      (conj [:text (str "Queries total: " (util/format-duration :millis query-ms))]
            [:table (into [{:key :q :header "Query"}
                           {:key :query-name :header "Name"}]
                          time-taken-columns)
             query-rows]))))

(defmethod summary->doc "ingest-tx-overhead" [summary]
  (let [{:keys [rows total-ms]} (ingest-tx-overhead-summary->stage-rows summary)]
    [[:text (util/totals->string total-ms (:benchmark-total-time-ms summary) "ingest")]
     [:table (into [{:key :stage :header "Batch Size"}] time-taken-columns) rows]]))

(defmethod summary->doc "kafka-source" [summary]
  (let [{:keys [rows total-ms]} (clickbench-summary->stage-rows summary)]
    [[:text (str (util/totals->string total-ms (:benchmark-total-time-ms summary) "ingest")
                 (some->> (kafka-source-drain-rate summary) (str "\n")))]
     [:table stage-columns rows]]))

(defmethod summary->doc "patch" [summary]
  (let [{:keys [rows total-ms]} (patch-summary->stage-rows summary)]
    [[:text (util/totals->string total-ms (:benchmark-total-time-ms summary) "patch")]
     [:table stage-columns rows]]))

(defmethod summary->doc "products" [summary]
  (let [{:keys [rows total-ms]} (products-summary->stage-rows summary)]
    [[:text (util/totals->string total-ms (:benchmark-total-time-ms summary) "ingest")]
     [:table stage-columns rows]]))

(defmethod summary->doc "scan-perf" [summary]
  (let [{:keys [rows total-ms]} (yakbench-summary->query-rows summary)]
    [[:text (util/totals->string total-ms (:benchmark-total-time-ms summary))]
     [:table (into [{:key :query :header "Query"}
                    {:key :n :header "N"}
                    {:key :rows :header "Rows"}]
                   latency-columns)
      rows]]))

(defmethod summary->doc "tsbs-iot" [{:keys [benchmark-total-time-ms ingest-stages] :as summary}]
  (let [{:keys [rows total-ms]} (tsbs-summary->query-rows summary)]
    [[:text (str (format "Ingest: %s" (util/format-duration :millis (tsbs-ingest-duration-ms ingest-stages)))
                 "\n"
                 (util/totals->string total-ms benchmark-total-time-ms))]
     [:table query-latency-columns rows]]))

;; Renderers

(defn text-table [columns rows]
  (-> (with-out-str
        (pprint/print-table (map :header columns)
                            (for [row rows]
                              (into {} (for [{:keys [key header]} columns]
                                         [header (get row key)])))))
      str/trim))

(defn- render-blocks [doc render-table]
  (->> doc
       (map (fn [[tag & args]]
              (case tag
                :text (first args)
                :table (apply render-table args))))
       (str/join "\n\n")))

(defn summary->table [summary]
  (render-blocks (summary->doc summary) text-table))

(defn summary->github-markdown [summary]
  (render-blocks (summary->doc summary) util/github-table))

(defn summary->slack
  "The text blocks make the Slack message; the tables, as markdown, go into a file, which Slack renders collapsed."
  [summary]
  (let [{texts :text tables :table} (group-by first (summary->doc summary))]
    {:text (str/join "\n\n" (map second texts))
     :tables (mapv (fn [[_ columns rows]] (util/github-table columns rows)) tables)}))

;; Render summary

(def supported-formats #{:table :slack :github})

(defn normalize-format
  [format]
  (let [fmt (cond
              (keyword? format) format
              (string? format) (keyword (str/lower-case format))
              :else format)
        fmt (or fmt :table)
        normalized (if (contains? supported-formats fmt) fmt :table)]
    normalized))

(defn render-summary
  [summary {:keys [format]}]
  (let [fmt (normalize-format format)]
    (case fmt
      :table (summary->table summary)
      :slack (json/generate-string (summary->slack summary))
      :github (summary->github-markdown summary))))
