(ns xtdb.compactor.page-size-test
  (:require [clojure.string :as str]
            [clojure.test :as t]
            [xtdb.api :as xt]
            [xtdb.compactor :as c]
            [xtdb.db-catalog :as db]
            [xtdb.table :as table]
            [xtdb.test-util :as tu]
            [xtdb.trie-catalog :as cat])
  (:import (java.nio.file Files Path)
           (xtdb.arrow Relation)
           (xtdb.database Database)
           (xtdb.storage LocalStorage)))

(t/use-fixtures :each tu/with-allocator)

(def ^:private entity-count 3000)

(defn- put-all! [node v system-time]
  (xt/execute-tx node [(into [:put-docs :foo] (for [id (range entity-count)] {:xt/id id, :v v}))]
                 {:system-time system-time}))

(defn- data-dir ^Path [^Database db]
  (-> ^LocalStorage (.getBufferPool db)
      (.getRootPath)
      (.resolve (.getTablePath (.slug (.snap (.getTableCatalog db)) (table/->ref "public/foo"))))
      (.resolve "data")))

(defn- page-row-counts [^Path data-dir trie-key]
  (with-open [loader (Relation/loader tu/*allocator* (Files/readAllBytes (.resolve data-dir (str trie-key ".arrow"))))]
    (vec (for [page-idx (range (.getPageCount loader))]
           (with-open [rel (.loadPage loader (int page-idx) tu/*allocator*)]
             (.getRowCount rel))))))

(defn- page-row-counts-of-every-file [node]
  (let [data-dir (data-dir (db/primary-db node))]
    (with-open [paths (Files/list data-dir)]
      (->> (iterator-seq (.iterator paths))
           (map #(str/replace (str (.getFileName ^Path %)) #"\.arrow$" ""))
           (into (sorted-map) (map (juxt identity #(page-row-counts data-dir %))))))))

(defn- live-trie-keys [node]
  (->> (cat/trie-state (.getTrieCatalog (db/primary-db node)) #xt/table foo)
       (cat/current-tries)
       (into #{} (map :trie-key))))

(defn- l0? [trie-key] (re-find #"^l00-" trie-key))

(defn- all-versions [node]
  (xt/q node '(-> (from :foo {:for-valid-time :all-time, :for-system-time :all-time
                              :bind [{:xt/id id} v xt/system-from xt/system-to]})
                  (order-by id xt/system-from))))

(t/deftest compactor-writes-8k-pages-only-when-opted-in-222
  (tu/with-tmp-dirs #{default-dir opt-in-dir}
    (letfn [(max-page-rows [node-dir opts]
              (with-open [node (tu/->local-node (into {:node-dir node-dir} opts))]
                (put-all! node 0 #inst "2020-01-01")
                (put-all! node 1 #inst "2020-01-02")
                (tu/flush-block! node)
                (c/compact-all! node #xt/duration "PT10S")

                (let [pages (page-row-counts-of-every-file node)]
                  {:l0 (->> pages (filter (comp l0? key)) (mapcat val) (reduce max 0))
                   :l1+ (->> pages (remove (comp l0? key)) (mapcat val) (reduce max 0))})))]

      (let [{:keys [l0 l1+]} (max-page-rows default-dir {})]
        (t/is (<= 1 l0 1024))
        (t/is (<= 1 l1+ 1024) "compacted pages take up to 1024 rows by default"))

      (let [{:keys [l0 l1+]} (max-page-rows opt-in-dir {:opt-in-222? true})]
        (t/is (<= 1 l0 1024) "the live index's pages are unchanged")
        (t/is (< 1024 l1+ 8193) "compacted pages take up to 8192 rows")))))

(t/deftest database-compacted-at-both-page-sizes-reads-the-same
  (tu/with-tmp-dirs #{control-dir mixed-dir}
    (letfn [(run! [node-dir opts blocks]
              (with-open [node (tu/->local-node (into {:node-dir node-dir} opts))]
                (doseq [txs blocks]
                  (doseq [[v system-time] txs]
                    (put-all! node v system-time))
                  (tu/flush-block! node)
                  (c/compact-all! node #xt/duration "PT10S"))
                {:versions (all-versions node)
                 :pages (select-keys (page-row-counts-of-every-file node) (live-trie-keys node))}))]

      ;; a restarted compactor redoes the jobs of the last block before it, at its own page size,
      ;; so only the first block's compacted files keep their 1024-row pages
      (let [before-opt-in [[[0 #inst "2020-01-01"] [1 #inst "2020-01-02"]]
                           [[2 #inst "2020-02-01"]]]
            after-opt-in [[[3 #inst "2020-03-01"]]]

            _ (run! control-dir {} before-opt-in)
            control (run! control-dir {} after-opt-in)

            _ (run! mixed-dir {} before-opt-in)
            mixed (run! mixed-dir {:opt-in-222? true} after-opt-in)

            compacted-pages (->> (:pages mixed) (remove (comp l0? key)) vals)]

        (t/is (some #(and (< 1024 (reduce + %)) (every? (fn [rows] (<= rows 1024)) %)) compacted-pages)
              "a compacted file written before the opt-in is still live")
        (t/is (some #(some (fn [rows] (< 1024 rows)) %) compacted-pages)
              "beside one written after it")

        (t/is (= (:versions control) (:versions mixed)))))))
