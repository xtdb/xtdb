(ns xtdb.expression.metadata-expr-test
  (:require [clojure.test :as t]
            [clojure.walk :as w]
            [xtdb.api :as xt]
            [xtdb.compactor :as c]
            [xtdb.db-catalog :as db]
            [xtdb.expression :as expr]
            [xtdb.expression.constraints :as constraints]
            [xtdb.node :as xtn]
            [xtdb.test-util :as tu]
            [xtdb.trie :as trie]
            [xtdb.util :as util])
  (:import (java.time Duration Instant LocalDate LocalTime ZoneOffset ZonedDateTime)
           (xtdb.arrow RelationReader VectorIndirection$Mask VectorIndirection$Mask$Builder VectorType)
           (xtdb.metadata MetadataPredicate PageMetadata)
           (xtdb.table TableSlug)))

(t/use-fixtures :once tu/with-allocator)

(def var-types
  (zipmap '[_id n s b d ts dur t maybe nope] (repeat VectorType/I64)))

(defn- ->doc [i]
  (cond-> {:xt/id i
           :n (if (zero? (mod i 7)) (+ i 0.5) i)
           :s (str "s" i)
           :b (even? i)
           :d (LocalDate/ofEpochDay (+ 18262 i))
           :ts (.atZone (Instant/ofEpochSecond (+ 1577836800 (* 3600 i))) ZoneOffset/UTC)
           :dur (Duration/ofMinutes (* 30 i))
           :t (LocalTime/ofSecondOfDay (* 600 i))}
    (zero? (mod i 3)) (assoc :maybe (when (even? i) i))))

(defn with-page-metadatas [f]
  (binding [c/*page-size* 4]
    (util/with-open [node (xtn/start-node (assoc tu/*node-opts* :indexer {:page-limit 4}))]
      (doseq [i (range 24)]
        (xt/execute-tx node [[:put-docs :docs (->doc i)]]))

      (tu/flush-block! node)
      (c/compact-all! node (Duration/ofSeconds 1))

      (let [metadata-mgr (.getMetadataManager (db/primary-db node))
            slug (TableSlug. "public$docs")]
        (util/with-open [page-metadatas (->> [(trie/->l0-trie-key 0) (trie/->l1-trie-key nil 0)]
                                             (mapv #(.openPageMetadataSync metadata-mgr (.metaFilePath slug ^String %))))]
          (f page-metadatas))))))

(defn- ->pages [^VectorIndirection$Mask mask]
  (set (.toSelection mask)))

(defn selected-pages [^MetadataPredicate pred page-metadatas]
  (mapv #(->pages (.select pred (.getContent ^PageMetadata %))) page-metadatas))

(defn- odd-pages ^VectorIndirection$Mask [^PageMetadata page-metadata]
  (let [page-count (.getPageCount page-metadata)
        b (VectorIndirection$Mask$Builder. page-count)]
    (doseq [page (range 1 page-count 2)]
      (.add b page))
    (.build b)))

(defn- metadata-pred [form ^RelationReader args]
  (.bind (constraints/->metadata-expr form {:var-types var-types, :param-types (expr/->param-types args)})
         tu/*allocator* args))

(def ^:private placeholders
  {'$date (LocalDate/of 2020 1 5)
   '$ts-5h (ZonedDateTime/of 2020 1 1 5 0 0 0 ZoneOffset/UTC)
   '$ts-20h (ZonedDateTime/of 2020 1 1 20 0 0 0 ZoneOffset/UTC)
   '$instant-5h (Instant/parse "2020-01-01T05:00:00Z")
   '$pt1h (Duration/ofHours 1)
   '$pt2h (Duration/ofHours 2)
   '$time-1h (LocalTime/of 1 0)
   '$time-2h (LocalTime/of 2 0)})

(def cases
  (w/postwalk-replace placeholders
    '[[(< n 10) [{}] [#{0 1 2} #{0 1 2 3 5 6 7}]]
      [(<= n 10) [{}] [#{0 1 2} #{0 1 2 3 4 5 6 7}]]
      [(> n 10) [{}] [#{0 1 2 3} #{0 1 2 3 4 6 7 8}]]
      [(>= n 10) [{}] [#{0 1 2 3} #{0 1 2 3 4 6 7 8}]]
      [(== n 10) [{}] [#{0 1 2} #{0 1 2 3 4 6 7}]]
      [(== n 14.5) [{}] [#{0 1 2 3} #{0 1 4 6 7 8}]]
      [(< 10 n) [{}] [#{0 1 2 3} #{0 1 2 3 4 6 7 8}]]
      [(<= 10 n) [{}] [#{0 1 2 3} #{0 1 2 3 4 6 7 8}]]
      [(> 10 n) [{}] [#{0 1 2} #{0 1 2 3 5 6 7}]]
      [(>= 10 n) [{}] [#{0 1 2} #{0 1 2 3 4 5 6 7}]]
      [(== 10 n) [{}] [#{0 1 2} #{0 1 2 3 4 6 7}]]
      [(> n 10.5) [{}] [#{0 1 2 3} #{0 1 2 3 4 6 7 8}]]
      [(< n -1) [{}] [#{} #{}]]
      [(> n 100) [{}] [#{} #{}]]
      [(== s "s3") [{}] [#{0 1 2 3} #{5}]]
      [(== "s3" s) [{}] [#{0 1 2 3} #{5}]]
      [(== s "nope") [{}] [#{0 1 2 3} #{}]]
      [(< s "s5") [{}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== b true) [{}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== true b) [{}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== b false) [{}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== d $date) [{}] [#{1 2} #{1 3 6}]]
      [(< d $date) [{}] [#{1 2} #{1 5 6}]]
      [(>= $date d) [{}] [#{1 2} #{1 3 5 6}]]
      [(== ts $ts-5h) [{}] [#{0 1 2} #{0 1 3 6}]]
      [(> ts $ts-20h) [{}] [#{0 1 2} #{0 1 6}]]
      [(== dur $pt1h) [{}] [#{1 2} #{1 6}]]
      [(< dur $pt2h) [{}] [#{1 2} #{1 5 6}]]
      [(> $pt2h dur) [{}] [#{1 2} #{1 5 6}]]
      [(== t $time-1h) [{}] [#{0 1 2} #{0 1 3 6}]]
      [(< t $time-1h) [{}] [#{0 1 2} #{0 1 3 5 6}]]
      [(not (nil? maybe)) [{}] [#{0 1 2 3} #{0 3 6 8}]]
      [(not (nil? s)) [{}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(not (nil? nope)) [{}] [#{} #{}]]
      [(not (== n 3)) [{}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(and (> n 3) (< n 8)) [{}] [#{0 1 2} #{0 1 2 3 6}]]
      [(or (< n 2) (> n 20)) [{}] [#{0 1 2} #{0 1 6}]]
      [(or (== s "s1") (== n 15)) [{}] [#{0 1 2 3} #{0 1 4 6 7 8}]]
      [(and (or (< n 2) (== s "s9")) (not (nil? maybe))) [{}] [#{0 1 2 3} #{6}]]
      [(if (> n 5) (< n 10) (== s "s2")) [{}] [#{0 1 2 3} #{0 1 2 3 5 6 7}]]
      [(== nope 1) [{}] [#{} #{}]]
      [(< nope 1) [{}] [#{} #{}]]
      [(or (> n 20) true) [{}] [#{0 1 2} #{0 1 6}]]
      [(and (< n 11) (> _id 9)) [{}] [#{0 1 2} #{0 1 2 3 4 6 7}]]

      [(> n ?v) [{:v 10}] [#{0 1 2 3} #{0 1 2 3 4 6 7 8}]]
      [(== n ?v) [{:v 10}] [#{0 1 2} #{0 1 2 3 4 6 7}]]
      [(== ?v n) [{:v 10}] [#{0 1 2} #{0 1 2 3 4 6 7}]]
      [(< ?v n) [{:v 10.5}] [#{0 1 2 3} #{0 1 2 3 4 6 7 8}]]
      [(== s ?v) [{:v "s3"}] [#{0 1 2 3} #{5}]]
      [(== ?v s) [{:v "s3"}] [#{0 1 2 3} #{5}]]
      [(== b ?v) [{:v true}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== ?v b) [{:v false}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(< d ?v) [{:v $date}] [#{1 2} #{1 5 6}]]
      [(== d ?v) [{:v $date}] [#{1 2} #{1 3 6}]]
      [(== ts ?v) [{:v $ts-5h}] [#{0 1 2} #{0 1 3 6}]]
      [(< ts ?v) [{:v $instant-5h}] [#{1 2} #{1 3 5 6}]]
      [(< dur ?v) [{:v $pt2h}] [#{1 2} #{1 5 6}]]
      [(== dur ?v) [{:v $pt1h}] [#{1 2} #{1 6}]]
      [(> t ?v) [{:v $time-2h}] [#{0 1 2 3} #{0 1 4 6 7 8}]]
      [(== n ?v) [{:v nil}] [#{} #{}]]
      [(< n ?v) [{:v nil}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(and (> n ?lo) (< n ?hi)) [{:lo 3, :hi 8}] [#{0 1 2} #{0 1 2 3 6}]]

      [(< 1 2) [{}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(> 1 2) [{}] [#{} #{}]]
      [(== ?a ?b) [{:a 1, :b 1}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== ?a ?b) [{:a 1, :b 2}] [#{} #{}]]
      [(< ?a "s2") [{:a "s1"}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(> ?a "s2") [{:a "s1"}] [#{} #{}]]

      [(== n ?v) [{:v 10} {:v "s10"}] [#{0 1 2} #{0 1 2 3 4 6 7}]]
      [(< n ?v) [{:v 10} {:v "s10"}] [#{0 1 2} #{0 1 2 3 5 6 7}]]
      [(> n ?v) [{:v "s10"} {:v 10}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== ?v n) [{:v 10} {:v "s10"}] [#{0 1 2} #{0 1 2 3 4 6 7}]]
      [(== s ?v) [{:v "s3"} {:v 3}] [#{0 1 2 3} #{5}]]
      [(== b ?v) [{:v true} {:v 3}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]
      [(== ?v b) [{:v true} {:v 3}] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]]]))

(t/deftest each-form-selects-its-pinned-pages
  (with-page-metadatas
    (fn [page-metadatas]
      (t/is (= [4 9] (mapv #(.getPageCount ^PageMetadata %) page-metadatas)))

      (doseq [[form rows pages] cases]
        (util/with-open [args (apply tu/open-args rows)]
          (let [pred (metadata-pred form args)]
            (t/is (= pages (selected-pages pred page-metadatas))
                  (pr-str form rows))

            (t/is (= (mapv (fn [pages] (set (filter odd? pages))) pages)
                     (mapv #(->pages (.select pred (.getContent ^PageMetadata %) (odd-pages %))) page-metadatas))
                  (str "given the odd pages: " (pr-str form rows))))))

      (util/with-open [args (tu/open-args {:a nil, :b 1})]
        (t/is (= [#{} #{}] (selected-pages (metadata-pred '(== ?a ?b) args) page-metadatas))
              "a comparison with a null operand selects no page")))))
