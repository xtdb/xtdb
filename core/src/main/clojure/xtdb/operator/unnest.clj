(ns xtdb.operator.unnest
  (:require [clojure.spec.alpha :as s]
            [xtdb.logical-plan :as lp]
            [xtdb.types :as types]
            [xtdb.util :as util]
            [xtdb.vector.reader :as vr])
  (:import (java.util LinkedHashMap)
           (java.util.stream IntStream)
           (org.apache.arrow.memory BufferAllocator)
           (org.apache.arrow.vector.types.pojo ArrowType$List ArrowType$Union)
           (xtdb.api ICursor)
           (xtdb.arrow IntVector RelationReader RowCopier VectorReader Vector VectorType)
           xtdb.arrow.extensions.SetType))

(s/def ::ordinality-column ::lp/column)
(s/def ::columns (s/map-of ::lp/column ::lp/column, :conform-keys true, :count 1))

(defmethod lp/ra-expr :unnest [_]
  (s/cat :op #{:ω :unnest}
         :opts (s/keys :req-un [::columns] :opt-un [::ordinality-column])
         :relation ::lp/ra-expression))

(set! *unchecked-math* :warn-on-boxed)

(deftype UnnestCursor [^BufferAllocator allocator
                       ^ICursor in-cursor
                       ^String from-column-name
                       ^String to-col-name
                       ^VectorType to-vec-type
                       ^String ordinality-column]
  ICursor
  (getCursorType [_] "unnest")
  (getChildCursors [_] [in-cursor])

  (tryAdvance [_this c]
    (let [advanced? (boolean-array 1)]
      (while (and (.tryAdvance in-cursor
                               (fn [^RelationReader in-rel]
                                 (with-open [out-vec (Vector/open allocator to-vec-type)]
                                   (let [out-cols (LinkedHashMap.)

                                         vec-rdr (.vectorForOrNull in-rel from-column-name)
                                         vec-type (.getArrowType vec-rdr)

                                         el-copier-at
                                         (condp instance? vec-type
                                           ArrowType$List
                                           (constantly (.rowCopier (.getListElements vec-rdr) out-vec))

                                           SetType
                                           (constantly (.rowCopier (.getListElements vec-rdr) out-vec))

                                           ArrowType$Union
                                           (let [leg-copiers (into {}
                                                                   (for [leg ["list" "set"]
                                                                         :let [leg-rdr (.vectorForOrNull vec-rdr leg)]
                                                                         :when leg-rdr]
                                                                     [leg (.rowCopier (.getListElements leg-rdr) out-vec)]))]
                                             (fn [^long n]
                                               (get leg-copiers (.getLeg vec-rdr n))))

                                           (constantly nil))

                                         idxs (IntStream/builder)]

                                     (util/with-open [ordinal-vec (when ordinality-column
                                                                    (IntVector/open allocator false 0))]
                                       (when ordinal-vec
                                         (.put out-cols ordinality-column ordinal-vec))

                                       (dotimes [n (.getValueCount vec-rdr)]
                                         (when-let [^RowCopier el-copier (el-copier-at n)]
                                           (when-not (.isNull vec-rdr n)
                                             (let [len (.getListCount vec-rdr n)
                                                   start-pos (.getListStartIndex vec-rdr n)]
                                               (.copyRange el-copier start-pos len)

                                               (dotimes [el-idx len]
                                                 (.add idxs n)
                                                 (some-> ordinal-vec (.writeInt (inc el-idx))))))))

                                       (let [idxs (.toArray (.build idxs))]
                                         (when (pos? (alength idxs))
                                           (doseq [[^String in-name ^VectorReader in-col] (.getCols in-rel)]
                                             (when (= from-column-name in-name)
                                               (.put out-cols to-col-name out-vec))

                                             (.put out-cols in-name (.select in-col idxs)))

                                           (.accept c (vr/keyed-rel-reader out-cols (alength idxs)))
                                           (aset advanced? 0 true))))))))

                  (not (aget advanced? 0))))
      (aget advanced? 0)))

  (close [_]
    (.close in-cursor)))

(defmethod lp/emit-expr :unnest [{:keys [opts relation]} op-args]
  (let [{:keys [columns ordinality-column]} opts
        [to-col from-col] (first columns)]
    (lp/unary-expr (lp/emit-expr relation op-args)
                   (fn [{:keys [vec-types] :as inner-rel}]
                     (let [unnest-type (->> (get vec-types from-col)
                                            (.getLegs)
                                            (keep types/unnest-type)
                                            (apply types/merge-types))
                           out-vec-types (-> vec-types
                                             (assoc to-col unnest-type)
                                             (cond-> ordinality-column (assoc ordinality-column #xt/type :i32)))]
                       {:op :unnest
                        :children [inner-rel]
                        :explain {:from from-col
                                  :to to-col
                                  :ordinality ordinality-column}
                        :vec-types out-vec-types
                        :->cursor (fn [{:keys [allocator]} in-cursor]
                                    (UnnestCursor. allocator in-cursor
                                                   (str from-col) (str to-col) unnest-type
                                                   (some-> ordinality-column str)))})))))
