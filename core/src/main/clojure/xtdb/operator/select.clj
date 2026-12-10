(ns xtdb.operator.select
  (:require [clojure.spec.alpha :as s]
            [xtdb.coalesce :as coalesce]
            [xtdb.expression :as expr]
            [xtdb.logical-plan :as lp]
            [xtdb.util :as util])
  (:import (xtdb.operator SelectCursor SelectionSpec$Factory)))

(defmethod lp/ra-expr :select [_]
  (s/cat :op #{:σ :sigma :select}
         :opts (s/keys :req-un [::conjuncts])
         :relation ::lp/ra-expression))

(s/def ::conjuncts (s/coll-of ::lp/expression :kind vector? :min-count 1))

(set! *unchecked-math* :warn-on-boxed)

(defmethod lp/emit-expr :select [{:keys [opts relation]} {:keys [param-types] :as args}]
  (let [{:keys [conjuncts]} opts]
    (lp/unary-expr (lp/emit-expr relation args)
      (fn [{inner-vec-types :vec-types, inner-stats :stats :as inner-rel}]
        (let [input-types {:var-types inner-vec-types
                           :param-types param-types}
              selectors (mapv #(expr/->expression-selection-spec (expr/form->expr % input-types) input-types) conjuncts)]
          {:op :select
           :stats inner-stats
           :children [inner-rel]
           :explain {:predicate (pr-str (if (next conjuncts) (list* 'and conjuncts) (first conjuncts)))}
           :vec-types inner-vec-types
           :->cursor (fn [{:keys [allocator args schema]} in-cursor]
                       (-> (SelectCursor. allocator in-cursor (util/safe-mapv #(.open ^SelectionSpec$Factory % allocator schema args) selectors))
                           (coalesce/->coalescing-cursor allocator)))})))))
