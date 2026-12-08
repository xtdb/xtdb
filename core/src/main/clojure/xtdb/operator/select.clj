(ns xtdb.operator.select
  (:require [clojure.spec.alpha :as s]
            [xtdb.coalesce :as coalesce]
            [xtdb.expression :as expr]
            [xtdb.logical-plan :as lp])
  (:import (xtdb.operator SelectCursor)))

(defmethod lp/ra-expr :select [_]
  (s/cat :op #{:σ :sigma :select}
         :opts (s/keys :req-un [::conjuncts])
         :relation ::lp/ra-expression))

(s/def ::conjuncts (s/coll-of ::lp/expression :kind vector? :count 1))

(set! *unchecked-math* :warn-on-boxed)

(defmethod lp/emit-expr :select [{:keys [opts relation]} {:keys [param-types] :as args}]
  (let [{[predicate :as conjuncts] :conjuncts} opts]
    (lp/unary-expr (lp/emit-expr relation args)
      (fn [{inner-vec-types :vec-types, inner-stats :stats :as inner-rel}]
        (let [input-types {:var-types inner-vec-types
                           :param-types param-types}
              selector (expr/->expression-selection-spec (expr/form->expr predicate input-types) input-types)]
          {:op :select
           :stats inner-stats
           :children [inner-rel]
           :explain {:predicate (pr-str predicate)}
           :vec-types inner-vec-types
           :->cursor (fn [{:keys [allocator args schema]} in-cursor]
                       (-> (SelectCursor. allocator in-cursor (.open selector allocator schema args))
                           (coalesce/->coalescing-cursor allocator)))})))))
