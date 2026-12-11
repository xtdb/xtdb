(ns xtdb.logical-plan
  (:require [clojure.set :as set]
            [clojure.spec.alpha :as s]
            [clojure.string :as str]
            [clojure.walk :as w]
            [xtdb.api :as xt]
            [xtdb.error :as err]
            [xtdb.rewrite :as r]
            [xtdb.util :as util])
  (:import (clojure.lang MapEntry Var)
           java.time.temporal.Temporal
           java.util.Date
           org.apache.arrow.memory.BufferAllocator
           xtdb.api.ICursor))

(defn ->col-sym
  ([n]
   (cond
     (string? n) (recur (symbol n))
     (symbol? n) (-> n (vary-meta assoc :column? true))))

  ([ns n]
   (-> (symbol (str ns) (str n))
       (vary-meta assoc :column? true))))

;; See also:
;; https://dbis-uibk.github.io/relax/help#relalg-reference
;; https://calcite.apache.org/javadocAggregate/org/apache/calcite/tools/RelBuilder.html
;; https://github.com/apache/arrow/blob/master/rust/datafusion/src/logical_plan/plan.rs

;; See "Formalising openCypher Graph Queries in Relational Algebra",
;; also contains operators for path expansion:
;; https://core.ac.uk/download/pdf/148787624.pdf

(def util-date? (partial instance? Date))
(def temporal? (partial instance? Temporal))

(s/def ::relation simple-symbol?)
(s/def ::column symbol?)

;; TODO flesh out
(s/def ::value (some-fn nil? string? number? inst? keyword? uri? util-date? temporal? uuid?))

(s/def ::param
  (s/and simple-symbol? #(str/starts-with? (name %) "?")))

(s/def ::expression any?)

(s/def ::column-expression (s/map-of ::column ::expression :conform-keys true :count 1))

(defmulti temporal-filter-spec
  (fn [v]
    (cond-> v (coll? v) first))
  :default ::default)

(defmethod temporal-filter-spec :all-time [_]
  (s/and #{:all-time}
         (s/conformer (constantly [:all-time]) (constantly :all-time))))

(s/def ::temporal-filter-value
  (s/or :now #{:now '(current-timestamp)}
        :literal (some-fn util-date? temporal? nil?)
        :param simple-symbol?
        :expr ::expression))

(defmethod temporal-filter-spec :at [_]
  (s/tuple #{:at} ::temporal-filter-value))

(defmethod temporal-filter-spec :in [_]
  (s/tuple #{:in} ::temporal-filter-value ::temporal-filter-value))

(defmethod temporal-filter-spec :from [_]
  (s/and (s/tuple #{:from} ::temporal-filter-value)
         (s/conformer (fn [x] [:in (second x) nil]) identity)))

(defmethod temporal-filter-spec :to [_]
  (s/and (s/tuple #{:to} ::temporal-filter-value)
         (s/conformer (fn [x] [:in nil (second x)]) identity)))

(defmethod temporal-filter-spec :between [_]
  (s/tuple #{:between} ::temporal-filter-value ::temporal-filter-value))

(s/def ::temporal-filter
  (s/multi-spec temporal-filter-spec (fn retag [_] (throw (UnsupportedOperationException.)))))

(s/def ::for-valid-time (s/nilable ::temporal-filter))
(s/def ::for-system-time (s/nilable ::temporal-filter))
(s/def ::clamp-valid-time? (s/nilable boolean?))

(defmulti ra-expr
  (fn [expr]
    (cond
      (vector? expr) (first expr)))
  :default ::default)

(s/def ::ra-expression (s/multi-spec ra-expr :op))

(s/def ::logical-plan ::ra-expression)

(defn- direct-child-exprs [{:keys [op] :as expr}]
  (case op
    :relation #{}

    :let (let [{:keys [bound-relation relation]} expr]
           #{bound-relation relation})

    (let [spec (s/describe (ra-expr [op]))]
      (case (first spec)
        cat (->> (rest spec)
                 (partition 2)
                 (mapcat
                   (fn [[k form]]
                     (cond
                       (= form ::ra-expression)
                       [(expr k)]
                       (= form (list 'coll-of :xtdb.logical-plan/ra-expression))
                       (expr k))))
                 (vec))))))

(defn child-exprs [ra]
  (into #{ra} (mapcat child-exprs) (direct-child-exprs ra)))

#_{:clj-kondo/ignore #{:unused-binding}}
(defmulti emit-expr
  (fn [ra-expr opts]
    (:op ra-expr)))

(def ^:private no-span-opts (constantly nil))

(defn with-tracing
  "Builds the cursor of the operator `op` with `(build opts)`, wrapped for EXPLAIN ANALYZE and tracing when either is on.

   When wrapped, `build` gets an `:allocator` of the operator's own, opened as a child of `:query-allocator` and closed by the wrapper after the cursor,
   so the operator's peak memory excludes that of the operators below it.

   `->span-opts` is called only when the cursor is wrapped, and returns `{:keys [span-name pushdowns]}`:
   `span-name` overrides the default `query.cursor.<cursor-type>`.

   `unary-expr` and `binary-expr` apply it to the cursors of the operators they emit."
  ([op opts build] (with-tracing op opts no-span-opts build))
  ([op {:keys [explain-analyze? tracer query-span ^BufferAllocator query-allocator] :as opts} ->span-opts build]
   (if (or explain-analyze? (and tracer query-span))
     (let [{:keys [span-name pushdowns]} (->span-opts)]
       (util/with-close-on-catch [allocator (util/->child-allocator query-allocator (str "operator/" (name op)))
                                  cursor (build (assoc opts :allocator allocator))]
         (ICursor/wrapTracing cursor tracer query-span span-name pushdowns allocator)))
     (build opts))))

(defn unary-expr {:style/indent 1} [{->inner-cursor :->cursor, :as inner-rel} f]
  (let [{:keys [op] :as rel} (f inner-rel)]
    (-> rel
        (update :->cursor (fn [->cursor]
                            (fn [opts]
                              (util/with-close-on-catch [inner (ICursor/wrapInterruptible (->inner-cursor opts))]
                                (with-tracing op opts #(->cursor % inner)))))))))

(defn with-col-mapping
  "Wraps ->cursor to remap pushdown-blooms and pushdown-iids keys
   through the given col-mapping ({output-col input-col})."
  [{:keys [col-mapping] :as emitted-rel}]
  (if (seq col-mapping)
    (-> (dissoc emitted-rel :col-mapping)
        (update :->cursor (fn [->cursor]
                            (fn [opts]
                              (->cursor (-> opts
                                            (update :pushdown-blooms update-keys #(get col-mapping % %))
                                            (update :pushdown-iids update-keys #(get col-mapping % %))))))))
    (dissoc emitted-rel :col-mapping)))

(defn binary-expr {:style/indent 2} [{->left-cursor :->cursor, :as left} {->right-cursor :->cursor, :as right} f]
  (let [{:keys [op] :as rel} (f left right)]
    (-> rel
        (update :->cursor (fn [->cursor]
                            (fn [opts]
                              (util/with-close-on-catch [left (ICursor/wrapInterruptible (->left-cursor opts))
                                                         right (ICursor/wrapInterruptible (->right-cursor opts))]
                                (with-tracing op opts #(->cursor % left right)))))))))

;;;; Rewriting of logical plan.

;; Attempt to clean up tree, removing names internally and only add
;; them back at the top. Scan still needs explicit names to access the
;; columns, so these are directly renamed.

(defn extend-projection? [column-or-expr]
  (map? column-or-expr))

(defn ->projected-column [column-or-expr]
  (if (extend-projection? column-or-expr)
    (key (first column-or-expr))
    column-or-expr))

(defn and-predicate? [predicate]
  (and (sequential? predicate)
       (= 'and (first predicate))))

(defn flatten-expr [pred expr]
  (if (pred expr)
    (mapcat (partial flatten-expr pred) (rest expr))
    [expr]))

(defn ->select
  "Builds a `select` of `conjuncts` over `relation`: nested `and`s are flattened, order and duplicates kept.
  Returns `relation` itself when no conjuncts are left."
  [conjuncts relation]
  (let [conjuncts (into [] (mapcat #(flatten-expr and-predicate? %)) conjuncts)]
    (if (seq conjuncts)
      [:select {:conjuncts conjuncts} relation]
      relation)))

(defn ->rename-cols
  "Builds a `project` over `relation` that outputs `to` for each `[from to]` pair of `renames`, in order.
  Columns of `relation` that no pair names are dropped."
  [renames relation]
  [:project {:projections (mapv (fn [[from to]] (if (= from to) from {to from})) renames)}
   relation])

(defn- split-conjuncts [pred conjuncts]
  [(filterv pred conjuncts) (filterv (complement pred) conjuncts)])

;; NOTE: might be better to try do this via projected-columns and meta
;; data when building the initial plan? Though that requires rewrites
;; consistently updating this if they change anything. Some operators
;; don't know their columns, like csv and arrow, though they might
;; have some form of AS clause that does at the SQL-level. This
;; function will mainly be used for decorrelation, so not being able
;; to deduct this, fail, and keep Apply is also an option, say by
;; returning nil instead of throwing an exception like now.

(defn- join-cond->common-cols [join-cond]
  (->> join-cond
       (into #{} (keep (fn [join-cond]
                         (when (and (map? join-cond)
                                    (= 1 (count join-cond)))
                           (let [[k v] (first join-cond)]
                             (when (and (symbol? k) (= k v))
                               k))))))))

(defn relation-columns [relation-in]
  (r/zmatch relation-in
    [:table opts]
    (let [{:keys [output-cols rows column]} opts]
      (cond
        output-cols (vec output-cols)
        column (mapv symbol (keys column))
        rows (mapv symbol (keys (first (filter map? rows))))
        :else []))
            
    [:list opts]
    (let [{:keys [col-names columns]} opts]
      (if col-names
        (vec col-names)
        (mapv symbol (keys columns))))

    [:scan opts]
    (let [{:keys [columns]} opts]
      (mapv ->projected-column columns))

    [:join opts lhs rhs]
    (let [{:keys [conditions]} opts]
      (into (vec (relation-columns lhs))
            (remove (join-cond->common-cols conditions))
            (vec (relation-columns rhs))))

    [:mega-join _opts rels]
    (vec (mapcat relation-columns rels))

    [:cross-join _opts lhs rhs]
    (vec (mapcat relation-columns [lhs rhs]))

    [:left-outer-join opts lhs rhs]
    (let [{:keys [conditions]} opts]
      (into (vec (relation-columns lhs))
            (remove (join-cond->common-cols conditions))
            (vec (relation-columns rhs))))

    [:full-outer-join opts lhs rhs]
    (let [{:keys [conditions]} opts]
      (into (vec (relation-columns lhs))
            (remove (join-cond->common-cols conditions))
            (vec (relation-columns rhs))))

    [:semi-join _opts lhs _]
    (relation-columns lhs)

    [:anti-join _opts lhs _]
    (relation-columns lhs)

    [:mark-join opts lhs _]
    (let [{:keys [mark-spec]} opts]
      (conj
        (relation-columns lhs)
        (->projected-column mark-spec)))

    [:single-join _opts lhs rhs]
    (vec (mapcat relation-columns [lhs rhs]))

    [:rename opts relation]
    (let [{:keys [prefix columns]} opts
          cols (relation-columns relation)]
      (cond->> cols
        columns (replace columns)
        prefix (mapv #(symbol (str prefix) (name %)))))

    [:project opts _]
    (mapv ->projected-column (:projections opts))

    [:map opts relation]
    (into (relation-columns relation) (map ->projected-column (:projections opts)))

    [:group-by opts _]
    (mapv ->projected-column (:columns opts))

    [:select _opts relation]
    (relation-columns relation)

    [:sort _opts relation]
    (relation-columns relation)

    [:patch-gaps _opts relation]
    (relation-columns relation)

    [:distinct _opts relation]
    (relation-columns relation)

    [:intersect _opts lhs _]
    (relation-columns lhs)

    [:difference _opts lhs _]
    (relation-columns lhs)

    [:union-all _opts lhs _]
    (relation-columns lhs)

    [:unnest opts relation]
    (let [{:keys [columns ordinality-column]} opts]
      (cond-> (conj (relation-columns relation) (key (first columns)))
        ordinality-column (conj ordinality-column)))

    [:let _opts _bound-relation relation]
    (relation-columns relation)

    [:relation opts] (:col-names opts)

    [:apply opts independent-relation dependent-relation]
    (let [{:keys [mode mark-join-projection]} opts]
      (-> (relation-columns independent-relation)
          (concat
            (when mark-join-projection
              [(->projected-column mark-join-projection)])
            (case mode
              (:cross-join :left-outer-join :single-join) (relation-columns dependent-relation)
              (:mark-join :semi-join :anti-join) []))
          (vec)))

    [:arrow _opts]
    []

    [:window specs relation]
    (concat
     (->> specs :projections (map ->projected-column))
     (relation-columns relation))

    (throw (err/fault ::cannot-calculate-relation-cols
                      (str "cannot calculate columns for: " (pr-str relation-in))
                      {:relation relation-in}))))

(defn expr-symbols [expr]
  (set (for [x (flatten (if (coll? expr)
                          (seq expr)
                          [expr]))
             :when (and (symbol? x)
                        (:column? (meta x)))]
         x)))

(defn expr-correlated-symbols [expr]
  (set (for [x (flatten (if (coll? expr)
                          (seq expr)
                          [expr]))
             :when (and (symbol? x)
                        (:correlated-column? (meta x)))]
         x)))

(defn column? [x]
  (and (symbol? x)
       (:column? (meta x))))

(defn equals-predicate? [predicate]
  (and (sequential? predicate)
       (= 3 (count predicate))
       (= '== (first predicate))))

(defn all-columns-in-relation?
  "Returns true if all columns referenced by the expression are present in the given relation.

  Useful for figuring out whether an expr can be applied as an equi-condition in join."
  [expr relation]
  (when-let [expr-cols (not-empty (expr-symbols expr))]
    (every? (set (relation-columns relation)) expr-cols)))

(defn- all-columns-across-both-relations-with-one-in-each?
  "Returns true if all columns are present across both relations, with at least one column in each"
  [expr left-relation right-relation]
 (let [columns (expr-symbols expr)]
   (-> columns
       (set/difference (set (relation-columns left-relation)))
       (not-empty)
       (set/difference (set (relation-columns right-relation)))
       (empty?))))

(defn- columns-in-both-relations? [predicate lhs rhs]
  (let [predicate-columns (expr-symbols predicate)]
    (and
      (some predicate-columns
            (relation-columns lhs))
      (some predicate-columns
            (relation-columns rhs)))))

(defn- conjunction-clauses [predicate]
  (if (and-predicate? predicate)
    (rest predicate)
    [predicate]))

(defn- merge-conjunctions [predicate-1 predicate-2]
  (let [predicates (->> (concat (conjunction-clauses predicate-1)
                                (conjunction-clauses predicate-2))
                        (distinct)
                        (sort-by str))]
    (if (= 1 (count predicates))
      (first predicates)
      (apply list 'and predicates))))

;; Rewrite rules.

(defn- merge-selects [z]
  (r/zmatch z
    [:select opts-1
     [:select opts-2
      relation]]
    (->select (concat (:conjuncts opts-2) (:conjuncts opts-1)) relation)))

(defn- promote-selection-cross-join-to-join [z]
  (r/zmatch z
    [:select opts
     [:cross-join _cross-join-opts lhs rhs]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          [promoted stay] (split-conjuncts #(columns-in-both-relations? % lhs rhs) conjuncts)]
      (when (seq promoted)
        (->select stay [:join {:conditions promoted} lhs rhs])))))

(defn- merge-joins-to-mega-join [z]
  (r/zmatch z
    [:join opts r1 r2]
    ;;=>
    (let [{:keys [conditions]} opts]
      [:mega-join {:conditions conditions} [r1 r2]])

    [:cross-join _opts r1 r2]
    ;;=>
    [:mega-join {:conditions []} [r1 r2]]

    [:mega-join opts ^:z rels]
    ;;=>
    (when-let [mega-join (r/find-first (partial r/ctor? :mega-join) rels)]
      (let [{:keys [conditions]} opts
            [_ inner-opts inner-rels :as inner-mega-join] (r/znode mega-join)
            {inner-conditions :conditions} inner-opts
            outer-rels (r/znode rels)]
        [:mega-join
         {:conditions (vec (concat conditions inner-conditions))}
         (vec
           (concat
             (remove #(= inner-mega-join %) outer-rels)
             inner-rels))]))))

(defn- promote-selection-to-join [z]
  (r/zmatch z
    [:select opts
     [:join join-opts lhs rhs]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [conditions]} join-opts
          [promoted stay] (split-conjuncts #(columns-in-both-relations? % lhs rhs) conjuncts)]
      (when (seq promoted)
        (->select stay [:join {:conditions (into conditions promoted)} lhs rhs])))))

(defn columns-in-predicate-present-in-relation? [relation predicate]
  (set/superset? (set (relation-columns relation)) (expr-symbols predicate)))

(defn no-correlated-columns? [predicate]
  (empty? (expr-correlated-symbols predicate)))

(defn- ->apply-opts
  "Constructs apply opts map, only including mark-join-projection if non-nil"
  [{:keys [mode columns mark-join-projection]}]
  (cond-> {:mode mode, :columns columns}
    mark-join-projection (assoc :mark-join-projection mark-join-projection)))

(defn push-selection-down-past-apply [z]
  (r/zmatch z
    [:select select-opts
     [:apply opts independent-relation dependent-relation]]
    ;;=>
    (let [{:keys [conjuncts]} select-opts
          {:keys [mode]} opts
          {independent :independent, dependent :dependent, stay :stay}
          (group-by (fn [predicate]
                      (cond
                        (not (no-correlated-columns? predicate)) :stay
                        (columns-in-predicate-present-in-relation? independent-relation predicate) :independent
                        (and (= mode :cross-join)
                             (columns-in-predicate-present-in-relation? dependent-relation predicate)) :dependent
                        :else :stay))
                    conjuncts)]
      (when (or independent dependent)
        (->select stay
                  [:apply
                   (->apply-opts opts)
                   (->select independent independent-relation)
                   (->select dependent dependent-relation)])))))

(defn- push-selection-down-past-unnest [push-correlated? z]
  (r/zmatch z
    [:select opts
     [:unnest unnest-opts relation]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          [pushed stay] (split-conjuncts (fn [predicate]
                                           (and (or push-correlated? (no-correlated-columns? predicate))
                                                (columns-in-predicate-present-in-relation? relation predicate)))
                                         conjuncts)]
      (when (seq pushed)
        (->select stay [:unnest unnest-opts (->select pushed relation)])))))

(defn- push-selection-down-past-rename [push-correlated? z]
  (r/zmatch z
    [:select select-opts
     [:rename rename-opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} select-opts
          {:keys [prefix columns]} rename-opts
          col-mapping (cond-> {}
                        columns (into (set/map-invert columns))
                        prefix (into (->> (for [c (relation-columns relation)]
                                            [(symbol (str prefix) (name c)) c])
                                          (into {}))))]
      (when (seq col-mapping)
        (let [[pushed stay] (split-conjuncts #(or push-correlated? (no-correlated-columns? %)) conjuncts)]
          (when (seq pushed)
            (->select stay
                      [:rename rename-opts
                       (->select (w/postwalk-replace col-mapping pushed) relation)])))))))

(defn rename-map-for-projection-spec [projection-spec]
  (into {} (filter map?) projection-spec))

(defn- predicate-depends-on-calculated-column? [predicate projection-spec]
  (not-empty (set/intersection (set (expr-symbols predicate))
                               (set (keep #(when (and (map? %) (not (column? (val (first %)))))
                                             (key (first %)))
                                          projection-spec)))))

(defn- period-extends-projection? [projection-spec]
  (when (and (map? projection-spec)
             (let [expr (first (vals projection-spec))]
               (and (list? expr)
                    (= 'period (first expr))))) projection-spec))

(defn push-predicate-down-past-period-constructor [push-correlated? z]
  ;;NOTE this could reasonably be extended to other/all extends projections if we decided
  ;;that the cost of repeating the cost of the expression is worth it.
  (r/zmatch z
    [:select opts
     [:project project-opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [projections]} project-opts
          period-projections (->> projections
                                  (keep period-extends-projection?)
                                  (into {}))
          [pushed stay] (split-conjuncts
                          (fn [predicate]
                            (let [cols-referenced-in-predicate (expr-symbols predicate)]
                              (and (or push-correlated? (no-correlated-columns? predicate))
                                   (some #(contains? period-projections %) cols-referenced-in-predicate)
                                   (set/superset? (set (relation-columns relation))
                                                  (set/difference
                                                   cols-referenced-in-predicate
                                                   (set (keys period-projections)))))))
                          conjuncts)]
      (when (seq pushed)
        (->select stay
                  [:project {:projections projections}
                   (->select (w/postwalk-replace period-projections pushed) relation)])))))

(defn remove-redudant-period-constructors [form]
  (when (and (list? form)
             (contains? #{'upper 'lower} (first form))
             (list? (second form))
             (= 'period (first (second form))))
    (let [accessor (first form)
          period (second form)
          period-lower (second period)
          period-upper (last period)]
      (if (= 'upper accessor)
        period-upper
        period-lower))))

(defn optimise-contains-period-predicate [form]
  ;;TODO consider adding an optimised form for the point in time
  ;;contains, would be possible to rewrite to that form given
  ;;the second arg is a literal
  (when (and (list? form)
             (= 'contains? (first form))
             (list? (second form))
             (list? (last form)))
    (let [[_ [inner-op f1 t1] [inner-op-2 f2 t2]] form]
      (when (= 'period inner-op inner-op-2)
        (xt/template
         (and (<= ~f1 ~f2)
              (>= (coalesce ~t1 xtdb/end-of-time)
                  (coalesce ~t2 xtdb/end-of-time))))))))

(defn optimise-expression [expr]
  (let [rewrites-taken-place? (atom false)]
    {:expr (w/prewalk (fn [form]
                        (if-let [new-form
                                 (some (fn [rewrite]
                                         (when-let [new-form (rewrite form)]
                                           (reset! rewrites-taken-place? true)
                                           new-form))
                                       [remove-redudant-period-constructors
                                        optimise-contains-period-predicate])]
                          new-form
                          form))
                      expr)
     :rewrites-taken-place? @rewrites-taken-place?}))

(defn- optimise-select-expressions [z]
  (r/zmatch z
    [:select opts
     relation]
    ;;=>
    (let [{:keys [conjuncts]} opts
          optimised (mapv optimise-expression conjuncts)]
      (when (some :rewrites-taken-place? optimised)
        (->select (map :expr optimised) relation)))))

(defn- push-selection-down-past-project [push-correlated? z]
  (r/zmatch z
    [:select opts
     [:project project-opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [projections]} project-opts
          [pushed stay] (split-conjuncts #(and (or push-correlated? (no-correlated-columns? %))
                                               (not (predicate-depends-on-calculated-column? % projections)))
                                         conjuncts)]
      (when (seq pushed)
        (->select stay
                  [:project {:projections projections}
                   (->select (w/postwalk-replace (rename-map-for-projection-spec projections) pushed) relation)])))

    [:select opts
     [:map map-opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [projections]} map-opts
          [pushed stay] (split-conjuncts #(and (or push-correlated? (no-correlated-columns? %))
                                               (not (predicate-depends-on-calculated-column? % projections)))
                                         conjuncts)]
      (when (seq pushed)
        (->select stay
                  [:map {:projections projections}
                   (->select (w/postwalk-replace (rename-map-for-projection-spec projections) pushed) relation)])))))

(defn- push-selection-down-past-group-by [push-correlated? z]
  (r/zmatch z
    [:select opts
     [:group-by group-by-opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [columns]} group-by-opts
          [pushed stay] (split-conjuncts #(and (or push-correlated? (no-correlated-columns? %))
                                               (not (predicate-depends-on-calculated-column? % columns)))
                                         conjuncts)]
      (when (seq pushed)
        (->select stay [:group-by group-by-opts (->select pushed relation)])))))

(defn- push-selection-down-past-join [push-correlated? z]
  (r/zmatch z
    [:select opts
     [join-op join-map lhs rhs]]
    ;;=>
    (when (contains?
            #{:cross-join :join :semi-join :anti-join :left-outer-join :single-join :mark-join} ;TODO full-outer-join
            join-op)
      (let [{:keys [conjuncts]} opts
            {lhs-conjuncts :lhs, rhs-conjuncts :rhs, stay :stay}
            (group-by (fn [predicate]
                        (cond
                          (not (or push-correlated? (no-correlated-columns? predicate))) :stay
                          (columns-in-predicate-present-in-relation? lhs predicate) :lhs
                          (and (contains? #{:cross-join :join} join-op)
                               (columns-in-predicate-present-in-relation? rhs predicate)) :rhs
                          :else :stay))
                      conjuncts)]
        (when (or lhs-conjuncts rhs-conjuncts)
          (->select stay
                    [join-op join-map
                     (->select lhs-conjuncts lhs)
                     (->select rhs-conjuncts rhs)]))))))

(defn- remove-superseded-projects [z]
  (r/zmatch z
    [:project opts-1
     [:project opts-2
      relation]]
    ;;=>
    (let [{projections-1 :projections} opts-1
          {projections-2 :projections} opts-2
          p1-map (for [p projections-1]
                   (cond
                     (column? p) (MapEntry/create p p)
                     (map? p) (first p)))]
      (cond
        (and (every? some? p1-map)
             (every? column? (vals p1-map))
             (distinct? (vals p1-map)))
        (let [p2-map (->> (for [p projections-2]
                            (cond
                              (column? p) (MapEntry/create p p)
                              (map? p) p))
                          (into {}))]
          [:project {:projections (vec (for [[col expr] p1-map]
                                          {col (get p2-map expr)}))}
           relation])

        (and (every? symbol? projections-1)
             (not (every? symbol? projections-2))
             (= projections-1 (mapv ->projected-column projections-2)))
        [:project {:projections projections-2} relation]))

    [:project opts
     relation]
    ;;=>
    (let [{:keys [projections]} opts]
      (when (and (every? symbol? projections)
                 (= (set projections) (set (relation-columns relation))))
        relation))))

(defn- add-selection-to-scan-predicate [z]
  (r/zmatch z
    [:select opts
     [:scan scan-opts]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [columns] :as scan-opts-map} scan-opts
          underlying-scan-columns (set (map ->projected-column columns))
          {:keys [scan-columns stay]}
          (reduce
            (fn [{:keys [scan-columns stay] :as acc} predicate]
              (let [expr-columns-also-in-scan-columns
                    (set/intersection underlying-scan-columns
                                      (set (flatten (if (coll? predicate)
                                                      (seq predicate)
                                                      [predicate]))))]
                (if-let [single-column (when (= 1 (count expr-columns-also-in-scan-columns))
                                         (first expr-columns-also-in-scan-columns))]
                  {:scan-columns
                   (vec (for [column-or-select-expr scan-columns
                              :let [column (->projected-column column-or-select-expr)]]
                          (if (= single-column column)
                            (if (extend-projection? column-or-select-expr)
                              (update column-or-select-expr column (partial merge-conjunctions predicate))
                              {column predicate})
                            column-or-select-expr)))
                   :stay stay}
                  (update acc :stay conj predicate))))
            {:scan-columns columns :stay []}
            conjuncts)]
      (when-not (= columns scan-columns)
        (->select stay [:scan (assoc scan-opts-map :columns scan-columns)])))))

;; Decorrelation rules.

;; http://citeseerx.ist.psu.edu/viewdoc/download?doi=10.1.1.563.8492&rep=rep1&type=pdf "Orthogonal Optimization of Subqueries and Aggregation"
;; http://www.cse.iitb.ac.in/infolab/Data/Courses/CS632/2010/Papers/subquery-proc-elhemali-sigmod07.pdf "Execution Strategies for SQL Subqueries"
;; https://www.microsoft.com/en-us/research/wp-content/uploads/2016/02/tr-2000-31.pdf "Parameterized Queries and Nesting Equivalences"

;; TODO: We'll skip any rule that duplicates the independent relation
;; for now (5-7). The remaining rules are implemented using the
;; current rewrite framework, and attempts to take renames, parameters
;; and moving the right parts of the tree into place to ensure they
;; fire. Things missed will still work, it will just stay as Apply
;; operators, so one can chip away at this making it detect more cases
;; over time.

;; This will require us adding support for ROW_NUMBER() OVER() so we
;; can generate unique rows when translating group by (7-9). OVER is a
;; valid (empty) window specification. This value is 1 based.

;; Rules from 2001 paper:

;; 1.
;; R A⊗ E = R ⊗true E,
;; if no parameters in E resolved from R

;; 2.
;; R A⊗(σp E) = R ⊗p E,
;; if no parameters in E resolved from R

;; 3.
;; R A× (σp E) = σp (R A× E)

;; 4.
;; R A× (πv E) = πv ∪ columns(R) (R A× E)

;; 5.
;; R A× (E1 ∪ E2) = (R A× E1) ∪ (R A× E2)

;; 6.
;; R A× (E1 − E2) = (R A× E1) − (R A× E2)

;; 7.
;; R A× (E1 × E2) = (R A× E1) ⋈R.key (R A× E2)

;; 8.
;; R A× (G A,F E) = G A ∪ columns(R),F (R A× E)

;; 9.
;; R A× (G F1 E) = G columns(R),F' (R A⟕ E)

;; Identities 7 through 9 require that R contain a key R.key.

(defn- correlated? [predicate]
  (not (no-correlated-columns? predicate)))

(defn- pull-correlated-selection-up-towards-apply [z]
  (r/zmatch z
    [:project project-opts
     [:select opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [projections]} project-opts
          p-map (->> (for [p projections]
                       (cond
                         (map? p) [(val (first p)) (key (first p))]
                         (symbol? p) [p p]))
                     (into {}))
          [correlated stay] (split-conjuncts correlated? conjuncts)]
      ;; all or none: a partial pull would sit between a mark-mode apply and this project,
      ;; and `pull-correlated-selection-up-past-apply-project` wouldn't see the rest
      (when (and (seq correlated)
                 (every? #(every? p-map (expr-symbols %)) correlated))
        (->select (w/postwalk-replace p-map correlated)
                  [:project {:projections projections}
                   (->select stay relation)])))

    [:map map-opts
     [:select opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [projections]} map-opts
          [pulled stay] (split-conjuncts correlated? conjuncts)]
      (when (seq pulled)
        (->select pulled [:map {:projections projections} (->select stay relation)])))

    [:cross-join _cross-join-opts lhs [:select opts rhs]]
    ;;=>
    (let [[pulled stay] (split-conjuncts correlated? (:conjuncts opts))]
      (when (seq pulled)
        (->select pulled [:cross-join {} lhs (->select stay rhs)])))

    [join-op join-map [:select opts lhs] rhs]
    ;;=>
    (let [[pulled stay] (split-conjuncts correlated? (:conjuncts opts))]
      (when (seq pulled)
        (->select pulled [join-op join-map (->select stay lhs) rhs])))

    [:join join-opts lhs [:select opts rhs]]
    ;;=>
    (let [[pulled stay] (split-conjuncts correlated? (:conjuncts opts))]
      (when (seq pulled)
        (->select pulled [:join join-opts lhs (->select stay rhs)])))

    [:left-outer-join join-opts lhs [:select opts rhs]] ;;TODO full-outer-join but also is this correct for LOJ
    ;;=>
    (let [[pulled stay] (split-conjuncts correlated? (:conjuncts opts))]
      (when (seq pulled)
        (->select pulled [:left-outer-join join-opts lhs (->select stay rhs)])))

    [:rename rename-opts
     [:select select-opts
      relation]]
    ;;=>
    (let [{:keys [conjuncts]} select-opts
          {:keys [prefix columns]} rename-opts
          col-mapping (cond-> {}
                        columns (into (set/map-invert columns))
                        prefix (into (->> (for [c (relation-columns relation)]
                                            [c (->col-sym (str prefix) (name c))])
                                          (into {}))))]
      (when (seq col-mapping)
        (let [[pulled stay] (split-conjuncts correlated? conjuncts)]
          (when (seq pulled)
            (->select (w/postwalk-replace col-mapping pulled)
                      [:rename rename-opts (->select stay relation)])))))

    [:group-by group-by-opts
     [:select opts
      relation]]
    ;;=>
    (let [grouping-cols (into #{} (filter symbol?) (:columns group-by-opts))]
      ;; a global aggregate emits its row whatever its input, so a filter above it isn't one below it
      (when (seq grouping-cols)
        (let [[pulled stay] (split-conjuncts #(and (correlated? %)
                                                   (set/subset? (expr-symbols %) grouping-cols))
                                             (:conjuncts opts))]
          (when (seq pulled)
            (->select pulled [:group-by group-by-opts (->select stay relation)])))))))

(defn- exists-mark? [{:keys [mark-join-projection]}]
  (and mark-join-projection
       (every? true? (vals mark-join-projection))))

(defn- pull-correlated-selection-up-past-apply-project
  "Only mark mode: it outputs no dependent-side column, so the widened projection isn't seen above the :apply."
  [z]
  (r/zmatch z
    [:apply apply-opts independent-relation
     [:project project-opts
      [:select select-opts
       dependent-relation]]]
    ;;=>
    (let [{:keys [mode]} apply-opts
          {:keys [conjuncts]} select-opts]
      (when (and (= mode :mark-join)
                 (not (exists-mark? apply-opts)))
        (let [{:keys [projections]} project-opts
              output-cols (set (map ->projected-column projections))
              p-map (->> (for [p projections
                               :let [[out in] (if (map? p) (first p) [p p])]
                               :when (column? in)]
                           [in out])
                         (into {}))
              extra-cols-of (fn [predicate] (remove p-map (expr-symbols predicate)))
              [pulled stay] (split-conjuncts correlated? conjuncts)]
          (when (and (some (comp seq extra-cols-of) pulled)
                     (not-any? output-cols (mapcat extra-cols-of pulled)))
            [:apply apply-opts independent-relation
             (->select (w/postwalk-replace p-map pulled)
                       [:project {:projections (into projections (distinct) (mapcat extra-cols-of pulled))}
                        (->select stay dependent-relation)])]))))))

(defn parameters-referenced-in-relation? [dependent-relation parameters]
  (let [apply-symbols (set parameters)
        found? (atom false)]
    (w/prewalk
      #(if (contains? apply-symbols %)
         (reset! found? true)
         %)
      dependent-relation)
    @found?))

(defn- remove-unused-correlated-columns [columns dependent-relation]
  (->> columns
       (filter (comp (partial parameters-referenced-in-relation? dependent-relation) hash-set val))
       (into {})))

(defn- columns-disjoint? [independent-relation dependent-columns]
  (not-any? (set (relation-columns independent-relation)) dependent-columns))

(def ^:dynamic *gensym* gensym)

(defn gen-row-number []
  (symbol (str "_" (*gensym* "row_number"))))

(defn- decorrelate-group-by-apply [post-group-by-projection group-by-columns
                                   apply-mode columns independent-relation dependent-relation]
  (when (columns-disjoint? independent-relation
                           (concat (relation-columns dependent-relation)
                                   (map ->projected-column group-by-columns)))
    (let [independent-projection (relation-columns independent-relation)
          smap (set/map-invert columns)
          row-number-sym (gen-row-number)
          columns (remove-unused-correlated-columns columns dependent-relation)
          post-group-by-projection (remove symbol? post-group-by-projection)
          row-count? #(and (seq? %) (= 'row-count (first %)))
          count-star? (seq (filter (comp row-count? val first) group-by-columns))
          dep-countable-sym (symbol (str "_" (*gensym* "dep_countable")))]
      (cond->> [:group-by {:columns (vec
                                     (concat
                                      independent-projection
                                      [row-number-sym]
                                      (w/postwalk-replace smap
                                                          (if count-star?
                                                            (map #(let [[col agg] (first %)]
                                                                    (if (row-count? agg)
                                                                      {col (list* 'count dep-countable-sym (rest agg))}
                                                                      %))
                                                                 group-by-columns)
                                                            group-by-columns))))}
                [:apply (->apply-opts {:mode apply-mode, :columns columns})
                 [:map {:projections [{row-number-sym '(row-number)}]}
                  independent-relation]
                 (if count-star?
                   [:map {:projections [{dep-countable-sym 1}]}
                    dependent-relation]
                   dependent-relation)]]
        (not-empty post-group-by-projection)
        (conj [:map {:projections (vec (w/postwalk-replace
                                            smap
                                            post-group-by-projection))}])))))

(defn- decorrelate-apply-rule-1
  "R A⊗ E = R ⊗true E
  if no parameters in E resolved from R"
  [z]
  (r/zmatch
    z
    [:apply opts independent-relation dependent-relation]
    ;;=>
    (let [{:keys [mode columns mark-join-projection]} opts]
      (when-not (parameters-referenced-in-relation? dependent-relation (vals columns))
        (case mode
          :cross-join [:cross-join {} independent-relation dependent-relation]
          (:semi-join :anti-join :left-outer-join :single-join) [mode {:conditions []} independent-relation dependent-relation]
          :mark-join [:mark-join
                      {:conditions []
                       :mark-spec (w/postwalk-replace (set/map-invert columns) (update-vals mark-join-projection vector))}
                      independent-relation dependent-relation]
          nil)))))

(defn- select-mark-join->semi-join [z]
  (r/zmatch z
    [:select opts
     [:mark-join mark-join-opts lhs rhs]]
    ;; =>
    (let [{:keys [conjuncts]} opts
          {:keys [conditions mark-spec]} mark-join-opts
          [mj-col mark-exprs] (first mark-spec)
          mark-conjunct? #(or (= % mj-col)
                              (and (= % (list 'not mj-col))
                                   (= mark-exprs [true])))]
      (when-let [mark-conjunct (first (filter mark-conjunct? conjuncts))]
        (let [stay (remove #(= % mark-conjunct) conjuncts)]
          (when-not (some #(contains? (set (expr-symbols %)) mj-col) stay)
            (->select stay
                      [:map {:projections [{mj-col true}]}
                       (if (= mark-conjunct mj-col)
                         [:semi-join {:conditions (into conditions (remove true?) mark-exprs)}
                          lhs rhs]
                         [:anti-join {:conditions conditions}
                          lhs rhs])])))))))

(defn- apply-table-col->unnest [z]
  (r/zmatch z
    [:apply opts
     lhs
     [:table table-opts]]
    ;; =>
    (let [{:keys [mode columns]} opts
          {:keys [column]} table-opts]
      (when (and (= mode :cross-join) column)
        (let [[unnest-col unnest-expr] (first column)
              unnest-expr (w/postwalk-replace (set/map-invert columns) unnest-expr)
              unnest-sym (symbol (str "_" (*gensym* "unnest")))]
          [:unnest {:columns {unnest-col unnest-sym}}
           [:map {:projections [{unnest-sym unnest-expr}]}
            lhs]])))

    [:apply opts
     lhs
     [:map map-opts
      [:table table-opts]]]
    ;; =>
    (let [{:keys [mode columns]} opts
          {:keys [projections]} map-opts
          {:keys [column]} table-opts]
      (when (and (= mode :cross-join)
                 column
                 (= 1 (count projections))
                 (map? (first projections))
                 (= '(local-row-number) (val (ffirst projections))))
        (let [[unnest-col unnest-expr] (first column)
              unnest-expr (w/postwalk-replace (set/map-invert columns) unnest-expr)
              unnest-sym (symbol (str "_" (*gensym* "unnest")))]
          [:unnest {:columns {unnest-col unnest-sym}, :ordinality-column (key (ffirst projections))}
           [:map {:projections [{unnest-sym unnest-expr}]}
            lhs]])))))

(defn- decorrelate-apply-rule-2
  "R A⊗(σp E) = R ⊗p E
  if no parameters in E resolved from R"
  [z]
  (r/zmatch
    z
    [:apply opts independent-relation
     [:select select-opts dependent-relation]]
    ;;=>
    (let [{:keys [conjuncts]} select-opts
          {:keys [mode columns mark-join-projection]} opts
          [correlated stay] (split-conjuncts correlated? conjuncts)]
      (when (and (seq correlated)
                 (columns-disjoint? independent-relation (relation-columns dependent-relation)))
        (when-not (parameters-referenced-in-relation?
                    dependent-relation
                    (vals columns))
          [(if (= mode :cross-join)
             :join
             mode)
           (w/postwalk-replace (set/map-invert columns)
                               (cond-> {:conditions correlated}
                                 (= mode :mark-join) (assoc :mark-spec (update-vals mark-join-projection vector))))
           independent-relation (->select stay dependent-relation)])))))

(defn- decorrelate-apply-rule-3
  "R A× (σp E) = σp (R A× E)"
  [z]
  (r/zmatch z
    [:apply opts independent-relation [:select select-opts dependent-relation]]
    ;;=>
    (let [{:keys [conjuncts]} select-opts
          {:keys [mode columns]} opts]
      (when (and (= mode :cross-join)
                 (columns-disjoint? independent-relation (relation-columns dependent-relation)))
        (let [[correlated stay] (split-conjuncts correlated? conjuncts)]
          (when (seq correlated)
            (->select (w/postwalk-replace (set/map-invert columns) correlated)
                      (let [dependent-relation (->select stay dependent-relation)
                            columns (remove-unused-correlated-columns columns dependent-relation)]
                        [:apply (->apply-opts {:mode :cross-join, :columns columns}) independent-relation dependent-relation]))))))))

(defn- decorrelate-apply-rule-4
  "R A× (πv E) = πv ∪ columns(R) (R A× E)"
  [z]
  (r/zmatch z
    [:apply opts independent-relation [:project project-opts dependent-relation]]
    ;;=>
    (let [{:keys [mode columns]} opts
          {:keys [projections]} project-opts]
      (when (and (= mode :cross-join)
                 (columns-disjoint? independent-relation (relation-columns dependent-relation)))
        [:project {:projections (vec (concat (relation-columns independent-relation)
                                             (w/postwalk-replace (set/map-invert columns) projections)))}
         (let [columns (remove-unused-correlated-columns columns dependent-relation)]
           [:apply (->apply-opts {:mode :cross-join, :columns columns}) independent-relation dependent-relation])]))))

(defn- decorrelate-apply-rule-8
  "R A× (G A,F E) = G A ∪ columns(R),F (R A× E)"
  [z]
  (r/zmatch z
    [:apply opts independent-relation
     [:project project-opts
      [:group-by group-by-opts
       dependent-relation]]]
    ;;=>
    (let [{:keys [mode columns]} opts
          {:keys [projections]} project-opts
          group-by-columns (:columns group-by-opts)]
      (when (= mode :cross-join)
        (decorrelate-group-by-apply projections group-by-columns
                                    :cross-join columns independent-relation dependent-relation)))

    [:apply opts independent-relation
     [:group-by group-by-opts
      dependent-relation]]
    ;;=>
    (let [{:keys [mode columns]} opts
          group-by-columns (:columns group-by-opts)]
      (when (= mode :cross-join)
        (decorrelate-group-by-apply nil group-by-columns
                                    :cross-join columns independent-relation dependent-relation)))))

(defn- contains-invalid-rule-9-agg-fns?
  "Rule 9 requires that agg-fn(null) = agg-fn(empty-rel) this isn't true for these fns"
  [group-by-specs]
  (let [found? (volatile! false)]
    (w/prewalk
     #(if (and (contains? #{'array-agg 'array_agg 'vec-agg 'vec_agg} %)
               (not (column? %)))
        (vreset! found? true)
        %)
     group-by-specs)
    @found?))

(defn- decorrelate-apply-rule-9
  "R A× (G F1 E) = G columns(R),F' (R A⟕ E)"
  [z]
  (r/zmatch z
    [:apply opts
     independent-relation
     [:project project-opts
      [:group-by group-by-opts
       dependent-relation]]]
    ;;=>
    (let [{:keys [mode columns]} opts
          {:keys [projections]} project-opts
          group-by-columns (:columns group-by-opts)]
      (when (and (= mode :single-join)
                 (not (contains-invalid-rule-9-agg-fns? group-by-columns)))
        (decorrelate-group-by-apply projections group-by-columns
                                    :left-outer-join columns independent-relation dependent-relation)))

    [:apply opts
     independent-relation
     [:group-by group-by-opts
      dependent-relation]]
    ;;=>
    (let [{:keys [mode columns]} opts
          group-by-columns (:columns group-by-opts)]
      (when (and (= mode :single-join)
                 (not (contains-invalid-rule-9-agg-fns? group-by-columns)))
        (decorrelate-group-by-apply nil group-by-columns
                                    :left-outer-join columns independent-relation dependent-relation)))))

(defn- as-equi-condition [expr lhs rhs]
  (when (equals-predicate? expr)
    (let [[_ expr1 expr2] expr
          expr-side
          #(cond (all-columns-in-relation? % lhs) :lhs
                 (all-columns-in-relation? % rhs) :rhs)
          expr1-side (expr-side expr1)
          expr2-side (expr-side expr2)]
      (when (and expr1-side
                 expr2-side
                 (not= expr1-side expr2-side))
        (case expr1-side
          :lhs {expr1 expr2}
          :rhs {expr2 expr1})))))

(defn- optimize-join-expression [join-expressions lhs rhs]
  (if (some map? join-expressions)
    join-expressions
    (->> join-expressions
         (mapcat #(flatten-expr and-predicate? %))
         (mapv (fn [join-clause] (or (as-equi-condition join-clause lhs rhs) join-clause))))))

(defn- rewrite-equals-predicates-in-join-as-equi-join-map [z]
  (r/zcase z
    (:join :semi-join :anti-join :left-outer-join :single-join :mark-join :full-outer-join)
    (r/zmatch
      z
      [join-type opts lhs rhs]
      (let [{:keys [conditions]} opts
            new-conditions (optimize-join-expression conditions lhs rhs)]
        (when (not= new-conditions conditions)
          [join-type (assoc opts :conditions new-conditions) lhs rhs])))

    nil))

(defn remove-redundant-projects [z]
  ;; assumes you wont ever have a project like [] whos job is to return an empty rel
  (r/zmatch z
    [:apply opts i
     [:project project-opts dependent-relation]]
    ;;=>
    (when (and (= (:mode opts) :mark-join) (exists-mark? opts))
      [:apply (->apply-opts opts) i dependent-relation])

    [:semi-join join-opts i
     [:project project-opts dependent-relation]]
    ;;=>
    (let [{:keys [projections]} project-opts]
      (when (every? symbol? projections)
        [:semi-join join-opts i dependent-relation]))

    [:anti-join join-opts i
     [:project project-opts dependent-relation]]
     ;;=>
     (let [{:keys [projections]} project-opts]
       (when (every? symbol? projections)
         [:anti-join join-opts i dependent-relation]))

    [:group-by c
     [:project project-opts dependent-relation]]
     ;;=>
     (let [{:keys [projections]} project-opts]
       (when (every? symbol? projections)
         [:group-by c dependent-relation]))))

(defn- fusable-sorts? [outer-opts inner-opts]
  (and (empty? (:order-specs outer-opts))
       (nil? (:limit inner-opts))
       (not (and (:skip outer-opts) (:skip inner-opts)))))

(defn- numbers-rows? [projections]
  (some #{'row-number 'local-row-number}
        (tree-seq coll? seq projections)))

(defn- fusable-sort-beneath? [outer-opts relation]
  (case (first relation)
    :sort (fusable-sorts? outer-opts (second relation))
    (:project :map) (and (not (numbers-rows? (:projections (second relation))))
                         (recur outer-opts (last relation)))
    :rename (recur outer-opts (last relation))
    false))

(defn- push-sort-bounds-down-towards-sort [z]
  (letfn [(push-down [sort-opts op op-opts relation]
            (when (and (empty? (:order-specs sort-opts))
                       (fusable-sort-beneath? sort-opts [op op-opts relation]))
              [op op-opts [:sort sort-opts relation]]))]
    (r/zmatch z
      [:sort sort-opts [:project project-opts relation]]
      ;;=>
      (push-down sort-opts :project project-opts relation)

      [:sort sort-opts [:map map-opts relation]]
      ;;=>
      (push-down sort-opts :map map-opts relation)

      [:sort sort-opts [:rename rename-opts relation]]
      ;;=>
      (push-down sort-opts :rename rename-opts relation))))

(defn- fuse-sorts [z]
  (r/zmatch z
    [:sort outer-opts [:sort inner-opts relation]]
    ;;=>
    (when (fusable-sorts? outer-opts inner-opts)
      [:sort (into inner-opts (filter val) (select-keys outer-opts [:skip :limit]))
       relation])))

(defn push-semi-and-anti-joins-down [z]
  (r/zmatch
    z
    [:semi-join join-opts
     [:cross-join _cross-join-opts inner-lhs inner-rhs]
     rhs]
    ;;=>
    (let [{:keys [conditions]} join-opts]
      (cond (all-columns-across-both-relations-with-one-in-each? conditions inner-lhs rhs)
            [:cross-join {}
             [:semi-join join-opts inner-lhs rhs]
             inner-rhs]

            (all-columns-across-both-relations-with-one-in-each? conditions inner-rhs rhs)
            [:cross-join {}
             inner-lhs
             [:semi-join join-opts inner-rhs rhs]]))

    [:anti-join join-opts
     [:cross-join _cross-join-opts inner-lhs inner-rhs]
     rhs]
    ;;=>
    (let [{:keys [conditions]} join-opts]
      (cond (all-columns-across-both-relations-with-one-in-each? conditions inner-lhs rhs)
            [:cross-join {}
             [:anti-join join-opts inner-lhs rhs]
             inner-rhs]

            (all-columns-across-both-relations-with-one-in-each? conditions inner-rhs rhs)
            [:cross-join {}
             inner-lhs
             [:anti-join join-opts inner-rhs rhs]]))

    [:semi-join join-opts
     [:join inner-join-opts inner-lhs inner-rhs]
     rhs]
    ;;=>
    (let [{:keys [conditions]} join-opts]
      (cond (all-columns-across-both-relations-with-one-in-each? conditions inner-lhs rhs)
            [:join inner-join-opts
             [:semi-join join-opts inner-lhs rhs]
             inner-rhs]

            (all-columns-across-both-relations-with-one-in-each? conditions inner-rhs rhs)
            [:join inner-join-opts
             inner-lhs
             [:semi-join join-opts inner-rhs rhs]]))

    [:anti-join join-opts
     [:join inner-join-opts inner-lhs inner-rhs]
     rhs]
    ;;=>
    (let [{:keys [conditions]} join-opts]
      (cond (all-columns-across-both-relations-with-one-in-each? conditions inner-lhs rhs)
            [:join inner-join-opts
             [:anti-join join-opts inner-lhs rhs]
             inner-rhs]

            (all-columns-across-both-relations-with-one-in-each? conditions inner-rhs rhs)
            [:join inner-join-opts
             inner-lhs
             [:anti-join join-opts inner-rhs rhs]]))

    [:semi-join join-opts
     [:map map-opts
      inner-lhs]
     inner-rhs]
    ;; =>
    (let [{:keys [conditions]} join-opts
          {:keys [projections]} map-opts]
      (when-not (predicate-depends-on-calculated-column? conditions projections)
        [:map {:projections projections}
         [:semi-join {:conditions (w/postwalk-replace (rename-map-for-projection-spec projections) conditions)}
          inner-lhs inner-rhs]]))

    [:anti-join join-opts
     [:map map-opts
      inner-lhs]
     inner-rhs]
    ;; =>
    (let [{:keys [conditions]} join-opts
          {:keys [projections]} map-opts]
      (when-not (predicate-depends-on-calculated-column? conditions projections)
        [:map {:projections projections}
         [:anti-join {:conditions (w/postwalk-replace (rename-map-for-projection-spec projections) conditions)}
          inner-lhs inner-rhs]]))))

(defn- promote-selection-to-mega-join [z]
  (r/zmatch
    z
    [:select opts
     [:mega-join mega-join-opts rels]]
    ;;=>
    (let [{:keys [conjuncts]} opts
          {:keys [conditions]} mega-join-opts
          [promoted stay] (split-conjuncts #(columns-in-predicate-present-in-relation? [:mega-join mega-join-opts rels] %)
                                           conjuncts)]
      (when (seq promoted)
        (->select stay [:mega-join {:conditions (into conditions promoted)} rels])))))

(defn- split-conjunctions-in-join-conditions [z]
  (r/zcase z
    (:mega-join :join :semi-join :anti-join :left-outer-join :single-join :full-outer-join)
    (let [[op {:keys [conditions] :as opts} & rels] (r/znode z)]
      (when (some and-predicate? conditions)
        (into [op (assoc opts :conditions (vec (mapcat #(flatten-expr and-predicate? %) conditions)))] rels)))

    nil))

(def ^:private join-condition-pushable-sides
  {:join #{0 1}
   :semi-join #{0 1}
   ;; these still output a left row that fails a left-only condition
   :anti-join #{1}
   :left-outer-join #{1}
   :single-join #{1}})

(defn- push-conditions-into-relations [conditions rels pushable-rel-idx?]
  (let [pushes (for [[cond-idx condition] (map-indexed vector conditions)
                     ;; an XTQL unification map {v v} names one column on both inputs, so it looks local to each
                     :when (not (map? condition))
                     [rel-idx rel] (map-indexed vector rels)
                     :when (and (pushable-rel-idx? rel-idx)
                                (columns-in-predicate-present-in-relation? rel condition))]
                 {:cond-idx cond-idx, :rel-idx rel-idx, :condition condition})]
    (when (seq pushes)
      (let [pushed-cond-idxs (into #{} (map :cond-idx) pushes)
            pushes-by-rel (group-by :rel-idx pushes)]
        {:conditions (into [] (keep-indexed (fn [idx condition]
                                              (when-not (pushed-cond-idxs idx) condition)))
                           conditions)
         :rels (into [] (map-indexed (fn [idx rel]
                                       (->select (map :condition (get pushes-by-rel idx)) rel)))
                     rels)}))))

(defn- push-join-conditions-into-inputs [z]
  (r/zmatch
    z
    [:mega-join opts rels]
    ;;=>
    (when-let [{:keys [conditions rels]} (push-conditions-into-relations (:conditions opts) rels (constantly true))]
      [:mega-join (assoc opts :conditions conditions) rels])

    [join-op opts lhs rhs]
    ;;=>
    (when-let [pushable-sides (join-condition-pushable-sides join-op)]
      (when-let [{:keys [conditions], [lhs rhs] :rels} (push-conditions-into-relations (:conditions opts) [lhs rhs] pushable-sides)]
        [join-op (assoc opts :conditions conditions) lhs rhs]))))

(def ^:private push-correlated-selection-down-past-join (partial push-selection-down-past-join true))
(def ^:private push-correlated-selection-down-past-rename (partial push-selection-down-past-rename true))
(def ^:private push-correlated-selection-down-past-project (partial push-selection-down-past-project true))
(def ^:private push-correlated-selection-down-past-unnest (partial push-selection-down-past-unnest true))
(def ^:private push-correlated-predicate-down-past-period-constructor (partial push-predicate-down-past-period-constructor true))
(def ^:private push-correlated-selection-down-past-group-by (partial push-selection-down-past-group-by true))

(def ^:private push-decorrelated-selection-down-past-join (partial push-selection-down-past-join false))
(def ^:private push-decorrelated-selection-down-past-rename (partial push-selection-down-past-rename false))
(def ^:private push-decorrelated-selection-down-past-project (partial push-selection-down-past-project false))
(def ^:private push-decorrelated-selection-down-past-unnest (partial push-selection-down-past-unnest false))
(def ^:private push-decorrelated-predicate-down-past-period-constructor (partial push-predicate-down-past-period-constructor false))
(def ^:private push-decorrelated-selection-down-past-group-by (partial push-selection-down-past-group-by false))

;; Logical plan API

(def ^:private optimise-plan-rules
  [#'merge-selects
   #'promote-selection-cross-join-to-join
   #'promote-selection-to-join
   #'promote-selection-to-mega-join
   #'split-conjunctions-in-join-conditions
   #'push-join-conditions-into-inputs
   #'push-selection-down-past-apply
   #'push-correlated-selection-down-past-join
   #'push-correlated-selection-down-past-rename
   #'push-correlated-selection-down-past-project
   #'push-correlated-selection-down-past-unnest
   #'push-correlated-predicate-down-past-period-constructor
   #'optimise-select-expressions
   #'push-correlated-selection-down-past-group-by
   #'remove-superseded-projects
   #'push-semi-and-anti-joins-down
   #'add-selection-to-scan-predicate
   #'push-sort-bounds-down-towards-sort
   #'fuse-sorts])

(def ^:private decorrelate-plan-rules
  [#'merge-selects
   #'remove-superseded-projects
   #'pull-correlated-selection-up-towards-apply
   #'remove-redundant-projects
   #'pull-correlated-selection-up-past-apply-project
   #'push-selection-down-past-apply
   #'push-decorrelated-selection-down-past-join
   #'push-decorrelated-selection-down-past-rename
   #'push-decorrelated-selection-down-past-project
   #'push-decorrelated-selection-down-past-unnest
   #'push-decorrelated-predicate-down-past-period-constructor
   #'push-decorrelated-selection-down-past-group-by
   #'decorrelate-apply-rule-1
   #'select-mark-join->semi-join
   #'apply-table-col->unnest
   #'decorrelate-apply-rule-2
   #'decorrelate-apply-rule-3
   #'decorrelate-apply-rule-4
   #'decorrelate-apply-rule-8
   #'decorrelate-apply-rule-9])

(defn rewrite-plan
  ([plan] (rewrite-plan plan {}))

  ([plan {:keys [decorrelate? instrument-rules?], :or {decorrelate? true, instrument-rules? false}}]
   (let [!fired-rules (atom [])]
     (binding [*gensym* (util/seeded-gensym "_" 0)]
       (letfn [(instrument-rule [f]
                 (fn [z]
                   (when-let [successful-rewrite (f z)]
                     (swap! !fired-rules conj
                            [(name (.toSymbol ^Var f))
                             (r/znode z)
                             successful-rewrite
                             "=================="])
                     successful-rewrite)))
               (instrument-rules [rules]
                 (->> rules
                      (mapv (if instrument-rules? instrument-rule deref))
                      (apply some-fn)))]
         (-> (->> plan
                  (r/vector-zip)
                  (#(if decorrelate?
                      (r/innermost (r/mono-tp (instrument-rules decorrelate-plan-rules)) %)
                      %))
                  (r/innermost (r/mono-tp (instrument-rules optimise-plan-rules)))
                  (r/topdown (r/adhoc-tp r/id-tp (instrument-rules [#'rewrite-equals-predicates-in-join-as-equi-join-map])))
                  (r/innermost (r/mono-tp (instrument-rules [#'merge-joins-to-mega-join])))
                  (r/node))))))))

(defn validate-plan [plan]
  (when-not (s/valid? ::logical-plan plan)
    (throw (err/fault ::invalid-plan
                      (s/explain-str ::logical-plan plan)
                      {:plan plan, :explain-data (s/explain-data ::logical-plan plan)}))))
