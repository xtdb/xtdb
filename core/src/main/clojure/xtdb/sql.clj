(ns xtdb.sql
  (:require [clojure.edn :as edn]
            [clojure.set :as set]
            [clojure.string :as str]
            [clojure.tools.logging :as log]
            [clojure.walk :as w]
            [xtdb.antlr :as antlr]
            [xtdb.api :as xt]
            [xtdb.error :as err]
            [xtdb.information-schema :as info-schema]
            [xtdb.logical-plan :as lp]
            [xtdb.table :as table]
            [xtdb.time :as time]
            [xtdb.types :as types]
            [xtdb.util :as util]
            [xtdb.xtql :as xtql]
            [xtdb.xtql.plan :as xtql.plan])
  (:import (clojure.lang MapEntry)
           (com.github.benmanes.caffeine.cache Cache Caffeine LoadingCache)
           (java.net URI)
           (java.time Duration LocalDate LocalTime OffsetTime ZoneOffset)
           (java.util Collection HashMap HashSet IdentityHashMap LinkedHashSet Map SequencedSet Set UUID)
           java.util.function.Function
           (org.antlr.v4.runtime ParserRuleContext)
           (org.antlr.v4.runtime.tree ParseTree)
           (org.apache.arrow.memory BufferAllocator)
           (org.apache.arrow.vector.types.pojo Field)
           (org.apache.commons.codec.binary Hex)
           (xtdb.tx TxOp$PatchDocs TxOp$PutDocs)
           (xtdb.antlr Sql$CommonValueExpr0Context Sql$DirectlyExecutableStatementContext Sql$DynamicParameterContext Sql$FunctionCallContext Sql$XtqlQueryContext Sql$GroupByClauseContext Sql$HavingClauseContext Sql$JoinSpecificationContext Sql$JoinTypeContext Sql$ObjectNameAndValueContext Sql$OrderByClauseContext Sql$QualifiedOperatorContext Sql$QualifiedRenameColumnContext Sql$QuerySpecificationContext Sql$QueryTailContext Sql$RenameColumnContext Sql$RowValueListContext Sql$SearchedWhenClauseContext Sql$SelectClauseContext Sql$SetClauseContext Sql$SimpleWhenClauseContext Sql$SortSpecificationContext Sql$SortSpecificationListContext Sql$AggregateFilterClauseContext Sql$WhenOperandContext Sql$WhereClauseContext Sql$WithTimeZoneContext Sql$WrappedExprContext SqlLexer SqlVisitor)
           (xtdb.arrow RelationReader VectorReader)
           (xtdb.query DmlCacheKey ParsedStatement$Dml SqlParser SqlPlanner)
           (xtdb.xtql QueryWithParams)
           xtdb.api.TableRef
           (xtdb.util StringUtil Uris)))

(defn- ->insertion-ordered-set [coll]
  (LinkedHashSet. ^Collection (vec coll)))

(defprotocol PlanError
  (error-string [err]))

(defn- add-err! [{:keys [!errors]} err]
  (swap! !errors conj err)
  nil)

(defn- add-warning! [{:keys [!warnings]} err]
  (swap! !warnings conj err)
  nil)

(declare ->ExprPlanVisitor map->ExprPlanVisitor ->QueryPlanVisitor)

(defn accept-visitor [visitor ^ParserRuleContext ctx]
  (.accept ctx visitor))

(def ->col-sym lp/->col-sym)

(defn identifier-sym [^ParserRuleContext ctx]
  (some-> ctx
          (.accept (reify SqlVisitor
                     (visitAsClause [this ctx]
                       (if-let [label (.columnLabel ctx)]
                         (.accept label this)
                         'default))

                     (visitColumnLabel [this ctx]
                       (if-let [id (.identifier ctx)]
                         (.accept id this)
                         (symbol (util/str->normal-form-str (.getText ctx)))))

                     (visitTargetTable [this ctx]
                       (let [tn (-> (.tableName ctx) (.accept this))]
                         (if-let [sn (some-> (.schemaName ctx) (.accept this))]
                           (symbol (str sn) (str tn))
                           tn)))

                     (visitTableAlias [this ctx] (-> (.correlationName ctx) (.accept this)))
                     (visitColumnName [this ctx] (-> (.identifier ctx) (.accept this)))

                     (visitRegularIdentifier [_ ctx] (symbol (util/str->normal-form-str (.getText ctx))))

                     (visitDelimitedIdentifier [_ ctx]
                       (let [di-str (.getText ctx)]
                         (symbol (subs di-str 1 (dec (count di-str))))))))))

(defrecord QueryExpr [plan col-syms])

(defprotocol Scope
  (available-cols [scope])
  (-find-cols [scope chain excl-cols]))

(defprotocol PlanRelation
  (plan-rel [scope]))

(extend-protocol Scope
  nil
  (available-cols [_])
  (-find-cols [_ _ _]))

(extend-protocol PlanRelation
  nil
  (plan-rel [_]
    [:table {:rows [{}]}]))

(defn- find-cols
  ([scope chain] (find-cols scope chain #{}))
  ([scope chain excl-cols] (-find-cols scope chain excl-cols)))

(defn- find-col [scope chain]
  (let [[match & more-matches] (find-cols scope chain)]
    (assert (nil? more-matches) (str "multiple decls: " {:matches (cons match more-matches), :chain chain}))
    match))

(defrecord AmbiguousColumnReference [chain]
  PlanError
  (error-string [_] (format "Ambiguous column reference: %s" (str/join "." (reverse chain)))))

(defrecord BaseTableNotFound [table-chain tx-db-name]
  PlanError
  (error-string [_]
    (let [written (filter some? table-chain)]
      (cond-> (format "Table not found: %s" (str/join "." written))
        ;; unqualified inside a tx is an ordinary missing table; it's the qualified miss that reads as a
        ;; database reference, and reporting only "not found" for one sends the user hunting for a table
        ;; that exists.
        (and tx-db-name (> (count written) 1))
        (str (format " - a transaction resolves tables only within its own database ('%s'), reading a two-part name as schema.table"
                     tx-db-name))))))

;; `table-chain` is the name as the user wrote it, so an unqualified target renders unqualified rather than
;; carrying the `public` the resolver filled in - and doesn't trip the qualified-name hint above.
(defn- table-not-found! [env table-chain]
  (add-err! env (->BaseTableNotFound table-chain (when (:tx-scoped? env) (:default-db env)))))

(defrecord AmbiguousTableReference [table-chain table-chains]
  PlanError
  (error-string [_]
    (format "Ambiguous table reference: %s -> %s"
            (str/join "." table-chain)
            (->> table-chains
                 (into #{} (map (fn [[db-name ^TableRef table]]
                                  (symbol (format "%s.%s.%s" db-name (.getSchemaName table) (.getTableName table))))))))))

(defrecord ColumnNotFound [chain]
  PlanError
  (error-string [_] (format "Column not found: %s" (str/join "." (reverse chain)))))

(defrecord SubqueryDisallowed []
  PlanError
  (error-string [_] "Subqueries are not allowed in this context"))

(defn- ->sq-sym [sym {:keys [!id-count]} ^Map !sq-refs]
  (when sym
    (if (:correlated-column? (meta sym))
      sym
      (.computeIfAbsent !sq-refs sym
                        (reify Function
                          (apply [_ sym]
                            (-> (symbol (format "?_sq_%s_%d" (name sym) (dec (swap! !id-count inc))))
                                (vary-meta assoc :correlated-column? true))))))))

(defrecord SubqueryScope [env, scope, ^Map !sq-refs]
  Scope
  (available-cols [_] (available-cols scope))

  (-find-cols [_ chain excl-cols]
    (not-empty (->> (find-cols scope chain excl-cols)
                    (mapv #(->sq-sym % env !sq-refs))))))

(defrecord CombinedScope [scopes]
  Scope
  (available-cols [_] (into #{} (mapcat available-cols) scopes))

  (-find-cols [_ chain excl-cols]
    (some #(not-empty (find-cols % chain excl-cols)) scopes)))

(defrecord SubqueryArityError [^long given-col-count]
  PlanError
  (error-string [_] (format "Subquery arity error: expected a single column, got %d" given-col-count)))

(defn- plan-sq [^ParserRuleContext sq-ctx, {:keys [!id-count] :as env}, scope, ^Map !subqs, {:keys [assert-single-col?] :as sq-opts}]
  (if-not !subqs
    (add-err! env (->SubqueryDisallowed))

    (let [sq-sym (-> (->col-sym (str "_sq_" (swap! !id-count inc)))
                     (vary-meta assoc :sq-out-sym? true))
          !sq-refs (HashMap.)
          query-plan (-> sq-ctx (.accept (->QueryPlanVisitor env (->SubqueryScope env scope !sq-refs))))
          sq-arity (count (:col-syms query-plan))]

      (when (and assert-single-col? (not= 1 sq-arity))
        (add-err! env (->SubqueryArityError sq-arity)))

      (.put !subqs sq-sym (-> sq-opts
                              (assoc :query-plan query-plan
                                     :sq-refs (into {} !sq-refs))))

      sq-sym)))

(defn- apply-sqs [plan subqs]
  (reduce-kv (fn [plan sq-sym {:keys [query-plan sq-type sq-refs] :as sq}]
               (case sq-type
                 :scalar [:apply {:mode :single-join, :columns sq-refs}
                          plan
                          [:project {:projections [{sq-sym (first (:col-syms query-plan))}]}
                           (:plan query-plan)]]

                 :nest-one [:apply {:mode :single-join, :columns sq-refs}
                            plan
                            [:project {:projections [{sq-sym (->> (for [col-sym (:col-syms query-plan)]
                                                                    (MapEntry/create (keyword col-sym) col-sym))
                                                                  (into {}))}]}
                             (:plan query-plan)]]

                 :nest-many [:apply {:mode :single-join, :columns sq-refs}
                             plan
                             [:group-by {:columns [{sq-sym (list 'array_agg sq-sym)}]}
                              [:project {:projections [{sq-sym (->> (for [col-sym (:col-syms query-plan)]
                                                                      (MapEntry/create (keyword col-sym) col-sym))
                                                                    (into {}))}]}
                               (:plan query-plan)]]]

                 :array-by-query [:apply {:mode :single-join, :columns sq-refs}
                                  plan
                                  [:group-by {:columns [{sq-sym (list 'vec_agg (first (:col-syms query-plan)))}]}
                                   (:plan query-plan)]]


                 :exists [:apply {:mode :mark-join, :columns sq-refs, :mark-join-projection {sq-sym true}}
                          plan
                          (:plan query-plan)]

                 :quantified-comparison (let [{:keys [expr op]} sq
                                              needle-col (->col-sym (str sq-sym "_needle"))
                                              needle-param (-> (symbol (str "?" sq-sym "_needle"))
                                                               (vary-meta assoc :correlated-column? true))]

                                          (if (and (:column? (meta expr))
                                                   (not (get sq-refs expr)))
                                            ;;can't apply shortcut if column is already mapped to existing param due to limitation
                                            ;;of input col as key in sq-refs param map
                                            [:apply
                                             {:mode :mark-join
                                              :columns (assoc sq-refs expr needle-param)
                                              :mark-join-projection {sq-sym (list op needle-param (first (:col-syms query-plan)))}}
                                             plan
                                             (:plan query-plan)]

                                            [:apply
                                             {:mode :mark-join
                                              :columns (assoc sq-refs needle-col needle-param)
                                              :mark-join-projection {sq-sym (list op needle-param (first (:col-syms query-plan)))}}
                                             [:map {:projections [{needle-col expr}]}
                                              plan]
                                             (:plan query-plan)]))))
             plan
             subqs))

(defrecord CTE [materialized? query-name cte-id plan col-syms])

(defrecord WithVisitor [env scope]
  SqlVisitor
  (visitWithClause [this ctx]
    (when (.RECURSIVE ctx)
      (throw (err/unsupported ::recursive-ctes "Recursive CTEs are not supported yet")))

    (let [ctes (java.util.LinkedHashMap.)]
      (doseq [^ParserRuleContext wle (.withListElement ctx)]
        (let [me (.accept wle (update-in this [:env :ctes] (fnil into {}) ctes))]
          (.put ctes (key me) (val me))))
      ctes))

  (visitWithListElement [{{:keys [!id-count]} :env} ctx]
    (let [query-name (identifier-sym (.queryName ctx))]
      (assert (nil? (.columnNameList ctx)) "Column aliases are not supported yet")

      (let [{:keys [plan col-syms]} (-> (.subquery ctx)
                                        (.accept (->QueryPlanVisitor env scope)))]
        ;; [query-name] so that we only match against table-chains of length 1
        (MapEntry/create [query-name]
                         (->CTE (boolean (.MATERIALIZED ctx))
                                query-name (symbol (str query-name "." (swap! !id-count inc)))
                                plan col-syms))))))

(defrecord TableTimePeriodSpecificationVisitor [expr-visitor]
  SqlVisitor
  (visitQueryValidTimePeriodSpecification [this ctx]
    (cond
      (.ALL ctx) {:for-valid-time :all-time}

      (.ONLY ctx) {:for-valid-time [:in
                                    (-> ctx (.from) (.accept expr-visitor))
                                    (-> ctx (.to) (.accept expr-visitor))]
                   :clamp-valid-time? true}

      :else {:for-valid-time (-> (.tableTimePeriodSpecification ctx)
                                 (.accept this))}))

  (visitQuerySystemTimePeriodSpecification [this ctx]
    (if (.ALL ctx)
      :all-time
      (-> (.tableTimePeriodSpecification ctx)
          (.accept this))))

  (visitTableAllTime [_ _] :all-time)

  (visitTableAsOf [_ ctx]
    [:at (-> ctx (.at) (.accept expr-visitor))])

  (visitTableBetween [_ ctx]
    [:between
     (-> ctx (.from) (.accept expr-visitor))
     (-> ctx (.to) (.accept expr-visitor))])

  (visitTableFromTo [_ ctx]
    [:in
     (-> ctx (.from) (.accept expr-visitor))
     (-> ctx (.to) (.accept expr-visitor))]))

(defrecord MultipleTimePeriodSpecifications []
  PlanError
  (error-string [_] "Multiple time period specifications were specified"))

(defrecord PeriodSpecificationDisallowedOnCte [table-name]
  PlanError
  (error-string [_] (format "Period specifications not allowed on CTE reference: %s" table-name)))


(def ^:private temporal-period-columns #{'_valid_time '_system_time})

(defn temporal-period-column? [col]
  (contains? temporal-period-columns col))

(defn wrap-temporal-periods [plan scan-cols valid-time-col? sys-time-col?]
  [:project
   {:projections (cond-> scan-cols
                   valid-time-col? (conj {(->col-sym '_valid_time) (list 'period (->col-sym '_valid_from) (->col-sym '_valid_to))})
                   sys-time-col? (conj {(->col-sym '_system_time) (list 'period (->col-sym '_system_from) (->col-sym '_system_to))}))}
   plan])

(defrecord BaseTable [env, db-name, ^TableRef table-ref
                      for-valid-time clamp-valid-time? for-system-time
                      table-alias unique-table-alias cols
                      ^Map !reqd-cols]
  Scope
  (available-cols [_] cols)

  (-find-cols [this [col-name table-name schema-name chain-db] excl-cols]
    (when (and (or (nil? table-name) (= table-name table-alias))
               (or (nil? schema-name) (= schema-name (symbol (.getSchemaName table-ref))))
               (or (nil? chain-db) (= chain-db (symbol db-name))))
      (for [col (if col-name
                  (when (or (contains? cols col-name) (types/temporal-col-name? col-name)
                            (temporal-period-column? col-name))
                    [col-name])
                  (available-cols this))
            :when (not (contains? excl-cols col))]
        (.computeIfAbsent !reqd-cols col
                          (fn [col]
                            (->col-sym (str unique-table-alias) (str col)))))))

  PlanRelation
  (plan-rel [{{:keys [valid-time-default sys-time-default]} :env}]
    (let [reqd-cols (set (.keySet !reqd-cols))
          valid-time-col? (contains? reqd-cols '_valid_time)
          sys-time-col? (contains? reqd-cols '_system_time)
          scan-cols (cond-> (vec (disj reqd-cols '_valid_time '_system_time))
                      valid-time-col? (into (remove reqd-cols ['_valid_from '_valid_to]))
                      sys-time-col? (into (remove reqd-cols ['_system_from '_system_to])))
          for-vt (or for-valid-time valid-time-default)
          for-st (or for-system-time sys-time-default)]

      [:rename {:prefix unique-table-alias}
       (cond-> [:scan (cond-> {:db-name db-name
                               :table table-ref
                               :columns scan-cols}
                        for-vt (assoc :for-valid-time for-vt)
                        clamp-valid-time? (assoc :clamp-valid-time? true)
                        for-st (assoc :for-system-time for-st))]
         (or valid-time-col? sys-time-col?) (wrap-temporal-periods scan-cols valid-time-col? sys-time-col?))])))

(defrecord JoinConditionScope [env l r]
  Scope
  (available-cols [_]
    (->> [l r]
         (into [] (comp (mapcat available-cols)
                        (distinct)))))

  (-find-cols [_ chain excl-cols]
    (->> [l r]
         (mapcat #(find-cols % chain excl-cols)))))

(defrecord JoinTable [env !sq-refs l r
                      ^Sql$JoinTypeContext join-type-ctx
                      ^Sql$JoinSpecificationContext join-spec-ctx
                      common-cols]
  Scope
  (available-cols [_]
    (->> [l r]
         (into [] (comp (mapcat available-cols)
                        (distinct)))))

  (-find-cols [_ chain excl-cols]
    (->> (if (and (= 1 (count chain))
                  (get common-cols (first chain)))
           [l] [l r])
         (mapcat #(find-cols % chain excl-cols))))

  PlanRelation
  (plan-rel [_]
    (let [join-type (case (some-> join-type-ctx
                                  (.outerJoinType)
                                  (.getText)
                                  (str/upper-case))
                      "LEFT" :left-outer-join
                      "RIGHT" :right-outer-join
                      "FULL" :full-outer-join
                      :join)

          [join-type l r] (if (= join-type :right-outer-join)
                            [:left-outer-join r l]
                            [join-type l r])

          !join-cond-subqs (HashMap.)
          !lhs-refs (HashMap.)
          l-sq-scope (->SubqueryScope env l !lhs-refs)
          join-cond-visitor (map->ExprPlanVisitor {:env env,
                                                   :scope (->JoinConditionScope env l-sq-scope r)
                                                   :!subqs !join-cond-subqs})
          join-pred (if common-cols
                      (list* 'and (vec (for [col-name common-cols]
                                         (list '== (find-col l-sq-scope [col-name]) (find-col r [col-name])))))
                      (.accept join-spec-ctx
                               (reify SqlVisitor
                                 (visitJoinCondition [_ ctx]
                                   (.accept (.expr ctx) join-cond-visitor)))))]

      (if (= join-type :full-outer-join)
        (if (.isEmpty !join-cond-subqs)
          [:full-outer-join
           {:conditions [(w/postwalk-replace (set/map-invert !lhs-refs) join-pred)]}
           (plan-rel l)
           (plan-rel r)]
          (add-err! env (->SubqueryDisallowed)))

        [:apply {:mode (if (= join-type :join)
                         :cross-join
                         join-type)
                 :columns (into (into {} !lhs-refs) !sq-refs)}
         (plan-rel l)
         [:select {:conjuncts [join-pred]}
          (-> (plan-rel r)
              (apply-sqs !join-cond-subqs))]]))))

(defrecord CrossJoinTable [env !sq-refs l r]
  Scope
  (available-cols [_]
    (->> [l r]
         (into [] (comp (mapcat available-cols)
                        (distinct)))))

  (-find-cols [_ chain excl-cols]
    (->> [l r]
         (mapcat #(-find-cols % chain excl-cols))))

  PlanRelation
  (plan-rel [_]
    (let [planned-l (plan-rel l)
          planned-r (plan-rel r)]
      [:apply {:mode :cross-join, :columns (into {} !sq-refs)}
       planned-l planned-r])))

(defrecord DerivedTable [plan table-alias unique-table-alias, ^SequencedSet available-cols]
  Scope
  (available-cols [_] available-cols)

  (-find-cols [_ [col-name table-name] excl-cols]
    (when (or (nil? table-name) (= table-name table-alias))
      (for [col (if col-name
                  (when (.contains available-cols col-name)
                    [col-name])
                  available-cols)
            :when (not (contains? excl-cols col))]
        (->col-sym (str unique-table-alias) (str col)))))

  PlanRelation
  (plan-rel [_]
    [:rename {:prefix unique-table-alias}
     plan]))

(defrecord UnnestTable [env table-alias unique-table-alias unnest-col unnest-expr ordinality-col]
  Scope
  (available-cols [_]
    (->insertion-ordered-set (cond-> [unnest-col]
                               ordinality-col (conj ordinality-col))))

  (-find-cols [this [col-name table-name] excl-cols]
    (when (or (nil? table-name) (= table-name table-alias))
      (for [col (available-cols this)
            :when (or (nil? col-name) (= col-name col))
            :when (not (contains? excl-cols col))]
        (-> (->col-sym (str unique-table-alias) (str col))
            (with-meta (meta col))))))

  PlanRelation
  (plan-rel [_]
    (as-> [:table {:column {(-> (->col-sym (str unique-table-alias) (str unnest-col))
                                (with-meta (meta unnest-col)))
                            unnest-expr}}]
        plan

      (if ordinality-col
        [:map {:projections [{(-> (->col-sym (str unique-table-alias) (str ordinality-col))
                                  (with-meta (meta ordinality-col)))
                              '(local-row-number)}]}
         plan]
        plan))))

(defrecord ListTable [env table-alias unique-table-alias unnest-col unnest-expr ordinality-col]
  Scope
  (available-cols [_]
    (->insertion-ordered-set (cond-> [unnest-col]
                               ordinality-col (conj ordinality-col))))

  (-find-cols [this [col-name table-name] excl-cols]
    (when (or (nil? table-name) (= table-name table-alias))
      (for [col (available-cols this)
            :when (or (nil? col-name) (= col-name col))
            :when (not (contains? excl-cols col))]
        (-> (->col-sym (str unique-table-alias) (str col))
            (with-meta (meta col))))))

  PlanRelation
  (plan-rel [_]
    (as-> [:list {:columns {(-> (->col-sym (str unique-table-alias) (str unnest-col))
                                (with-meta (meta unnest-col)))
                            unnest-expr}}]
        plan

      (if ordinality-col
        [:map {:projections [{(-> (->col-sym (str unique-table-alias) (str ordinality-col))
                                  (with-meta (meta ordinality-col)))
                              '(local-row-number)}]}
         plan]
        plan))))

(defn- ->table-projection [^ParserRuleContext ctx]
  (some-> ctx
          (.accept
           (reify SqlVisitor
             (visitTableProjection [_ ctx]
               (some->> (.columnNameList ctx) (.columnName)
                        (mapv (comp ->col-sym identifier-sym))))))))

(defrecord ProjectedCol [projection col-sym])

(defn- negate-op [op]
  (case op
    (= ==) '<>, <> '==
    < '>=, > '<=
    <= '>, >= '<))

(defrecord InvalidOrderByOrdinal [out-cols ordinal]
  PlanError
  (error-string [_] (format "Invalid order by ordinal: %s - out-cols: %s" ordinal out-cols)))

(defrecord MissingGroupingColumns [missing-grouping-cols]
  PlanError
  (error-string [_] (format "Missing grouping columns: %s" missing-grouping-cols)))

(defrecord GroupInvariantColsTracker [env scope, ^Set !implied-gicrs ^Set !unresolved-cr
                                      !projected-cols !group-by-in-projs]
  SqlVisitor
  (visitSelectClause [this ctx] (.accept (.getParent ctx) this))

  (visitGroupByClause [_ gbc]
    (let [;; build alias map from SELECT projected-cols (FROM-first precedence for GROUP BY)
          alias-cols (->> @!projected-cols
                          (into {} (mapcat (fn [{:keys [col-sym]}]
                                            [[(symbol (name col-sym)) col-sym]
                                             [col-sym col-sym]]))))

          gb-scope (reify Scope
                     (available-cols [_]
                       (set/union (available-cols scope) (set (keys alias-cols))))
                     (-find-cols [_ [col-name :as chain] excl-cols]
                       (or (find-cols scope chain excl-cols)
                           (when (= 1 (count chain))
                             (when-let [sym (get alias-cols col-name)]
                               (when-not (contains? excl-cols col-name)
                                 [sym]))))))

          ;; map from SELECT expressions to their col-syms (for dedup)
          select-expr-to-col (into {} (for [{:keys [projection col-sym]} @!projected-cols
                                            :when (map? projection)
                                            :let [[_ expr] (first projection)]]
                                        [expr col-sym]))

          ;; reverse map: col-sym -> expr (for alias resolution)
          select-col-to-expr (into {} (for [{:keys [projection col-sym]} @!projected-cols
                                            :when (map? projection)
                                            :let [[_ expr] (first projection)]]
                                        [col-sym expr]))

          gb-expr-visitor (map->ExprPlanVisitor {:env env :scope gb-scope :!unresolved-cr !unresolved-cr})

          grouping-elements (vec (for [^ParserRuleContext grp-el (.groupingElement gbc)]
                                  (.accept grp-el
                                           (reify SqlVisitor
                                             (visitExpressionGroupingSet [_ ctx]
                                               (let [expr (.accept (.expr ctx) gb-expr-visitor)]
                                                 (cond
                                                   ;; alias resolved to a SELECT col-sym with a complex expression
                                                   (and (lp/column? expr) (contains? select-col-to-expr expr))
                                                   {:col-sym expr :expr (get select-col-to-expr expr)}

                                                   ;; simple column ref from FROM - use as-is
                                                   (lp/column? expr)
                                                   {:col-sym expr}

                                                   ;; matches a SELECT expression - reuse col-sym, pre-project it
                                                   (contains? select-expr-to-col expr)
                                                   {:col-sym (get select-expr-to-col expr) :expr expr}

                                                   ;; new expression - create synthetic col
                                                   :else
                                                   (let [gb-sym (->col-sym (str "_gb" (swap! (:!id-count env) inc)))]
                                                     {:col-sym gb-sym :expr expr}))))

                                             (visitEmptyGroupingSet [_ _ctx])))))

          _ (doseq [{:keys [col-sym expr]} grouping-elements
                    :when expr]
              (swap! !group-by-in-projs conj {col-sym expr}))

          grouping-cols (mapv :col-sym grouping-elements)

          ;; collect raw columns referenced by GROUP BY expressions (for permissive validation)
          gb-referenced-cols (into #{}
                                   (comp (mapcat (comp vals))
                                         (mapcat #(tree-seq coll? seq %))
                                         (filter lp/column?)
                                         (filter namespace))
                                   @!group-by-in-projs)]

      (if-let [missing-grouping-cols (not-empty (set/difference (set !implied-gicrs)
                                                                (set/union (set grouping-cols) gb-referenced-cols)))]
        (add-err! env (->MissingGroupingColumns missing-grouping-cols))
        grouping-cols)))

  Scope
  (available-cols [_] (available-cols scope))

  (-find-cols [_ chain excl-cols]
    (for [sym (-find-cols scope chain excl-cols)]
      (do
        (some-> !implied-gicrs (.add sym))
        sym))))

(defn- wrap-aggs [plan aggs group-invariant-cols group-by-in-projs]
  (let [in-projs (not-empty (into (vec group-by-in-projs)
                                  (comp (mapcat :in-projections) (map :projection))
                                  (vals aggs)))]
    (as-> plan plan
      (if in-projs
        [:map {:projections in-projs} plan]
        plan)

      [:group-by {:columns (vec (concat group-invariant-cols
                                        (for [[agg-sym {:keys [agg-expr]}] aggs]
                                          {agg-sym agg-expr})))}
       plan]

      (if in-projs
        [:project {:projections (concat group-invariant-cols (vec (keys aggs)))}
         plan]
        plan))))

(defrecord TableProjectionMismatch [table-alias projections]
  PlanError
  (error-string [_] (format "Table projection mismatch for %s (%s)" table-alias (str/join "," projections))))

(defrecord NoColumnReferenceAllowed [msg]
  Scope
  (available-cols [_] [])

  (-find-cols [_ chain _excl-cols]
    (throw (err/incorrect ::no-column-refs-allowed (str msg (first chain))))))

(defrecord TableRefVisitor [env scope left-scope]
  SqlVisitor
  (visitBaseTable [{{:keys [!id-count table-chains table-info ctes default-db] :as env} :env} ctx]
    (let [table-chain (mapv identifier-sym (.identifier (.fromTableRef ctx)))
          table-alias (or (identifier-sym (.tableAlias ctx)) (peek table-chain))
          unique-table-alias (symbol (str table-alias "." (swap! !id-count inc)))
          cols (some-> (.tableProjection ctx) (->table-projection))]

      (or (when-let [{:keys [materialized? query-name cte-id plan], cte-cols :col-syms} (get ctes table-chain)]
            (when (or (seq (.querySystemTimePeriodSpecification ctx))
                      (seq (.queryValidTimePeriodSpecification ctx)))
              (add-err! env (->PeriodSpecificationDisallowedOnCte query-name)))

            (->DerivedTable (if materialized?
                              [:relation {:cte-id cte-id :col-names cte-cols}]
                              plan)
                            table-alias unique-table-alias
                            (->insertion-ordered-set (or cols cte-cols))))

          (let [[table & more-matches] (or (get table-chains table-chain)
                                           (table-not-found! env table-chain))
                _ (when more-matches
                    (add-err! env (->AmbiguousTableReference table-chain (cons table more-matches))))

                [resolved-db resolved-ref] (or table [default-db (table/->ref "xt" "not_found")])

                table-cols (get table-info table)

                expr-visitor (->ExprPlanVisitor env (->NoColumnReferenceAllowed "No column reference allowed in table period specification: "))]

            (letfn [(<-table-time-period-specification [specs]
                      (case (count specs)
                        0 nil
                        1 (.accept ^ParserRuleContext (first specs) (->TableTimePeriodSpecificationVisitor expr-visitor))
                        :else (add-err! env (->MultipleTimePeriodSpecifications))))]

              (let [{:keys [for-valid-time clamp-valid-time?]}
                    (<-table-time-period-specification (.queryValidTimePeriodSpecification ctx))]
                ;; `table` is nil when the base table wasn't found - `table-not-found!` has already
                ;; erred. We still resolve to the empty `xt.not_found` sentinel so plan-building
                ;; completes (collecting any further column errors) rather than NPEing on a nil ref.
                (->BaseTable env resolved-db resolved-ref
                             for-valid-time clamp-valid-time?
                             (<-table-time-period-specification (.querySystemTimePeriodSpecification ctx))
                             table-alias unique-table-alias
                             (->insertion-ordered-set (or cols table-cols))
                             (HashMap.))))))))

  (visitJoinTable [this ctx]
    (let [l (-> (.tableReference ctx 0) (.accept this))
          !sq-refs (HashMap.)
          r (.accept (.tableReference ctx 1) (->TableRefVisitor env scope
                                                                (->CombinedScope (cond-> [(->SubqueryScope env l !sq-refs)]
                                                                                   left-scope (conj left-scope)))))
          common-cols (.accept (.joinSpecification ctx)
                               (reify SqlVisitor
                                 (visitJoinCondition [_ _] nil)
                                 (visitNamedColumnsJoin [_ ctx]
                                   (->> (.columnNameList ctx) (.columnName)
                                        (into #{} (map (comp ->col-sym identifier-sym)))))))]

      (->JoinTable env !sq-refs l r (.joinType ctx) (.joinSpecification ctx) common-cols)))

  (visitCrossJoinTable [this ctx]
    (let [!sq-refs (HashMap.)
          l (-> (.tableReference ctx 0) (.accept this))
          r (-> (.tableReference ctx 1) (.accept (->TableRefVisitor env scope (->SubqueryScope env l !sq-refs))))]
      (->CrossJoinTable env (into {} !sq-refs) l r)))

  (visitNaturalJoinTable [this ctx]
    (let [l (-> (.tableReference ctx 0) (.accept this))
          !sq-refs (HashMap.)
          r (-> (.tableReference ctx 1) (.accept (->TableRefVisitor env scope (->SubqueryScope env l !sq-refs))))
          common-cols (set/intersection (set (available-cols l)) (set (available-cols r)))]

      (->JoinTable env (into {} !sq-refs) l r (.joinType ctx) nil common-cols)))

  (visitDerivedTable [{{:keys [!id-count]} :env} ctx]
    (let [{:keys [plan col-syms]} (-> (.subquery ctx) (.queryExpression)
                                      (.accept (-> (->QueryPlanVisitor env scope)
                                                   (assoc :out-col-syms (->table-projection (.tableProjection ctx))))))

          table-alias (identifier-sym (.tableAlias ctx))]

      (->DerivedTable plan table-alias
                      (symbol (str table-alias "." (swap! !id-count inc)))
                      (->insertion-ordered-set col-syms))))

  (visitLateralDerivedTable [{{:keys [!id-count]} :env} ctx]
    (let [{:keys [plan col-syms]} (-> (.subquery ctx) (.queryExpression)
                                      (.accept (-> (->QueryPlanVisitor env (or left-scope scope))
                                                   (assoc :out-col-syms (->table-projection (.tableProjection ctx))))))

          table-alias (identifier-sym (.tableAlias ctx))]

      (->DerivedTable plan table-alias (symbol (str table-alias "." (swap! !id-count inc)))
                      (->insertion-ordered-set col-syms))))

  (visitCollectionDerivedTable [{{:keys [!id-count]} :env} ctx]
    (let [expr (-> (.expr ctx)
                   (.accept (->ExprPlanVisitor env (or left-scope scope))))
          table-projection (->table-projection (.tableProjection ctx))
          table-alias (identifier-sym (.tableAlias ctx))
          with-ordinality? (boolean (.withOrdinality ctx))]

      (if-not (or (nil? table-projection)
                  (= (+ 1 (if with-ordinality? 1 0)) (count table-projection)))
        (add-err! env (->TableProjectionMismatch table-alias table-projection))
        (->UnnestTable env table-alias
                       (symbol (str table-alias "." (swap! !id-count inc)))
                       (->col-sym (or (first table-projection) table-alias))
                       expr
                       (when with-ordinality?
                         (or (->col-sym (second table-projection))
                             (-> (->col-sym (str "_ordinal." (swap! !id-count inc)))
                                 (vary-meta assoc :unnamed-unnest-col? true))))))))

  (visitGenerateSeriesTable [{{:keys [!id-count]} :env} ctx]
    (let [expr (-> (.generateSeries ctx)
                   (.accept (->ExprPlanVisitor env (or left-scope scope))))

          table-projection (->table-projection (.tableProjection ctx))
          table-alias (identifier-sym (.tableAlias ctx))
          with-ordinality? (boolean (.withOrdinality ctx))]

      (if-not (or (nil? table-projection)
                  (= (+ 1 (if with-ordinality? 1 0)) (count table-projection)))
        (add-err! env (->TableProjectionMismatch table-alias table-projection))
        (->ListTable env table-alias
                     (symbol (str table-alias "." (swap! !id-count inc)))
                     (->col-sym (or (first table-projection) table-alias))
                     expr
                     (when with-ordinality?
                       (or (->col-sym (second table-projection))
                           (-> (->col-sym (str "_ordinal." (swap! !id-count inc)))
                               (vary-meta assoc :unnamed-unnest-col? true))))))))

  (visitExprDerivedTable [{{:keys [!id-count]} :env} ctx]
    (let [expr (.accept (.expr ctx) (->ExprPlanVisitor env (or left-scope scope)))

          table-projection (->table-projection (.tableProjection ctx))
          given-alias (identifier-sym (.tableAlias ctx))
          table-alias (or given-alias
                          (->col-sym (str "_expr." (swap! !id-count inc))))
          unique-table-alias (symbol (str table-alias "." (swap! !id-count inc)))
          with-ordinality? (boolean (.withOrdinality ctx))
          expected-cols (+ 1 (if with-ordinality? 1 0))]

      (if-not (or (nil? table-projection)
                  (= expected-cols (count table-projection)))
        (add-err! env (->TableProjectionMismatch table-alias table-projection))
        (let [col-sym (->col-sym (or (first table-projection)
                                     given-alias
                                     (str "_column_" (swap! !id-count inc))))
              output-cols (cond-> [col-sym]
                            with-ordinality?
                            (conj (or (->col-sym (second table-projection))
                                      (->col-sym (str "_ordinal." (swap! !id-count inc))))))
              ordinal-sym (when with-ordinality? (second output-cols))
              plan [:table {:output-cols output-cols
                            :rows [(cond-> {col-sym expr}
                                     with-ordinality? (assoc ordinal-sym 1))]}]]
          (->DerivedTable plan table-alias unique-table-alias
                          (->insertion-ordered-set output-cols))))))

  (visitWrappedTableReference [this ctx] (-> (.tableReference ctx) (.accept this))))

(defrecord QuerySpecificationScope [outer-scope from-rel]
  Scope
  (available-cols [_] (available-cols from-rel))

  (-find-cols [_ chain excl-cols]
    (or (not-empty (-find-cols from-rel chain excl-cols))
        (-find-cols outer-scope chain excl-cols)))

  PlanRelation
  (plan-rel [_]
    (plan-rel from-rel)))

(defn- ->projected-col-expr [col-idx expr]
  (let [{:keys [column? sq-out-sym? agg-out-sym? window-out-sym? unnamed-unnest-col? identifier]} (meta expr)]
    (if (and column? (not sq-out-sym?) (not agg-out-sym?) (not window-out-sym?) (not unnamed-unnest-col?))
      (->ProjectedCol expr expr)
      (let [col-name (or identifier (->col-sym (str "_column_" (inc col-idx))))]
        (->ProjectedCol {col-name expr} col-name)))))

(defrecord SelectClauseProjectedCols [env scope]
  SqlVisitor
  (visitSelectClause [_ ctx]
    (let [sl-ctx (.selectList ctx)
          !subqs (HashMap.)
          !aggs (HashMap.)
          !agg-subqs (HashMap.)
          !windows (HashMap.)

          explicitly-projected-cols (->> (.selectSublist sl-ctx)
                                         (into [] (comp (map-indexed
                                                         (fn [col-idx ^ParserRuleContext sl-elem]
                                                           (.accept (.getChild sl-elem 0)
                                                                    (reify SqlVisitor
                                                                      (visitDerivedColumn [_ ctx]
                                                                        (let [expr-ctx (.expr ctx)]
                                                                          [(let [expr (.accept expr-ctx
                                                                                               (map->ExprPlanVisitor {:env env, :scope scope, :!subqs !subqs, :!aggs !aggs :!agg-subqs !agg-subqs :!windows !windows}))]
                                                                             (if-let [as-clause (.asClause ctx)]
                                                                               (let [col-name (->col-sym (identifier-sym as-clause))]
                                                                                 (->ProjectedCol {col-name expr} col-name))

                                                                               (->projected-col-expr col-idx expr)))]))

                                                                      (visitQualifiedAsterisk [_ ctx]
                                                                        (let [[table-name schema-name] (rseq (mapv identifier-sym (.identifier (.identifierChain ctx))))]
                                                                          (when schema-name
                                                                            (throw (UnsupportedOperationException. "schema not supported")))

                                                                          (let [excludes (when-let [exclude-ctx (.excludeClause ctx)]
                                                                                           (into #{} (map identifier-sym) (.identifier exclude-ctx)))]

                                                                            (if-let [table-cols (not-empty (find-cols scope [nil table-name] excludes))]
                                                                              (let [renames (->> (for [^Sql$QualifiedRenameColumnContext rename-pair (some-> (.qualifiedRenameClause ctx)
                                                                                                                                                             (.qualifiedRenameColumn))]
                                                                                                   (let [sym (find-col scope [(identifier-sym (.identifier rename-pair)) table-name])]
                                                                                                     (MapEntry/create sym (->col-sym (identifier-sym (.asClause rename-pair))))))
                                                                                                 (into {}))]
                                                                                (->> table-cols
                                                                                     (into [] (map-indexed (fn [col-idx sym]
                                                                                                             (if-let [renamed-col (get renames sym)]
                                                                                                               (->ProjectedCol {renamed-col sym} renamed-col)
                                                                                                               (->projected-col-expr col-idx sym)))))))

                                                                              (throw (UnsupportedOperationException. (str "Table not found: " table-name)))))))))))
                                                        cat)))]

      {:projected-cols (vec (concat (when-let [star-ctx (.selectListAsterisk sl-ctx)]
                                      (let [renames (->> (for [^Sql$RenameColumnContext rename-pair (some-> (.renameClause star-ctx)
                                                                                                            (.renameColumn))]
                                                           (let [chain (rseq (mapv identifier-sym (.identifier (.identifierChain (.columnReference rename-pair)))))
                                                                 sym (find-col scope chain)]

                                                             (MapEntry/create sym (->col-sym (identifier-sym (.asClause rename-pair))))))
                                                         (into {}))

                                            excludes (set/union (into #{} (map (comp symbol name :col-sym)) explicitly-projected-cols)
                                                                (when-let [exclude-ctx (.excludeClause star-ctx)]
                                                                  (into #{} (map identifier-sym) (.identifier exclude-ctx))))]

                                        (->> (find-cols scope nil excludes)
                                             (map-indexed (fn [col-idx sym]
                                                            (if-let [renamed-col (get renames sym)]
                                                              (->ProjectedCol {renamed-col sym} renamed-col)
                                                              (->projected-col-expr col-idx sym))))
                                             (into []))))

                                    explicitly-projected-cols))
       :subqs (not-empty (into {} !subqs))
       :agg-subqs (not-empty (into {} !agg-subqs))
       :aggs (not-empty (into {} !aggs))
       :windows (not-empty (into {} !windows))})))

(defrecord CannotParseInteger[s]
  PlanError
  (error-string [_] (format "Cannot parse integer: %s" s)))

(defrecord CannotParseDate [d-str msg]
  PlanError
  (error-string [_] (format "Cannot parse date: %s - failed with message %s" d-str msg)))

(defn parse-date-literal [d-str env]
  (try
    (LocalDate/parse d-str)
    (catch Exception e
      (add-err! env (->CannotParseDate d-str (.getMessage e))))))

(defrecord CannotParseTime [t-str msg]
  PlanError
  (error-string [_] (format "Cannot parse time: %s - failed with message %s" t-str msg)))

(defn parse-time-literal [t-str env]
  (if-let [[_ h m s sf offset-str] (re-matches #"(\d{1,2}):(\d{1,2}):(\d{1,2})(?:\.(\d+))?([+-]\d{2}:\d{2})?" t-str)]
    (try
      (let [local-time (LocalTime/of (parse-long h) (parse-long m) (parse-long s) (time/seconds-fraction->nanos sf))]
        (if offset-str
          (OffsetTime/of local-time (ZoneOffset/of ^String offset-str))
          local-time))
      (catch Exception e
        (add-err! env (->CannotParseTime t-str (.getMessage e)))))

    (add-err! env (->CannotParseTime t-str nil))))

(defrecord CannotParseTimestamp [ts-str msg]
  PlanError
  (error-string [_] (format "Cannot parse timestamp: %s - failed with message %s" ts-str msg)))

(defn parse-timestamp-literal [ts-str env]
  (try
    (or (time/parse-sql-timestamp-literal ts-str)
        (add-err! env (->CannotParseTimestamp ts-str nil)))
    (catch Exception e
      (add-err! env (->CannotParseTimestamp ts-str (.getMessage e))))))

(defrecord CannotParseInterval [i-str msg]
  PlanError
  (error-string [_] (format "Cannot parse interval: %s - failed with message %s" i-str msg)))

(defn parse-iso-interval-literal [i-str env]
  (try
    (or (time/<-iso-interval-str i-str)
        (time/<-pg-interval-str i-str)
        (add-err! env (->CannotParseInterval i-str nil)))
    (catch Exception e
      (add-err! env (->CannotParseInterval i-str (.getMessage e))))))

(defrecord CannotParseDuration [d-str msg]
  PlanError
  (error-string [_] (format "Cannot parse duration: %s - failed with message %s" d-str msg)))

(defn- parse-duration-literal [d-str env]
  (try
    (Duration/parse d-str)
    (catch Exception e
      (add-err! env (->CannotParseDuration d-str (.getMessage e))))))

(defrecord CannotParseBinaryHexString [bin-str-expr msg]
  PlanError
  (error-string [_] (format "Cannot parse binary string expr: %s - failed with message %s" bin-str-expr msg)))

(defn- parse-hex-string [bin-str env]
  (try
    (Hex/decodeHex (subs bin-str 3 (- (count bin-str) 2)))
    (catch Exception e
      (add-err! env (->CannotParseBinaryHexString bin-str (.getMessage e))))))

(defrecord CannotParseUUID [u-str msg]
  PlanError
  (error-string [_] (format "Cannot parse UUID: %s - failed with message %s" u-str msg)))

(defn- parse-uuid-literal [u-str env]
  (try
    (UUID/fromString u-str)
    (catch Exception e
      (add-err! env (->CannotParseUUID u-str (.getMessage e))))))

(defrecord CannotParseURI [u-str msg]
  PlanError
  (error-string [_] (format "Cannot parse uri: %s - failed with message %s" u-str msg)))

(defn- parse-uri-literal [u-str env]
  (try
    (Uris/normalise (URI. u-str))
    (catch Exception e
      (add-err! env (->CannotParseURI u-str (.getMessage e))))))

(defn fn-with-precision [fn-symbol ^ParserRuleContext precision-ctx]
  (if-let [precision (some-> precision-ctx (.getText) (parse-long))]
    (list fn-symbol precision)
    (list fn-symbol)))

(defn ->interval-expr [ve {:keys [start-field end-field leading-precision fractional-precision]}]
  (if end-field
    (list 'multi-field-interval ve start-field leading-precision end-field fractional-precision)
    (list 'single-field-interval ve start-field leading-precision fractional-precision)))

(def IntervalQualifierVisitor
  (reify SqlVisitor
    (visitSingleFieldInterval [_ ctx]
      (let [sdf (.singleDatetimeField ctx)
            field (-> (.getChild sdf 0) (.getText) (str/upper-case))
            fp (some-> (.intervalFractionalSecondsPrecision sdf) (.getText) (parse-long))]
        {:start-field field, :end-field nil
         :leading-precision 2
         :fractional-precision (or fp 6)}))

    (visitMultiFieldInterval [_ ctx]
      (let [start-field (-> (.startField ctx) (.getText) (str/upper-case))
            ef (.endField ctx)
            end-field (if-let [non-sec-ef (.nonSecondPrimaryDatetimeField ef)]
                        (-> (.getText non-sec-ef) (str/upper-case))
                        "SECOND")
            fp (some-> (.intervalFractionalSecondsPrecision ef) (.getText) (parse-long))]
        {:start-field start-field
         :end-field end-field
         :leading-precision 2
         :fractional-precision (or fp 6)}))))

(defrecord UnsupportedPrecision[precision]
  PlanError
  (error-string [_] (format "Unsupported precision: %s" precision)))

(defrecord UnsupportedArrayElementType [element-type]
  PlanError
  (error-string [_] (format "Unsupported array element type: %s" element-type)))

(defrecord UnsupportedTypeSchema [schema]
  PlanError
  (error-string [_] (format "Types are only available in the pg_catalog schema, not '%s'" schema)))

(defrecord CastArgsVisitor [env]
  SqlVisitor
  (visitArrayType [this ctx]
    (let [el-ctx (.dataType ctx)
          {:keys [cast-type cast-opts]} (.accept el-ctx this)]
      (if cast-type
        {:cast-type (types/->type [:list cast-type]), :cast-opts cast-opts}
        (add-err! env (->UnsupportedArrayElementType (.getText el-ctx))))))

  (visitSchemaQualifiedType [this ctx]
    (let [schema (identifier-sym (.schema ctx))]
      (if (= 'pg_catalog schema)
        (.accept (.dataType ctx) this)
        (add-err! env (->UnsupportedTypeSchema schema)))))

  (visitBooleanType [_ _] {:cast-type #xt/type :bool})
  (visitIntegerType [_ ctx]
    {:cast-type (types/->type (case (str/lower-case (.getText ctx))
                                ("smallint" "int2") :i16
                                ("int" "integer" "int4") :i32
                                ("bigint" "int8") :i64))})

  (visitFloatType [_ _] {:cast-type #xt/type :f32})
  (visitRealType [_ _] {:cast-type #xt/type :f32})
  (visitDoubleType [_ _] {:cast-type #xt/type :f64})

  (visitDateType [_ _] {:cast-type #xt/type [:date :day]})
  (visitTimeType [_ ctx]
    (let [precision (some-> (.precision ctx) (.getText) (parse-long))
          time-unit (if precision
                      (if (<= precision 6) :micro :nano)
                      :micro)]
      (if (instance? Sql$WithTimeZoneContext
                     (.withOrWithoutTimeZone ctx))
        {:->cast-fn (fn [ve]
                      (list* 'cast-tstz ve
                             (when precision
                               [{:precision precision :unit time-unit}])))}

        {:cast-type (types/->type [:time-local time-unit])
         :cast-opts (when precision
                      {:precision precision})})))

  (visitTimestampType [_ ctx]
    (let [precision (some-> (.precision ctx) (.getText) (parse-long))
          time-unit (if precision
                      (if (<= precision 6) :micro :nano)
                      :micro)]
      (if (instance? Sql$WithTimeZoneContext
                     (.withOrWithoutTimeZone ctx))
        {:->cast-fn (fn [ve]
                      (list 'cast-tstz ve
                            {:precision precision, :unit time-unit}))}

        {:cast-type (types/->type [:timestamp-local time-unit])
         :cast-opts (when precision
                      {:precision precision})})))

  (visitTimestampTzType [_ _]
    {:->cast-fn (fn [ve]
                  (list 'cast-tstz ve {:unit :micro}))})

  (visitDurationType [_ ctx]
    (let [precision (some-> (.precision ctx) (.getText) (parse-long))
          time-unit (if precision
                      (if (<= precision 6) :micro :nano)
                      :micro)]
      {:cast-type (types/->type [:duration time-unit])
       :cast-opts (when precision {:precision precision})}))

  (visitIntervalType [_ ctx]
    (let [interval-qualifier (.intervalQualifier ctx)]
      {:->cast-fn (fn [ve]
                    (list 'cast-interval ve
                          (some-> interval-qualifier (.accept IntervalQualifierVisitor))))}))

  (visitKeywordType [_ _] {:cast-type #xt/type :keyword})
  (visitUuidType [_ _] {:cast-type #xt/type :uuid})
  (visitUriType [_ _] {:cast-type #xt/type :uri})
  (visitVarbinaryType [_ _] {:cast-type #xt/type :varbinary})

  (visitOidType [_ _] {:cast-type #xt/type :oid})
  (visitRegClassType [_ _] {:cast-type #xt/type :regclass, :cast-opts {}})
  (visitRegProcType [_ _] {:cast-type #xt/type :regproc, :cast-opts {}})
  (visitRegTypeType [_ _] {:->cast-fn (fn [ve] (list 'regtypeout ve))})
  (visitRegNamespaceType [_ _] {:->cast-fn (fn [ve] (list 'regnamespaceout ve))})

  (visitCharacterStringType [_ _] {:cast-type #xt/type :utf8})

  (visitDecimalType [_ ctx]
    (let [precision (some-> (.precision ctx) (.getText) (parse-long) )
          scale (some-> (.scale ctx) (.getText) (parse-long))]
      (if (and precision (> precision 64))
        (add-err! env (->UnsupportedPrecision precision))
        {:cast-type #xt/type [:decimal 64 9 256]
         :cast-opts (cond-> {}
                      precision (assoc :precision precision)
                      scale (assoc :scale scale))}))))

(defn handle-cast-expr [ve {:keys [cast-type cast-opts ->cast-fn]}]
  (if ->cast-fn
    (->cast-fn ve)
    (cond-> (list 'cast ve cast-type)
      (not-empty cast-opts) (concat [cast-opts]))))

(defn- ->sort-opts [^Sql$SortSpecificationContext sort-spec-ctx]
  (let [dir (or (some-> (.orderingSpecification sort-spec-ctx)
                        (.getText)
                        str/lower-case
                        keyword)
                :asc)]
    {:direction dir

     :null-ordering (or (when-let [null-order (.nullOrdering sort-spec-ctx)]
                          (case (-> (.getChild null-order 1)
                                    (.getText)
                                    str/lower-case)
                            "first" :nulls-first
                            "last" :nulls-last))

                        ;; postgres sorts nulls high - so last on asc and first on desc
                        (case dir :asc :nulls-last, :desc :nulls-first))}))

(defrecord AggregatesDisallowed []
  PlanError
  (error-string [_] "Aggregates are not allowed in this context"))

(defrecord WindowFunctionsDisallowed []
  PlanError
  (error-string [_] "Window functions are not allowed in this context"))

(defrecord NullOrderingIgnored [set-fn]
  PlanError
  (error-string [_] (format "NULL ordering is ignored for %s (nulls are excluded from ordered-set aggregates)" set-fn)))

(def ^xtdb.antlr.SqlVisitor string-literal-visitor
  (reify SqlVisitor
    (visitCharacterStringLiteral [this ctx] (-> (.characterString ctx) (.accept this)))

    (visitSqlStandardString [_ ctx]
      (let [text (.getText ctx)]
        (-> text
            (subs 1 (dec (count text)))
            (str/replace #"''" "'"))))

    (visitCEscapesString [_ ctx]
      (let [str (.getText ctx)]
        (StringUtil/parseCString (subs str 2 (dec (count str))))))

    (visitDollarString [_ ctx]
      (or (some-> (.dollarStringText ctx) (.getText))
          ""))))

(declare plan-sort-specification-list)

(defmulti plan-fn
  #_{:clj-kondo/ignore [:unused-binding]}
  (fn [env f planned-args]
    f)
  :default ::default)

(defrecord UnknownFunction [f]
  PlanError
  (error-string [_] (format "Unknown function: %s" f)))

(defmethod plan-fn ::default [env f planned-args]
  (add-err! env (->UnknownFunction f))
  (list* f planned-args))

(defrecord ArityMismatch [f min-arity max-arity actual-arity]
  PlanError
  (error-string [_] (format "Function %s arity mismatch: expected %d-%d, got %d" f min-arity max-arity actual-arity)))

(defmacro def-sql-fns [fs min-arity max-arity]
  `(do
     ~@(for [f fs]
         `(defmethod plan-fn '~f [env# f# planned-args#]
            (let [arity# (count planned-args#)]
              (when (or (< arity# ~min-arity) (> arity# ~max-arity))
                (add-err! env# (->ArityMismatch '~f ~min-arity ~max-arity arity#))))

            (list* '~f planned-args#)))))

(defmethod plan-fn 'concat [env _f planned-args]
  ;; Postgres `CONCAT` function - null is converted to empty string
  (let [wrapped-args (for [arg planned-args]
                       (xt/template (coalesce (str ~arg) "")))]
    (case (count planned-args)
      0 (add-err! env (->ArityMismatch 'concat 1 Long/MAX_VALUE 0))
      1 (first wrapped-args)
      (xt/template (concat ~@wrapped-args)))))

(def-sql-fns [current_database] 0 0)

;; mathy
(def-sql-fns [octet_length length cardinality] 1 1)
(def-sql-fns [array_upper array_lower array_length] 2 2)
(def-sql-fns [abs] 1 1)
(def-sql-fns [mod] 2 2)
(def-sql-fns [log] 2 2)
(def-sql-fns [log10 ln exp sqrt] 1 1)
(def-sql-fns [power] 2 2)
(def-sql-fns [floor ceil ceiling] 1 1)
(def-sql-fns [round] 1 2)
(def-sql-fns [least greatest] 1 Long/MAX_VALUE)

(def-sql-fns [sin cos tan sinh cosh tanh asin acos atan] 1 1)

;; periods
(def-sql-fns [lower_inf lower upper upper_inf] 1 1)
(def-sql-fns [age] 2 2)

;; stringy
(def-sql-fns [str] 1 Long/MAX_VALUE)
(def-sql-fns [format] 1 Long/MAX_VALUE)
(def-sql-fns [namespace local_name reverse] 1 1)
(def-sql-fns [quote_ident parse_ident] 1 1)
(def-sql-fns [string_to_array array_to_string] 2 2)

;; system info
(def-sql-fns [col_description pg_indexam_has_property] 2 2)
(def-sql-fns [format_type] 2 2)
(def-sql-fns [pg_type_is_visible pg_is_other_temp_schema] 1 1)
(def-sql-fns [pg_get_constraintdef] 1 2)
(def-sql-fns [pg_get_statisticsobjdef_columns pg_partition_ancestors pg_relation_is_publishable] 1 1)

(defn- json-field-access [obj-expr field-expr]
  (cond
    (string? field-expr)
    (list '. obj-expr (keyword field-expr))

    (integer? field-expr)
    (list 'nth obj-expr field-expr)

    :else
    (throw (err/unsupported ::non-literal-field-access
                            "PostgreSQL JSON operators currently only support string/integer literal field names"
                            {:obj-expr obj-expr :field-expr field-expr}))))

(def ^:dynamic *generate-series-end-exclusive?*
  ;; Pre-2.2 escape hatch: GENERATE_SERIES used to be end-exclusive, like RANGE.
  ;; Set XTDB_GENERATE_SERIES_END_EXCLUSIVE=true to keep that behaviour while migrating queries to RANGE.
  (some-> (System/getenv "XTDB_GENERATE_SERIES_END_EXCLUSIVE") Boolean/parseBoolean))

(defn- plan-agg-filter [this scope ctx]
  (when-let [filter-ctx (.aggregateFilterClause ctx)]
    {:filter (-> (.expr filter-ctx)
                 (.accept (assoc this :!aggs nil, :scope (assoc scope :!implied-gicrs nil))))}))

(defn- ->param-idx-visitor
  "Resolves a `parameterSpecification` to its index into the args relation.

  A `?`'s index comes from the pre-pass rather than a counter bumped on visit:
  the planner visits WHERE before the select list, and a subquery before the projection that wraps it,
  so allocating on visit binds arguments to the wrong placeholders."
  ^SqlVisitor [{:keys [^Map dynamic-param-idxs]}]
  (reify SqlVisitor
    (visitDynamicParameter [_ ctx] (long (.get dynamic-param-idxs ctx)))
    (visitPostgresParameter [_ ctx] (dec (parse-long (subs (.getText ^ParserRuleContext ctx) 1))))))

(defn- ->param-sym [{:keys [!param-count]} param-idx]
  (swap! !param-count max (inc (long param-idx)))
  (-> (symbol (str "?_" param-idx))
      (vary-meta assoc :param? true)))

(def ^:private max-in-list-disjuncts 8)

(defn- in-predicate-sq-ctx ^ParserRuleContext [^ParserRuleContext in-value-ctx]
  (.accept in-value-ctx
           (reify SqlVisitor
             (visitInSubquery [_ ctx] (.subquery ctx))
             (visitInRowValueList [_ ctx] (.rowValueList ctx)))))

(defn- in-list-disjunction [^ParserRuleContext sq-ctx needle expr-visitor]
  (when (instance? Sql$RowValueListContext sq-ctx)
    (let [items (.rowValueConstructor ^Sql$RowValueListContext sq-ctx)
          item-exprs (keep (fn [^ParserRuleContext item]
                             (.accept item
                                      (reify SqlVisitor
                                        (visitSingleExprRowConstructor [_ ctx] (.expr ctx))
                                        (visitMultiExprRowConstructor [_ _ctx] nil))))
                           items)]
      (when (and (= (count items) (count item-exprs))
                 (<= (count item-exprs) max-in-list-disjuncts))
        ;; copies the needle per item - sound only while SQL plans no non-deterministic function (#6203)
        (let [;; no subquery, aggregate or window context, as the semi-join path's rows have - so a list's length never changes which items it accepts (#6203)
              item-visitor (->ExprPlanVisitor (:env expr-visitor) (:scope expr-visitor))
              disjuncts (mapv (fn [^ParserRuleContext item-expr]
                                (list '== needle (.accept item-expr item-visitor)))
                              item-exprs)]
          (if (= 1 (count disjuncts))
            (first disjuncts)
            (list* 'or disjuncts)))))))

(defn- row-operand-exprs
  [^ParserRuleContext ctx]
  (when (and (instance? Sql$CommonValueExpr0Context ctx)
             (nil? (.betweenTail ^Sql$CommonValueExpr0Context ctx)))
    (let [cve (.commonValueExpr ^Sql$CommonValueExpr0Context ctx)]
      (condp instance? cve
        Sql$WrappedExprContext (let [exprs (.expr ^Sql$WrappedExprContext cve)]
                                 (when (< 1 (count exprs))
                                   exprs))
        Sql$FunctionCallContext (let [^Sql$FunctionCallContext cve cve]
                                  (when (and (nil? (.schemaName cve))
                                             (= 'row (identifier-sym (.fn cve))))
                                    (.expr cve)))
        nil))))

(defn- plan-row-comparison [op lhs rhs plan-expr]
  (let [lhs-degree (count lhs), rhs-degree (count rhs)]
    (when-not (and (= lhs-degree rhs-degree) (pos? lhs-degree))
      (throw (err/incorrect ::row-degree-mismatch
                            (format "Row comparison degree mismatch: %d vs %d" lhs-degree rhs-degree)
                            {:lhs-degree lhs-degree, :rhs-degree rhs-degree})))
    (let [pairs (mapv (fn [l r] [(plan-expr l) (plan-expr r)]) lhs rhs)
          conjoin (fn [junction]
                    (let [comparisons (map (fn [[l r]] (list op l r)) pairs)]
                      (if (= 1 lhs-degree)
                        (first comparisons)
                        (list* junction comparisons))))]
      (case op
        == (conjoin 'and)
        <> (conjoin 'or)
        (let [strict-op ({'< '<, '<= '<, '> '>, '>= '>} op)
              [[last-l last-r] & leading] (rseq pairs)]
          (reduce (fn [rest-cmp [l r]]
                    (list 'or (list strict-op l r) (list 'and (list '== l r) rest-cmp)))
                  (list op last-l last-r)
                  leading))))))

(defn- pg-like-expr [^ParserRuleContext op-ctx expr pattern]
  (condp = (.getType (.getStart op-ctx))
    SqlLexer/TILDE_TILDE (list 'like expr pattern)
    SqlLexer/PG_NOT_LIKE (list 'not (list 'like expr pattern))
    SqlLexer/PG_ILIKE (list 'ilike expr pattern)
    SqlLexer/PG_NOT_ILIKE (list 'not (list 'ilike expr pattern))))

(defn- pg-regex-expr [^ParserRuleContext op-ctx expr pattern]
  (let [pro (.getText op-ctx)
        expr (list 'like-regex expr pattern (if (#{"~*" "!~*"} pro) "i" ""))]
    (if (#{"!~" "!~*"} pro)
      (list 'not expr)
      expr)))

(defn- check-operator-schema [schema-ctx]
  (let [schema (identifier-sym schema-ctx)]
    (when-not (= 'pg_catalog schema)
      (throw (err/incorrect ::unsupported-operator-schema
                            (format "Operators are only available in the pg_catalog schema, not '%s'" schema))))))

(defn- plan-qualified-operator [^Sql$QualifiedOperatorContext ctx lhs rhs]
  (check-operator-schema (.schema ctx))

  (let [op-ctx (.operatorSymbol ctx)]
    (cond
      (.compOp op-ctx) (list ((some-fn {'!= '<>, '= '==} identity) (symbol (.getText (.compOp op-ctx)))) lhs rhs)
      (.postgresRegexOperator op-ctx) (pg-regex-expr (.postgresRegexOperator op-ctx) lhs rhs)
      (.postgresLikeOperator op-ctx) (pg-like-expr (.postgresLikeOperator op-ctx) lhs rhs)
      (.CONCAT op-ctx) (list 'concat lhs rhs))))

(defn- plan-array-agg!
  [{{:keys [!id-count]} :env, :keys [^Map !aggs scope], :as expr-visitor}
   ^ParserRuleContext expr-ctx ^Sql$SortSpecificationListContext sort-spec-list-ctx ^Sql$AggregateFilterClauseContext filter-ctx
   {:keys [skip-nulls?]}]
  (let [agg-sym (-> (->col-sym (str "_array_agg_out" (swap! !id-count inc)))
                    (vary-meta assoc :agg-out-sym? true))
        agg-visitor (assoc expr-visitor :!aggs nil, :scope (assoc scope :!implied-gicrs nil))
        ->agg-input (fn [expr prefix]
                      (if (:column? (meta expr))
                        [expr nil]
                        (let [in-sym (-> (->col-sym (str prefix (swap! !id-count inc)))
                                         (vary-meta assoc :agg-in-sym? true))]
                          [in-sym (->ProjectedCol {in-sym expr} in-sym)])))
        expr (.accept expr-ctx agg-visitor)
        filter-opts (when filter-ctx
                      {:filter (-> (.expr filter-ctx) (.accept agg-visitor))})
        [in-sym in-projection] (->agg-input expr "_array_agg_in")
        filter-opts (cond-> filter-opts
                      skip-nulls? (assoc :filter (cond->> (list 'not (list 'nil? in-sym))
                                                   filter-opts (list 'and (:filter filter-opts)))))
        sort-inputs (->> (some-> sort-spec-list-ctx (.sortSpecification))
                         (mapv (fn [^Sql$SortSpecificationContext sort-spec-ctx]
                                 (let [[sort-sym sort-projection] (->agg-input (-> (.expr sort-spec-ctx) (.accept agg-visitor))
                                                                               "_array_agg_sort")]
                                   {:order-spec [sort-sym (->sort-opts sort-spec-ctx)]
                                    :in-projection sort-projection}))))
        agg-opts (cond-> {}
                   filter-opts (merge filter-opts)
                   (seq sort-inputs) (assoc :order-specs (mapv :order-spec sort-inputs)))]
    (.put !aggs agg-sym
          {:agg-expr (apply list (cond-> ['array-agg in-sym]
                                   (seq agg-opts) (conj agg-opts)))
           :in-projections (into [] (keep identity) (cons in-projection (map :in-projection sort-inputs)))})

    agg-sym))

(defrecord ExprPlanVisitor [env scope]
  SqlVisitor
  (visitSearchCondition [this ctx] (list* 'and (mapv (partial accept-visitor this) (.expr ctx))))
  (visitCommonValueExpr0 [this ctx]
    (let [expr (-> (.commonValueExpr ctx) (.accept this))]
      (if-let [between-tail (.betweenTail ctx)]
        (.accept between-tail (assoc this :pt1 expr))
        expr)))
  (visitWrappedExpr [this ctx]
    (let [[expr & more] (.expr ctx)]
      (when more
        (throw (err/incorrect ::row-value-outside-comparison
                              "A row value is only supported as an operand of a comparison")))
      (.accept ^ParserRuleContext expr this)))

  (visitLiteralExpr [this ctx] (-> (.literal ctx) (.accept this)))
  (visitFloatLiteral [_ ctx] (parse-double (.getText ctx)))
  (visitIntegerLiteral0 [this ctx] (.accept (.integerLiteral ctx) this))
  (visitIntegerLiteral [_ ctx]
    (or (parse-long (.getText ctx))
        (add-err! env (->CannotParseInteger (.getText ctx)))))

  (visitPercentileFractionLiteral [this ctx] (-> (.literal ctx) (.accept this)))
  (visitPercentileFractionParam [this ctx] (-> (.parameterSpecification ctx) (.accept this)))

  (visitCharacterStringLiteral [_ ctx] (.accept ctx string-literal-visitor))
  (visitSqlStandardString [_ ctx] (.accept ctx string-literal-visitor))
  (visitCEscapesString [_ ctx] (.accept ctx string-literal-visitor))
  (visitDollarString [_ ctx] (.accept ctx string-literal-visitor))

  (visitDateTimeLiteral0 [this ctx] (-> (.dateTimeLiteral ctx) (.accept this)))

  (visitDateLiteral [this ctx] (parse-date-literal (.accept (.characterString ctx) this) env))
  (visitTimeLiteral [this ctx] (parse-time-literal (.accept (.characterString ctx) this) env))
  (visitTimestampLiteral [this ctx] (parse-timestamp-literal (.accept (.characterString ctx) this) env))

  (visitIntervalLiteral0 [this ctx] (.accept (.intervalLiteral ctx) this))

  (visitIntervalLiteral [this ctx]
    (let [csl (some-> (.characterString ctx) (.accept this))
          iq-map (some-> (.intervalQualifier ctx) (.accept IntervalQualifierVisitor))
          interval-expr (if iq-map
                          (->interval-expr csl iq-map)
                          (parse-iso-interval-literal csl env))]
      (if (.MINUS ctx)
        (list '- interval-expr)
        interval-expr)))

  (visitDurationLiteral [this ctx] (parse-duration-literal (.accept (.characterString ctx) this) env))

  (visitBinaryStringLiteral [_ ctx] (parse-hex-string (.getText ctx) env))

  (visitBooleanLiteral [_ ctx]
    (case (-> (.getText ctx) str/lower-case)
      ("true" "on") true
      ("false" "off") false
      "unknown" nil))

  (visitKeywordLiteral [this ctx]
    (let [s (.accept (.characterString ctx) this)]
      (keyword (if (str/starts-with? s ":") (subs s 1) s))))

  (visitUUIDLiteral [this ctx] (parse-uuid-literal (.accept (.characterString ctx) this) env))
  (visitUriLiteral [this ctx] (parse-uri-literal (.accept (.characterString ctx) this) env))

  (visitNullLiteral [_ _ctx] nil)

  (visitColumnExpr [this ctx] (-> (.columnReference ctx) (.accept this)))

  (visitColumnReference [{{:keys [!id-count]} :env :keys [^Set !ob-col-refs ^Set !unresolved-cr]} ctx]
    (let [chain (rseq (mapv identifier-sym (.identifier (.identifierChain ctx))))
          matches (find-cols scope chain)]
      (when-let [sym (case (count matches)
                       0 (if (= chain '(user))
                           '(current-user)
                           (do (add-err! env (->ColumnNotFound chain))
                               (when !unresolved-cr
                                 (let [sym (->col-sym (str "xt$missing_column" (swap! !id-count inc)))]
                                   (.add !unresolved-cr sym)
                                   sym))))
                       1 (first matches)
                       (add-err! env (->AmbiguousColumnReference chain))) ]
        (some-> !ob-col-refs (.add sym))

        sym)))

  (visitParamExpr [this ctx] (-> (.parameterSpecification ctx) (.accept this)))

  (visitDynamicParameter [{:keys [env]} ctx]
    (->> (.accept ^ParserRuleContext ctx (->param-idx-visitor env))
         (->param-sym env)))

  (visitPostgresParameter [{:keys [env]} ctx]
    (->> (.accept ^ParserRuleContext ctx (->param-idx-visitor env))
         (->param-sym env)))

  (visitStaticLiteral [this ctx] (-> (.literal ctx) (.accept this)))
  (visitStaticParam [this ctx] (-> (.parameterSpecification ctx) (.accept this)))

  (visitFieldAccess [this ctx]
    (let [ve (-> (.commonValueExpr ctx) (.accept this))
          field-name (identifier-sym (.fieldName ctx))]
      (-> (list '. ve (keyword field-name))
          (vary-meta assoc :identifier (->col-sym field-name)))))

  (visitArrayAccess [this ctx]
    (let [ve (-> (.commonValueExpr ctx) (.accept this))
          n (-> (.expr ctx) (.accept this))]
      (list 'nth ve (if (integer? n)
                      (dec n)
                      (list '- n 1)))))

  ;; PostgreSQL's -> / ->> extract a field or element, #> / #>> a nested one by path;
  ;; the `>>` forms cast the result to text
  (visitJsonAccessExpr [this ctx]
    (let [op (.getType (.op ctx))
          obj-expr (-> (.obj ctx) (.accept this))
          arg-expr (-> (.arg ctx) (.accept this))
          result (if (or (= op SqlLexer/JSON_ARROW) (= op SqlLexer/JSON_ARROW_TEXT))
                   (json-field-access obj-expr arg-expr)
                   (if-not (vector? arg-expr)
                     (throw (err/unsupported ::non-literal-json-path
                                             (format "PostgreSQL %s operator currently only supports literal array paths"
                                                     (.getText (.op ctx)))
                                             {:obj-expr obj-expr :path-expr arg-expr}))
                     (reduce json-field-access obj-expr arg-expr)))]
      (if (or (= op SqlLexer/JSON_ARROW_TEXT) (= op SqlLexer/JSON_PATH_TEXT))
        (list 'cast result #xt/type :utf8)
        result)))

  (visitUnaryPlusExpr [this ctx] (-> (.commonValueExpr ctx) (.accept this)))

  (visitUnaryMinusExpr [this ctx]
    (if (= (.getText ctx) (str Long/MIN_VALUE))
      Long/MIN_VALUE

      (let [expr (-> (.commonValueExpr ctx)
                     (.accept this))]
        (if (number? expr)
          (- expr)
          (list '- expr)))))

  (visitNumericTermExpr [this ctx]
    (list (cond
            (.PLUS ctx) '+
            (.MINUS ctx) '-
            :else (throw (IllegalStateException.)))
          (-> (.commonValueExpr ctx 0) (.accept this))
          (-> (.commonValueExpr ctx 1) (.accept this))))

  (visitNumericFactorExpr [this ctx]
    (list (cond
            (.ASTERISK ctx) '*
            (.SOLIDUS ctx) '/
            (.PERCENT ctx) 'mod
            :else (throw (IllegalStateException.)))
          (-> (.commonValueExpr ctx 0) (.accept this))
          (-> (.commonValueExpr ctx 1) (.accept this))))

  (visitNumericBitwiseNotExpr [this ctx]
    (let [operand (-> (.commonValueExpr ctx) (.accept this))]
      (if (= SqlLexer/TILDE_TILDE (.getType (.op ctx)))
        (list 'bit_not (list 'bit_not operand))
        (list 'bit_not operand))))

  (visitConcatOrBitwiseExpr [this ctx]
    (let [lhs (-> (.commonValueExpr ctx 0) (.accept this))
          rhs (-> (.commonValueExpr ctx 1) (.accept this))]
      (if-let [qualified-op (.qualifiedOperator ctx)]
        (plan-qualified-operator qualified-op lhs rhs)
        (list (condp = (.getType (.op ctx))
                SqlLexer/CONCAT 'concat
                SqlLexer/AMPERSAND 'bit_and
                SqlLexer/BITWISE_OR 'bit_or
                SqlLexer/BITWISE_XOR 'bit_xor
                SqlLexer/BITWISE_SHIFT_LEFT 'bit_shift_left
                SqlLexer/BITWISE_SHIFT_RIGHT 'bit_shift_right)
              lhs rhs))))

  (visitFunctionCall [this ctx]
    (plan-fn env
             (identifier-sym (.fn ctx))
             (mapv (partial accept-visitor this) (.expr ctx))))

  (visitRegexpReplaceFunction [this ctx]
    (xt/template
     (regexp-replace ~(-> (.source ctx) (.accept this))
                     ~(-> (.pattern ctx) (.accept this))
                     ~(-> (.replacement ctx) (.accept this))
                     ~(some-> (.start ctx) (.accept this))
                     ~(some-> (.n ctx) (.accept this))
                     ~(some-> (.flags ctx) (.accept this)))))

  (visitIsBooleanValueExpr [this ctx]
    (let [boolean-value (-> (.booleanValue ctx) (.getText) (str/upper-case))
          expr (-> (.expr ctx) (.accept this))
          boolean-fn (case boolean-value
                       "TRUE" (list 'true? expr)
                       "FALSE" (list 'false? expr)
                       "UNKNOWN" (list 'nil? expr))]
      (if (.NOT ctx)
        (list 'not boolean-fn)
        boolean-fn)))

  (visitExtractFunction [this ctx]
    (let [extract-field (-> (.extractField ctx) (.getText) (str/upper-case))
          extract-source (-> (.extractSource ctx) (.accept this))]
      (list 'extract extract-field extract-source)))

  (visitPositionFunction [this ctx]
    (let [needle (-> (.expr ctx 0) (.accept this))
          haystack (-> (.expr ctx 1) (.accept this))
          units (or (some-> (.charLengthUnits ctx) (.getText)) "CHARACTERS")]
      (list (case units
              "CHARACTERS" 'position
              "OCTETS" 'octet-position)
            needle haystack)))

  (visitCharacterLengthFunction [this ctx]
    (let [nve (-> (.expr ctx) (.accept this))
          units (or (some-> (.charLengthUnits ctx) (.getText)) "CHARACTERS")]
      (list (case units
              "CHARACTERS" 'character-length
              "OCTETS" 'octet-length)
            nve)))

  (visitOrExpr [this ctx]
    (list 'or
          (-> (.expr ctx 0) (.accept this))
          (-> (.expr ctx 1) (.accept this))))

  (visitAndExpr [this ctx]
    (list 'and
          (-> (.expr ctx 0) (.accept this))
          (-> (.expr ctx 1) (.accept this))))

  (visitUnaryNotExpr [this ctx] (list 'not (-> (.expr ctx) (.accept this))))

  (visitComparisonPredicate [this ctx]
    (let [op ((some-fn {'!= '<>, '= '==} identity)
              (symbol (.getText (.compOp ctx))))
          lhs (.expr ctx 0)
          rhs (.expr ctx 1)
          lhs-row (row-operand-exprs lhs)
          rhs-row (row-operand-exprs rhs)]
      (if (or lhs-row rhs-row)
        (plan-row-comparison op (or lhs-row [lhs]) (or rhs-row [rhs]) (partial accept-visitor this))
        (list op (.accept lhs this) (.accept rhs this)))))

  (visitComparisonPredicatePart2 [{:keys [pt1] :as this} ctx]
    (list ((some-fn {'!= '<>, '= '==} identity)
           (symbol (.getText (.compOp ctx))))
          pt1
          (-> (.expr ctx) (.accept (dissoc this :pt1)))))

  (visitNullPredicate [this ctx]
    (let [expr (list 'nil? (-> (.expr ctx) (.accept this)))]
      (if (.NOT ctx)
        (list 'not expr)
        expr)))

  (visitNullPredicatePart2 [{:keys [pt1]} ctx]
    (let [expr (list 'nil? pt1)]
      (if (.NOT ctx)
        (list 'not expr)
        expr)))

  (visitDistinctFromPredicate [this ctx]
    (let [left (-> (.expr ctx 0) (.accept this))
          right (-> (.expr ctx 1) (.accept this))
          distinct-expr (list 'distinct-from left right)]
      (if (.NOT ctx)
        (list 'not distinct-expr)
        distinct-expr)))

  (visitDistinctFromPredicatePart2 [{:keys [pt1] :as this} ctx]
    (let [right (-> (.expr ctx) (.accept (dissoc this :pt1)))
          distinct-expr (list 'distinct-from pt1 right)]
      (if (.NOT ctx)
        (list 'not distinct-expr)
        distinct-expr)))

  (visitBetweenPredicatePart2 [this ctx] (-> (.betweenTail ctx) (.accept this)))

  (visitBetweenTail [{:keys [pt1] :as this} ctx]
    (let [this (dissoc this :pt1)
          between-expr (list (cond
                               (.SYMMETRIC ctx) 'between-symmetric
                               (.ASYMMETRIC ctx) 'between
                               :else 'between)
                             pt1
                             (-> (.commonValueExpr ctx 0) (.accept this))
                             (-> (.commonValueExpr ctx 1) (.accept this)))]
      (if (.NOT ctx)
        (list 'not between-expr)
        between-expr)))

  (visitLikePredicate [this ctx]
    (let [like-expr (list (if (.ILIKE ctx) 'ilike 'like)
                          (-> (.expr ctx) (.accept this))
                          (-> (.likePattern ctx) (.accept this)))]
      (if (.NOT ctx)
        (list 'not like-expr)
        like-expr)))

  (visitLikePredicatePart2 [{:keys [pt1] :as this} ctx]
    (let [cp (-> (.likePattern ctx) (.accept (dissoc this :pt1)))
          like-expr (list (if (.ILIKE ctx) 'ilike 'like) pt1 cp)]
      (if (.NOT ctx)
        (list 'not like-expr)
        like-expr)))

  (visitLikeRegexPredicate [this ctx]
    (let [like-expr (list 'like-regex (.accept (.expr ctx) this)
                          (-> (.xqueryPattern ctx) (.accept this))
                          (or (some-> (.xqueryOptionFlag ctx) (.accept this)) ""))]
      (if (.NOT ctx)
        (list 'not like-expr)
        like-expr)))

  (visitLikeRegexPredicatePart2 [{:keys [pt1] :as this} ctx]
    (let [like-expr (list 'like-regex pt1
                          (-> (.xqueryPattern ctx) (.accept this))
                          (or (some-> (.xqueryOptionFlag ctx) (.accept this)) ""))]
      (if (.NOT ctx)
        (list 'not like-expr)
        like-expr)))

  (visitPostgresRegexPredicate [this ctx]
    (pg-regex-expr (.postgresRegexOperator ctx)
                   (-> (.expr ctx) (.accept this))
                   (-> (.xqueryPattern ctx) (.accept this))))

  (visitPostgresRegexPredicatePart2 [{:keys [pt1] :as this} ctx]
    (pg-regex-expr (.postgresRegexOperator ctx)
                   pt1
                   (-> (.xqueryPattern ctx) (.accept this))))

  (visitPostgresLikePredicate [this ctx]
    (pg-like-expr (.postgresLikeOperator ctx)
                  (-> (.expr ctx) (.accept this))
                  (-> (.likePattern ctx) (.accept this))))

  (visitPostgresLikePredicatePart2 [{:keys [pt1] :as this} ctx]
    (pg-like-expr (.postgresLikeOperator ctx)
                  pt1
                  (-> (.likePattern ctx) (.accept (dissoc this :pt1)))))

  (visitUriSchemeFunction [this ctx]
    (let [url (-> (.expr ctx) (.accept this))]
      (list 'uri-scheme url)))

  (visitUriUserInfoFunction [this ctx]
    (let [url (-> (.expr ctx) (.accept this))]
      (list 'uri-user-info url)))

  (visitUriHostFunction [this ctx]
    (let [url (-> (.expr ctx) (.accept this))]
      (list 'uri-host url)))

  (visitUriPortFunction [this ctx]
    (let [url (-> (.expr ctx) (.accept this))]
      (list 'uri-port url)))

  (visitUriPathFunction [this ctx]
    (let [url (-> (.expr ctx) (.accept this))]
      (list 'uri-path url)))

  (visitUriQueryFunction [this ctx]
    (let [url (-> (.expr ctx) (.accept this))]
      (list 'uri-query url)))

  (visitUriFragmentFunction [this ctx]
    (let [url (-> (.expr ctx) (.accept this))]
      (list 'uri-fragment url)))

  (visitPeriodOverlapsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (< (lower ~p1) (coalesce (upper ~p2) xtdb/end-of-time))
            (> (coalesce (upper ~p1) xtdb/end-of-time) (lower ~p2))))))

  (visitOverlapsFunction [this ctx]
    (let [exprs (mapv #(.accept ^ParserRuleContext % this) (.expr ctx))]
      (xt/template
       (< (greatest
           ~@(map
              #(xt/template (lower ~%)) exprs))
          (least
           ~@(map #(xt/template (coalesce (upper ~%) xtdb/end-of-time))
                  exprs))))))

  (visitPeriodEqualsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (== (lower ~p1) (lower ~p2))
            (not (distinct_from (upper ~p1) (upper ~p2)))))))

  (visitPeriodContainsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template (contains? ~p1 ~p2))))

  (visitPeriodPrecedesPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (<= (coalesce (upper ~p1) xtdb/end-of-time) (lower ~p2)))))

  (visitPeriodSucceedsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (>= (lower ~p1) (coalesce (upper ~p2) xtdb/end-of-time)))))

  (visitPeriodImmediatelyPrecedesPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (== (coalesce (upper ~p1) xtdb/end-of-time) (lower ~p2)))))

  (visitPeriodImmediatelySucceedsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (== (lower ~p1) (coalesce (upper ~p2) xtdb/end-of-time)))))

  (visitPeriodStrictlyPrecedesPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (< (coalesce (upper ~p1) xtdb/end-of-time) (lower ~p2)))))

  (visitPeriodStrictlySucceedsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (> (lower ~p1) (coalesce (upper ~p2) xtdb/end-of-time)))))

  (visitPeriodStrictlyContainsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (< (lower ~p1) (lower ~p2))
            (> (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitPeriodStrictlyOverlapsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (> (lower ~p1) (lower ~p2))
            (< (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitPeriodLagsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (>= (lower ~p1) (lower ~p2))
            (> (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitPeriodStrictlyLagsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (> (lower ~p1) (lower ~p2))
            (> (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitPeriodImmediatelyLagsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (== (lower ~p1) (lower ~p2))
            (> (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitPeriodLeadsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (< (lower ~p1) (lower ~p2))
            (<= (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitPeriodStrictlyLeadsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (< (lower ~p1) (lower ~p2))
            (< (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitPeriodImmediatelyLeadsPredicate [this ctx]
    (let [p1 (-> (.expr ctx 0) (.accept this))
          p2 (-> (.expr ctx 1) (.accept this))]
      (xt/template
       (and (< (lower ~p1) (lower ~p2))
            (== (coalesce (upper ~p1) xtdb/end-of-time) (coalesce (upper ~p2) xtdb/end-of-time))))))

  (visitTsTzRangeConstructor [this ctx]
    (xt/template
     (period ~(some-> (.expr ctx 0) (.accept this))
             ~(some-> (.expr ctx 1) (.accept this)))))

  (visitHasAnyColumnPrivilegePredicate [_ _] true)
  (visitHasTablePrivilegePredicate [_ _] true)
  (visitHasSchemaPrivilegePredicate [_ _] true)
  (visitPgExpandArrayFunction [_ _] nil)
  (visitPgGetExprFunction [_ _] nil)
  (visitPgGetIndexdefFunction [_ _] nil)
  (visitPgSleepFunction [this ctx]
    (list 'sleep (list 'cast (.accept (.sleepSeconds ctx) this) #xt/type [:duration :milli])))

  (visitPgSleepForFunction [this ctx]
    (list 'sleep (list 'cast (.accept (.sleepPeriod ctx) this) #xt/type [:duration :milli])))

  (visitCurrentDateFunction [_ _] '(current-date))
  (visitCurrentTimeFunction [_ ctx] (fn-with-precision 'current-time (.precision ctx)))
  (visitCurrentTimestampFunction [_ ctx] (fn-with-precision 'current-timestamp (.precision ctx)))

  (visitSnapshotTokenFunction [_ _]
    (-> '(snapshot_token)
        (vary-meta assoc :identifier 'snapshot_token)))

  (visitLocalDateFunction [_ _] '(local-date))
  (visitLocalTimeFunction [_ ctx] (fn-with-precision 'local-time (.precision ctx)))
  (visitLocalTimestampFunction [_ ctx] (fn-with-precision 'local-timestamp (.precision ctx)))

  (visitCurrentInstantFunction0 [this ctx] (-> (.currentInstantFunction ctx) (.accept this)))
  (visitCurrentSettingFunction [this ctx]
    (xt/template (current-setting ~(-> (.expr ctx) (.accept this)))))

  (visitDateTruncFunction [this ctx]
    (let [precision-ctx (.dateTruncPrecision ctx)
          dtp (if-let [char-str (.characterString precision-ctx)]
                (-> (.accept char-str string-literal-visitor) str/upper-case)
                (-> (.getText precision-ctx) str/upper-case))
          dts (-> (.dateTruncSource ctx) (.accept this))
          dt-tz (some-> (.dateTruncTimeZone ctx) (.accept this))]
      (if dt-tz
        (list 'date_trunc dtp dts dt-tz)
        (list 'date_trunc dtp dts))))

  (visitDateBinFunction [this ctx]
    (xt/template
     (date-bin ~(-> (.intervalLiteral ctx) (.accept this))
               ~(-> (.dateBinSource ctx) (.accept this))
               ~@(some-> (.dateBinOrigin ctx)
                         (.accept this)
                         vector))))

  (visitRangeBinsFunction [this ctx]
    (let [p (-> (.rangeBinsSource ctx) (.accept this))]
      (xt/template
       (range-bins ~(-> (.intervalLiteral ctx) (.accept this))
                   (lower ~p)
                   (upper ~p)
                   ~@(some-> (.dateBinOrigin ctx)
                             (.accept this)
                             vector)))))

  (visitGenerateSeriesFunction [this ctx]
    (.accept (.generateSeries ctx) this))

  (visitGenerateSeries [this ctx]
    (let [inclusive? (and (not= SqlLexer/RANGE (.getType (.fn ctx)))
                          (not *generate-series-end-exclusive?*))]
      (xt/template (generate_series ~(.accept (.seriesStart ctx) this)
                                    ~(.accept (.seriesEnd ctx) this)
                                    ~(or (some-> (.seriesStep ctx) (.accept this))
                                         1)
                                    ~inclusive?))))

  (visitObjectExpr [this ctx] (.accept (.objectConstructor ctx) this))

  (visitObjectConstructor [this ctx]
    (->> (for [^Sql$ObjectNameAndValueContext kv (.objectNameAndValue ctx)]
           (MapEntry/create (keyword (identifier-sym (.objectName kv)))
                            (-> (.expr kv) (.accept this))))
         (into {})))

  (visitArrayExpr [this ctx] (.accept (.arrayValueConstructor ctx) this))

  (visitArrayValueConstructorByEnumeration [this ctx]
    (mapv #(.accept ^ParserRuleContext % this) (.expr ctx)))

  (visitTrimArrayFunction [this ctx]
    (let [ve-1 (-> (.expr ctx 0) (.accept this))
          ve-2 (-> (.expr ctx 1) (.accept this))]
      (list 'trim-array ve-1 ve-2)))

  (visitCharacterSubstringFunction [this ctx]
    (let [cve (-> (.substringSource ctx) (.accept this))
          sp (-> (.startPosition ctx) (.accept this))
          sl (some-> (.stringLength ctx) (.accept this))]
      (if sl
        (list 'substring cve sp sl)
        (list 'substring cve sp))))

  (visitTrimFunction [this ctx]
    (let [trim-fn (case (some-> (.trimSpecification ctx) (.getText) (str/upper-case))
                    "LEADING" 'trim-leading
                    "TRAILING" 'trim-trailing
                    'trim)
          trim-char (some-> (.trimCharacter ctx) (.accept this))
          nve (-> (.trimSource ctx) (.accept this))]
      (list trim-fn nve (or trim-char " "))))

  (visitOverlayFunction [this ctx]
    (let [target (-> (.expr ctx 0) (.accept this))
          placing (-> (.expr ctx 1) (.accept this))
          pos (-> (.startPosition ctx) (.accept this))
          len (some-> (.stringLength ctx) (.accept this))]
      (if len
        (list 'overlay target placing pos len)
        (list 'overlay target placing pos (list 'default-overlay-length placing)))))

  (visitReplaceFunction [this ctx]
    (xt/template
     #_{:clj-kondo/ignore [:invalid-arity]}
     (replace ~(.accept (.source ctx) this)
              ~(.accept (.pattern ctx) this)
              ~(.accept (.replacement ctx) this))))

  (visitCurrentUserFunction [_ _] '(current-user))
  (visitCurrentSchemaFunction [_ _] '(current-schema))
  (visitCurrentSchemasFunction [this ctx] (list 'current-schemas (-> (.expr ctx) (.accept this))))
  (visitCurrentCatalogFunction [_ _] '(current-database))

  (visitSimpleCaseExpr [this ctx]
    (let [case-operand (-> (.expr ctx) (.accept this))
          when-clauses (->> (.simpleWhenClause ctx)
                            (mapv #(.accept ^Sql$SimpleWhenClauseContext % this))
                            (reduce into []))
          else-clause (some-> (.elseClause ctx) (.accept this))]
      (list* 'case case-operand (cond-> when-clauses
                                  else-clause (conj else-clause)))))

  (visitSearchedCaseExpr [this ctx]
    (let [when-clauses (->> (.searchedWhenClause ctx)
                            (mapv #(.accept ^Sql$SearchedWhenClauseContext % this))
                            (reduce into []))
          else-clause (some-> (.elseClause ctx) (.accept this))]
      (list* 'cond (cond-> when-clauses
                     else-clause (conj else-clause)))))

  (visitSimpleWhenClause [this ctx]
    (let [when-operands (-> (.whenOperandList ctx) (.whenOperand))
          when-exprs (mapv #(.accept (.getChild ^Sql$WhenOperandContext % 0) this) when-operands)
          then-expr (-> (.expr ctx) (.accept this))]
      (->> (for [when-expr when-exprs]
             [when-expr then-expr])
           (reduce into []))))

  (visitSearchedWhenClause [this ctx]
    (let [expr1 (-> (.expr ctx 0) (.accept this))
          expr2 (-> (.expr ctx 1) (.accept this))]
      [expr1 expr2]))

  (visitElseClause [this ctx] (-> (.expr ctx) (.accept this)))

  (visitNullIfExpr [this ctx]
    (list 'nullif
          (-> (.expr ctx 0) (.accept this))
          (-> (.expr ctx 1) (.accept this))))

  (visitCoalesceExpr [this ctx]
    (list* 'coalesce (mapv #(.accept ^ParserRuleContext % this) (.expr ctx))))

  (visitCastExpr [this ctx]
    (let [ve (-> (.expr ctx) (.accept this))
          data-type (-> (.dataType ctx) (.accept (->CastArgsVisitor env)))]
      (handle-cast-expr ve data-type)))

  (visitPostgresCastExpr [this ctx]
    (let [ve (-> (.commonValueExpr ctx) (.accept this))
          data-type (-> (.dataType ctx) (.accept (->CastArgsVisitor env)))]
      (handle-cast-expr ve data-type)))

  (visitCollateExpr [this ctx]
    (let [collation (.collationName ctx)
          schema (some-> (.schema collation) identifier-sym)
          collation-name (if-let [id (.name collation)]
                           (str/lower-case (str (identifier-sym id)))
                           "default")]
      (when-not (and (contains? #{nil 'pg_catalog} schema)
                     (contains? #{"default" "c" "posix"} collation-name))
        (throw (err/unsupported ::unsupported-collation
                                (format "Unsupported collation '%s' - XTDB compares strings bytewise, as the C collation does"
                                        (.getText collation)))))
      (-> (.commonValueExpr ctx) (.accept this))))

  (visitAggregateFunctionExpr [{:keys [!aggs !agg-subqs !subqs] :as this} ctx]
    (if-not !aggs
      (add-err! env (->AggregatesDisallowed))
      (-> (.aggregateFunction ctx) (.accept (assoc this :!subqs !agg-subqs, :!post-agg-subqs !subqs)))))

  (visitCountStarFunction [{{:keys [!id-count]} :env, :keys [^Map !aggs], :as this} ctx]
    (let [agg-sym (-> (->col-sym (str "_row_count_" (swap! !id-count inc)))
                      (vary-meta assoc :agg-out-sym? true))
          filter-opts (plan-agg-filter this scope ctx)]
      (.put !aggs agg-sym {:agg-expr (apply list (cond-> ['row-count]
                                                   filter-opts (conj filter-opts)))})
      agg-sym))

  (visitArrayAggFunction [this ctx]
    (plan-array-agg! this (.expr ctx) (.sortSpecificationList ctx) (.aggregateFilterClause ctx) {}))

  (visitStringAggFunction [{:keys [!post-agg-subqs] :as this} ctx]
    (let [agg-sym (plan-array-agg! this (.value ctx) (.sortSpecificationList ctx) (.aggregateFilterClause ctx)
                                   {:skip-nulls? true})
          delimiter (-> (.delimiter ctx) (.accept (assoc this :!subqs !post-agg-subqs)))]
      (list 'array_to_string agg-sym (list 'coalesce delimiter ""))))

  (visitSetFunction [{{:keys [!id-count]} :env, :keys [^Map !aggs], :as this} ctx]
    (let [set-fn (symbol (str/lower-case (cond-> (.getText (.setFunctionType ctx))
                                           (= "distinct" (some-> (.setQuantifier ctx) (.getText) (str/lower-case)))
                                           (str "_distinct"))))
          agg-sym (-> (->col-sym (str "_" set-fn "_out_" (swap! !id-count inc)))
                      (vary-meta assoc :agg-out-sym? true))
          expr (-> (.expr ctx)
                   (.accept (assoc this :!aggs nil, :scope (assoc scope :!implied-gicrs nil))))
          filter-opts (plan-agg-filter this scope ctx)]
      (.put !aggs agg-sym
            (if (:column? (meta expr))
              {:agg-expr (apply list (cond-> [set-fn expr]
                                       filter-opts (conj filter-opts)))}

              (let [in-sym (-> (->col-sym (str "_" set-fn "_in_" (swap! !id-count inc)))
                               (vary-meta assoc :agg-in-sym? true))]
                {:agg-expr (apply list (cond-> [set-fn in-sym]
                                         filter-opts (conj filter-opts)))
                 :in-projections [(->ProjectedCol {in-sym expr} in-sym)]})))

      agg-sym))

  (visitOrderedSetFunction [{{:keys [!id-count]} :env, :keys [^Map !aggs], :as this} ctx]
    (let [set-fn (symbol (str/lower-case (.getText (.orderedSetFunctionType ctx))))
          agg-sym (-> (->col-sym (str "_" set-fn "_out_" (swap! !id-count inc)))
                      (vary-meta assoc :agg-out-sym? true))
          fraction-expr (-> (.percentileFraction ctx)
                            (.accept (assoc this :!aggs nil, :scope (assoc scope :!implied-gicrs nil))))
          ^Sql$SortSpecificationContext sort-spec-ctx (.sortSpecification ctx)
          sort-expr (-> (.expr sort-spec-ctx)
                        (.accept (assoc this :!aggs nil, :scope (assoc scope :!implied-gicrs nil))))
          dir (or (some-> (.orderingSpecification sort-spec-ctx) (.getText) str/lower-case keyword) :asc)
          _ (when (.nullOrdering sort-spec-ctx)
              (add-warning! env (->NullOrderingIgnored set-fn)))
          sort-opts {:direction dir}

          ;; handle sort expression - may need in-projection
          [sort-sym sort-in]
          (if (:column? (meta sort-expr))
            [sort-expr nil]
            (let [in-sym (-> (->col-sym (str "_" set-fn "_sort_" (swap! !id-count inc)))
                             (vary-meta assoc :agg-in-sym? true))]
              [in-sym {in-sym sort-expr}]))

          filter-opts (plan-agg-filter this scope ctx)]

      (.put !aggs agg-sym
            (cond-> {:agg-expr (apply list (cond-> [set-fn fraction-expr [sort-sym sort-opts]]
                                             filter-opts (conj filter-opts)))}
              sort-in (assoc :in-projections [(->ProjectedCol sort-in (first (keys sort-in)))])))

      agg-sym))

  (visitWindowFunctionExpr [{:keys [^Map !windows] :as this} ctx]
    (if-not !windows
      (add-err! env (->WindowFunctionsDisallowed))
      (let [[window-sym window-projection] (-> (.windowFunctionType ctx) (.accept this))
            [window-name window-spec] (-> (.windowNameOrSpecification ctx) (.accept this))]
        (.put !windows window-sym {:windows {window-name window-spec}
                                   :projections [{window-sym (-> window-projection
                                                                 (assoc :window-name window-name))}]})

        window-sym)))

  (visitWindowNameOrSpecification [this ctx]
    (if-let [_window-name-ctx (.windowName ctx)]
      (throw (UnsupportedOperationException. "TODO: Window names currently not supported!"))
      (-> (.windowSpecification ctx) (.accept this))))

  (visitRowNumberWindowFunction [{{:keys [!id-count]} :env} _]
    (let [window-sym (-> (->col-sym (str "xt$row_number_" (swap! !id-count inc)))
                         (vary-meta assoc :window-out-sym? true))]
      [window-sym {:window-agg '(row-number)}]))

  (visitLeadOrLagWindowFunction [{{:keys [!id-count]} :env :as this} ctx]
    (let [fn-name (if (.LEAD ctx) 'lead 'lag)
          extent-expr (-> (.leadOrLagExtent ctx) (.accept this))
          offset (if-let [offset-ctx (.offset ctx)]
                   (Long/parseLong (.getText offset-ctx))
                   1)]
      (when (.defaultExpression ctx)
        (throw (err/unsupported ::lead-lag-default-expr
                                "LEAD/LAG default expressions are not currently supported")))
      (when (.nullTreatment ctx)
        (throw (err/unsupported ::lead-lag-ignore-nulls
                                "LEAD/LAG IGNORE NULLS is not currently supported")))
      (when-not (symbol? extent-expr)
        (throw (err/unsupported ::lead-lag-expr
                                "LEAD/LAG currently only supports column references, not arbitrary expressions")))
      (let [window-sym (-> (->col-sym (str "xt$" fn-name "_" (swap! !id-count inc)))
                           (vary-meta assoc :window-out-sym? true))]
        [window-sym {:window-agg (list fn-name extent-expr offset)}])))

  (visitWindowSpecification [this ctx]
    (-> (.windowSpecificationDetails ctx) (.accept this)))

  (visitWindowSpecificationDetails [{{:keys [!id-count]} :env :as this} ctx]
    (let [window-name (symbol (str "window-name" (swap! !id-count inc)))
          partition-cols (some-> (.windowPartitionClause ctx) (.accept this))
          order-specs (some-> (.windowOrderClause ctx) (.accept this))
          _frame (some-> (.windowFrameClause ctx) (.accept this))]
      [window-name (cond-> {}
                     partition-cols (assoc :partition-cols partition-cols)
                     order-specs (assoc :order-specs order-specs))]))

  (visitWindowPartitionClause [this ctx]
    (-> (.windowPartitionColumnReferenceList ctx) (.accept this)))

  (visitWindowPartitionColumnReferenceList [this ctx]
    (mapv #(.accept ^ParserRuleContext % this) (.columnReference ctx)))

  (visitWindowOrderClause [_this ctx]
    (:ob-specs (plan-sort-specification-list (.sortSpecificationList ctx) env scope nil)))

  (visitWindowFrameClause [_this _ctx]
    (throw (UnsupportedOperationException. "TODO: Window frames currently not supported!")))

  (visitScalarSubqueryExpr [{:keys [!subqs]} ctx]
    (plan-sq (.subquery ctx) env scope !subqs
             {:sq-type :scalar, :assert-single-col? true}))

  (visitNestOneSubqueryExpr [{:keys [!subqs]} ctx]
    (plan-sq (.subquery ctx) env scope !subqs
             {:sq-type :nest-one}))

  (visitNestManySubqueryExpr [{:keys [!subqs]} ctx]
    (plan-sq (.subquery ctx) env scope !subqs
             {:sq-type :nest-many}))

  (visitArrayValueConstructorByQuery [{:keys [!subqs]} ctx]
    (plan-sq (.subquery ctx) env scope !subqs
             {:sq-type :array-by-query, :assert-single-col? true}))

  (visitExistsPredicate [{:keys [!subqs]} ctx]
    (plan-sq (.subquery ctx) env scope !subqs
             {:sq-type :exists}))

  (visitQuantifiedComparisonPredicate [this ctx]
    (let [quantifier (case (str/lower-case (.getText (.quantifier ctx)))
                       "all" :all
                       ("some" "any") :any)
          comp-op (if-let [qualified-op (.qualifiedCompOp ctx)]
                    (do
                      (check-operator-schema (.schema qualified-op))
                      (.compOp qualified-op))
                    (.compOp ctx))
          op ((some-fn {'!= '<>, '= '==} identity) (symbol (.getText comp-op)))]
      (.accept (.quantifiedComparisonPredicatePart3 ctx)
               (assoc this :qc-pt2 {:expr (.accept (.expr ctx) this)
                                    :op (cond-> op
                                          (= quantifier :all) negate-op)
                                    :quantifier quantifier}))))

  (visitQuantifiedComparisonPredicatePart2 [{:keys [pt1] :as this} ctx]
    (let [quantifier (case (str/lower-case (.getText (.quantifier ctx)))
                       "all" :all
                       ("some" "any") :any)
          op ((some-fn {'!= '<>, '= '==} identity) (symbol (.getText (.compOp ctx))))]
      (.accept (.quantifiedComparisonPredicatePart3 ctx)
               (assoc this :qc-pt2 {:expr pt1
                                    :op (cond-> op
                                          (= quantifier :all) negate-op)
                                    :quantifier quantifier}))))

  (visitQuantifiedComparisonSubquery [{:keys [!subqs qc-pt2]} ctx]
    (cond->> (plan-sq (.subquery ctx) env scope !subqs
                      (into {:sq-type :quantified-comparison, :assert-single-col? true}
                            qc-pt2))
      (= :all (:quantifier qc-pt2)) (list 'not)))

  (visitQuantifiedComparisonExpr [{:keys [env scope qc-pt2, ^Map !subqs], :as this} ctx]
    (let [{:keys [!id-count]} env
          sq-sym (-> (->col-sym (str "_sq_" (swap! !id-count inc)))
                     (vary-meta assoc :sq-out-sym? true))

          ;; resolve the array-valued operand against a subquery scope, so a correlated column
          ;; (`8 = ANY(col1)`) resolves to a param the dependent join binds per outer row - the
          ;; same mechanism the subquery arms use. A literal/param array captures no refs.
          !qc-sq-refs (HashMap.)
          expr (.accept (.expr ctx) (assoc this :scope (->SubqueryScope env scope !qc-sq-refs)))

          expr-sym (->col-sym (str "_qc_expr_" (swap! !id-count inc)))

          ;; the array is unnested into the haystack rows, so a NULL array and an empty array
          ;; both collapse to zero rows - yet SQL wants `x = ANY(NULL)` to be UNKNOWN and
          ;; `x = ANY(ARRAY[])` to be FALSE. Coalescing a NULL array to `[NULL]` gives the null
          ;; case a single null row (→ UNKNOWN via the mark-join), leaving the empty case at zero.
          query-plan (->QueryExpr [:table {:column {expr-sym (list 'coalesce expr [nil])}}]
                                  [expr-sym])]

      (.put !subqs sq-sym (into {:sq-type :quantified-comparison
                                 :query-plan query-plan
                                 :sq-refs (into {} !qc-sq-refs)}
                                qc-pt2))

      (cond-> sq-sym
        (= :all (:quantifier qc-pt2)) (->> (list 'not)))))

  (visitInPredicate [{:keys [!subqs] :as this} ctx]
    (let [needle (.accept (.expr ctx) this)
          sq-ctx (in-predicate-sq-ctx (.inPredicateValue ctx))]
      (cond->> (or (in-list-disjunction sq-ctx needle this)
                   (plan-sq sq-ctx env scope !subqs
                            {:sq-type :quantified-comparison
                             :assert-single-col? true
                             :expr needle
                             :op '==}))
        (boolean (.NOT ctx)) (list 'not))))

  (visitInPredicatePart2 [{:keys [pt1 !subqs] :as this} ctx]
    (let [sq-ctx (in-predicate-sq-ctx (.inPredicateValue ctx))]
      (cond->> (or (in-list-disjunction sq-ctx pt1 this)
                   (plan-sq sq-ctx env scope !subqs
                            {:sq-type :quantified-comparison
                             :assert-single-col? true
                             :expr pt1
                             :op '==}))
        (boolean (.NOT ctx)) (list 'not))))

  (visitFetchFirstRowCount [this ctx]
    (if-let [ps (.parameterSpecification ctx)]
      (.accept ps this)
      (parse-long (.getText ctx))))

  (visitOffsetRowCount [this ctx]
    (if-let [ps (.parameterSpecification ctx)]
      (.accept ps this)
      (parse-long (.getText ctx))))

  (visitPostgresVersionFunction [_ ctx]
    (-> (or (when-let [schema-name (identifier-sym (.schemaName ctx))]
              (when (= schema-name 'xt)
                'xtdb/xtdb-server-version))
            'xtdb/postgres-server-version)
        (vary-meta assoc :identifier (->col-sym 'version))))

  (visitPostgresTableIsVisibleFunction [_ _ctx]
    ;; FIXME - when we have authorization - need to check permissions
    true)

  (visitPostgresGetUserByIdFunction [_ _ctx]
    ;; FIXME - when we have ownership - need to check owner
    "xtdb"))

(defn- wrap-predicates [plan predicate]
  (or (when (seq? predicate)
        (let [[f & args] predicate]
          (when (= 'and f)
            (reduce wrap-predicates plan args))))

      [:select {:conjuncts [predicate]}
       plan]))

(defrecord ColumnCountMismatch [expected given]
  PlanError
  (error-string [_] (format "Column count mismatch: expected %s, given %s" expected given)))

(defn- plan-sort-specification-list [^Sql$SortSpecificationListContext ctx
                                     {:keys [!id-count] :as env} inner-scope outer-col-syms
                                     & {:keys [gb-expr-to-col select-expr-to-col]
                                        :or {gb-expr-to-col {}, select-expr-to-col {}}}]
  (let [!subqs (HashMap.)
        outer-cols (->> outer-col-syms
                        (into {} (mapcat (juxt (juxt identity identity)
                                               (juxt (comp symbol name) identity)))))
        ob-expr-visitor (map->ExprPlanVisitor
                         {:env env
                          :scope (reify Scope
                                   (available-cols [_]
                                     (set/union (available-cols inner-scope) (set (keys outer-cols))))

                                   (-find-cols [_ [col-name :as chain] excl-cols]
                                     (assert col-name)
                                     (or (when (= 1 (count chain))
                                           (when-let [sym (get outer-cols col-name)]
                                             (when-not (contains? excl-cols col-name)
                                               [sym])))
                                         (find-cols inner-scope chain excl-cols))))
                          :!subqs !subqs})]

    {:ob-specs
     (-> (.sortSpecification ctx)
         (->> (mapv (fn [^Sql$SortSpecificationContext sort-spec-ctx]
                     (let [expr (cond-> (-> (.expr sort-spec-ctx) (.accept ob-expr-visitor))
                                 (seq gb-expr-to-col) (->> (w/postwalk #(get gb-expr-to-col % %))))
                           ob-opts (->sort-opts sort-spec-ctx)]

                       ;; we could potentially try to avoid this extra projection for simple cols
                       (cond
                         (integer? expr) (if (<= 1 (long expr) (count outer-col-syms))
                                           {:order-by-spec [(nth outer-col-syms (dec expr)) ob-opts]}
                                           (add-err! env (->InvalidOrderByOrdinal outer-col-syms expr)))

                         (contains? outer-cols expr) {:order-by-spec [expr ob-opts]}

                         (get select-expr-to-col expr) {:order-by-spec [(get select-expr-to-col expr) ob-opts]}

                          :else (let [in-sym (->col-sym (str "_ob" (swap! !id-count inc)))]
                                  {:order-by-spec [in-sym ob-opts]
                                   :in-projection {in-sym expr}})))))))
     :subqs (not-empty (into {} !subqs))}))

(defn- plan-order-by [^Sql$OrderByClauseContext ctx env inner-scope outer-col-syms & opts]
  (apply plan-sort-specification-list (.sortSpecificationList ctx) env inner-scope outer-col-syms opts))

(defn- wrap-isolated-ob [plan outer-col-syms {:keys [ob-specs subqs]}]
  (let [in-projs (not-empty (into [] (keep :in-projection) ob-specs))]
    (as-> plan plan
      (cond-> plan
        subqs (apply-sqs subqs))

      (if in-projs
        [:map {:projections in-projs} plan]
        plan)

      [:sort {:order-specs (mapv :order-by-spec ob-specs)}
       plan]

      (if in-projs
        [:project {:projections outer-col-syms} plan]
        plan))))

(defn- wrap-integrated-ob [plan projected-cols {:keys [ob-specs subqs]}]
  (let [in-projs (not-empty (into [] (keep :in-projection) ob-specs))
        extend-projs (not-empty (into [] (filter map?) (map :projection projected-cols)))]
    (as-> plan plan
      (cond-> plan
        subqs (apply-sqs subqs))

      (if extend-projs
        [:map {:projections extend-projs} plan]
        plan)

      (if in-projs
        [:map {:projections in-projs} plan]
        plan)

      [:sort {:order-specs (mapv :order-by-spec ob-specs)}
       plan]

      [:project {:projections (mapv :col-sym projected-cols)} plan])))

(defn- wrap-windows [plan windows]
  (when (> (count windows) 1)
    (throw (UnsupportedOperationException. "TODO: only one window function supported at the moment!")))

  (let [{:keys [windows] :as window-opts} (apply merge-with into (vals windows))
        in-projs (not-empty (->> (mapcat :order-specs (vals windows))
                                 (into [] (keep :in-projection))))
        window-opts (->> (update-vals windows (fn [window-name->window-spec]
                                                (update window-name->window-spec :order-specs #(mapv :order-by-spec %))))
                         (assoc window-opts :windows))]

    (as-> plan plan
      (if in-projs
        [:map {:projections in-projs} plan]
        plan)

      [:window window-opts
       plan]

      ;; hygienics happen in the order by planning
      )))

(defrecord DuplicateColumnProjection [col-sym]
  PlanError
  (error-string [_] (str "Duplicate column projection: " col-sym)))

(defn dups [seq]
  (for [[id freq] (frequencies seq)
        :when (> freq 1)]
    id))

(defn- remove-ns-qualifiers [{:keys [plan col-syms]} env]
  (let [out-projections (->> col-syms
                             (into [] (map (fn [col-sym]
                                             (if (namespace col-sym)
                                               (let [out-sym (-> (->col-sym (name col-sym))
                                                                 (with-meta (meta col-sym)))]
                                                 (->ProjectedCol {out-sym col-sym}
                                                                 out-sym))
                                               (->ProjectedCol col-sym col-sym))))))
        out-col-syms (mapv :col-sym out-projections)
        duplicate-col-syms (not-empty (dups out-col-syms))]
    (if duplicate-col-syms
      (doseq [sym duplicate-col-syms]
        (add-err! env (->DuplicateColumnProjection sym)))
      (->QueryExpr [:project {:projections (mapv :projection out-projections)} plan] out-col-syms))))

(defrecord SetOperationColumnCountMismatch [operation-type lhs-count rhs-count]
  PlanError
  (error-string [_]
    (format "Column count mismatch on %s set operation: lhs column count %s, rhs column count %s" operation-type lhs-count rhs-count)))

(defrecord InsertWithoutXtId []
  PlanError
  (error-string [_] "INSERT does not contain mandatory _id column"))

(defrecord InvalidParamIndex [arg-count param-idx]
  PlanError
  (error-string [_] (format "Invalid parameter index: %d (%d arguments provided)" param-idx arg-count)))

(defrecord MissingColumnNameList []
  PlanError
  (error-string [_ ] "INSERT with VALUES needs column name list"))

(defrecord TableRowsVisitor [env scope out-col-syms]
  SqlVisitor
  (visitTableValueConstructor [this ctx] (.accept (.rowValueList ctx) this))
  (visitRecordsValueConstructor [this ctx] (.accept (.recordsValueList ctx) this))

  (visitRowValueList [_ ctx]
    (let [expr-plan-visitor (->ExprPlanVisitor env scope)
          col-syms (or out-col-syms
                       (-> (.rowValueConstructor ctx 0)
                           (.accept
                            (reify SqlVisitor
                              (visitSingleExprRowConstructor [_ _ctx]
                                '[_column_1])

                              (visitMultiExprRowConstructor [_ ctx]
                                (->> (.expr ctx)
                                     (into [] (map-indexed (fn [idx _]
                                                             (->col-sym (str "_column_" (inc idx))))))))))))

          col-keys (mapv keyword col-syms)
          col-count (count col-keys)

          row-visitor (reify SqlVisitor
                        (visitSingleExprRowConstructor [_ ctx]
                          (let [expr (.expr ctx)]
                            (if (not= 1 col-count)
                              (add-err! env (->ColumnCountMismatch col-count 1))
                              {(first col-keys) (.accept expr expr-plan-visitor)})))

                        (visitMultiExprRowConstructor [_ ctx]
                          (let [exprs (.expr ctx)]
                            (if (not= (count exprs) col-count)
                              (add-err! env (->ColumnCountMismatch col-count (count exprs)))
                              (->> (map (fn [col ^ParserRuleContext expr]
                                          (MapEntry/create col
                                                           (.accept expr expr-plan-visitor)))
                                        col-keys
                                        exprs)
                                   (into {}))))))]

      {:rows (->> (.rowValueConstructor ctx)
                  (mapv #(.accept ^ParserRuleContext % row-visitor)))
       :col-syms col-syms}))

  (visitRecordsValueList [_ ctx]
    (let [expr-plan-visitor (->ExprPlanVisitor env scope)
          arg-fields (:arg-fields env)

          col-syms (or out-col-syms
                       (letfn [(emit-param [param-idx]
                                 (when-not arg-fields
                                   (throw (err/incorrect ::records-param-outside-DML "RECORDS ? not supported outside of DML")))

                                 (if-let [arg-field (nth arg-fields param-idx nil)]
                                   (vec (for [^Field child-field (types/flatten-union-field arg-field)
                                              :when (= #xt.arrow/type :struct (.getType child-field))
                                              ^Field struct-key (.getChildren child-field)]
                                          (symbol (.getName struct-key))))

                                   (add-err! env (->InvalidParamIndex (count arg-fields) param-idx))))]

                         (->> (.recordValueConstructor ctx)
                              (into [] (comp (mapcat (partial accept-visitor
                                                              (reify SqlVisitor
                                                                (visitParameterRecord [_ ctx]
                                                                  (-> (.parameterSpecification ctx)
                                                                      (.accept (->param-idx-visitor env))
                                                                      (emit-param)))

                                                                (visitObjectRecord [this ctx]
                                                                  (->> (.objectNameAndValue (.objectConstructor ctx))
                                                                       (into #{} (map (partial accept-visitor this)))))

                                                                (visitObjectNameAndValue [_ ctx]
                                                                  (identifier-sym (.objectName ctx))))))
                                             (distinct))))))

          col-keys (mapv keyword col-syms)

          row-visitor (reify SqlVisitor
                        (visitParameterRecord [_ ctx]
                          (.accept (.parameterSpecification ctx) expr-plan-visitor))
                        (visitObjectRecord [_ ctx]
                          (-> (.accept (.objectConstructor ctx) expr-plan-visitor)
                              (select-keys col-keys))))]

      {:rows (->> (.recordValueConstructor ctx)
                  (mapv (partial accept-visitor row-visitor)))
       :col-syms col-syms})))

(defn- ->qs-scope [{:keys [env scope]} table-refs]
  (->QuerySpecificationScope scope
                             (reduce (fn [left-table-ref ^ParserRuleContext table-ref]
                                       (let [!sq-refs (HashMap.)
                                             right-table-ref (.accept table-ref (->TableRefVisitor env scope
                                                                                                   (when left-table-ref
                                                                                                     (->SubqueryScope env left-table-ref !sq-refs))))]
                                         (if left-table-ref
                                           (->CrossJoinTable env !sq-refs left-table-ref right-table-ref)
                                           right-table-ref)))
                                     nil
                                     table-refs)))

(defn- wrap-where [scope, {:keys [env]}, ^Sql$WhereClauseContext where-clause, order-by-ctx]
  (let [!subqs (HashMap.)
        predicate (-> (.searchCondition where-clause)
                      (.accept (map->ExprPlanVisitor {:env env, :scope scope, :!subqs !subqs})))]
    (reify
      Scope
      (available-cols [_] (available-cols scope))
      (-find-cols [_ chain excl-cols] (-find-cols scope chain excl-cols))

      PlanRelation
      (plan-rel [this]
        (letfn [(wrap-ob [plan order-by-ctx]
                  (let [projected-cols (->> (find-cols this nil)
                                            (into [] (map-indexed ->projected-col-expr)))]
                    (wrap-integrated-ob plan projected-cols
                                        (plan-order-by order-by-ctx env this
                                                       (mapv :col-sym projected-cols)))))]

          (-> (plan-rel scope)
              (apply-sqs !subqs)
              (wrap-predicates predicate)
              (cond-> order-by-ctx (wrap-ob order-by-ctx))))))))

(defn- wrap-query-tail [scope {:keys [env]}
                        ^Sql$GroupByClauseContext group-by-clause
                        ^Sql$HavingClauseContext having-clause
                        ^Sql$SelectClauseContext select-clause
                        order-by-clause]
  (let [!unresolved-cr (HashSet.)
        !implied-gicrs (HashSet.)
        !projected-cols (atom nil)
        !group-by-in-projs (atom [])
        group-invar-col-tracker (->GroupInvariantColsTracker env scope !implied-gicrs !unresolved-cr
                                                             !projected-cols !group-by-in-projs)

        having-plan (when having-clause
                      (let [!subqs (HashMap.)
                            !aggs (HashMap.)]
                        {:predicate (-> (.searchCondition having-clause)
                                        (.accept (map->ExprPlanVisitor {:env env, :scope group-invar-col-tracker, :!subqs !subqs, :!aggs !aggs})))
                         :subqs (not-empty (into {} !subqs))
                         :aggs (not-empty (into {} !aggs))}))


        {:keys [windows agg-subqs] :as select-plan} (.accept select-clause (->SelectClauseProjectedCols env group-invar-col-tracker))
        _ (reset! !projected-cols (:projected-cols select-plan))

        aggs (not-empty (merge (:aggs select-plan) (:aggs having-plan)))
        grouped-table? (boolean (or aggs group-by-clause))
        group-invariant-cols (when grouped-table?
                               (if group-by-clause
                                 (.accept group-by-clause group-invar-col-tracker)
                                 (for [col-ref !implied-gicrs]
                                   col-ref)))

        ;; map from GROUP BY expression -> col-sym for substitution in SELECT/ORDER BY/HAVING
        gb-expr-to-col (into {} (map (fn [m] (let [[k v] (first m)] [v k]))) @!group-by-in-projs)

        ;; rewrite SELECT projections to substitute GROUP BY expressions with their col-syms
        projected-cols (if (seq gb-expr-to-col)
                         (mapv (fn [{:keys [projection col-sym] :as pc}]
                                 (if (map? projection)
                                   (let [[pc-col expr] (first projection)
                                         rewritten (w/postwalk #(get gb-expr-to-col % %) expr)]
                                     (if (= rewritten pc-col)
                                       (assoc pc :projection col-sym)
                                       (assoc pc :projection {pc-col rewritten})))
                                   pc))
                               @!projected-cols)
                         @!projected-cols)

        ;; rewrite HAVING to use grouped col-syms instead of raw expressions
        having-plan (if (and having-plan (seq gb-expr-to-col))
                      (update having-plan :predicate
                              (fn [pred]
                                (w/postwalk #(get gb-expr-to-col % %) pred)))
                      having-plan)

        ob-select-expr-to-col (into {} (for [{:keys [projection col-sym]} projected-cols
                                             :when (map? projection)
                                             :let [[_ expr] (first projection)]]
                                         [expr col-sym]))

        ob-plan (some-> order-by-clause
                        (plan-order-by env scope
                                       (mapv :col-sym projected-cols)
                                       :gb-expr-to-col gb-expr-to-col
                                       :select-expr-to-col ob-select-expr-to-col))]

    (when-let [dup-cols (not-empty (dups (mapv :col-sym projected-cols)))]
      (doseq [col dup-cols]
        (add-err! env (->DuplicateColumnProjection col))))

    (reify
      Scope
      (available-cols [_]
        (->insertion-ordered-set (mapv :col-sym projected-cols)))

      (-find-cols [this [col-name table-name] excl-cols]
        (when (nil? table-name)
          (let [cols (available-cols this)
                cols-by-name (group-by (comp symbol name) cols)]
            (->> (if col-name
                   (cols-by-name (symbol (name col-name)))
                   cols)
                 (into [] (remove (set excl-cols)))))))

      PlanRelation
      (plan-rel [_]
        (as-> (plan-rel scope) plan
          (if-let [unresolved-cr (not-empty (into #{} !unresolved-cr))]
            [:map {:projections (mapv #(hash-map % nil) unresolved-cr)}
             plan]
            plan)

          (cond-> plan
            agg-subqs (apply-sqs agg-subqs))

          (cond-> plan
            grouped-table? (wrap-aggs aggs group-invariant-cols @!group-by-in-projs))

          (if-let [{:keys [predicate subqs]} having-plan]
            (-> plan
                (apply-sqs subqs)
                (wrap-predicates predicate))
            plan)

          (-> plan (apply-sqs (:subqs select-plan)))

          (cond-> plan
            windows (wrap-windows windows))

          (if ob-plan
            (-> plan
                (wrap-integrated-ob projected-cols ob-plan))

            [:project {:projections (mapv :projection projected-cols)}
             plan])

          (if (some-> select-clause .setQuantifier (.getText) (str/upper-case) (= "DISTINCT"))
            [:distinct {} plan]
            plan))))))

(defrecord QueryPlanVisitor [env scope]
  SqlVisitor
  (visitWrappedQuery [this ctx] (-> (.queryExpressionNoWith ctx) (.accept this)))

  (visitQueryExpression [this ctx]
    (let [ctes (some-> (.withClause ctx)
                       (.accept (->WithVisitor env scope)))]
      (reduce (fn [{:keys [plan col-syms] :as acc} {:keys [materialized? cte-id], cte-plan :plan}]
                (if materialized?
                  (->QueryExpr [:let {:binding-sym cte-id} cte-plan plan]
                               col-syms)
                  acc))
              (.accept (.queryExpressionNoWith ctx)
                       (-> this
                           (update-in [:env :ctes] (fnil into {}) ctes)))
              (vals (reverse ctes)))))

  (visitQueryExpressionNoWith [{:keys [env] :as this} ctx]
    (let [order-by-ctx (.orderByClause ctx)

          qeb-ctx (.queryExpressionBody ctx)

          ;; see SQL:2011 §7.13, syntax rule 28c
          simple-table-query? (when (instance? Sql$QuerySpecificationContext qeb-ctx)
                                (let [^Sql$QuerySpecificationContext qs-ctx qeb-ctx]
                                  (or (.selectClause qs-ctx)
                                      (seq (.queryTail qs-ctx)))))]

      (as-> (.accept qeb-ctx (cond-> (assoc this :scope scope)
                               simple-table-query? (assoc :order-by-ctx order-by-ctx)))
          {:keys [plan col-syms] :as query-expr}

        (if (and order-by-ctx (not simple-table-query?))
          (->QueryExpr (-> plan
                           (wrap-isolated-ob col-syms (plan-order-by order-by-ctx env nil col-syms)))
                       col-syms)

          query-expr)

        (remove-ns-qualifiers query-expr env)

        (let [offset+limit (.offsetAndLimit ctx)
              offset-clause (some-> offset+limit .resultOffsetClause)
              limit-clause (some-> offset+limit .fetchFirstClause)]
          (cond-> query-expr
            (or offset-clause limit-clause)
            (update :plan (fn [plan]
                            (let [expr-visitor (->ExprPlanVisitor env scope)]
                              [:sort (cond-> {}
                                       offset-clause (assoc :skip (-> (.offsetRowCount offset-clause)
                                                                      (.accept expr-visitor)))
                                       limit-clause (assoc :limit (or (some-> (.fetchFirstRowCount limit-clause)
                                                                              (.accept expr-visitor))
                                                                      1)))
                               plan]))))))))

  (visitUnionOrExceptQuery [this ctx]
    (let [union? (some? (.UNION ctx))

          {l-plan :plan, l-col-syms :col-syms} (-> (.left ctx) (.accept this)
                                                   (remove-ns-qualifiers env))

          {r-plan :plan, r-col-syms :col-syms} (-> (.right ctx) (.accept this)
                                                   (remove-ns-qualifiers env))

          _ (when-not (= (count l-col-syms) (count r-col-syms))
              (add-err! env (->SetOperationColumnCountMismatch (if union? "UNION" "EXCEPT") (count l-col-syms) (count r-col-syms))))

          rename-col-syms (fn [plan]
                            (if (not= l-col-syms r-col-syms)
                              [:rename {:columns (zipmap r-col-syms l-col-syms)} plan]
                              plan))

          wrap-distinct (fn [plan]
                          (if (not (.ALL ctx))
                            [:distinct {} plan]
                            plan))]

      (->QueryExpr (if union?
                     (wrap-distinct [:union-all {} l-plan (rename-col-syms r-plan)])
                     [:difference {}
                      (wrap-distinct l-plan)
                      (rename-col-syms (wrap-distinct r-plan))])
                   l-col-syms)))

  (visitIntersectQuery [this ctx]
    (let [{l-plan :plan, l-col-syms :col-syms} (-> (.left ctx) (.accept this)
                                                   (remove-ns-qualifiers env))

          {r-plan :plan, r-col-syms :col-syms} (-> (.right ctx) (.accept this)
                                                   (remove-ns-qualifiers env))

          _ (when-not (= (count l-col-syms) (count r-col-syms))
              (add-err! env (->SetOperationColumnCountMismatch "INTERSECT" (count l-col-syms) (count r-col-syms))))

          rename-col-syms (fn [plan]
                            (if (not= l-col-syms r-col-syms)
                              [:rename {:columns (zipmap r-col-syms l-col-syms)} plan]
                              plan))

          plan [:intersect {} l-plan (rename-col-syms r-plan)]]
      (->QueryExpr (if-not (.ALL ctx)
                     [:distinct {} plan]
                     plan)
                   l-col-syms)))

  (visitQuerySpecification [{:keys [out-col-syms order-by-ctx] :as this} ctx]
    (let [qs-scope (->qs-scope this (some->> (.fromClause ctx) (.tableReference)))
          rel (if-let [select-clause (.selectClause ctx)]
                (let [where-clause (.whereClause ctx)]
                  (-> qs-scope
                      (cond-> where-clause (wrap-where this where-clause nil)
                              select-clause (wrap-query-tail this (.groupByClause ctx) (.havingClause ctx) select-clause order-by-ctx))))

                (letfn [(wrap-tail [order-by-ctx, rel, ^Sql$QueryTailContext tail]
                          (.accept tail
                                   (reify SqlVisitor
                                     (visitWhereTail [_ tail]
                                       (wrap-where rel this (.whereClause tail) order-by-ctx))

                                     (visitSelectTail [_ tail]
                                       (wrap-query-tail rel this (.groupByClause tail) (.havingClause tail) (.selectClause tail) order-by-ctx)))))]

                  (let [tails (.queryTail ctx)]
                    (as-> qs-scope rel
                      (reduce (partial wrap-tail nil) rel (butlast tails))
                      (if-let [tail (last tails)]
                        (wrap-tail order-by-ctx rel tail)
                        rel)))))

          projections (->> (find-cols rel nil)
                           (into [] (map-indexed ->projected-col-expr)))

          plan [:project {:projections (mapv :projection projections)}
                (plan-rel rel)]

          col-syms (mapv :col-sym projections)]

      (if out-col-syms
        (let [out-count (count out-col-syms)
              in-count (count col-syms)]
          (if (not= out-count in-count)
            (add-err! env (->ColumnCountMismatch out-count in-count))

            (->QueryExpr [:rename {:columns (zipmap col-syms out-col-syms)}
                          plan]
                         out-col-syms)))
        (->QueryExpr plan col-syms))))

  (visitValuesQuery [this ctx] (-> (.tableValueConstructor ctx) (.accept this)))
  (visitTableValueConstructor [this ctx] (-> (.rowValueList ctx) (.accept this)))

  (visitRowValueList [{{:keys [!id-count]} :env, :keys [out-col-syms]} ctx]
    (let [unique-table-alias (symbol (str "xt.values." (swap! !id-count inc)))
          {:keys [rows col-syms]} (.accept ctx (->TableRowsVisitor env scope out-col-syms))]
      (->QueryExpr [:rename {:prefix unique-table-alias}
                    [:table {:output-cols col-syms, :rows rows}]]

                   (->> col-syms
                        (mapv #(->col-sym (str unique-table-alias) (str %)))))))

  (visitRecordsQuery [this ctx] (-> (.recordsValueConstructor ctx) (.accept this)))
  (visitRecordsValueConstructor [this ctx] (-> (.recordsValueList ctx) (.accept this)))

  (visitRecordsValueList [{{:keys [!id-count]} :env, :keys [out-col-syms]} ctx]
    (let [unique-table-alias (symbol (str "xt.values." (swap! !id-count inc)))
          {:keys [rows col-syms]} (.accept ctx (->TableRowsVisitor env scope out-col-syms))]
      (->QueryExpr [:rename {:prefix unique-table-alias}
                    [:table {:output-cols col-syms, :rows rows}]]

                   (->> col-syms
                        (mapv #(->col-sym (str unique-table-alias) (str %)))))))

  (visitXtqlQuery [_ ctx]
    (let [param-idxs (if-let [xtql-params (.xtqlParams ctx)]
                       (mapv (fn [^ParserRuleContext param-ctx]
                               (long (.accept param-ctx (->param-idx-visitor env))))
                             (.parameterSpecification xtql-params))
                       (.get ^Map (:dynamic-param-idxs env) ctx))

          parsed (-> (edn/read-string {:readers *data-readers*}
                                      (.accept (.xtqlQuery ctx) string-literal-visitor))
                     (xtql/parse-query (assoc env :param-idxs param-idxs)))]

      ;; the placeholders are never planned as expressions, so this is the only place the statement's
      ;; param count hears about them - and only once the query has turned out to be a fn that takes
      ;; them, since otherwise nothing consumes the arguments they stand for.
      (when (instance? QueryWithParams parsed)
        (doseq [param-idx param-idxs]
          (swap! (:!param-count env) max (inc (long param-idx)))))

      (let [{:keys [ra-plan]} (xtql.plan/compile-query parsed {:table-info (:table-info env)})]
        (->QueryExpr ra-plan (mapv symbol (lp/relation-columns ra-plan))))))

  (visitSubquery [this ctx] (-> (.queryExpression ctx) (.accept this)))

  (visitInsertRecords [this ctx]
    (as-> (-> (.recordsValueConstructor ctx)
              (.accept (assoc this :out-col-syms (some->> (.columnNameList ctx)
                                                          (.columnName)
                                                          (mapv identifier-sym)))))
        {:keys [plan col-syms] :as query-expr}

      (remove-ns-qualifiers query-expr env)

      (if (some types/temporal-col-name? col-syms)
        (->QueryExpr [:project {:projections (mapv (fn [col-sym]
                                                     {col-sym
                                                      (if (types/temporal-col-name? col-sym)
                                                        (list 'cast col-sym #xt/type :instant)
                                                        col-sym)})
                                                   col-syms)}
                      plan]
                     col-syms)

        query-expr)))

  (visitInsertValues [this ctx]
    (if-let [out-col-syms (some->> (.columnNameList ctx)
                                   (.columnName)
                                   (mapv identifier-sym))]
      (as-> (-> (.tableValueConstructor ctx)
                (.accept (assoc this :out-col-syms out-col-syms)))
          {:keys [plan col-syms] :as query-expr}

        (remove-ns-qualifiers query-expr env)

        (if (some (comp types/temporal-col-name? str) col-syms)
          (->QueryExpr [:project {:projections (mapv (fn [col-sym]
                                                       {col-sym
                                                        (if (types/temporal-col-name? (str col-sym))
                                                          (list 'cast col-sym #xt/type :instant)
                                                          col-sym)})
                                                     col-syms)}
                        plan]
                       col-syms)

          query-expr))
      (add-err! env (->MissingColumnNameList))))

  (visitInsertFromSubquery [this ctx]
    (let [out-col-syms (some->> (.columnNameList ctx) .columnName
                                (mapv identifier-sym))
          {:keys [plan col-syms] :as inner} (-> (.queryExpression ctx)
                                                (.accept (cond-> this
                                                           out-col-syms (assoc :out-col-syms out-col-syms))))]
      (if (some (comp types/temporal-col-name? str) col-syms)
        (->QueryExpr [:project {:projections (mapv (fn [col-sym]
                                                     {col-sym
                                                      (if (types/temporal-col-name? (str col-sym))
                                                        (list 'cast col-sym #xt/type :instant)
                                                        col-sym)})
                                                   col-syms)}
                      plan]
                     col-syms)
        inner))))

(defrecord DmlTableRef [env table-name table-alias unique-table-alias for-valid-time cols ^Map !reqd-cols]
  Scope
  (available-cols [_] cols)

  (-find-cols [this [col-name table-name] excl-cols]
    (when (or (nil? table-name) (= table-name table-alias))
      (for [col (if col-name
                  (when (or (contains? cols col-name) (types/temporal-col-name? col-name)
                            (temporal-period-column? col-name))
                    [col-name])
                  (available-cols this))
            :when (not (contains? excl-cols col))]
        (.computeIfAbsent !reqd-cols (->col-sym col)
                          (fn [col]
                            (->col-sym (str unique-table-alias) (str col)))))))

  PlanRelation
  (plan-rel [{{:keys [default-db]} :env}]
    [:rename {:prefix unique-table-alias}
     [:scan (cond-> {:db-name default-db
                     :table (table/->ref (symbol table-name))
                     :columns (vec (.keySet !reqd-cols))
                     :clamp-valid-time? true}
              for-valid-time (assoc :for-valid-time for-valid-time))]]))

(def ^:private vf-col (->col-sym "_valid_from"))
(def ^:private vt-col (->col-sym "_valid_to"))

(defn- dml-stmt-valid-time-portion [from-expr to-expr]
  ;; The DML scan sets `:clamp-valid-time? true` so `_valid_from` / `_valid_to` arrive
  ;; clamped to `[from-expr, to-expr)` — no post-scan clamp needed.
  {:for-valid-time [:in (or from-expr time/start-of-time) to-expr]
   :projection [vf-col vt-col]})

(defrecord DmlValidTimeExtentsVisitor [env scope]
  SqlVisitor
  (visitDmlStatementValidTimeAll [_ _]
    {:for-valid-time :all-time,
     :projection [vf-col vt-col]})

  (visitDmlStatementValidTimePortion [_ ctx]
    (let [expr-visitor (->ExprPlanVisitor env scope)]
      (dml-stmt-valid-time-portion (-> (.from ctx) (.accept expr-visitor))
                                   (some-> (.to ctx) (.accept expr-visitor))))))

(def ^:private default-vt-extents (dml-stmt-valid-time-portion '(current-timestamp) 'xtdb/end-of-time))

(defrecord PatchValidTimeExtentsVisitor [env scope]
  SqlVisitor
  (visitPatchStatementValidTimePortion [_ ctx]
    (let [expr-visitor (->ExprPlanVisitor env scope)]
      [(or (some-> (.from ctx) (.accept expr-visitor)) time/start-of-time)
       (or (some-> (.to ctx) (.accept expr-visitor)) time/end-of-time)])))

(defrecord EraseTableRef [env table-name table-alias unique-table-alias cols ^Map !reqd-cols]
  Scope
  (available-cols [_] cols)

  (-find-cols [this [col-name table-name :as _chain] excl-cols]
    (when (or (nil? table-name) (= table-name table-alias))
      (for [col (if col-name
                  (when (or (contains? cols col-name) (types/temporal-col-name? col-name))
                    [col-name])
                  (available-cols this))
            :when (not (contains? excl-cols col))]
        (.computeIfAbsent !reqd-cols (->col-sym col)
                          (reify Function
                            (apply [_ col]
                              (->col-sym (str unique-table-alias) (str col))))))))

  PlanRelation
  (plan-rel [{{:keys [default-db]} :env}]
    [:rename {:prefix unique-table-alias}
     [:scan {:db-name default-db
             :table (table/->ref (symbol table-name))
             :for-system-time :all-time
             :for-valid-time :all-time
             :columns (vec (.keySet !reqd-cols))}]]))

(defn forbidden-update-col? [col]
  (str/starts-with? (str col) "_"))

(def forbidden-insert-col?
  (every-pred forbidden-update-col?
              (complement '#{_id _valid_from _valid_to})))

(def forbidden-patch-col?
  (every-pred forbidden-update-col?
              (complement '#{_id})))

(defrecord ForbiddenColumnUpdate [col]
  PlanError
  (error-string [_] (format "Cannot UPDATE %s column" col)))

(defrecord ForbiddenColumnInsert [col]
  PlanError
  (error-string [_] (format "Cannot INSERT %s column" col)))

(defrecord ForbiddenColumnPatch [col]
  PlanError
  (error-string [_] (format "Cannot PATCH %s column" col)))

(defn plan-patch [{:keys [table-info]} {:keys [db-name table valid-from valid-to patch-rel]}]
  (let [known-cols (mapv symbol (get table-info [db-name table]))
        new-iid (->col-sym 'new '_iid)
        new-doc (->col-sym 'new 'doc)
        old-iid (->col-sym 'old '_iid)
        old-valid-from (->col-sym 'old '_valid_from)
        old-valid-to (->col-sym 'old '_valid_to)
        old-doc (->col-sym 'old 'doc)]
    (xt/template
     [:project {:projections [{_iid ~new-iid}
                              {_valid_from (cast (coalesce ~old-valid-from ~valid-from (current-timestamp))
                                                 #xt/type :instant)}
                              {_valid_to (cast (coalesce ~old-valid-to ~valid-to xtdb/end-of-time)
                                               #xt/type :instant)}
                              {doc (_patch ~old-doc ~new-doc)}]}
      [:left-outer-join {:conditions [(== ~new-iid ~old-iid)]}
       [:rename {:prefix new}
        ~(:plan patch-rel)]
       [:rename {:prefix old}
        [:patch-gaps {:valid-from ~valid-from, :valid-to ~valid-to}
         [:project {:projections [_iid _valid_from _valid_to
                                  {doc ~(into {} (map (juxt keyword identity)) known-cols)}]}
          [:sort {:order-specs [[_iid] [_valid_from]]}
           [:scan {:db-name ~db-name
                   :table ~table
                   :for-valid-time [:in ~valid-from ~valid-to]
                   :clamp-valid-time? true
                   :columns [_iid _valid_from _valid_to
                             ~@known-cols]}]]]]]]])))



(defrecord StmtVisitor [env scope]
  SqlVisitor
  (visitQueryExpr [this ctx]
    (let [query-vars (into (cond
                             (boolean (.ANALYZE ctx)) {:explain-analyze? true}
                             (boolean (.EXPLAIN ctx)) {:explain? true}
                             :else {})
                           (keep (partial accept-visitor this))
                           (some-> (.settingQueryVariables ctx)
                                   (.settingQueryVariable)))]

      (-> (.queryExpression ctx)
          (.accept (->QueryPlanVisitor (into env query-vars) scope))
          (into query-vars))))

  (visitShowSnapshotTokenStatement [_ _]
    (->QueryExpr '[:table {:output-cols [snapshot_token]
                           :rows [{:snapshot_token (snapshot_token)}]}]
                 '[snapshot_token]))

  (visitShowClockTimeStatement [_ _]
    (->QueryExpr '[:table {:output-cols [clock_time]
                           :rows [{:clock_time (current_timestamp)}]}]
                 '[clock_time]))

  (visitSettingDefaultSystemTime [_ ctx]
    [:sys-time-default
     (.accept (.tableTimePeriodSpecification ctx)
              (->TableTimePeriodSpecificationVisitor (->ExprPlanVisitor env scope)))])

  (visitSettingDefaultValidTime [_ ctx]
    [:valid-time-default
     (.accept (.tableTimePeriodSpecification ctx)
              (->TableTimePeriodSpecificationVisitor (->ExprPlanVisitor env scope)))])

  (visitSettingClockTime [_ ctx]
    [:current-time (.accept (.clockTime ctx) (->ExprPlanVisitor env scope))])

  (visitSettingSnapshotToken [_ ctx]
    [:snapshot-token (.accept (.snapshotToken ctx) (->ExprPlanVisitor env scope))])

  (visitSettingSnapshotTime [_ ctx]
    [:snapshot-time (.accept (.snapshotTime ctx) (->ExprPlanVisitor env scope))])

  (visitInsertStatement [_ ctx]
    (let [{:keys [col-syms] :as insert-plan} (-> (.insertColumnsAndSource ctx)
                                                 (.accept (->QueryPlanVisitor env scope)))]
      (when-not (contains? (set col-syms) '_id)
        (add-err! env (->InsertWithoutXtId)))

      (doseq [col (into #{} (filter forbidden-insert-col?) col-syms)]
        (add-err! env (->ForbiddenColumnInsert col)))

      insert-plan))

  (visitPatchStatement [{{:keys [default-db]} :env, :as this} ctx]
    (let [table (table/->ref (identifier-sym (.targetTable ctx)))
          [vf-expr vt-expr] (or (some-> (.patchStatementValidTimeExtents ctx)
                                        (.accept (->PatchValidTimeExtentsVisitor env scope)))
                                ['(current-timestamp) time/end-of-time])]
      (->QueryExpr (plan-patch env {:db-name default-db
                                    :table table
                                    :valid-from vf-expr
                                    :valid-to vt-expr
                                    :patch-rel (.accept (.patchSource ctx) this)})
                   '[_iid _valid_from _valid_to doc])))

  (visitPatchRecords [_ ctx]
    (let [{:keys [plan col-syms]} (-> (.recordsValueConstructor ctx)
                                      (.accept (->QueryPlanVisitor env scope))
                                      (remove-ns-qualifiers env))]
      (if-let [forbidden-cols (seq (filter forbidden-patch-col? col-syms))]
        (add-err! env (->ForbiddenColumnPatch forbidden-cols))
        (->QueryExpr [:project {:projections ['{_iid (_iid _id)}
                                              {'doc (into {} (map (juxt keyword identity)) col-syms)}]}
                      plan]
                     '[_iid doc]))))

  (visitUpdateStatement [{{:keys [!id-count table-info default-db]} :env} ctx]
    (let [internal-cols (mapv ->col-sym '[_iid _valid_from _valid_to])
          written-table-name (identifier-sym (.targetTable ctx))
          table-alias (or (identifier-sym (.correlationName ctx)) (-> written-table-name name symbol))
          table-name (util/with-default-schema written-table-name)
          table (table/->ref table-name)
          unique-table-alias (symbol (str table-alias "." (swap! !id-count inc)))
          aliased-cols (mapv (fn [col] {col (->col-sym (str unique-table-alias) (str col))}) internal-cols)

          {:keys [for-valid-time], vt-projection :projection} (or (some-> (.dmlStatementValidTimeExtents ctx)
                                                                          (.accept (->DmlValidTimeExtentsVisitor env scope)))
                                                                  default-vt-extents)

          table-cols (if-let [cols (get table-info [default-db table])]
                       cols
                       (do
                         (table-not-found! env [(namespace written-table-name) (name written-table-name)])
                         #{}))

          dml-scope (->DmlTableRef env table-name table-alias unique-table-alias for-valid-time table-cols
                                   (HashMap. ^Map (apply merge aliased-cols)))

          expr-visitor (->ExprPlanVisitor env dml-scope)

          set-clauses (for [^Sql$SetClauseContext set-clause (->> (.setClauseList ctx) (.setClause))
                            :let [set-target (.setTarget set-clause)]]
                        {(identifier-sym (.columnName set-target))
                         (.accept (.updateSource set-clause) expr-visitor)})

          _ (doseq [forbidden-col (->> set-clauses
                                       (into #{} (comp (map (comp key first))
                                                       (filter forbidden-update-col?))))]
              (add-err! env (->ForbiddenColumnUpdate forbidden-col)))

          set-clauses-cols (set (mapv ffirst set-clauses))

          where-selection (when-let [search-clause (.searchCondition ctx)]
                            (let [!subqs (HashMap.)]
                              {:predicate (.accept search-clause (map->ExprPlanVisitor {:env env, :scope dml-scope, :!subqs !subqs}))
                               :subqs (not-empty (into {} !subqs))}))

          existing-cols (find-cols dml-scope nil)

          unset-col-projs (for [col existing-cols
                                :let [col-sym (->col-sym (name col))]
                                :when (not (contains? set-clauses-cols col-sym))]
                            (->ProjectedCol {col-sym col} col-sym))

          unset-cols (into #{} (map :col-sym) unset-col-projs)]

      (->QueryExpr (as-> (plan-rel dml-scope) plan
                     (if-let [{:keys [predicate subqs]} where-selection]
                       (-> plan
                           (apply-sqs subqs)
                           (wrap-predicates predicate))
                       plan)
                     
                     [:project {:projections (vec (concat '[_iid] vt-projection set-clauses-cols unset-cols))}
                      [:select {:conjuncts [(let [existing-cols (into {} (map (juxt (comp symbol name) identity)) existing-cols)]
                                               (list* 'or (for [col set-clauses-cols]
                                                            (xt/template
                                                             (not (boolean (=== ~col ~(get existing-cols col))))))))]}
                       [:project {:projections (vec (concat aliased-cols set-clauses (map :projection unset-col-projs)))}
                        plan]]])

                   (vec (concat internal-cols set-clauses-cols unset-cols)))))

  (visitDeleteStatement [{{:keys [!id-count table-info default-db]} :env} ctx]
    (let [internal-cols (mapv ->col-sym '[_iid _valid_from _valid_to])
          written-table-name (identifier-sym (.targetTable ctx))
          table-alias (or (identifier-sym (.correlationName ctx)) (-> written-table-name name symbol))
          table-name (util/with-default-schema written-table-name)
          table (table/->ref table-name)
          unique-table-alias (symbol (str table-alias "." (swap! !id-count inc)))
          aliased-cols (mapv (fn [col] {col (->col-sym (str unique-table-alias) (str col))}) internal-cols)

          {:keys [for-valid-time], vt-projection :projection} (or (some-> (.dmlStatementValidTimeExtents ctx)
                                                                          (.accept (->DmlValidTimeExtentsVisitor env scope)))
                                                                  default-vt-extents)

          table-cols (if-let [cols (get table-info [default-db table])]
                       cols
                       (do
                         (table-not-found! env [(namespace written-table-name) (name written-table-name)])
                         #{}))

          dml-scope (->DmlTableRef env table-name table-alias unique-table-alias for-valid-time table-cols
                                   (HashMap. ^Map (into {} aliased-cols)))

          where-selection (when-let [search-clause (.searchCondition ctx)]
                            (let [!subqs (HashMap.)]
                              {:predicate (.accept search-clause (map->ExprPlanVisitor {:env env, :scope dml-scope, :!subqs !subqs}))
                               :subqs (not-empty (into {} !subqs))}))

          projection (into '[_iid] vt-projection)]

      (->QueryExpr [:project {:projections projection}
                    (as-> (plan-rel dml-scope) plan

                      (if-let [{:keys [predicate subqs]} where-selection]
                        (-> plan
                            (apply-sqs subqs)
                            (wrap-predicates predicate))
                        plan)

                      [:project {:projections aliased-cols} plan])]
                   internal-cols)))

  (visitEraseStatement [{{:keys [!id-count table-info default-db]} :env} ctx]
    (let [internal-cols '[_iid]
          written-table-name (identifier-sym (.targetTable ctx))
          table-alias (or (identifier-sym (.correlationName ctx)) (-> written-table-name name symbol))
          unique-table-alias (symbol (str table-alias "." (swap! !id-count inc)))
          table-name (util/with-default-schema written-table-name)
          table (table/->ref table-name)
          aliased-cols (mapv (fn [col] {col (->col-sym (str unique-table-alias) (str col))}) internal-cols)

          table-cols (if-let [cols (get table-info [default-db table])]
                       cols
                       (do
                         (table-not-found! env [(namespace written-table-name) (name written-table-name)])
                         #{}))

          dml-scope (->EraseTableRef env table-name table-alias unique-table-alias table-cols
                                     (HashMap. ^Map (apply merge aliased-cols)))

          where-selection (when-let [search-clause (.searchCondition ctx)]
                            (let [!subqs (HashMap.)]
                              {:predicate (.accept search-clause (map->ExprPlanVisitor {:env env, :scope dml-scope, :!subqs !subqs}))
                               :subqs (not-empty (into {} !subqs))}))]

      (->QueryExpr [:distinct {}
                    [:project {:projections internal-cols}
                     (as-> (plan-rel dml-scope) plan

                       (if-let [{:keys [predicate subqs]} where-selection]
                         (-> plan
                             (apply-sqs subqs)
                             (wrap-predicates predicate))
                         plan)

                       [:project {:projections aliased-cols} plan])]]
                   internal-cols)))

  (visitAssertStatement [_ ctx]
    (let [!subqs (HashMap.)
          predicate (.accept (.condition ctx)
                             (map->ExprPlanVisitor {:env env, :scope nil, :!subqs !subqs}))]
      (->QueryExpr (-> [:table {:rows [{}]}]
                       (apply-sqs (not-empty (into {} !subqs)))
                       (wrap-predicates predicate))
                   [])))

  (visitGrantRoleStatement [_ _]
    (->QueryExpr [:table {:rows []}] []))

  (visitRevokeRoleStatement [_ _]
    (->QueryExpr [:table {:rows []}] []))

  (visitShowVariableStatement [this ctx] (.accept (.showVariable ctx) this))

  (visitShowTransactionIsolationLevel [_ _]
    (->QueryExpr [:table {:rows [{:transaction_isolation "read committed"}]}]
                 [(->col-sym 'transaction_isolation)]))

  (visitShowTimeZone [_ _]
    (->QueryExpr [:table {:rows [{:timezone '(current-timezone)}]}]
                 [(->col-sym 'timezone)]))

  (visitExecuteStatement [_ ctx]
    ;; this is only planning a SQL query for the _args_ of the execute statement
    (let [arg-row (->> (.executeArgs ctx) (.expr)
                       (into [] (comp (map (partial accept-visitor (->ExprPlanVisitor env nil)))
                                      (map-indexed (fn [idx expr]
                                                     (MapEntry/create (symbol (str "?_" idx)) expr))))))]
      (->QueryExpr [:table {:rows [(into {} arg-row)]}]
                   (vec (keys arg-row))))))

(defn xform-table-info [table-info db-names default-db]
  ;; this fn turned up in a profiler the last time I checked, particularly for low-latency queries.
  ;; plenty happening here that can be cached.
  (letfn [(xform-cols [cns]
            (->> cns
                 (map ->col-sym)
                 (sort-by identity (fn [s1 s2]
                                     (cond
                                       (= '_id s1) -1
                                       (= '_id s2) 1
                                       :else (compare s1 s2))))
                 ->insertion-ordered-set))
          ;; the caller's `table-info` is keyed by a bare ref/symbol, scoped to the default db -
          ;; canonicalise to the `[db-name table-ref]` qualified key that `info-schema/table-info` uses.
          (qualify [k]
            (cond
              (vector? k) k
              (instance? TableRef k) [default-db k]
              :else [default-db (table/->ref k)]))]
    (into {}
          (concat (for [[qualified cns] (info-schema/table-info db-names)]
                    [qualified (xform-cols cns)])
                  (for [[k cns] table-info]
                    [(qualify k) (xform-cols cns)])))))

(def ^:private ^Cache table-chains-cache
  (-> (Caffeine/newBuilder)
      (.maximumSize 4096)
      (.build)))

(defn- ->table-chains [qualified-tables db-names default-db]
  ;; I suspect this'll light up a profiler too?
  (-> (into (info-schema/table-chains db-names default-db)
            (mapcat (fn [qualified]
                      (.get table-chains-cache [qualified default-db]
                            (fn [[[db-name ^TableRef table-ref :as qualified] default-db]]
                              (let [default-db? (= default-db db-name)
                                    db-sym (symbol db-name)
                                    schema-name (symbol (.getSchemaName table-ref))
                                    search-path-schema? (= 'public schema-name)
                                    table-name (symbol (.getTableName table-ref))]
                                (cond-> [[[db-sym schema-name table-name] qualified]]
                                  default-db? (conj [[schema-name table-name] qualified])
                                  search-path-schema? (conj [[db-sym table-name] qualified])
                                  (and default-db? search-path-schema?) (conj [[table-name] qualified])))))))
            qualified-tables)
      (->> (group-by first))
      (update-vals #(into #{} (map second) %))))

(defn log-warnings [!warnings]
  (doseq [warning @!warnings]
    (log/debug (error-string warning))))

(defn- xtql-arg-count
  "How many arguments an inline XTQL query consumes, where its top-level form is a fn.

  A string that doesn't read counts zero, leaving the error for `visitXtqlQuery` to raise where it
  has the reader's context."
  [^Sql$XtqlQueryContext ctx]
  (or (try
        (-> (edn/read-string {:readers *data-readers*}
                             (.accept (.xtqlQuery ctx) string-literal-visitor))
            (xtql/fn-arity))
        (catch Exception _))
      0))

(defn- ->dynamic-param-idxs
  "Maps each node that consumes positional arguments to the indices it takes, in source order.

  A `?` takes one, keyed to the index itself. An inline XTQL query written without `xtqlParams` takes
  one per param of its top-level fn, keyed to the vector of them: those params are what the arguments
  bind to, and there is no placeholder standing in for each. Numbering them here rather than counting
  from zero within the query is what stops them colliding with the statement's own `?`s."
  ^Map [^ParseTree tree]
  (let [idxs (IdentityHashMap.)
        !next-idx (int-array 1)]
    (letfn [(claim! [node arg-count]
              (let [idx (aget !next-idx 0)]
                (aset !next-idx 0 (+ idx (int arg-count)))
                idx))

            (walk-children! [^ParseTree node]
              (dotimes [child-idx (.getChildCount node)]
                (walk! (.getChild node child-idx))))

            (walk! [^ParseTree node]
              (condp instance? node
                Sql$DynamicParameterContext (.put idxs node (claim! node 1))

                Sql$XtqlQueryContext (let [^Sql$XtqlQueryContext xtql-ctx node]
                                       (if (.xtqlParams xtql-ctx)
                                         (walk-children! node)
                                         (let [arg-count (xtql-arg-count xtql-ctx)
                                               base (claim! node arg-count)]
                                           (.put idxs node (vec (range base (+ base arg-count)))))))

                (walk-children! node)))]
      (walk! tree))
    idxs))

(defn ->env-skeleton
  "The half of an env derived from the statement and the catalog, and so shareable between runs of the same
  statement against the same catalog. Anything mutable belongs in `skeleton->env` instead, or runs will share it."
  ([ast] (->env-skeleton ast {}))
  ([ast {:keys [table-info default-db db-names tx-scoped? arg-fields], :or {default-db "xtdb"}}]
   (let [db-names (or db-names [default-db])
         table-info (xform-table-info table-info db-names default-db)]
     {:default-db default-db
      :tx-scoped? tx-scoped?
      :dynamic-param-idxs (->dynamic-param-idxs ast)
      :table-info table-info
      :table-chains (->table-chains (keys table-info) db-names default-db)
      :arg-fields arg-fields})))

(defn dml-key->skeleton [^DmlCacheKey k]
  (->env-skeleton (.getAst k)
                  ;; default-db is omitted rather than passed as nil, so `->env-skeleton`'s own default applies
                  (cond-> {:table-info (.getTableInfo k)
                           :db-names (.getDbNames k)
                           :tx-scoped? (.getTxScoped k)
                           :arg-fields (.getArgFields k)}
                    (.getDefaultDb k) (assoc :default-db (.getDefaultDb k)))))

(defn skeleton->env [skeleton]
  (assoc skeleton
         :!errors (atom [])
         :!warnings (atom [])
         :!id-count (atom 0)
         :!param-count (atom 0)))

(defn ->env
  ([ast] (->env ast {}))
  ([ast opts] (skeleton->env (->env-skeleton ast opts))))

(defprotocol PlanExpr
  (-plan-expr [sql opts]))

(extend-protocol PlanExpr
  ParserRuleContext
  (-plan-expr [ast {:keys [scope], :as opts}]
    (let [{:keys [!errors !warnings] :as env} (->env ast opts)

          plan (-> ast
                   #_(doto (-> (.toStringTree parser) read-string (clojure.pprint/pprint))) ; <<no-commit>>
                   (.accept (->ExprPlanVisitor env scope)))]

      (if-let [errs (not-empty @!errors)]
        (throw (err/incorrect :xtdb/sql-error
                              (str "Errors planning SQL statement:\n  - "
                                   (str/join "\n  - " (map #(error-string %) errs)))
                              {:errors errs}))
        (do
          (log-warnings !warnings)
          plan))))

  String
  (-plan-expr [sql {:keys [ast-type], :or {ast-type :expr}, :as opts}]
    (-plan-expr (case ast-type
                  :expr (antlr/parse-expr sql)
                  :where (antlr/parse-where sql))
                opts)))

(defn plan-expr
  ([sql] (plan-expr sql {}))
  ([sql opts] (-plan-expr sql opts)))

(defn- apply-args [expr ^RelationReader args]
  (if (symbol? expr)
    (if-let [col (some-> args (.vectorForOrNull (str expr)))]
      (.getObject col 0)
      (throw (err/incorrect :xtdb/missing-arg (str "missing arg: " expr) {})))
    expr))

(declare sql->static-ops)

;; materialises sql->static-ops' neutral ops into core TxOps (via safe-mapv, closing partials on throw)
(defn sql->tx-ops [sql args ^BufferAllocator al default-tz opts]
  (when-let [static-ops (seq (sql->static-ops sql args opts))]
    (let [opts {:default-tz default-tz}]
      (util/safe-mapv
       (fn [{:keys [op table-name docs valid-from valid-to]}]
         (let [schema (or (namespace table-name) "public"), table (name table-name)
               vf (some-> valid-from (time/->instant opts))
               vt (some-> valid-to (time/->instant opts))]
           (case op
             :put-docs (TxOp$PutDocs/openFromRows al schema table docs vf vt)
             :patch-docs (TxOp$PatchDocs/openFromRows al schema table docs vf vt))))
       static-ops))))

(defn ->sql-planner ^SqlPlanner []
  (reify SqlPlanner
    (evalLiteral [_ expr args]
      (-> (plan-expr expr)
          (apply-args args)))))

(defprotocol PlanQuery
  (-plan-query [query opts]))

(extend-protocol PlanQuery
  String
  (-plan-query [sql opts]
    (-> (antlr/parse-statement sql)
        (-plan-query opts)))

  Sql$DirectlyExecutableStatementContext
  (-plan-query [ctx {:keys [scope], :as opts}]
    (let [{:keys [!errors !warnings !param-count], :as env} (->env ctx opts)

          stmt (.accept ctx (->StmtVisitor env scope))]
      (if-let [errs (not-empty @!errors)]
        (throw (err/incorrect :xtdb/sql-error
                              (str "Errors planning SQL statement:\n  - "
                                   (str/join "\n  - " (map #(error-string %) errs)))
                              {:errors errs}))
        (do
          (log-warnings !warnings)
          (let [{:keys [col-syms plan] :as stmt} (-> stmt
                                                     #_(doto clojure.pprint/pprint) ;; <<no-commit>>
                                                     (update :plan lp/rewrite-plan) ;; <<no-commit>>
                                                     #_(doto clojure.pprint/pprint) ;; <<no-commit>>
                                                     )]
            (-> plan
                (vary-meta (fn [m]
                             (-> (or m {})
                                 (into (select-keys stmt [:explain? :explain-analyze? :current-time :snapshot-token :snapshot-time]))
                                 (assoc :param-count @!param-count
                                        :warnings @!warnings
                                        :ordered-outer-projection col-syms)))))))))))

(defn plan
  ([sql] (plan sql nil))
  ([sql query-opts] (-plan-query sql query-opts)))

(defn- ->const
  "Resolves a planned value (symbols, collections, maps) to a concrete value
   by substituting parameter symbols from `arg-row`.
   Throws RuntimeException for unresolvable expressions (seqs)."
  [v arg-row]
  (letfn [(->const* [obj]
            (cond
              (symbol? obj) (->const* (val (or (find arg-row obj) (throw (RuntimeException.)))))
              (seq? obj) (throw (RuntimeException.))
              (vector? obj) (mapv ->const* obj)
              (set? obj) (into #{} (map ->const*) obj)
              (instance? Map obj) (->> obj
                                       (into {} (map (fn [[k v]]
                                                       (MapEntry/create (str (symbol k))
                                                                        (->const* v))))))
              :else obj))]
    (->const* v)))

(defn- ->param-row [arg-row]
  (->> arg-row
       (into {} (map-indexed (fn [idx v]
                               (MapEntry/create (symbol (str "?_" idx)) v))))))

(defrecord SqlToStaticOpsVisitor [env scope arg-rows]
  SqlVisitor
  (visitInsertStatement [this ctx]
    (let [table (-> (identifier-sym (.targetTable ctx)) (util/with-default-schema))]
      (when-let [rows (-> (.insertColumnsAndSource ctx) (.accept this))]
        (->> (for [arg-row (or arg-rows [[]])
                   row rows]
               (->const row (->param-row arg-row)))

             (group-by (juxt #(get % "_valid_from")
                             #(get % "_valid_to")))

             (into [] (map (fn [[[vf vt] rows]]
                             {:op :put-docs, :table-name table,
                              :docs (mapv #(dissoc % "_valid_from" "_valid_to") rows),
                              :valid-from vf, :valid-to vt})))))))

  (visitInsertFromSubquery [_ _])

  (visitInsertValues [_ ctx]
    (let [out-col-syms (->> (.columnName (.columnNameList ctx))
                            (mapv identifier-sym))
          {:keys [rows]} (-> (.tableValueConstructor ctx)
                             (.accept (->TableRowsVisitor env scope out-col-syms)))]
      rows))

  (visitInsertRecords [_ ctx]
    (let [out-col-syms (some->> (.columnNameList ctx)
                                .columnName
                                (mapv identifier-sym))
          {:keys [rows]} (-> (.recordsValueConstructor ctx)
                             (.accept (->TableRowsVisitor env scope out-col-syms)))]
      rows))

  (visitUpdateStatement [_ _])

  (visitPatchStatement [this ctx]
    (let [table (-> (identifier-sym (.targetTable ctx)) (util/with-default-schema))
          ;; visit valid-time before patchSource to match parameter ordering in the SQL text
          expr-visitor (->ExprPlanVisitor env scope)
          [vf-expr vt-expr] (if-let [vt-ctx (.patchStatementValidTimeExtents ctx)]
                              (.accept vt-ctx
                                       (reify SqlVisitor
                                         (visitPatchStatementValidTimePortion [_ ctx]
                                           ;; NULL → start/end-of-time, matching plan-patch (#4448)
                                           [(or (some-> (.from ctx) (.accept expr-visitor)) time/start-of-time)
                                            (or (some-> (.to ctx) (.accept expr-visitor)) time/end-of-time)])))
                              [nil nil])]
      (when-let [rows (-> (.patchSource ctx) (.accept this))]
        (->> (for [arg-row (or arg-rows [[]])
                   :let [param-row (->param-row arg-row)
                         vf (some-> vf-expr (->const param-row))
                         vt (some-> vt-expr (->const param-row))]
                   row rows]
               [(->const row param-row) vf vt])

             (group-by (fn [[_ vf vt]] [vf vt]))

             (into [] (map (fn [[[vf vt] row-triples]]
                             {:op :patch-docs, :table-name table,
                              :docs (mapv first row-triples),
                              :valid-from vf, :valid-to vt})))))))

  (visitPatchRecords [_ ctx]
    (let [{:keys [rows]} (-> (.recordsValueConstructor ctx)
                             (.accept (->TableRowsVisitor env scope nil)))]
      rows))

  ;; TODO delete/erase can be made static ops too
  (visitDeleteStatement [_ _])
  (visitEraseStatement [_ _])

  (visitAssertStatement [_ _])

  ;; not statically expandable — fall through to the raw Sql op, which the indexer interprets
  (visitGrantRoleStatement [_ _])
  (visitRevokeRoleStatement [_ _])
  (visitCreateTableStatement [_ _]))

(defn sql->static-ops
  ([sql args-rel] (sql->static-ops sql args-rel {}))

  ([sql ^RelationReader args-rel {:keys [scope ^LoadingCache dml-cache default-db db-names tx-scoped? table-info] :as opts}]
   ;; classified outside the catch below: a syntax error is the caller's, so it propagates to whoever is
   ;; expanding (which surfaces and counts it) rather than being swallowed into an op that reaches the
   ;; log and only fails in the indexer.
   ;;
   ;; Only DML reduces to static ops, so the visitor's obligation is the DML alternatives rather than
   ;; every `directlyExecutableStatement` in the grammar. Without the gate an unimplemented alternative
   ;; is an AbstractMethodError — an Error, so it escapes the catch below rather than falling back to a
   ;; raw Sql op (#5856).
   (let [parsed (SqlParser/parseStatement sql)]
     (when (instance? ParsedStatement$Dml parsed)
       (try
         (let [ast (.getAst parsed)
               arg-rows (some-> args-rel (.toTuples #xt/key-fn :snake-case-string))
               arg-fields (if args-rel (vec (.getFields (.getSchema ^RelationReader args-rel))) [])

               skeleton (if dml-cache
                          (.get dml-cache (DmlCacheKey. ast default-db db-names (boolean tx-scoped?) arg-fields table-info))
                          (->env-skeleton ast (assoc opts :arg-fields arg-fields)))

               {:keys [!errors !warnings] :as env} (skeleton->env skeleton)
               tx-ops (.accept ast (->SqlToStaticOpsVisitor env scope arg-rows))]
           (when (and (empty? @!errors) (empty? @!warnings))
             tx-ops))

         ;; DML this visitor can't reduce to static ops is indexed as SQL instead
         (catch IllegalArgumentException _)
         (catch RuntimeException _))))))
