(ns xtdb.expression.constraints
  "Extracts concrete constraints (equality values, range bounds) from EE expressions.
  Shares `normalise-bool-args` with expression/metadata — same principle of parsing
  EE expressions for structured use, but resolving to concrete values rather than codegen."
  (:require [xtdb.expression :as expr])
  (:import (xtdb.arrow CmpOp RelationReader VectorReader)
           (xtdb.metadata MetadataPredicate$Expr MetadataPredicate$Expr$And MetadataPredicate$Expr$Bloom MetadataPredicate$Expr$Compare MetadataPredicate$Expr$MinMax MetadataPredicate$Expr$NotNull
                          MetadataPredicate$Expr$Operand MetadataPredicate$Expr$Operand$Param MetadataPredicate$Expr$Or MetadataPredicate$Expr$Presence
                          MetadataPredicate$Expr$RangeOp MetadataPredicate$Expr$True)))

(defn normalise-bool-args
  "Classifies the two arguments of a comparison expression.
  Returns [:col-val col-expr val-expr], [:val-col col-expr val-expr], [:constant], or nil."
  [[{x-op :op, :as x-expr} {y-op :op, :as y-expr}]]
  (case [x-op y-op]
    ([:param :param] [:literal :literal] [:literal :param] [:param :literal]) [:constant]
    ([:variable :literal] [:variable :param]) [:col-val x-expr y-expr]
    ([:literal :variable] [:param :variable]) [:val-col y-expr x-expr]
    nil))

(defn resolve-value
  "Resolves an AST value node (:literal or :param) to a concrete Java value."
  [expr ^RelationReader args]
  (case (:op expr)
    :literal (:literal expr)
    :param (when args
             (when-let [^VectorReader col (.vectorForOrNull args (str (:param expr)))]
               (.getObject col 0)))
    nil))

(def ^:private flip-op
  {:< :>, :<= :>=, :> :<, :>= :<=})

(defn- extract-comparison-bound
  "Given a comparison AST node, returns a partial bounds map or nil.
  Returns {:lower [op value]} or {:upper [op value]} with the normalised operator."
  [expr ^RelationReader args]
  (when (and (= :call (:op expr))
             (#{:>= :> :<= :<} (:f expr)))
    (when-let [[tag _col-expr val-expr] (normalise-bool-args (:args expr))]
      (when-let [v (resolve-value val-expr args)]
        (let [f (if (= tag :val-col) (flip-op (:f expr)) (:f expr))]
          (case f
            (:>= :>) {:lower [f v]}
            (:<= :<) {:upper [f v]}))))))

(defn extract-range
  "Extracts range bounds from a select expression form.
  Handles `BETWEEN` (which macro-expands to `and` + `>=` + `<=`), compound comparisons,
  and equality (`=` includes both :eq and :lower/:upper).
  Returns {:lower [op value] :upper [op value]} (plus :eq for equality) or nil."
  [select-form env ^RelationReader args]
  (let [expr (-> (expr/form->expr select-form env) expr/prepare-expr)]
    (case (:f expr)
      :and (let [bounds (reduce (fn [acc sub-expr]
                                  (merge acc (extract-comparison-bound sub-expr args)))
                                {} (:args expr))]
             (when (and (:lower bounds) (:upper bounds))
               bounds))

      :== (when-let [[tag _col-expr val-expr] (normalise-bool-args (:args expr))]
            (when-let [v (resolve-value val-expr args)]
              {:eq v, :lower [:>= v] :upper [:<= v]}))

      nil)))

(defn extract-equality
  "Extracts an equality value from a select expression form.
  Handles both `(== col val)` and `(== val col)` orderings.
  Returns the concrete value or nil."
  [select-form env ^RelationReader args]
  (let [expr (-> (expr/form->expr select-form env) expr/prepare-expr)]
    (when (and (= :call (:op expr)) (= :== (:f expr)))
      (when-let [[tag _col-expr val-expr] (normalise-bool-args (:args expr))]
        (case tag
          (:col-val :val-col) (resolve-value val-expr args)
          nil)))))

(def ^:private range-ops
  {:< MetadataPredicate$Expr$RangeOp/LT, :<= MetadataPredicate$Expr$RangeOp/LTE, :> MetadataPredicate$Expr$RangeOp/GT, :>= MetadataPredicate$Expr$RangeOp/GTE})

(def ^:private cmp-ops
  {:< CmpOp/LT, :<= CmpOp/LTE, :> CmpOp/GT, :>= CmpOp/GTE, :== CmpOp/EQ})

(defn- ->meta-operand [{:keys [op literal param]}]
  (case op
    :literal (MetadataPredicate$Expr$Operand/from literal)
    :param (MetadataPredicate$Expr$Operand$Param. (str param))))

(defn- comparison->meta-expr [f args]
  (when-let [[tag {col :variable} val-expr] (normalise-bool-args args)]
    (case tag
      :constant (let [[x y] args]
                  (MetadataPredicate$Expr$Compare. (cmp-ops f) (->meta-operand x) (->meta-operand y)))

      (:col-val :val-col)
      (let [col (str col)
            operand (->meta-operand val-expr)
            f (if (= tag :val-col) (flip-op f f) f)]
        (if (= f :==)
          (MetadataPredicate$Expr$And. (cond-> [(MetadataPredicate$Expr$MinMax. col MetadataPredicate$Expr$RangeOp/LTE operand)
                                                (MetadataPredicate$Expr$MinMax. col MetadataPredicate$Expr$RangeOp/GTE operand)
                                                (MetadataPredicate$Expr$Bloom. col operand)]
                                         (= tag :col-val) (conj (MetadataPredicate$Expr$Presence. col operand))))
          (MetadataPredicate$Expr$MinMax. col (range-ops f) operand))))))

(defn- ->meta-expr
  [{:keys [op f args] :as expr}]
  (case op
    (:literal :param :let) nil

    :if (MetadataPredicate$Expr$Or. (vec (keep ->meta-expr [(:then expr) (:else expr)])))

    :call (or (case f
                :and (MetadataPredicate$Expr$And. (vec (keep ->meta-expr args)))
                :or (MetadataPredicate$Expr$Or. (vec (keep ->meta-expr args)))

                :not (let [[{inner-f :f, [nil-arg :as inner-args] :args, :as inner}] args]
                       (when (and (= :call (:op inner)) (= :nil? inner-f) (= 1 (count inner-args))
                                  (= :variable (:op nil-arg)))
                         (MetadataPredicate$Expr$NotNull. (str (:variable nil-arg)))))

                (:< :<= :> :>= :==) (comparison->meta-expr f args)

                nil)
              MetadataPredicate$Expr$True/INSTANCE)

    MetadataPredicate$Expr$True/INSTANCE))

(defn ->metadata-expr
  "Rewrites a scan's select form into a test of each page's metadata, which rejects only pages holding no row the form could select."
  ^xtdb.metadata.MetadataPredicate$Expr [form env]
  (or (-> (expr/form->expr form env) expr/prepare-expr ->meta-expr)
      MetadataPredicate$Expr$True/INSTANCE))
