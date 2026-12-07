(ns xtdb.expression
  (:require [clojure.string :as str]
            [xtdb.error :as err]
            [xtdb.expression.macro :as macro]
            [xtdb.expression.walk :as walk]
            [xtdb.serde :as serde]
            [xtdb.serde.types :as st]
            [xtdb.time :as time]
            [xtdb.types :as types]
            [xtdb.util :as util])
  (:import (clojure.lang Compiler$CompilerException IPersistentMap Keyword MapEntry)
           (com.github.benmanes.caffeine.cache Cache Caffeine)
           (java.lang NumberFormatException)
           (java.math RoundingMode)
           (java.net URI)
           (java.nio ByteBuffer)
           (java.nio.charset StandardCharsets)
           (java.time Duration Instant InstantSource LocalDate LocalDateTime LocalTime OffsetDateTime ZoneId ZoneOffset ZonedDateTime)
           (java.util Arrays Date List Map StringJoiner UUID)
           (java.util.regex Pattern)
           (org.apache.arrow.vector PeriodDuration)
           (org.apache.arrow.vector.types.pojo ArrowType$Decimal)
           (org.apache.commons.codec.binary Hex)
           (xtdb.arrow CmpOp DenseUnionVector ListValueReader RelationReader ValueBox ValueReader Vector VectorIndirection$Mask VectorReader VectorType VectorType$Listy VectorType$Mono VectorType$Nothing VectorType$Poly VectorType$Struct)
           (xtdb.expression PgFormat ScalarPredicate ScalarPredicate$And ScalarPredicate$Compare ScalarPredicate$Literal$Bytes ScalarPredicate$Literal$Date ScalarPredicate$Literal$Float64 ScalarPredicate$Literal$Int64 ScalarPredicate$Literal$Null ScalarPredicate$Or ScalarPredicate$Param ScalarPredicateSelection)
           (xtdb.operator ProjectionSpec ProjectionSpec$Factory SelectionSpec SelectionSpec$Factory)
           (xtdb.pgwire PgTypes)
           xtdb.time.Interval
           (xtdb.util StringUtil)))

(set! *unchecked-math* :warn-on-boxed)

(def normalise-fn-name
  (-> (fn [f]
        (let [f (keyword (namespace f) (name f))]
          (case f
            (:. :.. :- :/) f
            (util/kw->normal-form-kw f))))
      memoize))

#_{:clj-kondo/ignore [:unused-binding]}
(defmulti parse-list-form
  (fn [[f & args] env]
    (symbol (normalise-fn-name f)))
  :default ::default)

(def postgres-server-version "16")

(defn xtdb-server-version []
  (util/xtdb-version-string))

(defn postgres-version-string []
  (str "PostgreSQL " postgres-server-version " (XTDB " (util/xtdb-version) ")"))

(defn form->expr [form {:keys [var-types param-types locals] :as env}]
  (cond
    (symbol? form) (cond
                     (= 'xtdb/start-of-time form) {:op :literal, :literal time/start-of-time}
                     (= 'xtdb/end-of-time form) {:op :literal, :literal time/end-of-time}
                     (= 'xtdb/postgres-server-version form) {:op :literal, :literal (postgres-version-string)}
                     (= 'xtdb/xtdb-server-version form) {:op :literal, :literal (str "XTDB @ " (xtdb-server-version))}
                     (contains? locals form) {:op :local, :local form}
                     (contains? param-types form) {:op :param, :param form,
                                                   :param-type (get param-types form)}
                     (contains? var-types form) {:op :variable, :variable form}
                     :else (throw (err/incorrect :xtdb.expression/unknown-symbol
                                                 (format "Unknown symbol: '%s'" form)
                                                 {:symbol form})))

    (map? form) (do
                  (when-not (every? keyword? (keys form))
                    (throw (err/incorrect :xtdb.expression/parse-error
                                          (str "keys to struct must be keywords: " (pr-str form))
                                          {:form form})))
                  {:op :struct,
                   :entries (->> (for [[k v-form] form]
                                   (MapEntry/create k (form->expr v-form env)))
                                 (into {}))})

    (vector? form) {:op :list, :elements (mapv #(form->expr % env) form)}
    (set? form) {:op :set, :elements (mapv #(form->expr % env) form)}

    (seq? form) (parse-list-form form env)

    :else {:op :literal, :literal form}))

(defmethod parse-list-form 'if [[_ & args :as form] env]
  (when-not (= 3 (count args))
    (throw (err/incorrect :xtdb.expression/arity-error
                          (str "'if' expects 3 args: " (pr-str form))
                          {:form form})))

  (let [[pred then else] args]
    {:op :if,
     :pred (form->expr pred env),
     :then (form->expr then env),
     :else (form->expr else env)}))

(defmethod parse-list-form 'let [[_ & args :as form] env]
  (when-not (= 2 (count args))
    (throw (err/incorrect :xtdb.expression/arity-error
                          (str "'let' expects 2 args - bindings + body" (pr-str form))
                          {:form form})))

  (let [[bindings body] args]
    (when-not (or (nil? bindings) (sequential? bindings))
      (throw (err/incorrect :xtdb.expression/parse-error
                            (str "'let' expects a sequence of bindings: " (pr-str form))
                            {:form form})))

    (if-let [[local expr-form & more-bindings] (seq bindings)]
      (do
        (when-not (symbol? local)
          (throw (err/incorrect :xtdb.expression/parse-error
                                (str "bindings in `let` should be symbols: " (pr-str local))
                                {:binding local})))
        {:op :let
         :local local
         :expr (form->expr expr-form env)
         :body (form->expr (list 'let more-bindings body)
                           (update env :locals (fnil conj #{}) local))})

      (form->expr body env))))

(defmethod parse-list-form '. [[_ & args :as form] env]
  (when-not (= 2 (count args))
    (throw (err/incorrect :xtdb.expression/arity-error
                          (str "'.' expects 2 args: " (pr-str form))
                          {:form form})))

  (let [[struct field] args]
    (when-not (or (symbol? field) (keyword? field))
      (throw (err/incorrect :xtdb.expression/arity-error
                            (str "'.' expects symbol or keyword fields: " (pr-str form))
                            {:form form})))

    {:op :call
     :f :get-field
     :args [(form->expr struct env)]
     :field (symbol field)}))

(defmethod parse-list-form '.. [[_ & args :as form] env]
  (let [[struct & fields] args]
    (when-not (seq fields)
      (throw (err/incorrect :xtdb.expression/arity-error
                            (str "'..' expects at least 2 args: " (pr-str form))
                            {:form form})))
    (when-not (every? #(or (symbol? %) (keyword? %)) fields)
      (throw (err/incorrect :xtdb.expression/parse-error
                            (str "'..' expects symbol or keyword fields: " (pr-str form))
                            {:form form})))
    (reduce (fn [struct-expr field]
              {:op :call
               :f :get-field
               :args [struct-expr]
               :field (symbol field)})
            (form->expr struct env)
            (rest args))))

(defmethod parse-list-form 'cast [[_ expr target-type cast-opts] env]
  {:op :call
   :f :cast
   :args [(form->expr expr env)]
   :target-type target-type
   :cast-opts cast-opts})

(defmethod parse-list-form 'regexp_replace [[_ src pattern replacement start n flags] env]
  {:op :call
   :f :regexp-replace
   :args [(form->expr src env)]
   :pattern pattern, :replacement replacement
   :start start, :n n, :flags flags})

(defmethod parse-list-form ::default [[f & args] env]
  {:op :call
   :f (keyword (namespace f) (name f))
   :args (mapv #(form->expr % env) args)})

(defn with-tag [sym tag]
  (-> sym
      (vary-meta assoc :tag (if (symbol? tag)
                              tag
                              (symbol (.getName ^Class tag))))))

(def type->cast
  (comp {:bool 'boolean
         :i8 'byte
         :i16 'short
         :i32 'int
         :i64 'long
         :f32 'float
         :f64 'double
         :timestamp-tz 'long
         :duration 'long
         :decimal 'bigdec}
        types/col-type-head))

(def type->unchecked-cast
  (comp {:bool 'boolean
         :i8 'unchecked-byte
         :i16 'unchecked-short
         :i32 'unchecked-int
         :i64 'unchecked-long
         :f32 'unchecked-float
         :f64 'unchecked-double
         :timestamp-tz 'unchecked-long
         :duration 'unchecked-long
         :decimal 'bigdec}
        types/col-type-head))

(def idx-sym (gensym 'idx))
(def rel-sym (gensym 'rel))
(def schema-sym (gensym 'schema))
(def args-sym (gensym 'args))

#_{:clj-kondo/ignore [:unused-binding]}
(defmulti codegen-expr
  "Returns a map containing
    * `:return-type`
    * `:continue` (fn).
      Returned fn expects a function taking a single return-type and the emitted code for that return-type.
      May be called multiple times if there are multiple return types.
      Returned fn returns the emitted code for the expression (including the code supplied by the callback)."
  (fn [{:keys [op]} opts]
    op))

(defmulti codegen-cast
  "Returns a map containing
    * `:return-type` (VectorType)
    * `:->call-code` :: emitted-args -> code"
  (fn [{:keys [^VectorType source-type, ^VectorType target-type]}]
    [(types/col-type-head (types/vec-type->col-type source-type))
     (types/col-type-head (types/vec-type->col-type target-type))])
  :default ::default
  :hierarchy #'types/col-type-hierarchy)

(defmethod codegen-cast ::default [{:keys [^VectorType source-type, ^VectorType target-type]}]
  (if (= source-type target-type)
    {:return-type target-type
     :->call-code first}

    (let [source-col-type (types/vec-type->col-type source-type)
          target-col-type (types/vec-type->col-type target-type)]
      (throw (err/incorrect :xtdb.expression/cast-error
                            (format "Unsupported cast: '%s' -> '%s'" (pr-str source-col-type) (pr-str target-col-type))
                            {:source-type source-type, :target-type target-type})))))

(doseq [int-type [:int :uint]]
  (defmethod codegen-cast [int-type :bool] [_]
    {:return-type #xt/type :bool, :->call-code #(do `(not (zero? ~@%)))}))

(defmethod codegen-cast [:bool :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code #(do `(resolve-utf8-buf (if ~@% "true" "false")))})

(defmethod codegen-cast [:num :num] [{:keys [^VectorType target-type]}]
  (let [target-col-type (types/vec-type->col-type target-type)]
    {:return-type target-type
     :->call-code #(do `(~(type->cast target-col-type) ~@%))}))

(defn- precision->bit-width [^long p]
  (cond (<= p 32) (int 128)
        (<= p 64) (int 256)
        :else (throw (err/incorrect :xtdb.expression/unsupported-precision
                                    (format "Unsupported precision: %d" p)))))

(defmethod codegen-cast [:num :decimal] [{{:keys [precision scale]} :cast-opts}]
  (let [scale (if precision (or scale 0) 9)
        precision (or precision 64)
        ret-col-type [:decimal precision scale (precision->bit-width precision)]
        ret-type (types/->type ret-col-type)]
    {:return-type ret-type
     :->call-code #(do `(.setScale (bigdec ~@%) ~scale RoundingMode/HALF_EVEN))}))

;; We don't apply the default cast (i.e. [:decimal 64 9 256]) to decimals themselves.
;; This is to mainly preserve decimal scales passed via pgwire parameters with type annotations.
(defmethod codegen-cast [:decimal :decimal] [{:keys [^VectorType source-type] {:keys [precision scale]} :cast-opts}]
  (if precision
    (let [ret-col-type [:decimal precision (or scale 0) (precision->bit-width precision)]
          ret-type (types/->type ret-col-type)]
      {:return-type ret-type
       :->call-code #(do `(.setScale (bigdec ~@%) ~scale RoundingMode/HALF_EVEN))})
    {:return-type source-type
     :->call-code first}))

(defmethod codegen-cast [:utf8 :decimal] [{{:keys [precision scale]} :cast-opts}]
  (let [scale (if precision (or scale 0) 9)
        precision (or precision 64)
        ret-col-type [:decimal precision scale (precision->bit-width precision)]
        ret-type (types/->type ret-col-type)]
    {:return-type ret-type
     :->call-code #(do `(.setScale (bigdec (buf->str ~@%)) ~scale RoundingMode/HALF_EVEN))}))

(defmethod codegen-cast [:num :utf8] [_]
  {:return-type #xt/type :utf8, :->call-code #(do `(resolve-utf8-buf (str ~@%)))})

(defmethod codegen-cast [:utf8 :uuid] [_]
  {:return-type #xt/type :uuid
   :->call-code #(do `(util/uuid->byte-buffer
                       (UUID/fromString (resolve-string ~@%))))})

(defmethod codegen-cast [:uuid :utf8] [_]
  {:return-type #xt/type :utf8, :->call-code #(do `(resolve-utf8-buf (str (util/byte-buffer->uuid (resolve-buf ~@%)))))})

(defmethod codegen-cast [:any :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[code]]
                  `(str->buf (pr-str (resolve-value ~code))))})

(defmethod codegen-cast [:utf8 :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[code]] code)})

(defmethod codegen-cast [:utf8 :varbinary] [_]
  {:return-type #xt/type :varbinary, :->call-code #(do `(ByteBuffer/wrap (Hex/decodeHex (resolve-string ~@%))))})

(defmethod codegen-cast [:varbinary :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code #(do `(str->buf (str "\\x" (Hex/encodeHexString (resolve-bytes ~@%)))))})

(defmethod codegen-cast [:transit :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[transit-code]]
                  `(resolve-utf8-buf
                     (let [v# ~transit-code]
                       (if (string? v#)
                         v#
                         (pr-str v#)))))})

(defn resolve-string ^String [x]
  (cond
    (nil? x) nil

    (instance? ByteBuffer x)
    (str (.decode StandardCharsets/UTF_8 (.duplicate ^ByteBuffer x)))

    (bytes? x)
    (String. ^bytes x StandardCharsets/UTF_8)

    :else (str x)))

#_{:clj-kondo/ignore [:unused-binding]}
(defmulti read-value-code
  (fn [^VectorType$Mono vec-type & args]
    (types/col-type-head (st/<-arrow-type (.getArrowType vec-type))))
  :default ::default,
  :hierarchy #'types/col-type-hierarchy)

#_{:clj-kondo/ignore [:unused-binding]}
(defmulti set-value-code
  (fn [^VectorType$Mono vec-type & args]
    (types/col-type-head (st/<-arrow-type (.getArrowType vec-type))))
  :default ::default
  :hierarchy #'types/col-type-hierarchy)

(defmethod set-value-code :null [_ w idx _val] `(.setNull ~w ~idx))
(defmethod set-value-code :bool [_ w idx val] `(.setBoolean ~w ~idx ~val))
(defmethod set-value-code :i8 [_ w idx val] `(.setByte ~w ~idx ~val))
(defmethod set-value-code :i16 [_ w idx val] `(.setShort ~w ~idx ~val))
(defmethod set-value-code :i32 [_ w idx val] `(.setInt ~w ~idx ~val))
(defmethod set-value-code :i64 [_ w idx val] `(.setLong ~w ~idx ~val))
(defmethod set-value-code :f32 [_ w idx val] `(.setFloat ~w ~idx ~val))
(defmethod set-value-code :f64 [_ w idx val] `(.setDouble ~w ~idx ~val))
(defmethod set-value-code :duration [_ w idx val] `(.setLong ~w ~idx ~val))
(defmethod set-value-code :timestamp-local [_ w idx val] `(.setLong ~w ~idx ~val))
(defmethod set-value-code :timestamp-tz [_ w idx val] `(.setLong ~w ~idx ~val))

(defmethod set-value-code :date [^VectorType$Mono vec-type w idx val]
  (case (st/date-type->unit vec-type)
    :day `(.setInt ~w ~idx ~val)
    :milli `(.setLong ~w ~idx ~val)))

(defmethod set-value-code :time-local [vec-type w idx val]
  (case (st/time-type->unit vec-type)
    (:second :milli) `(.setInt ~w ~idx ~val)
    (:micro :nano) `(.setLong ~w ~idx ~val)))

(defmethod set-value-code :decimal [_ w idx val] `(.setBigDecimal ~w ~idx ~val))

#_{:clj-kondo/ignore [:unused-binding]}
(defmulti write-value-code
  (fn [^VectorType$Mono vec-type & args]
    (types/col-type-head (st/<-arrow-type (.getArrowType vec-type))))
  :default ::default,
  :hierarchy #'types/col-type-hierarchy)

(def ^:private col-type->rw-fn
  '{:bool Boolean, :i8 Byte, :i16 Short, :i32 Int, :i64 Long, :f32 Float, :f64 Double,
    :timestamp-tz Long, :timestamp-local Long, :duration Long
    :utf8 Bytes, :varbinary Bytes, :keyword Bytes, :uuid Bytes, :uri Bytes

    :list Object, :set Object, :struct Object :transit Object})

(defmethod read-value-code :null [_ & _args] nil)

(defmethod write-value-code :null [_ w & args]
  ;; This evals the args to perform any side effects
  `(do ~@args (.writeNull ~w)))

(doseq [k [:bool :i8 :i16 :i32 :i64 :f32 :f64
           :timestamp-tz :timestamp-local :duration
           :utf8 :varbinary :uuid :keyword :uri :transit]
        :let [rw-fn (col-type->rw-fn k)]]
  (defmethod read-value-code k [_ & args] `(~(symbol (str ".read" rw-fn)) ~@args))
  (defmethod write-value-code k [_ & args] `(~(symbol (str ".write" rw-fn)) ~@args)))

(defmethod read-value-code :date [vec-type & args]
  (case (st/date-type->unit vec-type)
    :day `(.readInt ~@args)
    :milli `(.readLong ~@args)))

(defmethod write-value-code :date [^VectorType$Mono vec-type & args]
  (case (st/date-type->unit vec-type)
    :day `(.writeInt ~@args)
    :milli `(.writeLong ~@args)))

(defmethod read-value-code :time-local [vec-type & args]
  (case (st/time-type->unit vec-type)
    (:second :milli) `(.readInt ~@args)
    (:micro :nano) `(.readLong ~@args)))

(defmethod write-value-code :time-local [_ & args] `(.writeLong ~@args))

(defmethod read-value-code :oid [_ & args] `(.readInt ~@args))
(defmethod write-value-code :oid [_ & args] `(.writeInt ~@args))

(doseq [[k tag] {:interval Interval :decimal BigDecimal}]
  (defmethod read-value-code k [_ & args]
    (-> `(.readObject ~@args) (with-tag tag)))

  (defmethod write-value-code k [_ & args] `(.writeObject ~@args)))

(doseq [k [:list :set :tstz-range]]
  (defmethod read-value-code k [_ & args]
    (-> `(.readList ~@args) (with-tag ListValueReader)))

  (defmethod write-value-code k [_ & args] `(.writeObject ~@args)))

(defmethod read-value-code :struct [_ & args]
  (-> `(.readStruct ~@args) (with-tag Map)))

(defmethod write-value-code :struct [_ & args] `(.writeObject ~@args))

(defn- continue-read-union [f inner-types reader-sym args]
  (let [without-null (disj inner-types #xt/type :null)]
    (cond
      (empty? inner-types)
      `(throw (err/fault ::zero-leg-read "internal error: read of a zero-leg type"))

      (empty? without-null)
      (f #xt/type :null nil)

      :else
      (let [nn-code (if (= 1 (count without-null))
                      (let [nn-type (first (seq without-null))]
                        (f nn-type (read-value-code nn-type reader-sym)))

                      `(case (.getLeg ~reader-sym ~@args)
                         ;; https://ask.clojure.org/index.php/13407/method-large-compiling-expression-unfortunate-clause-hashes
                         :wont-ever-be-this (throw (IllegalStateException.))
                         ~@(->> inner-types
                                (mapcat (fn [^VectorType$Mono vec-type]
                                          [(types/arrow-type->leg (.getArrowType vec-type))
                                           (f vec-type (read-value-code vec-type reader-sym))])))))]
        (if (contains? inner-types #xt/type :null)
          `(if (.isNull ~reader-sym ~@args)
             ~(f #xt/type :null nil)
             ~nn-code)

          nn-code)))))

(defn- continue-read [f ^VectorType vec-type reader-sym & args]
  (if (instance? VectorType$Mono vec-type)
    (let [vec-type (.getUnencoded vec-type)]
      (f vec-type (apply read-value-code vec-type reader-sym args)))
    (continue-read-union f (set (.getLegs vec-type)) reader-sym args)))

(def ^:dynamic ^String *snapshot-token* nil)
(def ^:dynamic ^java.time.InstantSource *clock* (InstantSource/system))
(defn current-time ^java.time.Instant [] (.instant *clock*))
(def ^:dynamic ^java.time.ZoneId *default-tz* (ZoneId/systemDefault))

#_{:clj-kondo/ignore [:unused-binding]}
(defmulti emit-value
  (fn [val-class code] val-class)
  :default ::default)

(defmethod emit-value ::default [_ code] code)
(defmethod emit-value Date [_ code] `(Math/multiplyExact (.getTime ~code) 1000))
(defmethod emit-value Instant [_ code] `(time/instant->micros ~code))
(defmethod emit-value ZonedDateTime [_ code] `(time/instant->micros (time/->instant ~code)))
(defmethod emit-value OffsetDateTime [_ code] `(time/instant->micros (time/->instant ~code)))
(defmethod emit-value LocalDateTime [_ code] `(time/instant->micros (.toInstant ~code ZoneOffset/UTC)))
(defmethod emit-value LocalTime [_ code] `(.toNanoOfDay ~code))
(defmethod emit-value Duration [_ code] `(quot (.toNanos ~code) 1000))
(defmethod emit-value UUID [_ code] `(util/uuid->byte-buffer ~code))

;; consider whether a bound hash map for literal parameters would be better
;; so this could be a runtime 'wrap the byte array' instead of this round trip through the clj compiler.
(defmethod emit-value (Class/forName "[B") [_ code] `(ByteBuffer/wrap (Hex/decodeHex (str ~(Hex/encodeHexString ^bytes code)))))

(defmethod emit-value String [_ code]
  `(-> (.getBytes ~code StandardCharsets/UTF_8) (ByteBuffer/wrap)))

(defmethod emit-value Keyword [_ code] (emit-value String `(str (symbol ~code))))

(defmethod emit-value LocalDate [_ code]
  ;; if literal, we can just yield a long directly
  (if (instance? LocalDate code)
    (.toEpochDay ^LocalDate code)
    `(.toEpochDay ~code)))

(defmethod emit-value PeriodDuration [_ code]
  `(let [^PeriodDuration pd# ~code]
     (Interval. (.getPeriod pd#) (.getDuration pd#))))

(defmethod codegen-expr :literal [{:keys [literal]} _]
  (let [return-type (types/value->vec-type literal)
        literal-type (class literal)]
    {:return-type return-type
     :continue (fn [f]
                 (f return-type (emit-value literal-type literal)))
     :literal literal}))

(defn prepare-expr [expr]
  (->> expr
       (macro/macroexpand-all)))

(defn- wrap-boxed-poly-return [{:keys [^VectorType return-type continue] :as emitted-expr} _]
  (let [union-legs (.getLegs return-type)]
    (if (> (count union-legs) 1)
      (let [box-sym (gensym 'box)
            legs (->> union-legs
                      (into {} (map (fn [^VectorType$Mono vec-type]
                                      (MapEntry/create vec-type
                                                       (types/arrow-type->leg (.getArrowType vec-type)))))))]
        (-> emitted-expr
            (update :batch-bindings (fnil conj []) [box-sym `(ValueBox.)])
            (assoc :continue (fn [f]
                               `(do
                                  ~(continue (fn [return-type code]
                                               (write-value-code return-type box-sym (get legs return-type) code)))

                                  (case (.getLeg ~box-sym)
                                    ;; https://ask.clojure.org/index.php/13407/method-large-compiling-expression-unfortunate-clause-hashes
                                    :wont-ever-be-this (throw (IllegalStateException.))
                                    ~@(->> (for [[ret-type leg] legs]
                                             [leg (f ret-type (read-value-code ret-type box-sym))])
                                           (apply concat))))))))

      emitted-expr)))

(defmethod codegen-expr :variable [{:keys [variable rel idx extract-vec-from-rel?],
                                    :or {rel rel-sym, idx idx-sym, extract-vec-from-rel? true}}
                                   {:keys [var-types]}]
  (let [return-type (.getUnencoded ^VectorType (or (get var-types variable)
                                                   (throw (AssertionError. (str "unknown variable: " variable)))))
        var-rdr-sym (gensym (util/symbol->normal-form-symbol variable))]

    ;; NOTE: when used from metadata exprs, incoming vectors might not exist
    {:return-type return-type
     :batch-bindings [(if extract-vec-from-rel?
                        [var-rdr-sym `(.valueReader (.get ~rel ~(str variable)))]
                        [var-rdr-sym `(some-> ~variable (.valueReader))])]
     :continue (fn [f]
                 `(do
                    (.setPos ~var-rdr-sym ~idx)
                    ~(continue-read f return-type var-rdr-sym)))}))

(defmethod codegen-expr :param [{:keys [param]} {:keys [param-types]}]
  (codegen-expr {:op :variable, :variable param, :rel args-sym, :idx 0}
                {:var-types {param (get param-types param)}}))

(defmethod codegen-expr :if [{:keys [pred then else]} opts]
  (let [{p-cont :continue, :as emitted-p} (codegen-expr {:op :call, :f :boolean, :args [pred]} opts)
        {t-ret :return-type, t-cont :continue, :as emitted-t} (codegen-expr then opts)
        {e-ret :return-type, e-cont :continue, :as emitted-e} (codegen-expr else opts)
        return-type (types/merge-types t-ret e-ret)]
    (-> {:return-type return-type
         :children [emitted-p emitted-t emitted-e]
         :continue (fn [f]
                     `(if ~(p-cont (fn [_ code] code))
                        ~(t-cont f)
                        ~(e-cont f)))}
        (wrap-boxed-poly-return opts))))

(defmethod codegen-expr :local [{:keys [local]} {:keys [local-types]}]
  (let [return-type (get local-types local)]
    {:return-type return-type
     :continue (fn [f] (f return-type local))}))

(defmethod codegen-expr :let [{:keys [local expr body]} opts]
  (let [{^VectorType local-return-type :return-type, continue-expr :continue, :as emitted-expr} (codegen-expr expr opts)
        emitted-bodies (->> (for [local-type (.getLegs local-return-type)]
                              (MapEntry/create local-type
                                               (codegen-expr body (assoc-in opts [:local-types local] local-type))))
                            (into {}))
        return-type (apply types/merge-types (into [] (map :return-type) (vals emitted-bodies)))]
    (-> {:return-type return-type
         :children (cons emitted-expr (vals emitted-bodies))
         :continue (fn [f]
                     (continue-expr (fn [local-type code]
                                      `(let [~local ~code]
                                         ~((:continue (get emitted-bodies local-type)) f)))))}
        (wrap-boxed-poly-return opts))))

(defmethod codegen-expr :if-some [{:keys [local expr then else]} opts]
  (let [{continue-expr :continue, ^VectorType expr-return-type :return-type, :as emitted-expr}
        (codegen-expr expr opts)

        expr-rets (set (.getLegs expr-return-type))

        emitted-thens (->> (for [local-type (disj expr-rets #xt/type :null)]
                             (MapEntry/create local-type
                                              (codegen-expr then (assoc-in opts [:local-types local] local-type))))
                           (into {}))
        then-ret-type (apply types/merge-types (into [] (map :return-type) (vals emitted-thens)))

        children (cons emitted-expr (vals emitted-thens))]

    (-> (if-not (contains? expr-rets #xt/type :null)
          {:return-type then-ret-type
           :children children
           :continue (fn [f]
                       (continue-expr (fn [local-type code]
                                        `(let [~local ~code]
                                           ~((:continue (get emitted-thens local-type)) f)))))}

          (let [{e-ret-type :return-type, e-cont :continue, :as emitted-else} (codegen-expr else opts)
                return-type (types/merge-types e-ret-type then-ret-type)]
            {:return-type return-type
             :children (cons emitted-else children)
             :continue (fn [f]
                         (continue-expr (fn [local-type code]
                                          (if (= local-type #xt/type :null)
                                            (e-cont f)
                                            `(let [~local ~code]
                                               ~((:continue (get emitted-thens local-type)) f))))))}))
        (wrap-boxed-poly-return opts))))

(defmulti codegen-call
  "Expects a map containing the expression and:
    * `:arg-types` - a vector of VectorTypes
   These vectors should be monomorphic - if the args are polymorphic, call this multimethod multiple times.

   Returns a map containing
    * `:return-type` (VectorType)
    and one of the following
    * for monomorphic return types: `:->call-code` :: emitted-args -> code
    * for polymorphic return types: `:continue-call` :: f, emitted-args -> code
        where f :: return-type, code -> code"

  (fn [{:keys [f arg-types]}]
    (vec (cons (normalise-fn-name f)
               (map (comp types/col-type-head st/render-type) arg-types))))

  :hierarchy #'types/col-type-hierarchy
  :default ::default)

(defmethod codegen-call ::default [{:keys [f arg-types]}]
  (throw (err/incorrect :xtdb.expression/function-type-mismatch
                        (apply str (name (normalise-fn-name f)) " not applicable to types "
                               (let [types (map (comp name types/col-type-head st/render-type) arg-types)]
                                 (concat (interpose ", " (butlast types))
                                         (when (seq (butlast types)) [" and "])
                                         [(last types)]))))))

(def ^:private shortcut-null-args?
  (complement (comp #{:is_true :is_false :is_null :true? :false? :nil? :boolean
                      :===
                      :distinct_from
                      :period :str :_patch
                      :string_to_array
                      :format_type}
                    normalise-fn-name)))

(defn- cont-b3-call [arg-type code]
  (if (= #xt/type :null arg-type)
    0
    `(long (if ~code 1 -1))))

(defn- codegen-and [[{l-ret :return-type, l-cont :continue}
                     {r-ret :return-type, r-cont :continue}]]
  (let [nullable? (or (types/nullable-vec-type? l-ret) (types/nullable-vec-type? r-ret))
        return-type (if nullable? #xt/type [:? :bool] #xt/type :bool)]
    {:return-type return-type
     :continue (if-not nullable?
                 (fn [f]
                   (f #xt/type :bool `(and ~(l-cont (fn [_ code] `(boolean ~code)))
                                           ~(r-cont (fn [_ code] `(boolean ~code))))))

                 (let [l-sym (gensym 'l)
                       r-sym (gensym 'r)]
                   (fn [f]
                     `(let [~l-sym ~(l-cont cont-b3-call)
                            ~r-sym (long (if (neg? ~l-sym)
                                           -1
                                           ~(r-cont cont-b3-call)))]
                        (if (zero? (min ~l-sym ~r-sym))
                          ~(f #xt/type :null nil)
                          ~(f #xt/type :bool `(== 1 ~l-sym ~r-sym)))))))}))

(defn- codegen-or [[{l-ret :return-type, l-cont :continue}
                    {r-ret :return-type, r-cont :continue}]]
  (let [nullable? (or (types/nullable-vec-type? l-ret) (types/nullable-vec-type? r-ret))
        return-type (if nullable? #xt/type [:? :bool] #xt/type :bool)]
    {:return-type return-type
     :continue (if-not nullable?
                 (fn [f]
                   (f #xt/type :bool `(or ~(l-cont (fn [_ code] `(boolean ~code)))
                                          ~(r-cont (fn [_ code] `(boolean ~code))))))

                 (let [l-sym (gensym 'l)
                       r-sym (gensym 'r)]
                   (fn [f]
                     `(let [~l-sym ~(l-cont cont-b3-call)
                            ~r-sym (long (if (pos? ~l-sym)
                                           1
                                           ~(r-cont cont-b3-call)))]
                        (if (zero? (max ~l-sym ~r-sym))
                          ~(f #xt/type :null nil)
                          ~(f #xt/type :bool `(not (== -1 ~l-sym ~r-sym))))))))}))

(def ^:private comparison-ops #{:< :<= :> :>= :== :<>})

(defn- try-coerce-utf8-literal-to-temporal
  "When a utf8 string literal is compared against a date-time type, coerces the
  literal to the temporal type before dispatch — so operators only see temporal+temporal."
  [{:keys [f] :as expr} arg-types emitted-args]
  (when (and (comparison-ops f) (= 2 (count arg-types)))
    (let [ea (vec emitted-args)
          type-head (fn [t] (types/col-type-head (st/render-type t)))
          date-time? (fn [th] (isa? types/col-type-hierarchy th :date-time))
          coerce (fn [utf8-idx temporal-idx]
                   (let [target-type (nth arg-types temporal-idx)
                         {cast-ret :return-type, cast-bb :batch-bindings, cast-cc :->call-code}
                         (codegen-cast {:source-type (nth arg-types utf8-idx) :target-type target-type})
                         new-arg-types (assoc (vec arg-types) utf8-idx cast-ret)
                         {ret :return-type, bb :batch-bindings, cc :->call-code}
                         (codegen-call (assoc expr :args emitted-args :arg-types new-arg-types))]
                     {:return-type ret
                      :batch-bindings (vec (concat cast-bb bb))
                      :->call-code (fn [args]
                                     (cc (update (vec args) utf8-idx (fn [a] (cast-cc [a])))))}))]
      (cond
        (and (= :utf8 (type-head (nth arg-types 0)))
             (date-time? (type-head (nth arg-types 1)))
             (contains? (nth ea 0) :literal))
        (coerce 0 1)

        (and (date-time? (type-head (nth arg-types 0)))
             (= :utf8 (type-head (nth arg-types 1)))
             (contains? (nth ea 1) :literal))
        (coerce 1 0)))))

(defn- codegen-call* [{:keys [f emitted-args] :as expr}]
  (let [shortcut-null? (shortcut-null-args? f)

        all-arg-types (reduce (fn [acc {:keys [^VectorType return-type]}]
                                (for [el acc
                                      arg-type (.getLegs return-type)]
                                  (conj el arg-type)))
                              [[]]
                              emitted-args)

        emitted-calls (->> (for [arg-types all-arg-types]
                             (MapEntry/create arg-types
                                              (if (or (not shortcut-null?)
                                                      (every? #(not= #xt/type :null %) arg-types))
                                                (or (try-coerce-utf8-literal-to-temporal expr arg-types emitted-args)
                                                    (codegen-call (assoc expr
                                                                         :args emitted-args
                                                                         :arg-types arg-types)))
                                                {:return-type #xt/type :null, :->call-code (constantly nil)})))
                           (into {}))

        return-type (->> (vals emitted-calls)
                         (into [] (map :return-type))
                         (apply types/merge-types))]

    {:return-type return-type
     :children (vals emitted-calls)
     :continue (fn continue-call-expr [handle-emitted-expr]
                 (let [build-args-then-call
                       (reduce (fn step [build-next-arg {continue-this-arg :continue}]
                                 ;; step: emit this arg, and pass it through to the inner build-fn
                                 (fn continue-building-args [arg-types emitted-args]
                                   (continue-this-arg (fn [arg-type emitted-arg]
                                                        (if (and shortcut-null? (= #xt/type :null arg-type))
                                                          (handle-emitted-expr #xt/type :null nil)
                                                          (build-next-arg (conj arg-types arg-type)
                                                                          (conj emitted-args emitted-arg)))))))

                               ;; innermost fn - we're done, call continue-call for these types
                               (fn call-with-built-args [arg-types emitted-args]
                                 (let [{:keys [return-type continue-call ->call-code]} (get emitted-calls arg-types)]
                                   (cond
                                     continue-call (continue-call handle-emitted-expr emitted-args)
                                     ->call-code (handle-emitted-expr return-type (->call-code emitted-args))
                                     :else (throw (err/fault ::invalid-call-definition
                                                             (str "internal error: invalid call definition: "
                                                             (pr-str {:f f, :arg-types arg-types
                                                                      :emitted-calls (keys emitted-calls)})))))))

                               ;; reverse because we're working inside-out
                               (reverse emitted-args))]
                   (build-args-then-call [] [])))}))

(declare codegen-concat codegen-format)

(defmethod codegen-expr :call [{:keys [f args] :as expr} opts]
  (let [emitted-args (for [arg args]
                       (codegen-expr arg opts))
        expr (assoc expr :emitted-args emitted-args)]
    (-> (case f
          :and (codegen-and emitted-args)
          :or (codegen-or emitted-args)
          :concat (codegen-concat expr)
          :format (codegen-format expr)
          (codegen-call* expr))

        (update :children (fnil into []) emitted-args)
        (wrap-boxed-poly-return opts))))

(doseq [[f-kw cmp] [[:< #(do `(neg? ~%))]
                    [:<= #(do `(not (pos? ~%)))]
                    [:> #(do `(pos? ~%))]
                    [:>= #(do `(not (neg? ~%)))]]
        :let [f-sym (symbol (name f-kw))]]

  (doseq [col-type #{:num :timestamp-tz :duration :date}]
    (defmethod codegen-call [f-kw col-type col-type] [_]
      {:return-type #xt/type :bool, :->call-code #(do `(~f-sym ~@%))}))

  (doseq [col-type #{:varbinary :utf8 :keyword :uuid :uri}]
    (defmethod codegen-call [f-kw col-type col-type] [_]
      {:return-type #xt/type :bool, :->call-code #(cmp `(util/compare-nio-buffers-unsigned ~@%))}))

  (defmethod codegen-call [f-kw :any :any] [_]
    {:return-type #xt/type :bool, :->call-code #(cmp `(compare ~@%))}))

(defmethod codegen-call [:== :num :num] [_]
  {:return-type #xt/type :bool
   :->call-code #(do `(== ~@%))})

(defmethod codegen-call [:== :any :any] [expr]
  (codegen-call (assoc expr :f :===)))

(defmethod codegen-call [:=== :any :any] [_]
  {:return-type #xt/type :bool
   :->call-code #(do `(= ~@%))})

(defmethod codegen-call [:=== :null :null] [_]
  {:return-type #xt/type :bool
   :->call-code (constantly true)})

(defmethod codegen-call [:=== :int :int] [_]
  {:return-type #xt/type :bool
   :->call-code #(do `(== ~@%))})

(defmethod codegen-call [:=== :float :float] [_]
  {:return-type #xt/type :bool
   :->call-code #(do `(== ~@%))})

(defmethod codegen-call [:=== :decimal :decimal] [_]
  {:return-type #xt/type :bool
   :->call-code #(do `(== ~@%))})

(doseq [col-type #{:varbinary :utf8 :uuid :uri}]
  (defmethod codegen-call [:=== col-type col-type] [_]
    {:return-type #xt/type :bool
     :->call-code #(do `(.equals ~@%))}))

(defmethod codegen-call [:<> :any :any] [expr]
  (let [{:keys [->call-code continue-call] :as eq-call} (codegen-call (assoc expr :f :==))]
    (cond-> eq-call
      ->call-code (assoc :->call-code (comp #(do `(not ~%)) ->call-code))
      continue-call (assoc :continue-call
                           (fn [f emitted-args]
                             (continue-call (fn [return-type code]
                                              (if (= #xt/type :null return-type)
                                                (f return-type code)
                                                (f return-type `(not ~code))))
                                            emitted-args))))))

(defmethod codegen-call [:distinct_from :null :null] [_]
  {:return-type #xt/type :bool, :->call-code (constantly false)})

(defmethod codegen-call [:distinct_from :null :any] [_]
  {:return-type #xt/type :bool, :->call-code (constantly true)})

(defmethod codegen-call [:distinct_from :any :null] [_]
  {:return-type #xt/type :bool, :->call-code (constantly true)})

(defmethod codegen-call [:distinct_from :any :any] [expr]
  (codegen-call (assoc expr :f :<>)))

(defmethod codegen-call [:not :bool] [_]
  {:return-type #xt/type :bool, :->call-code #(do `(not ~@%))})

(defmethod codegen-call [:true? :bool] [_]
  {:return-type #xt/type :bool, :->call-code #(do `(true? ~@%))})

(defmethod codegen-call [:false? :bool] [_]
  {:return-type #xt/type :bool, :->call-code #(do `(false? ~@%))})

(defmethod codegen-call [:nil? :null] [_]
  {:return-type #xt/type :bool, :->call-code (constantly true)})

(doseq [f #{:true? :false? :nil?}]
  (defmethod codegen-call [f :any] [_]
    {:return-type #xt/type :bool, :->call-code (constantly false)}))

(defmethod codegen-call [:is_true :any] [expr] (codegen-call (assoc expr :f :true?)))
(defmethod codegen-call [:is_false :any] [expr] (codegen-call (assoc expr :f :false?)))
(defmethod codegen-call [:is_null :any] [expr] (codegen-call (assoc expr :f :nil?)))

(defmethod codegen-call [:boolean :null] [_]
  {:return-type #xt/type :bool, :->call-code (constantly false)})

(defmethod codegen-call [:boolean :bool] [_]
  {:return-type #xt/type :bool, :->call-code first})

(defmethod codegen-call [:boolean :any] [_]
  {:return-type #xt/type :bool, :->call-code (constantly true)})

(defn- with-math-integer-cast
  "java.lang.Math's functions only take int or long, so we introduce an up-cast if need be"
  [int-type emitted-args]
  (let [arg-cast (if (isa? types/widening-hierarchy int-type :i32) 'int 'long)]
    (map #(list arg-cast %) emitted-args)))

(defmethod codegen-call [:+ :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (fn [emitted-args]
                    (list (type->cast return-col-type)
                          `(Math/addExact ~@(with-math-integer-cast return-col-type emitted-args))))}))

(defmethod codegen-call [:+ :num :num] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code #(do `(+ ~@%))}))

(defmethod codegen-call [:+ :duration :duration] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code #(do `(+ ~@%))}))

(defmethod codegen-call [:- :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (fn [emitted-args]
                    (list (type->cast return-col-type)
                          `(Math/subtractExact ~@(with-math-integer-cast return-col-type emitted-args))))}))

(defmethod codegen-call [:- :num :num] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code #(do `(- ~@%))}))

(defmethod codegen-call [:- :num] [{[x-type] :arg-types}]
  (let [x-col-type (types/vec-type->col-type x-type)]
    {:return-type x-type
     :->call-code (fn [emitted-args]
                    (list (type->cast x-col-type)
                          `(Math/negateExact ~@(with-math-integer-cast x-col-type emitted-args))))}))

(defmethod codegen-call [:- :num] [{[x-type] :arg-types}]
  {:return-type x-type
   :->call-code #(do `(- ~@%))})

(defmethod codegen-call [:* :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (fn [emitted-args]
                    (list (type->cast return-col-type)
                          `(Math/multiplyExact ~@(with-math-integer-cast return-col-type emitted-args))))}))

(defmethod codegen-call [:* :num :num] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code #(do `(* ~@%))}))

;; decimal

(defn- combine-precision [^long p1 ^long p2]
  (if (and (<= p1 32) (<= p2 32)) 32 64))

(defn- combine-decimal-types ^xtdb.arrow.VectorType [scale-fn ^VectorType d1-type, ^VectorType d2-type]
  (let [^ArrowType$Decimal d1-arrow-type (.getArrowType d1-type)
        ^ArrowType$Decimal d2-arrow-type (.getArrowType d2-type)
        precision (combine-precision (.getPrecision d1-arrow-type)
                                     (.getPrecision d2-arrow-type))
        scale (scale-fn (.getScale d1-arrow-type) (.getScale d2-arrow-type))]
    (st/->type [:decimal precision scale (precision->bit-width precision)])))

(defmethod codegen-call [:+ :decimal :decimal] [{[d1-type d2-type] :arg-types}]
  {:return-type (combine-decimal-types max d1-type d2-type)
   :->call-code #(do `(.add ^BigDecimal ~@%))})

(defmethod codegen-call [:- :decimal :decimal] [{[d1-type d2-type] :arg-types}]
  {:return-type (combine-decimal-types max d1-type d2-type)
   :->call-code #(do `(.subtract ^BigDecimal ~@%))})

(defmethod codegen-call [:* :decimal :decimal] [{[d1-type d2-type] :arg-types}]
  {:return-type (combine-decimal-types + d1-type d2-type)
   :->call-code #(do `(.multiply ^BigDecimal ~@%))})

(defmethod codegen-call [:/ :decimal :decimal] [{[d1-type d2-type] :arg-types}]
  (let [return-type (combine-decimal-types (fn [^long s1, ^long s2] (max 6 (+ s1 s2 1))) d1-type d2-type)
        scale (ArrowType$Decimal/.getScale (.getArrowType return-type))]
    {:return-type return-type
     :->call-code #(do `(.divide ^BigDecimal ~@% ~scale RoundingMode/HALF_EVEN))}))

;; least, greatest for decimals currently work by extension to `<` and `>`, see `expression/macro.clj`

(defmethod codegen-call [:bit_not :int] [{[x-type] :arg-types}]
  {:return-type x-type
   :->call-code #(do `(bit-not ~@%))})

(defmethod codegen-call [:bit_and :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (fn [emitted-args]
                    (list (type->cast return-col-type)
                          `(bit-and ~@(with-math-integer-cast return-col-type emitted-args))))}))

(defmethod codegen-call [:bit_or :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (fn [emitted-args]
                    (list (type->cast return-col-type)
                          `(bit-or ~@(with-math-integer-cast return-col-type emitted-args))))}))

(defmethod codegen-call [:bit_xor :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (fn [emitted-args]
                    (list (type->cast return-col-type)
                          `(bit-xor ~@(with-math-integer-cast return-col-type emitted-args))))}))

(defmethod codegen-call [:bit_shift_left :int :int] [{[left-arg-type _] :arg-types}]
  (let [left-col-type (types/vec-type->col-type left-arg-type)]
    {:return-type left-arg-type
     :->call-code (fn [emitted-args]
                    (list (type->unchecked-cast left-col-type)
                      `(bit-shift-left ~@(with-math-integer-cast left-col-type emitted-args))))}))

(defmethod codegen-call [:bit_shift_right :int :int] [{[left-arg-type _] :arg-types}]
  (let [left-col-type (types/vec-type->col-type left-arg-type)]
    {:return-type left-arg-type
     :->call-code (fn [emitted-args]
                    `(bit-shift-right ~@(with-math-integer-cast left-col-type emitted-args)))}))

(defmethod codegen-call [:mod :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (fn [emitted-args]
                    (list (type->cast return-col-type)
                          `(Math/floorMod ~@(with-math-integer-cast return-col-type emitted-args))))}))

(defn throw-div-0 []
  (throw (err/incorrect ::division-by-zero "data exception - division by zero")))

(defn mod-double ^double [^double x ^double y]
  (when (zero? y)
    (throw-div-0))

  (let [r (Math/IEEEremainder x y)]
    (cond
      (zero? r) (Math/copySign 0.0 y)
      (= (pos? r) (pos? y)) r
      :else (+ r y))))

(defmethod codegen-call [:mod :num :num] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)
        return-col-type (types/vec-type->col-type return-type)]
    {:return-type return-type
     :->call-code (if (isa? types/col-type-hierarchy (types/col-type-head return-col-type) :float)
                    (fn [[x y]]
                      (list (type->unchecked-cast return-col-type)
                            `(mod-double (double ~x) (double ~y))))
                    #(do `(mod ~@%)))}))

(defmethod codegen-call [:/ :int :int] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code #(do `(quot ~@%))}))

(defmethod codegen-call [:/ :num :num] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code (fn [[l r]]
                    `(let [l# ~l, r# ~r]
                       (if (zero? r#)
                         (throw-div-0)
                         (/ l# r#))))}))

(defmethod codegen-call [:/ :duration :num] [{[dur-type _num-type] :arg-types}]
  {:return-type dur-type
   :->call-code (fn [[dur num]]
                  `(let [dur# ~dur, num# ~num]
                     (if (zero? num#)
                       (throw-div-0)
                       (long (/ dur# num#)))))})

;; TODO extend min/max to variable width
(defmethod codegen-call [:greatest :num :num] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code #(do `(Math/max ~@%))}))

(defmethod codegen-call [:least :num :num] [{:keys [arg-types]}]
  (let [return-type (types/least-upper-bound arg-types)]
    {:return-type return-type
     :->call-code #(do `(Math/min ~@%))}))

(defmethod codegen-call [:power :num :num] [_]
  {:return-type #xt/type :f64, :->call-code #(do `(Math/pow ~@%))})

(defmethod codegen-call [:log :num :num] [_]
  {:return-type #xt/type :f64
   :->call-code (fn [[base x]]
                  `(/ (Math/log ~x) (Math/log ~base)))})

(defmethod codegen-call [:double :num] [_]
  {:return-type #xt/type :f64, :->call-code #(do `(double ~@%))})

(defn like->regex
  ([like-pattern] (like->regex like-pattern ""))
  ([like-pattern inline-flags]
   (-> like-pattern
       (Pattern/quote)
       (.replace "%" "\\E.*\\Q")
       (.replace "_" "\\E.\\Q")
       (->> (format "%s^%s\\z" inline-flags))
       re-pattern)))

(defn- codegen-like [literal inline-flags]
  {:return-type #xt/type :bool
   :->call-code (fn [[haystack-code needle-code]]
                  `(boolean (re-find ~(if literal
                                        (like->regex literal inline-flags)
                                        `(like->regex (resolve-string ~needle-code) ~inline-flags))
                                     (resolve-string ~haystack-code))))})

(defmethod codegen-call [:like :utf8 :utf8] [{[_ {:keys [literal]}] :args}]
  (codegen-like literal ""))

(defmethod codegen-call [:ilike :utf8 :utf8] [{[_ {:keys [literal]}] :args}]
  (codegen-like literal "(?iu)"))

(defn binary->hex-like-pattern
  "Returns a like pattern that will match on binary encoded to hex.

  Percent/underscore are encoded as the ascii/utf-8 binary value for their respective characters i.e

  The byte 95 should be used for _
  The byte 37 should be used for %.

  Useful for now to use the string-impl of LIKE for binary search too."
  [^bytes bin]
  (-> (Hex/encodeHexString bin)
      (.replace "25" "%")
      ;; we are matching two chars per byte (hex)
      (.replace "5f" "__")))

(defn buf->bytes
  "Returns a byte array given an nio buffer. Gives you the backing array if possible, else allocates a new array."
  ^bytes [^ByteBuffer o]
  (if (.hasArray o)
    (.array o)
    (let [size (.remaining o)
          arr (byte-array size)]
      (.get o arr)
      arr)))

(defn resolve-bytes
  "Values of type ArrowType$Binary may have differing literal representations, e.g a byte array, or NIO byte buffer.

  Use this function when you are unsure of the representation at hand and just want a byte array."
  ^bytes [binary]
  (if (bytes? binary)
    binary
    (buf->bytes binary)))

(defn resolve-buf
  "Values of type ArrowType$Binary may have differing literal representations, e.g a byte array, or NIO byte buffer.

  Use this function when you are unsure of the representation at hand and just want a ByteBuffer."
  ^ByteBuffer [buf-or-bytes]
  (if (instance? ByteBuffer buf-or-bytes)
    buf-or-bytes
    (ByteBuffer/wrap ^bytes buf-or-bytes)))

(defmethod codegen-call [:_iid :i64] [_]
  {:return-type #xt/type [:fixed-size-binary 16]
   :->call-code (fn [[id]]
                  `(resolve-buf (util/->iid ~id)))})

(defmethod codegen-call [:_iid :utf8] [_]
  {:return-type #xt/type [:fixed-size-binary 16]
   :->call-code (fn [[id]]
                  `(resolve-buf (util/->iid (buf->str ~id))))})

(defmethod codegen-call [:_iid :uuid] [_]
  {:return-type #xt/type [:fixed-size-binary 16]
   :->call-code (fn [[id]]
                  `(resolve-buf (util/->iid (util/byte-buffer->uuid ~id))))})

(defmethod codegen-call [:_iid :keyword] [_]
  {:return-type #xt/type [:fixed-size-binary 16]
   :->call-code (fn [[id]]
                  `(resolve-buf (util/->iid (keyword (buf->str ~id)))))})

(defmethod codegen-call [:_iid :uri] [_]
  {:return-type #xt/type [:fixed-size-binary 16]
   :->call-code (fn [[id]]
                  `(resolve-buf (util/->iid (URI/create (buf->str ~id)))))})

(defmethod codegen-call [:like :varbinary :varbinary] [{[_ {:keys [literal]}] :args}]
  {:return-type #xt/type :bool
   :->call-code (fn [[haystack-code needle-code]]
                  `(boolean (re-find ~(if literal
                                        (like->regex (binary->hex-like-pattern (resolve-bytes literal)))
                                        `(like->regex (binary->hex-like-pattern (buf->bytes ~needle-code))))
                                     (Hex/encodeHexString (buf->bytes ~haystack-code)))))})

(defn compile-regex [pattern flags-str]
  (let [flag-map {\s [Pattern/DOTALL]
                  \i [Pattern/CASE_INSENSITIVE, Pattern/UNICODE_CASE]
                  \m [Pattern/MULTILINE]}]
    (Pattern/compile pattern (int (reduce bit-or 0 (mapcat flag-map flags-str))))))

(defmethod codegen-call [:like_regex :utf8 :utf8 :utf8] [{:keys [args]}]
  (let [[_ re-literal flags] (map :literal args)]
    {:return-type #xt/type :bool
     :->call-code (fn [[haystack-code needle-code]]
                    `(boolean (re-find (compile-regex ~(or re-literal `(resolve-string ~needle-code)) ~flags)
                                       (resolve-string ~haystack-code))))}))

(defn- postgres-backrefs->java
  "Converts \\N backreferences to Java's $N in a single pass.
  Handles \\\\ (literal backslash) first so \\\\1 isn't mistaken for a backref."
  ^String [^String replacement]
  (str/replace replacement #"\\(\\|\d+)"
             (fn [[_ group]]
               (if (= group "\\") "\\\\" (str "$" group)))))

(defmethod codegen-call [:regexp_replace :utf8] [{:keys [pattern replacement start n flags]}]
  (let [replacement (postgres-backrefs->java replacement)
        flag-map {\s [Pattern/DOTALL]
                  \i [Pattern/CASE_INSENSITIVE, Pattern/UNICODE_CASE]
                  \m [Pattern/MULTILINE]}

        re-sym (gensym 're)]

    (when (or start n)
      (throw (err/unsupported ::unsupported "regexp_replace does not yet support `start` or `n` arguments")))

    {:return-type #xt/type :utf8
     :batch-bindings [[re-sym `(Pattern/compile ~pattern ~(int (reduce bit-or 0 (mapcat flag-map flags))))]]
     :->call-code (fn [[haystack-code]]
                    `(resolve-utf8-buf (str/replace (resolve-string ~haystack-code) ~re-sym ~replacement)))}))

;;;; SQL Trim functions.
;; trim-char is a **SINGLE** unicode-character string e.g \" \".
;; The string can include 2-char code points, as long as it is one logical unicode character.

;; N.B trim-char is currently restricted to just one character, not all database implementations behave this way.
;; in postgres you can specify multi-character strings for the trim char.

;; Apache Commons has these functions but did not think they were worth the dep.
;; replace if we ever put commons on classpath.

(defn- assert-trim-char-conforms
  "Trim char is allowed to be length 1, or 2 - but only 2 if the 2 chars represent a single unicode character
  (but are split due to utf-16 surrogacy)."
  [^String trim-char]
  (when-not (or (= 1 (.length trim-char))
                (and (= 2 (.length trim-char))
                     (= 2 (Character/charCount (.codePointAt trim-char 0)))))
    (throw (err/incorrect :xtdb.expression/data-exception
                          "Data Exception - trim error."))))

(defn sql-trim-leading ^String [^String s, ^String trim-char]
  (assert-trim-char-conforms trim-char)

  (let [trim-cp (.codePointAt trim-char 0)]
    (loop [i 0]
      (if (< i (.length s))
        (let [cp (.codePointAt s i)]
          (if (= cp trim-cp)
            (recur (unchecked-add-int i (Character/charCount cp)))
            (.substring s i (.length s))))
        ""))))

(defn sql-trim-trailing ^String [^String s, ^String trim-char]
  (assert-trim-char-conforms trim-char)

  (let [trim-cp (.codePointAt trim-char 0)]
    (loop [i (unchecked-dec-int (.length s))
           len (.length s)]
      (if (< -1 i)
        (let [cp (.codePointAt s i)]
          (if (= cp trim-cp)
            (recur (unchecked-subtract-int i (Character/charCount cp))
                   (unchecked-subtract-int len (Character/charCount cp)))
            (.substring s 0 len)))
        ""))))

(defn sql-trim-both ^String [^String s, ^String trim-char]
  (-> s
      (sql-trim-leading trim-char)
      (sql-trim-trailing trim-char)))

(defmethod codegen-call [:trim_leading :utf8 :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[s trim-char]]
                  `(-> (sql-trim-leading (resolve-string ~s) (resolve-string ~trim-char))
                       (.getBytes StandardCharsets/UTF_8)
                       ByteBuffer/wrap))})

(defmethod codegen-call [:trim_trailing :utf8 :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[s trim-char]]
                  `(-> (sql-trim-trailing (resolve-string ~s) (resolve-string ~trim-char))
                       (.getBytes StandardCharsets/UTF_8)
                       ByteBuffer/wrap))})

(defmethod codegen-call [:trim :utf8 :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[s trim-char]]
                  `(-> (sql-trim-both (resolve-string ~s) (resolve-string ~trim-char))
                       (.getBytes StandardCharsets/UTF_8)
                       ByteBuffer/wrap))})

;;;; SQL Trim function on binary.
;; trim-octet is the byte value to trim.

(defn binary-trim-leading ^bytes [^bytes bin, trim-octet]
  (let [trim-octet (byte trim-octet)]
    (loop [i 0]
      (if (< i (alength bin))
        (let [v (aget bin i)]
          (if (= v trim-octet)
            (recur (unchecked-inc-int i))
            (if (zero? i)
              bin
              (Arrays/copyOfRange bin i (alength bin)))))
        (byte-array 0)))))

(defn binary-trim-trailing ^bytes [^bytes bin trim-octet]
  (let [trim-octet (byte trim-octet)]
    (loop [i (unchecked-dec-int (alength bin))
           len (alength bin)]
      (if (< -1 i)
        (let [v (aget bin i)]
          (if (= v trim-octet)
            (recur (unchecked-dec-int i) (unchecked-dec-int len))
            (if (= len (alength bin))
              bin
              (Arrays/copyOfRange bin 0 len))))
        (byte-array 0)))))

(defn binary-trim-both ^bytes [^bytes bin, trim-octet]
  (-> bin
      (binary-trim-leading trim-octet)
      (binary-trim-trailing trim-octet)))

(defmethod codegen-call [:trim_leading :varbinary :varbinary] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[s trim-octet]]
                  `(-> (resolve-bytes ~s)
                       (binary-trim-leading (first (resolve-bytes ~trim-octet)))
                       ByteBuffer/wrap))})

(defmethod codegen-call [:trim_trailing :varbinary :varbinary] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[s trim-octet]]
                  `(-> (resolve-bytes ~s)
                       (binary-trim-trailing (first (resolve-bytes ~trim-octet)))
                       ByteBuffer/wrap))})

(defmethod codegen-call [:trim :varbinary :varbinary] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[s trim-octet]]
                  `(-> (resolve-bytes ~s)
                       (binary-trim-both (first (resolve-bytes ~trim-octet)))
                       ByteBuffer/wrap))})

(defmethod codegen-call [:trim_leading :varbinary :num] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[s trim-octet]]
                  ;; should we throw an explicit error if no good cast to byte is possible?
                  `(-> (resolve-bytes ~s)
                       (binary-trim-leading (byte ~trim-octet))
                       ByteBuffer/wrap))})

(defmethod codegen-call [:trim_trailing :varbinary :num] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[s trim-octet]]
                  ;; should we throw an explicit error if no good cast to byte is possible?
                  `(-> (resolve-bytes ~s)
                       (binary-trim-trailing (byte ~trim-octet))
                       ByteBuffer/wrap))})

(defmethod codegen-call [:trim :varbinary :num] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[s trim-octet]]
                  ;; should we throw an explicit error if no good cast to byte is possible?
                  `(-> (resolve-bytes ~s)
                       (binary-trim-both (byte ~trim-octet))
                       ByteBuffer/wrap))})

(defmethod codegen-call [:upper :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[code]]
                  `(str->buf (.toUpperCase (resolve-string ~code))))})

(defmethod codegen-call [:lower :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[code]]
                  `(str->buf (.toLowerCase (resolve-string ~code))))})

(defmethod codegen-call [:reverse :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[code]]
                  `(str->buf (-> (resolve-string ~code) (StringBuilder.) (.reverse) (.toString))))})

(defmethod codegen-call [:namespace :keyword] [_]
  {:return-type #xt/type [:? :utf8]
   :continue-call (fn [f [kw]]
                    (let [res (symbol 'ns)]
                      `(if-let [~res (-> (buf->str ~kw)
                                         (symbol) (namespace))]
                         ~(f #xt/type :utf8 `(str->buf ~res))
                         ~(f #xt/type :null nil))))})

(defmethod codegen-call [:local_name :keyword] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[kw]]
                  `(-> (buf->str ~kw) (symbol) (name) str->buf))})

(defmethod codegen-call [:keyword :utf8] [_]
  {:return-type #xt/type :keyword
   :->call-code first})

(defmethod codegen-cast [:keyword :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[code]]
                  `(-> (str ":" (buf->str ~code))
                       str->buf))})

(defmethod codegen-cast [:utf8 :keyword] [_]
  {:return-type #xt/type :keyword
   :->call-code (fn [[code]]
                  `(let [kw# (buf->str ~code)]
                     (if (= \: (first kw#))
                       (str->buf (subs kw# 1))
                       (str->buf kw#))))})

(defmethod codegen-call [:str :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code first})

(defmethod codegen-call [:str :null] [_]
  {:return-type #xt/type :utf8
   :->call-code (constantly `(str->buf ""))})

(defmethod codegen-call [:str :any] [{[src-type] :arg-types, :as expr}]
  (codegen-cast (assoc expr
                       :source-type src-type
                       :target-type #xt/type :utf8)))

(defmethod codegen-call [:random] [_]
  {:return-type #xt/type :f64
   :->call-code (fn [_] '(Math/random))})

;; SQL Session Variable functions.
;; We currently return hard-coded values for these functions, as we do not currently have any of these concepts.
;; note from the users PoV the search path doesn't include implicitly included schemas such as pg_catalog
(def explicit-search-path ["public"])
(def implicit-search-path ["pg_catalog"])
(def search-path (concat implicit-search-path explicit-search-path))

(defmethod codegen-call [:current_user] [_]
  {:return-type #xt/type :utf8, :->call-code (fn [_] `(ByteBuffer/wrap (.getBytes "xtdb" StandardCharsets/UTF_8)))})

(defmethod codegen-call [:current_database] [_]
  {:return-type #xt/type :utf8, :->call-code (fn [_] `(ByteBuffer/wrap (.getBytes "xtdb" StandardCharsets/UTF_8)))})

(defmethod codegen-call [:current_schema] [_]
  {:return-type #xt/type :utf8, :->call-code (fn [_] `(ByteBuffer/wrap (.getBytes "public" StandardCharsets/UTF_8)))})

(defn current-schemas ^xtdb.arrow.ListValueReader [include-implicit?]
  (let [schemas (if include-implicit? search-path explicit-search-path)
        schema-entry-box (ValueBox.)]
    (reify ListValueReader
      (size [_] (count schemas))
      (nth [_ idx]
        (.writeBytes
         schema-entry-box
         (ByteBuffer/wrap
          (.getBytes ^String (nth schemas idx) StandardCharsets/UTF_8)))
        schema-entry-box))))

(defmethod codegen-call [:current_schemas :bool] [_]
    {:return-type #xt/type [:list :utf8]
     :->call-code (fn [[include-implicit?]]
                    `(current-schemas ~include-implicit?))})

(defn current-setting [setting-name]
  (case setting-name
    "server_version_num" "160000"
    "search_path" (str/join ", " explicit-search-path)
    "xtdb.version" (util/xtdb-version)
    (throw (err/unsupported ::unsupported-setting (str "Setting not supported: " setting-name)
                            {:setting-name setting-name}))))

(defmethod codegen-call [:current_setting :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[setting-name]]
                  `(resolve-utf8-buf (current-setting (resolve-string ~setting-name))))})

(defn sleep [^long duration unit]
  (Thread/sleep (long (* duration (quot (types/ts-units-per-second unit) 1000)))))

(defmethod codegen-call [:sleep :duration] [{[duration-type _] :arg-types}]
  (let [unit (st/duration-type->unit duration-type)]
    {:return-type #xt/type :null
     :->call-code (fn [[lit]]
                    `(sleep ~lit ~unit))}))

(defn- allocate-concat-out-buffer ^ByteBuffer [bufs]
  (loop [i (int 0)
         capacity (int 0)]
    (if (< i (count bufs))
      (let [^ByteBuffer buf (nth bufs i)]
        (recur (unchecked-inc-int i) (Math/addExact (int capacity) (.remaining buf))))
      (ByteBuffer/allocate capacity))))

(defn buf-concat
  "Concatenates multiple byte buffers, to implement variadic string / binary concat."
  ^ByteBuffer [bufs]

  (let [out (allocate-concat-out-buffer bufs)]
    (doseq [^ByteBuffer buf bufs]
      (let [pos (.position buf)]
        (.put out buf)
        (.position buf pos)))

    (doto out
      (.position 0))))

(defn resolve-utf8-buf ^ByteBuffer [s-or-buf]
  (if (instance? ByteBuffer s-or-buf)
    s-or-buf
    (ByteBuffer/wrap (.getBytes ^String s-or-buf StandardCharsets/UTF_8))))

(defn- codegen-format [{:keys [emitted-args] :as expr}]
  (when (< (count emitted-args) 1)
    (throw (err/incorrect :xtdb.expression/arity-error
                          "Arity error, format requires at least one argument (the format string)"
                          {:expr (dissoc expr :emitted-args :arg-types)})))

  (let [[fmt-emitted & _arg-emitted] emitted-args
        fmt-col-type (types/vec-type->col-type (:return-type fmt-emitted))]
    (when-not (or (= :utf8 fmt-col-type) (= :null fmt-col-type)
                  (and (vector? fmt-col-type) (= :union (first fmt-col-type))
                       (some #{:utf8} (second fmt-col-type))))
      (throw (err/incorrect :xtdb.expression/type-error "First argument to `format` must be a string"
                            {:type fmt-col-type}))))

  {:return-type #xt/type :utf8
   :continue (fn continue-format [handle-emitted-expr]
               (let [build-args-then-call
                     (reduce (fn step [build-next-arg {continue-this-arg :continue}]
                               (fn continue-building-args [built-args]
                                 (continue-this-arg (fn [_arg-type emitted-arg]
                                                      (build-next-arg (conj built-args emitted-arg))))))
                             (fn call-with-built-args [built-args]
                               (let [[fmt-code & arg-codes] built-args
                                     resolved-args (map (fn [arg]
                                                          `(resolve-string ~arg))
                                                        arg-codes)]
                                 (handle-emitted-expr #xt/type :utf8
                                                      `(resolve-utf8-buf
                                                         (PgFormat/pgFormat (resolve-string ~fmt-code)
                                                                            [~@resolved-args])))))
                             (reverse emitted-args))]
                 (build-args-then-call [])))})

;; concat is not a simple mono-call, as it permits a variable number of arguments so we can avoid intermediate alloc
(defn- codegen-concat [{:keys [emitted-args] :as expr}]
  (when (< (count emitted-args) 2)
    (throw (err/incorrect :xtdb.expression/arity-error "Arity error, concat requires at least two arguments"
                          {:expr (dissoc expr :emitted-args)})))
  (let [^VectorType return-type (apply types/merge-types (map :return-type emitted-args))
        possible-types (set (.getLegs return-type))
        value-types (disj possible-types #xt/type :null)
        _ (when (< 1 (count value-types))
            (throw (err/incorrect :xtdb.expression/type-error "All arguments to `concat` must be of the same type."
                                  {:types value-types})))
        value-type (first value-types)
        ->concat-code (condp = value-type
                        #xt/type :utf8 #(do `(buf-concat (mapv resolve-utf8-buf [~@%])))
                        #xt/type :varbinary #(do `(buf-concat (mapv resolve-buf [~@%])))
                        nil nil)]
    {:return-type return-type
     :continue (fn continue-call-expr [handle-emitted-expr]
                 (let [build-args-then-call
                       (reduce (fn step [build-next-arg {continue-this-arg :continue}]
                                 (fn continue-building-args [emitted-args]
                                   (continue-this-arg (fn [arg-type emitted-arg]
                                                        (if (= arg-type #xt/type :null)
                                                          (handle-emitted-expr #xt/type :null nil)
                                                          (build-next-arg (conj emitted-args emitted-arg)))))))
                               (fn call-with-built-args [emitted-args]
                                 (handle-emitted-expr value-type (->concat-code emitted-args)))
                               (reverse emitted-args))]
                   (build-args-then-call [])))}))

(defmethod codegen-call [:substring :utf8 :int] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[x start]]
                  `(StringUtil/sqlUtf8Substring (resolve-utf8-buf ~x) ~start -1 false))})

(defmethod codegen-call [:substring :utf8 :int :int] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[x start length]]
                  `(StringUtil/sqlUtf8Substring (resolve-utf8-buf ~x) ~start ~length true))})

(defmethod codegen-call [:substring :varbinary :int] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[x start]]
                  `(StringUtil/sqlBinSubstring (resolve-buf ~x) ~start -1 false))})

(defmethod codegen-call [:substring :varbinary :int :int] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[x start length]]
                  `(StringUtil/sqlBinSubstring (resolve-buf ~x) ~start ~length true))})

(defmethod codegen-call [:character_length :utf8] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(StringUtil/utf8Length (resolve-utf8-buf ~(first %))))})

(defmethod codegen-call [:octet_length :utf8] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(.remaining (resolve-utf8-buf ~@%)))})

(defmethod codegen-call [:octet_length :varbinary] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(.remaining (resolve-buf ~@%)))})

(defmethod codegen-call [:position :utf8 :utf8] [_]
  {:return-type #xt/type :i32
   :->call-code (fn [[needle haystack]]
                  `(StringUtil/sqlUtf8Position (resolve-utf8-buf ~needle) (resolve-utf8-buf ~haystack)))})

(defmethod codegen-call [:octet_position :utf8 :utf8] [_]
  {:return-type #xt/type :i32
   :->call-code (fn [[needle haystack]]
                  `(StringUtil/SqlBinPosition (resolve-utf8-buf ~needle) (resolve-utf8-buf ~haystack)))})

(defmethod codegen-call [:octet_position :varbinary :varbinary] [_]
  {:return-type #xt/type :i32
   :->call-code (fn [[needle haystack]]
                  `(StringUtil/SqlBinPosition (resolve-buf ~needle) (resolve-buf ~haystack)))})

(defmethod codegen-call [:overlay :utf8 :utf8 :int :int] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[target replacement from len]]
                  `(StringUtil/sqlUtf8Overlay (resolve-utf8-buf ~target) (resolve-utf8-buf ~replacement) ~from ~len))})

(defmethod codegen-call [:replace :utf8 :utf8 :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[s target replacement]]
                  `(-> (.replace (resolve-string ~s) (resolve-string ~target) (resolve-string ~replacement))
                       (resolve-utf8-buf)))})

(def ^:private ^java.util.Set sql-keywords
  "SQL keywords derived from SqlLexer's vocabulary at load time, used by quote_ident.
  A token is a keyword if its literal name is all letters/underscores (e.g. 'SELECT').
  Tokens with no literal name (pattern-based like REGULAR_IDENTIFIER) or non-alpha
  literals (operators like '||') are excluded automatically.
  Multi-alternative rules (e.g. ANALYZE : 'ANALYZE' | 'ANALYSE') have no single
  literal name — these are added explicitly below."
  (let [vocab (xtdb.antlr.SqlLexer/VOCABULARY)
        ks (java.util.HashSet. #{"analyze" "analyse"
                               "localdate" "local_date"
                               "localtime" "local_time"
                               "localtimestamp" "local_timestamp"})]
    (dotimes [i (.getMaxTokenType vocab)]
      (when-let [lit (.getLiteralName vocab (inc i))]
        (let [s (subs lit 1 (dec (count lit)))]
          (when (re-matches #"[a-zA-Z_]+" s)
            (.add ks (.toLowerCase s java.util.Locale/ROOT))))))
    ks))

(defn quote-ident ^String [^String s]
  (if (and (re-matches #"[a-z_][a-z0-9_]*" s)
           (not (.contains sql-keywords s)))
    s
    (str \" (.replace s "\"" "\"\"") \")))

(defmethod codegen-call [:quote_ident :utf8] [_]
  {:return-type #xt/type :utf8
   :->call-code (fn [[s]]
                  `(resolve-utf8-buf (quote-ident (resolve-string ~s))))})

(defn- strings->list-reader ^xtdb.arrow.ListValueReader [^objects arr]
  (let [box (ValueBox.)
        bufs (object-array (mapv #(resolve-utf8-buf ^String %) arr))]
    (reify ListValueReader
      (size [_] (alength bufs))
      (nth [_ idx]
        (doto box
          (.writeBytes (.duplicate ^ByteBuffer (aget bufs idx))))))))

(defn string-to-array ^xtdb.arrow.ListValueReader [^String s ^String delimiter]
  (if (.isEmpty s)
    ;; PG returns {} for empty input regardless of delimiter
    (strings->list-reader (into-array String []))
    (if (.isEmpty delimiter)
      (strings->list-reader (into-array String [s]))
      (let [parts (.split s (java.util.regex.Pattern/quote delimiter) -1)]
        (strings->list-reader parts)))))

(defn string-to-chars ^xtdb.arrow.ListValueReader [^String s]
  (if (.isEmpty s)
    (strings->list-reader (into-array String []))
    (let [parts (into-array String (mapv str (.toCharArray s)))]
      (strings->list-reader parts))))

(defmethod codegen-call [:array_to_string :list :utf8] [{[^VectorType$Listy list-type] :arg-types}]
  (let [el-casts (->> (for [el-type (.getLegs (.getElType list-type))
                            :when (not= #xt/type :null el-type)]
                        (MapEntry/create el-type (codegen-cast {:source-type el-type, :target-type #xt/type :utf8})))
                      (into {}))
        list-sym (gensym 'list)
        joiner-sym (gensym 'joiner)
        n-sym (gensym 'n)]
    {:return-type #xt/type :utf8
     :children (vals el-casts)
     :->call-code (fn [[list-code delim-code]]
                    `(let [~(-> list-sym (with-tag ListValueReader)) ~list-code
                           ~joiner-sym (StringJoiner. (resolve-string ~delim-code))]
                       (dotimes [~n-sym (.size ~list-sym)]
                         ~(continue-read (fn [el-type el-code]
                                           (if (= #xt/type :null el-type)
                                             nil
                                             (let [{:keys [return-type continue-call ->call-code]} (get el-casts el-type)
                                                   add-code (fn [_ utf8-code]
                                                              `(.add ~joiner-sym (resolve-string ~utf8-code)))]
                                               (if continue-call
                                                 (continue-call add-code [el-code])
                                                 (add-code return-type (->call-code [el-code]))))))
                                         (.getElType list-type)
                                         `(.nth ~list-sym ~n-sym)))
                       (resolve-utf8-buf (.toString ~joiner-sym))))}))

(defmethod codegen-call [:string_to_array :utf8 :utf8] [_]
  {:return-type #xt/type [:list :utf8]
   :->call-code (fn [[s delim]]
                  `(string-to-array (resolve-string ~s) (resolve-string ~delim)))})

(defmethod codegen-call [:string_to_array :utf8 :null] [_]
  {:return-type #xt/type [:list :utf8]
   :->call-code (fn [[s _delim]]
                  `(string-to-chars (resolve-string ~s)))})

(defmethod codegen-call [:string_to_array :null :utf8] [_]
  {:return-type #xt/type :null, :->call-code (constantly nil)})

(defmethod codegen-call [:string_to_array :null :null] [_]
  {:return-type #xt/type :null, :->call-code (constantly nil)})

(defn- scan-quoted-ident
  "Scans a quoted identifier starting after the opening quote at position `start`.
  Returns [parsed-string position-after-closing-quote]."
  ^clojure.lang.IPersistentVector [^String s ^long start]
  (let [len (.length s)
        sb (StringBuilder.)]
    (loop [j start]
      (when (>= j len)
        (throw (err/incorrect :xtdb.expression/unterminated-quoted-identifier
                              (str "unterminated quoted identifier in: " s)
                              {:input s})))
      (let [c (.charAt s j)]
        (if (= c \")
          (if (and (< (inc j) len) (= (.charAt s (inc j)) \"))
            (do (.append sb \") (recur (+ j 2)))
            [(.toString sb) (inc j)])
          (do (.append sb c) (recur (inc j))))))))

(defn parse-ident ^xtdb.arrow.ListValueReader [^String s]
  (let [len (.length s)]
    (when (zero? len)
      (throw (err/incorrect :xtdb.expression/zero-length-identifier
                            (str "zero-length identifier in: " s)
                            {:input s})))
    (loop [i 0, parts [], after-dot? false]
      (if (>= i len)
        (if after-dot?
          (throw (err/incorrect :xtdb.expression/zero-length-identifier
                                (str "zero-length identifier in: " s)
                                {:input s}))
          (strings->list-reader (into-array String parts)))

        (if (= (.charAt s i) \")
          ;; quoted identifier
          (let [[part next-i] (scan-quoted-ident s (inc i))
                next-i (long next-i)]
            (when (zero? (.length ^String part))
              (throw (err/incorrect :xtdb.expression/empty-quoted-identifier
                                    (str "quoted identifier must not be empty in: " s)
                                    {:input s})))
            (let [parts (conj parts part)]
              (if (>= next-i len)
                (strings->list-reader (into-array String parts))
                (if (= (.charAt s next-i) \.)
                  (recur (inc next-i) parts true)
                  (throw (err/incorrect :xtdb.expression/unexpected-character-in-identifier
                                        (str "unexpected character after quoted identifier in: " s)
                                        {:input s}))))))

          ;; unquoted identifier — scan to next dot, fold to lowercase
          (let [dot-idx (.indexOf s (int \.) i)
                end (if (neg? dot-idx) len dot-idx)
                part (.toLowerCase (.substring s i end) java.util.Locale/ROOT)]
            (when (zero? (.length part))
              (throw (err/incorrect :xtdb.expression/zero-length-identifier
                                    (str "zero-length identifier in: " s)
                                    {:input s})))
            (let [parts (conj parts part)]
              (if (neg? dot-idx)
                (strings->list-reader (into-array String parts))
                (recur (inc end) parts true)))))))))

(defmethod codegen-call [:parse_ident :utf8] [_]
  {:return-type #xt/type [:list :utf8]
   :->call-code (fn [[s]]
                  `(parse-ident (resolve-string ~s)))})

(defmethod codegen-call [:overlay :varbinary :varbinary :int :int] [_]
  {:return-type #xt/type :varbinary
   :->call-code (fn [[target replacement from len]]
                  `(StringUtil/sqlBinOverlay (resolve-buf ~target) (resolve-buf ~replacement) ~from ~len))})

(defmethod codegen-call [:default_overlay_length :utf8] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(StringUtil/utf8Length (resolve-utf8-buf ~@%)))})

(defmethod codegen-call [:default_overlay_length :varbinary] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(.remaining (resolve-buf ~@%)))})

(doseq [[math-op math-method] {:sin 'Math/sin, :cos 'Math/cos, :tan 'Math/tan
                               :sinh 'Math/sinh, :cosh 'Math/cosh, :tanh 'Math/tanh
                               :asin 'Math/asin, :acos 'Math/acos, :atan 'Math/atan
                               :sqrt 'Math/sqrt, :ln 'Math/log, :log10 'Math/log10, :exp 'Math/exp
                               :floor 'Math/floor, :ceil 'Math/ceil :ceiling 'Math/ceil}]
  (defmethod codegen-call [math-op :num] [_]
    {:return-type #xt/type :f64
     :->call-code #(do `(~math-method ~@%))}))

(defmethod codegen-call [:round :int] [{[int-type] :arg-types}]
  {:return-type int-type
   :->call-code (fn [[value]]
                  value)})

(defmethod codegen-call [:round :int :int] [{[int-type _] :arg-types :keys [args]}]
  (let [int-col-type (types/vec-type->col-type int-type)
        [_ scale-arg] args
        scale-literal (:literal scale-arg)]
    (when-not (integer? scale-literal)
      (throw (err/unsupported ::non-literal-scale "ROUND(INTEGER, INTEGER) with non-constant scale is not supported. Use ROUND(val::DOUBLE, scale) for dynamic scales.")))
    (let [bit-width 128
          precision (case int-col-type
                      :i32 10
                      :i64 19)]
      {:return-type (st/->type [:decimal precision scale-literal bit-width])
       :->call-code (fn [[value scale-code]]
                      `(.setScale (java.math.BigDecimal/valueOf (long ~value))
                                  ~scale-code
                                  RoundingMode/HALF_UP))})))

(defmethod codegen-call [:round :num] [_]
  {:return-type #xt/type :f64
   :->call-code (fn [[value]]
                  `(let [v# ~value]
                     (if (>= v# 0)
                       (Math/floor (+ v# 0.5))
                       (Math/ceil (- v# 0.5)))))})

(defmethod codegen-call [:round :num :int] [_]
  {:return-type #xt/type :f64
   :->call-code (fn [[value scale]]
                  `(let [v# ~value]
                     (if-not (Double/isFinite v#)
                       v#
                       (let [scale# ~scale]
                         (if (>= scale# 0)
                           (let [multiplier# (Math/pow 10.0 scale#)
                                 scaled# (* v# multiplier#)]
                             (when-not (Double/isFinite scaled#)
                               (throw (ArithmeticException. "ROUND scale parameter produces overflow")))
                             (let [rounded# (if (>= scaled# 0)
                                              (Math/floor (+ scaled# 0.5))
                                              (Math/ceil (- scaled# 0.5)))]
                               (/ rounded# multiplier#)))
                           (let [divisor# (Math/pow 10.0 (- scale#))
                                 divided# (/ v# divisor#)]
                             (when-not (Double/isFinite divided#)
                               (throw (ArithmeticException. "ROUND scale parameter produces overflow")))
                             (let [rounded# (if (>= divided# 0)
                                              (Math/floor (+ divided# 0.5))
                                              (Math/ceil (- divided# 0.5)))]
                               (* rounded# divisor#))))))))})

(defmethod codegen-call [:round :decimal] [{[^VectorType d-type] :arg-types}]
  (let [^ArrowType$Decimal d-arrow (.getArrowType d-type)]
    {:return-type (st/->type [:decimal (.getPrecision d-arrow) 0 (.getBitWidth d-arrow)])
     :->call-code #(do `(.setScale ^BigDecimal ~@% 0 RoundingMode/HALF_UP))}))

(defmethod codegen-call [:round :decimal :int] [{[^VectorType d-type _] :arg-types :keys [args]}]
  (let [^ArrowType$Decimal d-arrow (.getArrowType d-type)
        precision (.getPrecision d-arrow)
        bit-width (.getBitWidth d-arrow)
        [_ scale-arg] args
        scale-literal (:literal scale-arg)]
    (when-not (integer? scale-literal)
      (throw (err/unsupported ::non-literal-scale "ROUND(DECIMAL, INTEGER) with non-constant scale is not supported. Use ROUND(val::DOUBLE, scale) for dynamic scales.")))

    {:return-type (st/->type [:decimal precision scale-literal bit-width])
     :->call-code (fn [[value scale-code]]
                    `(.setScale ^BigDecimal ~value ~scale-code RoundingMode/HALF_UP))}))

(defn buf->str ^String [^ByteBuffer buf]
  (let [bs (byte-array (.remaining buf))
        pos (.position buf)]
    (.get buf bs)
    (.position buf pos)
    (String. bs)))

(defn str->buf ^ByteBuffer [^String s]
  (-> (.getBytes s StandardCharsets/UTF_8) (ByteBuffer/wrap)))

(defn resolve-value
  "Recursively resolves ValueReader/ValueBox/VectorReader objects and ByteBuffers to Clojure values.
   Used by CAST any_type AS TEXT to convert complex Arrow types to printable Clojure values."
  [v]
  (cond
    (instance? ListValueReader v)
    (let [^ListValueReader lvr v]
      (mapv #(resolve-value (.nth lvr %)) (range (.size lvr))))

    (instance? VectorReader v)
    (resolve-value (.getObject ^VectorReader v 0))

    (instance? ValueBox v)
    (let [^ValueBox vb v
          leg (.getLeg vb)]
      (case leg
        nil nil
        "null" nil
        "i8" (.readByte vb)
        "i16" (.readShort vb)
        "i32" (.readInt vb)
        "i64" (.readLong vb)
        "f32" (.readFloat vb)
        "f64" (.readDouble vb)
        "bool" (.readBoolean vb)
        "utf8" (buf->str (.readBytes vb))
        "uri" (URI/create (buf->str (.readBytes vb)))
        (resolve-value (.readObject vb))))

    (instance? ValueReader v)
    (resolve-value (.readObject ^ValueReader v))

    (instance? ByteBuffer v) (buf->str v)
    (instance? PeriodDuration v) (let [^PeriodDuration pd v] (Interval. (.getPeriod pd) (.getDuration pd)))
    (instance? Map v) (into {} (map (fn [[k val]] [k (resolve-value val)])) v)
    (map? v) (into {} (map (fn [[k val]] [k (resolve-value val)])) v)
    (sequential? v) (mapv resolve-value v)
    (set? v) (into #{} (map resolve-value) v)
    :else v))

(doseq [[col-type parse-sym] [[:i8 `Byte/parseByte]
                              [:i16 `Short/parseShort]
                              [:i32 `Integer/parseInt]
                              [:i64 `Long/parseLong]
                              [:f32 `Float/parseFloat]
                              [:f64 `Double/parseDouble]]
        :let [vec-type (st/->type col-type)]]
  (defmethod codegen-cast [:utf8 col-type] [_]
    {:return-type vec-type, :->call-code #(do `(~parse-sym (buf->str ~@%)))}))

(defmethod codegen-call [:cast :any] [{[source-type] :arg-types, :keys [target-type cast-opts]}]
  (codegen-cast {:source-type source-type
                 :target-type target-type
                 :cast-opts cast-opts}))

(defmethod codegen-expr :struct [{:keys [entries]} opts]
  (let [emitted-vals (->> entries
                          (mapv (fn [[k expr]]
                                  (let [k (symbol k)]
                                    {:k k
                                     :val-box (gensym (str (util/symbol->normal-form-symbol k) "-box"))
                                     :emitted-expr (codegen-expr expr opts)}))))
        map-sym (gensym 'map)]

    {:return-type (VectorType/structOf 
                    (into {}
                          (map (fn [{:keys [k], {:keys [return-type]} :emitted-expr}]
                                 {(str k) return-type}))
                          emitted-vals))

     :batch-bindings (conj (->> emitted-vals
                                (mapv (fn [{:keys [val-box]}]
                                        [val-box `(ValueBox.)])))

                           [(-> map-sym (with-tag Map))
                            (->> emitted-vals
                                 (into {} (map (fn [{:keys [k val-box]}]
                                                 [(str k) val-box]))))])

     :children (mapv :emitted-expr emitted-vals)
     :continue (fn [f]
                 `(do
                    ~@(for [{:keys [val-box], {:keys [continue]} :emitted-expr} emitted-vals]
                        (continue (fn [^VectorType val-type code]
                                    (write-value-code val-type val-box (types/arrow-type->leg (.getArrowType val-type)) code))))

                    ~(f (types/->type [:struct (into {}
                                                 (map (fn [{:keys [k], {:keys [return-type]} :emitted-expr}]
                                                        {(str k) return-type}))
                                                 emitted-vals)]) map-sym)))}))

(defmethod codegen-call [:get_field :struct] [{[^VectorType$Struct struct-type] :arg-types, :keys [field]}]
  (if-let [val-type (.get (.getChildren struct-type) (str field))]
    {:return-type val-type
     :continue-call (fn [f [struct-code]]
                      (continue-read f val-type
                                     (-> `(.get ~struct-code ~(str field))
                                         (with-tag ValueReader))))}

    {:return-type #xt/type :null, :->call-code (constantly nil)}))

(defmethod codegen-call [:get_field :any] [_]
  {:return-type #xt/type :null, :->call-code (constantly nil)})

(defn extract-transit-field
  "Deserializes transit, extracts field (by string or keyword), returns value or nil.
   Handles Throwable->ex-data unwrapping for error columns."
  [obj field-name]
  (let [data (if (instance? Throwable obj)
               (ex-data obj)
               obj)]
    (when (map? data)
      (or (get data field-name)
          (get data (str (symbol field-name)))))))

(defmethod codegen-call [:get_field :transit] [{:keys [field]}]
  {:return-type #xt/type [:? :transit]
   :continue-call (fn [f [transit-code]]
                    (let [val-sym (gensym 'val)]
                      `(if-let [~val-sym (extract-transit-field ~transit-code ~(keyword field))]
                         ~(f #xt/type :transit val-sym)
                         ~(f #xt/type :null nil))))})

(defmethod codegen-call [:== :struct :struct] [{[^VectorType$Struct l-type, ^VectorType$Struct r-type] :arg-types}]
  (let [l-field-types (.getChildren l-type)
        r-field-types (.getChildren r-type)
        fields (set (keys l-field-types))]
    (if-not (= fields (set (keys r-field-types)))
      {:return-type #xt/type :bool, :->call-code (constantly false)}

      (let [inner-calls (->> (for [field fields]
                               (MapEntry/create field
                                                (->> (for [l-val-type (VectorType/.getLegs (get l-field-types field))
                                                           r-val-type (VectorType/.getLegs (get r-field-types field))]
                                                       (MapEntry/create [l-val-type r-val-type]
                                                                        (if (or (= #xt/type :null l-val-type) (= #xt/type :null r-val-type))
                                                                          {:return-type #xt/type :null, :->call-code (constantly nil)}
                                                                          (codegen-call {:f :==, :arg-types [l-val-type r-val-type] }))))
                                                     (into {}))))
                             (into {}))
            l-sym (gensym 'l-struct)
            r-sym (gensym 'r-struct)]

        {:return-type #xt/type [:? :bool]
         :continue-call (fn [f [l-code r-code]]
                          (let [res-sym (gensym 'res)]
                            `(let [~l-sym ~l-code
                                   ~r-sym ~r-code
                                   ~res-sym
                                   ~(->> (for [[field inner-calls] inner-calls]
                                           (continue-read (fn [l-val-type l-val-code]
                                                            (continue-read (fn [r-val-type r-val-code]
                                                                             (let [{:keys [return-type continue-call ->call-code]} (get inner-calls [l-val-type r-val-type])]
                                                                               (if continue-call
                                                                                 (continue-call cont-b3-call [l-val-code r-val-code])
                                                                                 (cont-b3-call return-type (->call-code [l-val-code r-val-code])))))
                                                                           (get r-field-types field)
                                                                           (-> `(.get ~r-sym ~(str field))
                                                                               (with-tag ValueReader))))
                                                          (get l-field-types field)
                                                          (-> `(.get ~l-sym ~(str field))
                                                              (with-tag ValueReader))))
                                         (reduce (fn [l-code r-code]
                                                   `(let [~res-sym ~l-code]
                                                      (if (== -1 ~res-sym)
                                                        -1
                                                        (min ~res-sym ~r-code))))
                                                 1))]
                               (if (zero? ~res-sym)
                                 ~(f #xt/type :null nil)
                                 ~(f #xt/type :bool `(== 1 ~res-sym))))))}))))

(defmethod codegen-call [:=== :struct :struct] [{[^VectorType$Struct l-type, ^VectorType$Struct r-type] :arg-types}]
  (let [l-field-types (.getChildren l-type)
        r-field-types (.getChildren r-type)
        fields (set (keys l-field-types))]
    (if-not (= fields (set (keys r-field-types)))
      {:return-type #xt/type :bool, :->call-code (constantly false)}
      (let [inner-calls (->> (for [field fields]
                               (MapEntry/create field
                                                (->> (for [l-val-type (VectorType/.getLegs (get l-field-types field))
                                                           r-val-type (VectorType/.getLegs (get r-field-types field))]
                                                       (MapEntry/create [l-val-type r-val-type]
                                                                        (codegen-call {:f :===, :arg-types [l-val-type r-val-type]})))
                                                     (into {}))))
                             (into {}))
            l-sym (gensym 'l-struct)
            r-sym (gensym 'r-struct)]

        {:return-type #xt/type :bool
         :continue-call (fn [f [l-code r-code]]
                          (let [res-sym (gensym 'res)]
                            `(let [~l-sym ~l-code
                                   ~r-sym ~r-code
                                   ~res-sym
                                   ~(->> (for [[field inner-calls] inner-calls]
                                           (continue-read (fn [l-val-type l-val-code]
                                                            (continue-read (fn [r-val-type r-val-code]
                                                                             (let [{:keys [return-type continue-call ->call-code]} (get inner-calls [l-val-type r-val-type])]
                                                                               (if continue-call
                                                                                 (continue-call cont-b3-call [l-val-code r-val-code])
                                                                                 (cont-b3-call return-type (->call-code [l-val-code r-val-code])))))
                                                                           (get r-field-types field)
                                                                           (-> `(.get ~r-sym ~(str field))
                                                                               (with-tag ValueReader))))
                                                          (get l-field-types field)
                                                          (-> `(.get ~l-sym ~(str field))
                                                              (with-tag ValueReader))))
                                         (reduce (fn [l-code r-code]
                                                   `(let [~res-sym ~l-code]
                                                      (if (== -1 ~res-sym)
                                                        -1
                                                        (min ~res-sym ~r-code))))
                                                 1))]
                               ~(f #xt/type :bool `(== 1 ~res-sym)))))}))))

(defn -patch [^ValueReader l, ^ValueReader r]
  (if (.isNull r)
    l
    r))

(defmethod codegen-call [:_patch :struct :struct] [{[^VectorType$Struct l-type, ^VectorType$Struct r-type] :arg-types}]
  (let [l-ks (into {} (.getChildren l-type))
        r-ks (into {} (.getChildren r-type))
        flattened-r-types (update-vals r-ks (fn [^VectorType r-field-type]
                                               (set (.getLegs r-field-type))))
        ret-type (VectorType/structOf (into l-ks
                                            (map (fn [[k ^VectorType r-field-type]]
                                                   (let [r-types (get flattened-r-types k)]
                                                     (MapEntry/create k
                                                                      (if-not (contains? r-types #xt/type :null)
                                                                        r-field-type
                                                                        (let [l-field-type (get l-ks k #xt/type :null)]
                                                                          ;; if the r-val is null, we take the l-val
                                                                          (apply types/merge-types l-field-type (disj r-types #xt/type :null))))))))
                                            r-ks))]
    {:return-type ret-type
     :->call-code (fn [[l r]]
                    (let [l-sym (gensym 'l)
                          r-sym (gensym 'r)]
                      `(let [~l-sym ~l, ~r-sym ~r]
                         ~(-> {}
                              (into (map (fn [k]
                                           (let [k-str (str k)]
                                             [k-str `(get ~l-sym ~k-str)])))
                                    (keys l-ks))
                              (into (map (fn [k]
                                           (let [k-str (str k)]
                                             [k-str
                                              (if (and (contains? l-ks k)
                                                       (get-in flattened-r-types [k #xt/type :null]))
                                                `(-patch (get ~l-sym ~k-str) (get ~r-sym ~k-str))
                                                `(get ~r-sym ~k-str))])))
                                    (keys r-ks))))))}))

(defmethod codegen-call [:_patch :null :struct] [{[_ ^VectorType$Struct r-type] :arg-types}]
  {:return-type r-type
   :->call-code (fn [[_ r]] r)})

(defn- codegen-cast-list-elements [^VectorType source-type ^VectorType target-type cast-opts]
  (let [src-el-type (types/unnest-type source-type)
        tgt-el-type (types/unnest-type target-type)
        box-sym (gensym 'box)
        el-sym (gensym 'el)
        !ret-types (volatile! [])
        read-code (continue-read (fn [^VectorType leg-type code]
                                   (if (= #xt/type :null leg-type)
                                     (do (vswap! !ret-types conj #xt/type :null)
                                         `(do ~code (.writeNull ~box-sym) ~box-sym))
                                     (let [{:keys [^VectorType return-type ->call-code]}
                                           (codegen-cast {:source-type leg-type, :target-type tgt-el-type, :cast-opts cast-opts})]
                                       (vswap! !ret-types conj return-type)
                                       `(do
                                          ~(write-value-code return-type box-sym
                                                             (types/arrow-type->leg (.getArrowType return-type))
                                                             (->call-code [code]))
                                          ~box-sym))))
                                 src-el-type el-sym)
        ret-type (types/->type [:list (apply types/merge-types @!ret-types)])]
    {:return-type ret-type
     :->call-code (fn [[code]]
                    (let [list-sym (with-meta (gensym 'list) {:tag `ListValueReader})
                          el-sym (with-meta el-sym {:tag `ValueReader})]
                      `(let [~list-sym ~code
                             ~box-sym (ValueBox.)]
                         (reify ListValueReader
                           (~'size [_#] (.size ~list-sym))
                           (~'nth [_# idx#]
                            (let [~el-sym (.nth ~list-sym idx#)]
                              ~read-code))))))}))

(defn pg-array-text->list-reader ^ListValueReader [^String text]
  (let [text (str/trim text)
        _ (when-not (and (str/starts-with? text "{") (str/ends-with? text "}"))
            (throw (err/incorrect ::malformed-array-literal (format "Malformed array literal: '%s'" text))))
        _ (when (str/starts-with? (str/triml (subs text 1)) "{")
            (throw (err/unsupported ::multi-dimensional-array-literal "Multi-dimensional array literals aren't supported")))
        els (vec (PgTypes/parsePgArray text))
        box (ValueBox.)]
    (reify ListValueReader
      (size [_] (count els))
      (nth [_ idx]
        (if-some [^String el (nth els idx)]
          (.writeBytes box "utf8" (str->buf el))
          (.writeNull box))
        box))))

(defmethod codegen-cast [:utf8 :list] [{:keys [target-type cast-opts]}]
  (let [text-list-type (types/->type [:list (types/merge-types #xt/type :utf8 #xt/type :null)])
        {:keys [return-type ->call-code]} (codegen-cast-list-elements text-list-type target-type cast-opts)]
    {:return-type return-type
     :->call-code (fn [[code]]
                    (->call-code [`(pg-array-text->list-reader (buf->str ~code))]))}))

(defmethod codegen-cast [:list :list] [{:keys [^VectorType source-type, ^VectorType target-type cast-opts]}]
  (let [[_ source-el-type] (types/vec-type->col-type source-type)
        [_ target-el-type] (types/vec-type->col-type target-type)]
    (cond
      (and (= source-type target-type) (empty? cast-opts)) {:return-type target-type, :->call-code first}

      (not (types/union? target-el-type)) (codegen-cast-list-elements source-type target-type cast-opts)

      (types/union? source-el-type)
      (let [target-types ^List (vec (second target-el-type))
            type-id-mapping (->> (second source-el-type)
                                 (mapv (fn [source-type]
                                         (.indexOf target-types source-type))))]
        {:return-type target-type
         :->call-code (fn [[code]]
                        `(RemappedTypeIdReader. ~code (byte-array ~type-id-mapping)))})

      :else
      (let [type-id (.indexOf ^List (vec (second target-el-type)) source-el-type)]
        {:return-type target-type
         :->call-code (fn [[code]]
                        `(MonoToPolyReader. ~code ~type-id 0))}))))

(defmethod codegen-expr :list [{:keys [elements]} opts]
  (let [emitted-els (->> elements
                         (into [] (map-indexed (fn [idx el]
                                                 {:idx idx
                                                  :el-box (gensym (str "el" idx))
                                                  :emitted-el (codegen-expr el opts)}))))

        el-type (apply types/merge-types (map (comp :return-type :emitted-el) emitted-els))
        return-type (types/->type [:list el-type])]

    {:return-type return-type
     :children (mapv :emitted-el emitted-els)

     :batch-bindings (->> emitted-els
                          (mapv (fn [{:keys [el-box]}]
                                  [el-box `(ValueBox.)])))
     :continue (fn [f]
                 (f return-type
                    `(reify ListValueReader
                       (~'size [_#] ~(count emitted-els))

                       (~'nth [_# idx#]
                        (case idx#
                          ~@(->> emitted-els
                                 (sequence (comp (map-indexed (fn [idx {:keys [el-box], {:keys [continue]} :emitted-el}]
                                                                [idx (continue (fn [^VectorType return-type code]
                                                                                 (let [leg (types/arrow-type->leg (.getArrowType return-type))]
                                                                                   `(do
                                                                                      ~(write-value-code return-type el-box leg code)
                                                                                      ~el-box))))]))
                                                 cat))))))))}))

(defmethod codegen-expr :set [expr opts]
  (let [{list-type :return-type, continue-list :continue, :as emitted-expr} (codegen-expr (assoc expr :op :list) opts)
        el-type (first (.getChildren (types/->field list-type)))
        return-type (types/->type [:set el-type])]
    (-> emitted-expr
        (assoc :return-type return-type
               :continue (fn [f]
                           (continue-list (fn [_list-type code]
                                            (f return-type code))))))))

(defmethod codegen-call [:nth :list :int] [{[^VectorType list-type _n-type] :arg-types}]
  (let [list-el-vec-type (types/unnest-type list-type)
        return-type (types/merge-types list-el-vec-type #xt/type :null)]
    {:return-type return-type
     :continue-call (fn [f [list-code n-code]]
                      (let [list-sym (gensym 'list)
                            n-sym (gensym 'n)]
                        `(let [~list-sym ~list-code
                               ~n-sym ~n-code]
                           (if (and (>= ~n-sym 0) (< ~n-sym (.size ~list-sym)))
                             (do
                               ~(continue-read f list-el-vec-type `(.nth ~list-sym ~n-sym)))
                             ~(f #xt/type :null nil)))))}))

(defmethod codegen-call [:nth :any :int] [_]
  {:return-type #xt/type :null, :->call-code (constantly nil)})

(defmethod codegen-call [:cardinality :list] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(.size ~@%))})

(defmethod codegen-call [:length :utf8] [expr]
  (codegen-call (assoc expr :f :character_length)))

(defmethod codegen-call [:length :varbinary] [expr]
  (codegen-call (assoc expr :f :octet_length)))

(defmethod codegen-call [:length :list] [expr]
  (codegen-call (assoc expr :f :cardinality)))

(defmethod codegen-call [:length :set] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(.size ~@%))})

(defn count-non-empty [m]
  (loop [n 0, xs (vals m)]
    (if (seq xs)
      (if (.isNull ^ValueReader (first xs))
        (recur n (rest xs))
        (recur (inc n) (rest xs)))
      n)))

(defmethod codegen-call [:length :struct] [_]
  {:return-type #xt/type :i32
   :->call-code #(do `(count-non-empty ~@%))})

(defmethod codegen-call [:array_upper :list :i64] [_]
  {:return-type #xt/type :i32
   :->call-code (fn [[arr dim]]
                  `(do
                     (when-not (= ~dim 1)
                       (throw (err/unsupported :xtdb.expression/array-dimension-error
                                               "Unsupported: ARRAY_UPPER for dimension != 1"
                                               {:dim ~dim})))

                     (.size ~arr)))})

(defmethod codegen-call [:array_lower :list :i64] [_]
  {:return-type #xt/type :i32
   :->call-code (fn [[_arr dim]]
                  `(do
                     (when-not (= ~dim 1)
                       (throw (err/unsupported :xtdb.expression/array-dimension-error
                                               "Unsupported: ARRAY_LOWER for dimension != 1"
                                               {:dim ~dim})))
                     (int 1)))})

(defmethod codegen-call [:array_length :list :i64] [_]
  {:return-type #xt/type :i32
   :->call-code (fn [[arr dim]]
                  `(do
                     (when-not (= ~dim 1)
                       (throw (err/unsupported :xtdb.expression/array-dimension-error
                                               "Unsupported: ARRAY_LENGTH for dimension != 1"
                                               {:dim ~dim})))
                     (.size ~arr)))})

(defn trim-array-view ^xtdb.arrow.ListValueReader [^long trimmed-value-count ^ListValueReader lst]
  (reify ListValueReader
    (size [_] trimmed-value-count)
    (nth [_ idx] (.nth lst idx))))

(defmethod codegen-call [:trim_array :list :int] [{[^VectorType list-type _n-type] :arg-types}]
  {:return-type list-type
   :continue-call (fn [f [list-code n-code]]
                    (let [list-sym (gensym 'list)
                          n-sym (gensym 'n)]
                      `(let [~list-sym ~list-code
                             ~n-sym (- (.size ~list-sym) ~n-code)]
                         (if (neg? ~n-sym)
                           (throw (err/incorrect :xtdb.expression/array-element-error
                                                 "Data exception - array element error."
                                                 {:nlen ~n-sym}))
                           ~(f list-type (-> `(trim-array-view ~n-sym ~list-sym)
                                             (with-tag ListValueReader)))))))})

(defmethod codegen-call [:== :list :list] [{[^VectorType$Listy l-type ^VectorType$Listy r-type] :arg-types}]
  (let [l-el-type (.getElType l-type)
        r-el-type (.getElType r-type)
        n-sym (gensym 'n)
        len-sym (gensym 'len)
        res-sym (gensym 'res)
        inner-calls (->> (for [l-el-type (.getLegs l-el-type)
                               r-el-type (.getLegs r-el-type)]
                           (MapEntry/create [l-el-type r-el-type]
                                            (if (or (= #xt/type :null l-el-type) (= #xt/type :null r-el-type))
                                              {:return-type #xt/type :null, :->call-code (constantly nil)}
                                              (codegen-call {:f :==, :arg-types [l-el-type r-el-type]}))))
                         (into {}))]

    {:return-type #xt/type [:? :bool]
     :children (vals inner-calls)
     :continue-call (fn continue-list= [f [l-code r-code]]
                      (let [l-sym (gensym 'l), r-sym (gensym 'r)]
                        ;; this is essentially `(every? = ...)` but with 3VL
                        `(let [~l-sym ~l-code, ~r-sym ~r-code
                               ~(-> res-sym (with-tag 'long))
                               (let [~len-sym (.size ~l-sym)]
                                 (if-not (= ~len-sym (.size ~r-sym))
                                   -1
                                   (loop [~n-sym 0, ~res-sym 1]
                                     (cond
                                       (>= ~n-sym ~len-sym) ~res-sym
                                       (== -1 ~res-sym) -1
                                       :else (recur (inc ~n-sym)
                                                    (min ~res-sym
                                                         (do
                                                           ~(continue-read
                                                             (fn cont-l [l-el-type l-el-code]
                                                               `(do
                                                                  ~(continue-read (fn cont-r [r-el-type r-el-code]
                                                                                    (let [{:keys [return-type continue-call ->call-code]} (get inner-calls [l-el-type r-el-type])]
                                                                                      (if continue-call
                                                                                        (continue-call cont-b3-call [l-el-code r-el-code])
                                                                                        (cont-b3-call return-type (->call-code [l-el-code r-el-code])))))
                                                                                  r-el-type
                                                                                  `(.nth ~r-sym ~n-sym))))
                                                             l-el-type
                                                             `(.nth ~l-sym ~n-sym)))))))))]
                           (if (zero? ~res-sym)
                             ~(f #xt/type :null nil)
                             ~(f #xt/type :bool `(== 1 ~res-sym))))))}))

(defmethod codegen-call [:=== :list :list] [{[^VectorType$Listy l-type ^VectorType$Listy r-type] :arg-types}]
  (let [l-el-type (.getElType l-type)
        r-el-type (.getElType r-type)
        n-sym (gensym 'n)
        len-sym (gensym 'len)
        res-sym (gensym 'res)
        inner-calls (->> (for [l-el-type (.getLegs l-el-type)
                               r-el-type (.getLegs r-el-type)]
                           (MapEntry/create [l-el-type r-el-type]
                                            (codegen-call {:f :===, :arg-types [l-el-type r-el-type]})))
                         (into {}))]

    {:return-type #xt/type :bool
     :children (vals inner-calls)
     :continue-call (fn continue-list= [f [l-code r-code]]
                      (let [l-sym (gensym 'l), r-sym (gensym 'r)]
                        (f #xt/type :bool
                           `(let [~l-sym ~l-code, ~r-sym ~r-code
                                  ~len-sym (.size ~l-sym)]
                              (if-not (= ~len-sym (.size ~r-sym))
                                false
                                (loop [~n-sym 0]
                                  (cond
                                    (>= ~n-sym ~len-sym) true
                                    :else (let [~res-sym ~(continue-read
                                                           (fn cont-l [l-el-type l-el-code]
                                                             `(do
                                                                ~(continue-read (fn cont-r [r-el-type r-el-code]
                                                                                  (let [{:keys [return-type continue-call ->call-code]} (get inner-calls [l-el-type r-el-type])]
                                                                                    (if continue-call
                                                                                      (continue-call cont-b3-call [l-el-code r-el-code])
                                                                                      (cont-b3-call return-type (->call-code [l-el-code r-el-code])))))
                                                                                r-el-type
                                                                                `(.nth ~r-sym ~n-sym))))
                                                           l-el-type
                                                           `(.nth ~l-sym ~n-sym))]
                                            (if (< ~res-sym 1)
                                              false
                                              (recur (inc ~n-sym)))))))))))}))

(defn series [^long start, ^long end, ^long step, inclusive?]
  (let [box (ValueBox.)
        end (long (if inclusive? (+ end (Long/signum step)) end))
        size (Math/toIntExact (Math/max 0 (Math/ceilDiv (Math/subtractExact end start) step)))]
    (reify ListValueReader
      (size [_] size)

      (nth [_ idx]
        (doto box
          (.writeLong (+ start (* step idx))))))))

(defn delegate-exclusive-default
  "Delegates a 3-arg codegen-call to its 4-arg variant, defaulting inclusive? to false."
  [expr]
  (let [{:keys [->call-code] :as result} (codegen-call (update expr :arg-types conj (types/->type :bool)))]
    (assoc result :->call-code (fn [args] (->call-code (conj (vec args) false))))))

(defmethod codegen-call [:generate_series :int :int :int] [expr]
  (delegate-exclusive-default expr))

(defmethod codegen-call [:generate_series :int :int :int :bool] [_]
  {:return-type #xt/type [:list :i64]
   :->call-code (fn [[start end step inclusive?]]
                  `(series (long ~start) (long ~end) (long ~step) (boolean ~inclusive?)))})

(defmethod codegen-call [:== :set :set] [_]
  (throw (UnsupportedOperationException. "TODO: `==` on sets")))

(def out-vec-sym (gensym 'out_vec))

(defn batch-bindings [emitted-expr]
  (letfn [(child-seq [{:keys [children] :as expr}]
            (-> (into [] (mapcat child-seq) children)
                (conj expr)))]
    (->> (for [{:keys [batch-bindings]} (child-seq emitted-expr)
               batch-binding batch-bindings]
           batch-binding)
         (sequence (comp (distinct) cat)))))

(defn write-value-out-code [^VectorType return-type]
  (if (instance? VectorType$Poly return-type)
    (let [leg-syms (->> (.getLegs return-type)
                        (into {} (map (juxt identity (fn [_] [(gensym 'out-leg) (gensym 'out-writer)])))))]
      {:writer-bindings (into []
                              (mapcat (fn [[^VectorType$Mono vec-type [leg-sym writer-sym]]]
                                        [leg-sym `(.legFor ~(-> out-vec-sym (with-tag DenseUnionVector))
                                                           ~(types/arrow-type->leg (.getArrowType vec-type)))
                                         writer-sym `(.getVector ~leg-sym)]))
                              leg-syms)

       :write-value-out! (fn [vec-type code]
                           (let [[leg-sym writer-sym] (get leg-syms vec-type)]
                             `(do
                                ~(write-value-code vec-type writer-sym code)
                                (.endLeg ~leg-sym))))})

    {:write-value-out! (fn [value-type code]
                         (write-value-code value-type out-vec-sym code))}))

(defn wrap-zone-id-cache-buster [f]
  (fn [expr opts]
    (f expr (assoc opts :zone-id *default-tz*))))

(defn arithmetic-ex->anomaly [^Throwable cause]
  (let [message (ex-message cause)]
    (cond
      (and message (str/index-of message "/ by zero"))
      (err/incorrect ::division-by-zero "data exception - division by zero" {::err/cause cause})

      (and message (str/index-of message "overflow"))
      (err/incorrect ::overflow-error "data exception - overflow error" {::err/cause cause})

      :else
      (err/incorrect ::unknown-arithmetic-error "data exception - arithmetic exception" {::err/cause cause}))))

(defn- emit-row-expr [expr opts]
  (let [expr (prepare-expr expr)
        emitted-expr (codegen-expr expr opts)]
    (assert (:return-type emitted-expr) (pr-str expr))
    emitted-expr))

(def ^:private emit-projection
  "NOTE: we macroexpand inside the memoize on the assumption that
   everything outside yields the same result on the pre-expanded expr - this
   assumption wouldn't hold if macroexpansion created new variable exprs, for example.
   macroexpansion is non-deterministic (gensym), so busts the memo cache."
  (-> (fn [expr opts]
        (let [{:keys [return-type continue] :as emitted-expr} (emit-row-expr expr opts)
              {:keys [writer-bindings write-value-out!]} (write-value-out-code return-type)]
          {:!projection-fn (delay
                             (-> `(fn [~(-> rel-sym (with-tag RelationReader))
                                       ~(-> schema-sym (with-tag IPersistentMap))
                                       ~(-> args-sym (with-tag RelationReader))
                                       ~(-> out-vec-sym (with-tag Vector))]
                                    (let [~@(batch-bindings emitted-expr)
                                          ~@writer-bindings
                                          row-count# (.getRowCount ~rel-sym)]
                                      (dotimes [~idx-sym row-count#]
                                        ~(continue (fn [t c]
                                                     (write-value-out! t c))))))
                                 #_(doto clojure.pprint/pprint) ; <<no-commit>>
                                 #_(->> (binding [*print-meta* true]))
                                 eval))

           :return-type return-type}))
      (util/lru-memoize) ; <<no-commit>>
      wrap-zone-id-cache-buster))

(def ^:private emit-selection
  (-> (fn [expr opts]
        (let [{:keys [continue] :as emitted-expr} (emit-row-expr expr opts)
              row-count-sym (gensym 'row_count)
              words-sym (gensym 'words)
              word-sym (gensym 'word)]
          {:!selection-fn (delay
                            (-> `(fn [~(-> rel-sym (with-tag RelationReader))
                                      ~(-> schema-sym (with-tag IPersistentMap))
                                      ~(-> args-sym (with-tag RelationReader))]
                                   (let [~@(batch-bindings emitted-expr)
                                         ~row-count-sym (.getRowCount ~rel-sym)
                                         ~words-sym (long-array (unsigned-bit-shift-right (+ ~row-count-sym 63) 6))]
                                     ;; the loop carries the current 64-row word of the mask: row idx is bit (idx & 63) of word (idx >>> 6).
                                     ;; A word is stored once its last row has been stepped, and the next starts from zero;
                                     ;; a partial last word is stored after the loop, unless nothing in it is set.
                                     (loop [~idx-sym 0, ~word-sym 0]
                                       (if (< ~idx-sym ~row-count-sym)
                                         (recur (inc ~idx-sym)
                                                (long ~(continue (fn [_ selected?]
                                                                   `(let [word# (if ~selected?
                                                                                  (bit-or ~word-sym (bit-shift-left 1 (bit-and ~idx-sym 63)))
                                                                                  ~word-sym)]
                                                                      (if (== 63 (bit-and ~idx-sym 63))
                                                                        (do
                                                                          (aset ~words-sym (unsigned-bit-shift-right ~idx-sym 6) word#)
                                                                          0)
                                                                        word#))))))
                                         (do
                                           (when-not (zero? ~word-sym)
                                             (aset ~words-sym (dec (alength ~words-sym)) ~word-sym))
                                           ~words-sym)))))
                                eval))}))
      (util/lru-memoize)
      wrap-zone-id-cache-buster))

(defmacro rethrowing-anomalies
  "Converts a raw Java exception thrown while forcing a generated function's compilation into an
   `xtdb.error` anomaly - shared by every call site that `eval`s codegen output (expression.clj,
   expression/list.clj)."
  [& body]
  `(try
     ~@body
     (catch ArithmeticException e#
       (throw (arithmetic-ex->anomaly e#)))
     (catch NumberFormatException e#
       (throw (err/incorrect :xtdb.expression/number-format-error (ex-message e#) {::err/cause e#})))
     (catch ClassCastException e#
       (throw (err/incorrect :xtdb.expression/class-cast-exception (ex-message e#) {::err/cause e#})))
     (catch IllegalArgumentException e#
       (throw (err/incorrect :xtdb.expression/illegal-argument-exception (ex-message e#) {::err/cause e#})))
     (catch Compiler$CompilerException e#
       (throw (err/unsupported :xtdb.expression/compile-failed (ex-message e#) {::err/cause e#})))))

(defn ->param-types [^RelationReader args]
  (->> (.getCols args)
       (into {} (map (fn [[^String col-name ^VectorReader col]]
                       (MapEntry/create (symbol col-name) (.getType col)))))))

(defn- ->var-syms [expr]
  (->> (walk/expr-seq expr)
       (into #{} (keep (fn [{:keys [op variable]}]
                         (when (= op :variable) variable))))))

(defn- ->var-types [var-syms ^RelationReader in-rel]
  (->> var-syms
       (into {} (keep (fn [var-sym]
                        (when-let [iv (.vectorForOrNull in-rel (str var-sym))]
                          (MapEntry/create var-sym (.getType iv))))))))

(defn- ->emit-cache ^Cache []
  (-> (Caffeine/newBuilder)
      (.maximumSize 16)
      (.build)))

(defn- emit-for-batch [^Cache emit-cache emit expr var-syms param-types in-rel]
  (.get emit-cache {:var-types (->var-types var-syms in-rel)
                    :param-types param-types
                    :zone-id *default-tz*}
        (fn [{:keys [var-types param-types]}]
          (emit expr {:param-types param-types, :var-types var-types}))))

(defn ->expression-projection-spec ^ProjectionSpec$Factory [expr {:keys [var-types param-types]}]
  (let [;; HACK - this runs the analyser (we discard the emission) to get the widest possible out-type.
        widest-out-type (-> (emit-projection expr {:param-types param-types
                                                   :var-types var-types})
                            :return-type)
        var-syms (->var-syms expr)
        emit-cache (->emit-cache)]

    (reify ProjectionSpec$Factory
      (getType [_] widest-out-type)

      (open [_ al schema args]
        (let [param-types (->param-types args)]
          (reify ProjectionSpec
            (project [_ in-rel]
              (let [{:keys [^VectorType return-type !projection-fn]} (emit-for-batch emit-cache emit-projection expr var-syms param-types in-rel)]
                (util/with-close-on-catch [out-vec (Vector/open al return-type)]
                  (.ensureCapacity out-vec (.getRowCount in-rel))
                  (rethrowing-anomalies
                    (@!projection-fn in-rel schema args out-vec))

                  out-vec)))

            (close [_])))))))

(defn- ->predicate-expr [expr]
  {:op :call, :f :boolean, :args [expr]})

(defn- ->generated-selection-spec ^SelectionSpec$Factory [expr {:keys [var-types param-types]}]
  (let [expr (->predicate-expr expr)
        var-syms (->var-syms expr)
        emit-cache (->emit-cache)]
    ;; analysed here as well as per batch, so that an expression the EE can't compile throws when the spec is built
    (emit-selection expr {:param-types param-types
                          :var-types var-types})

    (reify SelectionSpec$Factory
      (open [_ _al schema args]
        (let [param-types (->param-types args)]
          (letfn [(select-all ^VectorIndirection$Mask [^RelationReader in-rel]
                    (let [{:keys [!selection-fn]} (emit-for-batch emit-cache emit-selection expr var-syms param-types in-rel)]
                      (VectorIndirection$Mask/ofWords (rethrowing-anomalies
                                                        (@!selection-fn in-rel schema args))
                                                      (.getRowCount in-rel))))]
            (reify SelectionSpec
              (select [_ in-rel mask]
                (let [selected (.getCardinality mask)]
                  (cond
                    (zero? selected) mask
                    (== selected (.getRowCount in-rel)) (select-all in-rel)
                    :else (.andThen mask (select-all (.select in-rel (.toSelection mask)))))))

              (close [_]))))))))

(def ^:private kernel-cmp-ops
  {:< CmpOp/LT, :<= CmpOp/LTE, :> CmpOp/GT, :>= CmpOp/GTE, :== CmpOp/EQ, :<> CmpOp/NEQ})

(def ^:private mirrored-cmp-ops
  {:< :>, :<= :>=, :> :<, :>= :<=, :== :==, :<> :<>})

(defn- ->kernel-operand [f {:keys [op literal param]}]
  (case op
    :literal (cond
               (nil? literal) ScalarPredicate$Literal$Null/INSTANCE
               (instance? Long literal) (ScalarPredicate$Literal$Int64. (long literal))
               (instance? Double literal) (ScalarPredicate$Literal$Float64. (double literal))
               (instance? LocalDate literal) (ScalarPredicate$Literal$Date. literal)
               (not (#{:== :<>} f)) nil
               (string? literal) (ScalarPredicate$Literal$Bytes. (.getBytes ^String literal StandardCharsets/UTF_8))
               (bytes? literal) (ScalarPredicate$Literal$Bytes. literal))
    :param (ScalarPredicate$Param. (str param))
    nil))

(defn- ->kernel-compare [f [l r] negated?]
  (letfn [(leaf [{:keys [op variable]} operand-expr f]
            (when (= :variable op)
              (when-let [operand (->kernel-operand f operand-expr)]
                (ScalarPredicate$Compare. (str variable) (kernel-cmp-ops f) operand (boolean negated?)))))]
    (or (leaf l r f)
        (leaf r l (mirrored-cmp-ops f)))))

(defn- ->scalar-predicate ^ScalarPredicate [expr]
  (letfn [(->pred [{:keys [op f args]} negated?]
            (when (= :call op)
              (case f
                :not (when (= 1 (count args))
                       (->pred (first args) (not negated?)))

                (:and :or) (when-let [children (reduce (fn [acc arg]
                                                         (if-let [child (->pred arg negated?)]
                                                           (conj acc child)
                                                           (reduced nil)))
                                                       []
                                                       args)]
                             (if (= negated? (= f :or))
                               (ScalarPredicate$And. children)
                               (ScalarPredicate$Or. children)))

                (when (and (contains? kernel-cmp-ops f) (= 2 (count args)))
                  (->kernel-compare f args negated?)))))]
    (->pred (prepare-expr expr) false)))

(defn ->expression-selection-spec ^SelectionSpec$Factory [expr input-types]
  (let [generated (->generated-selection-spec expr input-types)]
    (if-let [pred (->scalar-predicate expr)]
      (ScalarPredicateSelection. pred generated)
      generated)))
