(ns xtdb.util
  (:refer-clojure :exclude [with-open])
  (:require [clojure.java.io :as io]
            [clojure.java.shell :as sh]
            [clojure.pprint :as pp]
            [clojure.spec.alpha :as s]
            [clojure.string :as str]
            [clojure.tools.logging :as log]
            [clojure.walk :as walk]
            [integrant.core :as ig]
            [xtdb.serde.types :as st])
  (:import [clojure.lang Keyword MapEntry Symbol]
           io.netty.util.internal.PlatformDependent
           (java.io File IOException Writer)
           java.lang.AutoCloseable
           (java.net MalformedURLException URI URL)
           java.nio.ByteBuffer
           (java.nio.channels ClosedByInterruptException ClosedByInterruptException FileChannel FileChannel$MapMode)
           (java.nio.file CopyOption FileVisitResult Files LinkOption OpenOption Path Paths SimpleFileVisitor StandardCopyOption StandardOpenOption)
           java.nio.file.attribute.FileAttribute
           (java.util Collection Collections LinkedHashMap Map Set UUID WeakHashMap)
           (java.util.concurrent ExecutionException Executors ThreadFactory)
           (org.apache.arrow.memory BufferAllocator)
           (org.apache.arrow.vector.types.pojo Field Schema)
           (xtdb Bytes TaggedValue)
           (xtdb.arrow VectorType)
           (xtdb.log.proto TemporalMetadata TemporalMetadata$Builder)
           (xtdb.util Iid NormalForm XtdbVersion)))

(set! *unchecked-math* :warn-on-boxed)

(defn maybe-update [m k f & args]
  (if (contains? m k)
    (apply update m k f args)
    m))

(defn ->clj
  "Recursively converts Java collections to Clojure collections."
  [v]
  (walk/prewalk (fn [v]
                  (cond
                    (and (instance? Map v) (not (map? v)))
                    (into {} v)

                    (instance? Set v) (set v)

                    (instance? Collection v) (vec v)

                    (instance? TaggedValue v)
                    (TaggedValue. (.getTag ^TaggedValue v) (->clj (.getValue ^TaggedValue v)))

                    (instance? Schema v)
                    (->> (.getFields ^Schema v)
                         (into {} (map (juxt Field/.getName st/render-field-type))))

                    (instance? Field v) (st/render-field v)

                    :else v))
                v))

(defmethod pp/simple-dispatch TaggedValue [^TaggedValue tv]
  (print "#xt/tagged ")
  (pp/write-out [(.getTag tv) (->clj (.getValue tv))]))

(defmethod print-method Bytes [^Bytes b, ^Writer w]
  (print-method (.getBytes b) w))

(defmethod print-dup Bytes [^Bytes b, ^Writer w]
  (print-dup (.getBytes b) w))

(defn close [c]
  (letfn [(close-all [closables]
            (let [{:keys [toplevel-ex]}
                  (reduce (fn [{:keys [^Throwable toplevel-ex] :as res} closable]
                            (try
                              (close closable)
                              res
                              (catch Throwable t
                                (if toplevel-ex
                                  (do (.addSuppressed toplevel-ex t) res)
                                  {:toplevel-ex t}))))
                          {:toplevel-ex nil}
                          closables)]
              (when toplevel-ex
                (throw toplevel-ex))))]
    (cond
      (nil? c) nil
      (instance? AutoCloseable c) (.close ^AutoCloseable c)
      (instance? Map c) (close-all (.values ^Map c))
      (seqable? c) (close-all c)
      :else (throw (ClassCastException. (format "could not close '%s'" (.getName (class c))))))))

(defn try-close [c]
  (cond
    (nil? c) nil
    (instance? AutoCloseable c) (try
                                  (.close ^AutoCloseable c)
                                  (catch Throwable e
                                    (log/warn e "could not close")))
    (instance? Map c) (recur (.values ^Map c))
    (seqable? c) (run! try-close c)
    :else (throw (ClassCastException. (format "could not close '%s'" (.getName (class c)))))))

(defmacro rethrowing-cause {:style/indent 0} [form]
  `(try
     ~form
     (catch ExecutionException e#
       (throw (.getCause e#)))))

(defmacro with-open
  "Like `clojure.core/with-open` except closes sequences of things, and stores close exceptions
  as suppressed exceptions on the original exception so as not to mask the original exception"
  [bindings & body]
  (assert (zero? ^long (mod (count bindings) 2)))

  (if-let [[binding expr & more-bindings] bindings]
    `(let [obj# ~expr
           ~binding obj#]
       (let [res# (try
                   (with-open ~more-bindings ~@body)
                   (catch Throwable t#
                     (try
                       (close obj#)
                       (catch Throwable s#
                         (.addSuppressed t# s#)))
                     (throw t#)))]
         (close obj#)
         res#))

    `(do ~@body)))

(defmacro with-close-on-catch
  "Like `with-open` but doesn't close the resources if the body completes successfully.

  Used where you're opening multiple resources and want to ensure earlier ones are closed if initialising later ones fails."
  [bindings & body]
  (assert (zero? ^long (mod (count bindings) 2)))

  (if-let [[binding expr & more-bindings] bindings]
    `(let [~binding ~expr]
       (try
         (with-close-on-catch ~more-bindings ~@body)
         (catch Throwable t#
           (try
             (close ~binding)
             (catch Throwable s#
               (.addSuppressed t# s#)))
           (throw t#))))

    `(do ~@body)))

(defn safe-mapv [f coll]
  (loop [!res (transient [])
         coll coll]
    (if-let [[x & xs] (seq coll)]
      (recur (try
               (conj! !res (f x))
               (catch Throwable t
                 (run! close (rseq (persistent! !res)))
                 (throw t)))
             xs)
      (persistent! !res))))

(defn safe-update-vals
  "Like `update-vals`, but closes the values already built if `f` throws."
  [m f]
  (persistent!
   (reduce-kv (fn [acc k v]
                (try
                  (assoc! acc k (f v))
                  (catch Throwable t
                    (try
                      (close (persistent! acc))
                      (catch Throwable s
                        (.addSuppressed t s)))
                    (throw t))))
              (transient {})
              m)))

(defn uuid->bytes ^bytes [^UUID uuid]
  (let [bb (doto (ByteBuffer/allocate 16)
             (.putLong (.getMostSignificantBits uuid))
             (.putLong (.getLeastSignificantBits uuid)))]
    (.array bb)))

(defn uuid->byte-buffer ^ByteBuffer [^UUID uuid]
  (let [bb (doto (ByteBuffer/allocate 16)
             (.putLong (.getMostSignificantBits uuid))
             (.putLong (.getLeastSignificantBits uuid)))]
    (.position bb 0)
    bb))

(defn byte-buffer->uuid [^ByteBuffer bb]
  (UUID. (.getLong bb 0) (.getLong bb Long/BYTES)))

(defn byte-buffer->byte-array ^bytes [^ByteBuffer bb]
  (let [ba (byte-array (.remaining bb))]
    (.get bb ba)
    (.flip bb)
    ba))

(defn ->iid ^bytes [eid]
  (Iid/getAsIid eid))

;; `int?` rather than `integer?`: `Iid/getAsIid` throws on BigInt and BigInteger.
(def valid-iid? (some-fn uuid? string? keyword? uri? int?))

(defn ->lex-hex-string
  "Turn a long into a lexicographically-sortable hex string by prepending the length"
  [^long l]

  (let [s (format "%x" l)]
    (format "%x%s" (dec (count s)) s)))

(defn ->lex-dec-string
  "Turn a long into a lexicographically-sortable decimal string by prepending the length"
  [^long l]

  (let [s (str l)]
    (str (dec (count s)) s)))

;;; Common specs

(defn ->path ^Path [path-ish]
  (cond
    (instance? Path path-ish) path-ish
    (instance? File path-ish) (.toPath ^File path-ish)
    (uri? path-ish) (Paths/get ^URI path-ish)
    (instance? URL path-ish) (->path (.toURI ^URL path-ish))
    (string? path-ish) (let [uri (URI. path-ish)]
                         (if (.getScheme uri)
                           (Paths/get uri)
                           (Paths/get path-ish (make-array String 0))))
    :else ::s/invalid))

(s/def ::path
  (s/and (s/conformer ->path) #(instance? Path %)))

(defn ->url [url-ish]
  (try
    (io/as-url url-ish)
    (catch MalformedURLException _
      (.toURL (.toUri (->path url-ish))))))

(s/def ::url
  (s/and (s/conformer ->url) #(instance? URL %)))

(defn component [node k]
  (some-> (:system node) (ig/find-derived k) first val))

(defn node-base ^xtdb.NodeBase [node]
  (component node :xtdb/base))

;;; IO

(defn enum->kw [^Enum enum-value]
  (-> (.name enum-value)
      (str/lower-case)
      (str/replace #"_" "-")
      keyword))

(def standard-open-options
  (->> (StandardOpenOption/values)
       (into {} (map (juxt enum->kw identity)))))

(def write-truncate-open-opts #{:create :write :truncate-existing})

(defn ->file-channel
  (^java.nio.channels.FileChannel [^Path path]
   (->file-channel path #{:read}))
  (^java.nio.channels.FileChannel [^Path path open-opts]
   (FileChannel/open path (into-array OpenOption (map #(standard-open-options % %) open-opts)))))

(defn ->mmap-path
  (^java.nio.MappedByteBuffer [^Path path]
   (->mmap-path path FileChannel$MapMode/READ_ONLY))

  (^java.nio.MappedByteBuffer [^Path path ^FileChannel$MapMode map-mode]
   (try
     (with-open [in (->file-channel path (if (= FileChannel$MapMode/READ_ONLY map-mode)
                                           #{:read}
                                           #{:read :write}))]
       (.map in map-mode 0 (.size in)))

     (catch ClosedByInterruptException _
       (throw (InterruptedException.)))))

  (^java.nio.MappedByteBuffer [^Path path ^FileChannel$MapMode map-mode ^long start ^long len]
   (try
     (with-open [in (->file-channel path (if (= FileChannel$MapMode/READ_ONLY map-mode)
                                           #{:read}
                                           #{:read :write}))]
       (.map in map-mode start len))

     (catch ClosedByInterruptException _
       (throw (InterruptedException.))))))

(def ^:private file-deletion-visitor
  (proxy [SimpleFileVisitor] []
    (visitFile [file _]
      (Files/delete file)
      FileVisitResult/CONTINUE)

    (postVisitDirectory [dir _]
      (Files/delete dir)
      FileVisitResult/CONTINUE)))

(defn path-exists [^Path path]
  (Files/exists path (make-array LinkOption 0)))

(defn delete-dir [^Path dir]
  (when (path-exists dir)
    (Files/walkFileTree dir file-deletion-visitor)))

(defn- file-creation-visitor [^Path source ^Path target]
  (let [^"[Ljava.nio.file.CopyOption;" copy-options (make-array CopyOption 1)]
    (aset copy-options 0 StandardCopyOption/REPLACE_EXISTING)
    (proxy [SimpleFileVisitor] []
      (preVisitDirectory [dir _]
        (Files/createDirectories (.resolve target (.relativize source dir)) (make-array FileAttribute 0))
        FileVisitResult/CONTINUE)

      (visitFile [file _]
        (Files/copy ^Path file (.resolve target (.relativize source file)) copy-options)
        FileVisitResult/CONTINUE))))

(defn copy-dir [^Path source, ^Path target]
  (Files/walkFileTree source (file-creation-visitor source target)))

(defn delete-file [^Path file]
  (Files/deleteIfExists file))

(defn mkdirs [^Path path]
  (Files/createDirectories path (make-array FileAttribute 0)))

(defn is-file? [^Path path]
  (Files/isRegularFile path (make-array LinkOption 0)))

(defn file-extension [^File f]
  (let [parts (str/split (.getName f) #"\.")]
    (when (> (count parts) 1)
      (last parts))))

(defn ->temp-file ^Path [^String prefix ^String suffix]
  (doto (Files/createTempFile prefix suffix (make-array FileAttribute 0))
    (delete-file)))

(def ^Thread$UncaughtExceptionHandler uncaught-exception-handler
  (reify Thread$UncaughtExceptionHandler
    (uncaughtException [_ thread throwable]
      (log/error throwable "Uncaught exception on thread" (.getName thread)))))

(defn install-uncaught-exception-handler! []
  (when-not (Thread/getDefaultUncaughtExceptionHandler)
    (Thread/setDefaultUncaughtExceptionHandler uncaught-exception-handler)))

(defn ->prefix-thread-factory ^java.util.concurrent.ThreadFactory [^String prefix]
  (let [default-thread-factory (Executors/defaultThreadFactory)]
    (reify ThreadFactory
      (newThread [_ r]
        (let [t (.newThread default-thread-factory r)]
          (doto t
            (.setName (str prefix "-" (.getName t)))
            (.setUncaughtExceptionHandler uncaught-exception-handler)))))))

;;; Type

(defn compare-nio-buffers-unsigned ^long [^ByteBuffer x ^ByteBuffer y]
  (let [rem-x (.remaining x)
        rem-y (.remaining y)
        limit (min rem-x rem-y)
        char-limit (bit-shift-right limit 1)
        diff (.compareTo (.limit (.asCharBuffer x) char-limit)
                         (.limit (.asCharBuffer y) char-limit))]
    (if (zero? diff)
      (loop [n (bit-and-not limit 1)]
        (if (= n limit)
          (- rem-x rem-y)
          (let [x-byte (.get x n)
                y-byte (.get y n)]
            (if (= x-byte y-byte)
              (recur (inc n))
              (Byte/compareUnsigned x-byte y-byte)))))
      diff)))

(defmacro case-enum
  "Like `case`, but explicitly dispatch on Java enum ordinals.

  See: https://stackoverflow.com/questions/16777814/is-it-possible-to-use-clojures-case-form-with-a-java-enum"
  {:style/indent 1}
  [e & clauses]
  (letfn [(enum-ordinal [e] `(let [^Enum e# ~e] (.ordinal e#)))]
    `(case ~(enum-ordinal e)
       ~@(concat
           (mapcat (fn [[test result]]
                     [(eval (enum-ordinal test)) result])
                   (partition 2 clauses))
           (when (odd? (count clauses))
             (list (last clauses)))))))

(def ^:const default-lru-memoize-size (* 4 1024))

(def ^:private ^Map known-memo-tables (WeakHashMap.))

(defn lru-memoize
  ([f]
   (lru-memoize default-lru-memoize-size f))
  ([^long cache-size f]
   (let [cache (Collections/synchronizedMap (proxy [LinkedHashMap] [cache-size 0.75 true]
                                              (removeEldestEntry [_]
                                                (> (.size ^Map this) cache-size))))]
     (.put known-memo-tables f cache)
     (fn
       ([]
        (let [k f
              v (.getOrDefault cache k ::not-found)]
          (if (identical? ::not-found v)
            (doto (f)
              (->> (.put cache k)))
            v)))
       ([x]
        (let [k x
              v (.getOrDefault cache k ::not-found)]
          (if (identical? ::not-found v)
            (doto (f x)
              (->> (.put cache k)))
            v)))
       ([x y]
        (let [k (MapEntry/create x y)
              v (.getOrDefault cache k ::not-found)]
          (if (identical? ::not-found v)
            (doto (f x y)
              (->> (.put cache k)))
            v)))
       ([x y & args]
        (let [k (cons x (cons y args))
              v (.getOrDefault cache k ::not-found)]
          (if (identical? ::not-found v)
            (doto (apply f k)
              (->> (.put cache k)))
            v)))))))

#_{:clj-kondo/ignore [:clojure-lsp/unused-public-var]}
(defn clear-known-lru-memo-tables! []
  (doseq [[_ ^Map table] known-memo-tables]
    (.clear table)))

(defn ->kebab-case-kw [s]
  (-> s name str/lower-case (str/replace "_" "-") keyword))

(defn kw->normal-form-kw [^Keyword kw]
  (NormalForm/normalForm kw))

(defn symbol->normal-form-symbol ^Symbol [^Symbol s]
  (NormalForm/normalForm s))

(defn str->normal-form-str ^String [^String s]
  (NormalForm/normalForm s))

(defn ->normal-form-str ^String [k]
  (-> k
      (cond-> (keyword? k) (-> symbol str)
              (symbol? k) str)
      str->normal-form-str))

(defn with-default-schema [table]
  (let [str? (string? table)
        kw? (keyword? table)
        table (cond-> table
                (or str? kw?) symbol)]
    (cond-> (if (namespace table)
              table
              (symbol "public" (name table)))
      str? str
      kw? keyword)))

(defn ->child-allocator [^BufferAllocator allocator name]
  (.newChildAllocator allocator name (.getInitReservation allocator) (.getLimit allocator)))

(defn with-tmp-dir* [prefix f]
  (let [dir (Files/createTempDirectory prefix (make-array FileAttribute 0))]
    (try
      (f dir)
      (finally
        (delete-dir dir)))))

(defn tmp-dir
  (^Path [] (tmp-dir ""))
  (^Path [prefix] (Files/createTempDirectory prefix (make-array FileAttribute 0))))

(defmacro with-tmp-dirs
  "Usage:
    (with-tmp-dirs #{log-dir objects-dir}
      ...)"
  [[dir-binding & more-bindings] & body]
  (if dir-binding
    `(with-tmp-dir* ~(name dir-binding)
       (fn [~(vary-meta dir-binding assoc :tag 'java.nio.file.Path)]
         (with-tmp-dirs #{~@more-bindings}
           ~@body)))
    `(do ~@body)))

(defn seeded-gensym
  ([] (seeded-gensym "" 0))
  ([^long count-start] (seeded-gensym "" count-start))
  ([suffix ^long count-start]
   (let [ctr (atom (dec count-start))]
     (fn gensym-seed
       ([] (symbol (str "gensym" suffix (swap! ctr inc))))
       ([prefix] (symbol (str prefix suffix (swap! ctr inc))))))))

(defn max-direct-memory
  "Returns the maximum direct memory supposed to be used by the system.

  Assumes the JVM option `io.netty.maxDirectMemory` is not set as otherwise that value is returned."
  ^long []
  (try
    (PlatformDependent/maxDirectMemory)
    (catch Throwable _t
      ;; otherwise we use as much direct memory as there was heap specified
      (.maxMemory (Runtime/getRuntime)))))

(defn used-netty-memory []
  (io.netty.util.internal.PlatformDependent/usedDirectMemory))

(defn xtdb-version []
  (XtdbVersion/getVersion))

(defn normalize-git-sha [sha]
  (when-let [sha (not-empty (str/trim (str sha)))]
    (when-not (= sha "unknown") ; the no-git-checkout build fallback, not a real sha
      (subs sha 0 (min 7 (count sha))))))

(def ^:private !xtdb-git-sha
  (delay (or (normalize-git-sha (System/getenv "GIT_SHA"))
             (normalize-git-sha (XtdbVersion/manifestAttribute "Scm-Revision"))
             (when-let [{:keys [out ^long exit]} (try
                                                   (sh/sh "git" "rev-parse" "--short" "HEAD")
                                                   (catch IOException _))] ; couldn't start git
               (when (zero? exit)
                 (str/trim out))))))

(defn xtdb-git-sha []
  @!xtdb-git-sha)

(defn xtdb-version-string []
  (let [version (xtdb-version)]
    (if-let [git-sha (xtdb-git-sha)]
      (str version " [" git-sha "]")
      version)))

(def unconstraint-temporal-metadata
  (let [^TemporalMetadata$Builder builder (TemporalMetadata/newBuilder)]
    (.setMinValidFrom builder Long/MIN_VALUE)
    (.setMaxValidFrom builder Long/MAX_VALUE)
    (.setMinValidTo builder Long/MIN_VALUE)
    (.setMaxValidTo builder Long/MAX_VALUE)
    (.setMinSystemFrom builder Long/MIN_VALUE)
    (.setMaxSystemFrom builder Long/MAX_VALUE)
    (.build builder)))
