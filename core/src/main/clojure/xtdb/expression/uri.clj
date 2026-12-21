(ns xtdb.expression.uri
  (:require [xtdb.expression :as expr])
  (:import [java.net URI]
           java.nio.ByteBuffer
           xtdb.expression.StringCasts
           xtdb.util.Uris))

(defmethod expr/emit-value URI [_ uri] (expr/emit-value String (str (Uris/normalise uri))))

(defmethod expr/codegen-call [:=== :uri :any] [_]
  {:return-type #xt/type :bool, :->call-code (constantly false)})

(defmethod expr/codegen-call [:=== :any :uri] [_]
  {:return-type #xt/type :bool, :->call-code (constantly false)})

(defmethod expr/codegen-cast [:utf8 :uri] [_]
  {:return-type #xt/type :uri
   :->call-code #(do `(StringCasts/parseUri (expr/resolve-string ~(first %))))})

(defmethod expr/codegen-cast [:uri :utf8] [_]
  {:return-type #xt/type :utf8, :->call-code first})

(defn buf->uri ^URI [^ByteBuffer buf] (URI/create (expr/buf->str buf)))

(defn- codegen-extract [f-sym]
  {:return-type #xt/type [:? :utf8]
   :continue-call (fn [f [uri]]
                    (let [uri-part (gensym 'uri-part)]
                      `(if-let [~uri-part (~f-sym ~uri)]
                         ~(f #xt/type :utf8 `(expr/resolve-utf8-buf ~uri-part))
                         ~(f #xt/type :null nil))))})

(defn uri->scheme [^ByteBuffer uri] (some-> (.getScheme (buf->uri uri)) expr/resolve-utf8-buf))

(defmethod expr/codegen-call [:uri_scheme :uri] [_]
  (codegen-extract `uri->scheme))

(defn uri->user-info [^ByteBuffer uri] (some-> (.getUserInfo (buf->uri uri)) expr/resolve-utf8-buf))

(defmethod expr/codegen-call [:uri_user_info :uri] [_]
  (codegen-extract `uri->user-info))

(defn uri->host [^ByteBuffer uri] (some-> (.getHost (buf->uri uri)) expr/resolve-utf8-buf))

(defmethod expr/codegen-call [:uri_host :uri] [_]
  (codegen-extract `uri->host))

(defn uri->path [^ByteBuffer uri] (some-> (.getPath (buf->uri uri)) (expr/resolve-utf8-buf)))

(defmethod expr/codegen-call [:uri_path :uri] [_]
  (codegen-extract `uri->path))

(defmethod expr/codegen-call [:uri_port :uri] [_]
  {:return-type #xt/type [:? :i32]
   :continue-call (fn [f [uri]]
                    (let [uri-part (gensym 'uri-part)]
                      `(let [~uri-part (.getPort (buf->uri ~uri))]
                         (if (neg? ~uri-part)
                           ~(f #xt/type :null nil)
                           ~(f #xt/type :i32 uri-part)))))})

(defn uri->query [^ByteBuffer uri] (some-> (.getQuery (buf->uri uri)) expr/resolve-utf8-buf))

(defmethod expr/codegen-call [:uri_query :uri] [_]
  (codegen-extract `uri->query))

(defn uri->fragment [^ByteBuffer uri] (some-> (.getFragment (buf->uri uri)) expr/resolve-utf8-buf))

(defmethod expr/codegen-call [:uri_fragment :uri] [_]
  (codegen-extract `uri->fragment))
