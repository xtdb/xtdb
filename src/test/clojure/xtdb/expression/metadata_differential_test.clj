(ns xtdb.expression.metadata-differential-test
  (:require [clojure.test :as t]
            [xtdb.expression.metadata :as expr.meta]
            [xtdb.expression.metadata-expr-test :as meta-expr-test]
            [xtdb.test-util :as tu]
            [xtdb.util :as util]))

(t/use-fixtures :once tu/with-allocator)

(def ^:private generated-pages
  "Where the generated predicate selects other pages than `MetadataPredicate.Expr`:
   it tests a union-typed param's bloom and presence on every leg of the param's type, not only its value's."
  {['(== s ?v) [{:v "s3"} {:v 3}]] [#{0 1 2 3} #{0 1 2 3 4 5 6 7 8}]})

(t/deftest the-generated-page-predicate-selects-the-pinned-pages
  (meta-expr-test/with-page-metadatas
    (fn [page-metadatas]
      (doseq [[form rows pages] meta-expr-test/cases]
        (util/with-open [args (apply tu/open-args rows)]
          (t/is (= (get generated-pages [form rows] pages)
                   (meta-expr-test/selected-pages (expr.meta/->metadata-selector tu/*allocator* form meta-expr-test/var-types args)
                                                           page-metadatas))
                (pr-str form rows)))))))
