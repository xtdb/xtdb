(ns xtdb.compactor
  (:require [xtdb.compactor.job-calculator :as jc]
            [xtdb.db-catalog :as db])
  (:import (xtdb.compactor Compactor Compactor$Driver Compactor$Factory Compactor$Impl)))

(def ^:dynamic *ignore-signal-block?* false)
(def ^:dynamic *recency-partition* nil)

(def ^:dynamic *page-size*
  "Overrides the page size the compactor's config picks."
  nil)

(defn ->factory ^xtdb.compactor.Compactor$Factory []
  (reify Compactor$Factory
    (create [_ meter-registry config]
      (let [threads (.getThreads config)
            page-size (or *page-size* (if (.getOptIn222 config) 8192 1024))]
        (if (pos? threads)
          (Compactor$Impl. (Compactor$Driver/real page-size *recency-partition* (.getOptIn221 config)
                                                  ;; TODO(#6263): recency branching won't need the opt-in
                                                  (.getOptIn221 config))
                           meter-registry
                           (jc/->JobCalculator)
                           *ignore-signal-block?* threads)
          Compactor/NOOP)))))

(defn compact-all!
  "`timeout` is now required, explicitly specify `nil` if you want to wait indefinitely."
  [node timeout]

  (-> (.getCompactor (db/primary-db node))
      (.compactAllSync timeout)))
