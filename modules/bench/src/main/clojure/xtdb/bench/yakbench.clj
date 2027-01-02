(ns xtdb.bench.yakbench
  (:require [clojure.pprint :as pp]
            [clojure.test.check.random]
            [clojure.tools.logging :as log]
            [hugsql.core :as hugsql]
            [taoensso.tufte :as tufte :refer [p]]
            [xtdb.api :as xt]
            [xtdb.bench :as b]
            [xtdb.bench.stats :as stats]
            [xtdb.bench.random :as random]
            [xtdb.compactor :as c]
            [xtdb.datasets.yakbench :as yakbench]
            [xtdb.hugsql :as xt-hugsql]
            [xtdb.test-util :as tu]
            [xtdb.util :as util])
  (:import (java.time Duration)))

(hugsql/def-sqlvec-fns "xtdb/bench/yakbench.sql" xt-hugsql/quoted-identifiers)

(defn get-conn ^java.sql.Connection [^xtdb.api.DataSource node]
  (.build (.createConnectionBuilder node)))

(def active-inst (.toInstant #inst "2025-01-01T00:00:00Z"))
(def feed-sync-inst (.toInstant #inst "2025-09-29T00:00:00Z"))
(def recent-inst (.toInstant #inst "2025-09-01T00:00:00Z"))
(def recent-bookmarks-inst (.toInstant #inst "2024-09-01T00:00:00Z"))
(def recent-ad-inst (.toInstant #inst "2025-01-01T00:00:00Z"))

(defn benchmarks-queries
  [active-user-ids biggest-feed]
  [{:id :active-users-by-joined-at, :sqlvec (active-users-by-joined-at-sqlvec {:since active-inst})}
   {:id :active-users-by-viewed-at, :sqlvec (active-users-by-viewed-at-sqlvec {:since active-inst})}
   {:id :active-users-by-ad-updated, :sqlvec (active-users-by-ad-updated-sqlvec {:since active-inst})}
   {:id :active-users-by-ad-clicked, :sqlvec (active-users-by-ad-clicked-sqlvec {:since active-inst})}
   {:id :favorited-urls, :sqlvec (favorited-urls-sqlvec)}
   {:id :direct-urls, :sqlvec (direct-urls-sqlvec)}
   {:id :unique-ad-clicks, :sqlvec (unique-ad-clicks-sqlvec)}
   {:id :latest-ad-clicks, :sqlvec (latest-ad-clicks-sqlvec)}
   {:id :charge-amounts-by-status, :sqlvec (charge-amounts-by-status-sqlvec)}
   {:id :candidate-statuses, :sqlvec (candidate-statuses-sqlvec)}
   {:id :favorites, :sqlvec (favorites-sqlvec)}
   {:id :approved-candidates, :sqlvec (approved-candidates-sqlvec)}
   {:id :ad-recent-cost, :sqlvec (ad-recent-cost-sqlvec {:since recent-ad-inst})}
   {:id :ads-clicked-at, :sqlvec (ads-clicked-at-sqlvec)}
   {:id :all-n-likes, :sqlvec (all-n-likes-sqlvec)}
   {:id :feeds-to-sync, :sqlvec (feeds-to-sync-sqlvec {:user-ids active-user-ids, :synced-before feed-sync-inst})}
   {:id :existing-feed-titles, :sqlvec (existing-feed-titles-sqlvec {:feed-id (:id biggest-feed), :titles (:titles biggest-feed)})}])

(defn user-specific-benchmarks-queries
  [{:keys [user-id user-email]}]
  [{:id :get-user-by-email, :sqlvec (user-by-email-sqlvec {:email user-email})}
   {:id :get-user-by-id, :sqlvec (user-by-id-sqlvec {:user-id user-id})}
   {:id :get-user-id-by-email, :sqlvec (user-id-by-email-sqlvec {:email user-email})}
   {:id :get-user-email-by-id, :sqlvec (user-email-by-id-sqlvec {:user-id user-id})}
   {:id :get-feeds, :sqlvec (user-feed-count-sqlvec {:user-id user-id})}
   {:id :get-items, :sqlvec (user-feed-item-count-sqlvec {:user-id user-id})}
   {:id :read-urls, :sqlvec (read-urls-sqlvec {:user-id user-id})}
   {:id :email-items, :sqlvec (email-items-sqlvec {:user-id user-id})}
   {:id :rss-items, :sqlvec (rss-items-sqlvec {:user-id user-id})}
   {:id :user-items, :sqlvec (user-items-sqlvec {:user-id user-id})}
   {:id :recent-email-items, :sqlvec (recent-email-items-sqlvec {:user-id user-id, :since recent-inst})}
   {:id :recent-rss-items, :sqlvec (recent-rss-items-sqlvec {:user-id user-id, :since recent-inst})}
   {:id :recent-bookmarks, :sqlvec (recent-bookmarks-sqlvec {:user-id user-id, :since recent-bookmarks-inst})}
   {:id :subscription-status, :sqlvec (subscription-status-sqlvec {:user-id user-id})}
   {:id :latest-emails-received-at, :sqlvec (latest-emails-received-at-sqlvec {:user-id user-id})}])

(defn get-max-user
  [conn]
  (let [row (first (xt/q conn (max-user-sqlvec)))]
    {:user-id (:xt/id row)
     :user-email (:user/email row)}))

(defn get-mean-user
  [conn]
  (let [row (first (xt/q conn (mean-user-sqlvec)))]
    {:user-id (:xt/id row)
     :user-email (:user/email row)}))

(defn get-active-users
  [conn ^java.util.Random random scale-factor]
  (let [active-users (stats/round-down (* yakbench/active-user-baseline scale-factor))
        joined (xt/q conn (users-joined-since-sqlvec {:since active-inst}))
        viewed (xt/q conn (users-viewed-since-sqlvec {:since active-inst}))
        ad-updated (xt/q conn (users-ad-updated-since-sqlvec {:since active-inst}))
        ids (->> (concat joined viewed ad-updated)
                 (map :xt/id)
                 (filter some?)
                 distinct
                 vec)
        ids (let [al (java.util.ArrayList. ^java.util.Collection ids)]
              (java.util.Collections/shuffle al random)
              (vec al))]
    (if (pos? active-users)
      (vec (take active-users ids))
      ids)))

(defn get-biggest-feed
  [conn random]
  (let [feed (first (xt/q conn (biggest-feed-sqlvec)))]
    (when feed
      (let [titles (map :item/title (xt/q conn (feed-titles-sqlvec {:feed-id (:xt/id feed)})))
            random-titles (repeatedly (count titles) #(random/next-string random (+ 10 (random/next-int random 10))))
            titles (concat titles random-titles)]
        {:id (:xt/id feed)
         :titles titles}))))


(defn profile-data
  [pstats]
  (let [rows (for [[id {:keys [n min p50 p90 p95 p99 max mean mad sum]}]
                   (get pstats :stats {})]
               {:id id
                :n n
                :min min
                :p50 p50
                :p90 p90
                :p95 p95
                :p99 p99
                :max max
                :mean mean
                :mad mad
                :sum sum})]
    (sort-by :sum > rows)))

(defn profile
  [node iterations suite]
  (with-open [conn (get-conn node)]
    (let [_throwaway (doseq [{:keys [sqlvec]} suite]
                       (xt/q conn sqlvec))
          [_ pstats] (tufte/profiled
                      {}
                      (doseq [{:keys [id sqlvec]} suite
                              _ (range iterations)]
                        (p id (xt/q conn sqlvec))))]
      {:profile (profile-data @pstats)
       :formatted (tufte/format-pstats pstats)})))

(defn stats-from-sql
  "Run a query that returns rows with a single count column (aliased as `cnt` by default)
   and compute distribution stats over those counts. Provide `count-key` if alias differs."
  ([conn sqlvec]
   (stats-from-sql conn sqlvec :cnt))
  ([conn sqlvec count-key]
   (let [rows (xt/q conn sqlvec)
         counts (map count-key rows)]
     (stats/distribution-stats counts))))

(defn user-items-stats
  [conn]
  (stats-from-sql conn (items-per-user-sqlvec)))

(defn user-subs-stats
  [conn]
  (stats-from-sql conn (subs-per-user-sqlvec)))

(defn feed-items-stats
  [conn]
  (stats-from-sql conn (items-per-feed-sqlvec)))

(defn inspect
  [node {{:keys [user-id]} :max-user :keys [active-users]}]
  (with-open [conn (get-conn node)]
    (let [tables ["users" "feeds" "subs"
                  "items" "user_items" "ads"
                  "ad_credits" "ad_clicks" "digests"
                  "bulk_sends" "skips"]
          rows (for [t tables]
                 {:table t
                  :count (:xt/column-1 (first (xt/q conn (count-rows-sqlvec {:table t}))))})]
      (println)
      (println "Table counts")
      (pp/print-table [:table :count] rows)
      (println))

    (let [params {:user-id user-id}
          queries [["subs" (count-user-subs-sqlvec params)]
                   ["items" (count-user-feed-items-sqlvec params)]
                   ["user_items" (count-user-items-sqlvec params)]
                   ["ad_clicks" (count-user-ad-clicks-sqlvec params)]
                   ["digests" (count-user-digests-sqlvec params)]
                   ["skips" (count-user-skips-sqlvec params)]
                   ["ads" (count-user-ads-sqlvec params)]
                   ["ad_credits" (count-user-ad-credits-sqlvec params)]]]

      (println "Picked User" (xt/q conn (user-by-id-sqlvec params)))
      (println)
      (println "Max User Counts")
      (let [rows (for [[label sqlvec] queries]
                   {:table label
                    :count (:xt/column-1 (first (xt/q conn sqlvec)))})]
        (pp/print-table [:table :count] rows))
      (println))

    (println "Active Users" (count active-users))
    (println)

    (println "User items stats")
    (pp/print-table [(user-items-stats conn)])
    (println)

    (println "User subs stats")
    (pp/print-table [(user-subs-stats conn)])
    (println)

    (println "Feed items stats")
    (pp/print-table [(feed-items-stats conn)])
    (println)))

(defmethod b/cli-flags :yakbench [_]
  [["-s" "--scale-factor SCALE_FACTOR" "Yakbench scale factor to use"
    :parse-fn parse-double
    :default 0.1]
   b/no-load-flag
   ["-h" "--help"]])

(defmethod b/->benchmark :yakbench [_ {:keys [scale-factor seed no-load?],
                                       :or {scale-factor 0.1, seed 0}}]
  (log/info {:scale-factor scale-factor :seed seed :no-load? no-load?})

  {:title "Yakbench"
   :benchmark-type :yakbench
   :seed seed
   :parameters {:scale-factor scale-factor :seed seed :no-load? no-load?}
   :->state #(do {:!state (atom {})})
   :tasks [(when-not no-load?
             {:t :do
              :stage :ingest
              :tasks [{:t :call
                       :stage :submit-docs
                       :f (fn [{:keys [node random]}]
                            (with-open [conn (get-conn node)]
                              (yakbench/load-data! conn random scale-factor)))}
                      {:t :call
                       :stage :await-transactions
                       :f (fn [{:keys [node]}] (b/sync-node node (Duration/ofMinutes 5)))}
                      {:t :call
                       :stage :flush-block
                       :f (fn [{:keys [node]}] (tu/flush-block! node))}
                      {:t :call
                       :stage :compact
                       :f (fn [{:keys [node]}] (c/compact-all! node nil))}
                      (b/settle-stage)]})

           {:t :call
            :stage :get-query-data
            :f (fn [{:keys [node !state random]}]
                 (with-open [conn (get-conn node)]
                   (swap! !state merge {:max-user (get-max-user conn)
                                        :mean-user (get-mean-user conn)
                                        :active-users (get-active-users conn random scale-factor)
                                        :biggest-feed (get-biggest-feed conn random)})))}

           {:t :call
            :stage :profile-global-queries
            :f (fn [{:keys [node !state]}]
                 (let [{:keys [active-users biggest-feed]} @!state
                       {:keys [profile formatted]} (profile node 10 (benchmarks-queries active-users biggest-feed))]
                   (swap! !state update :profiles assoc :global profile)
                   (println formatted)))}

           {:t :call
            :stage :profile-max-user
            :f (fn [{:keys [node !state]}]
                 (let [{:keys [max-user]} @!state
                       {:keys [profile formatted]} (profile node 10 (user-specific-benchmarks-queries max-user))]
                   (swap! !state update :profiles assoc :max-user profile)
                   (println formatted)))}
           {:t :call
            :stage :profile-mean-user
            :f (fn [{:keys [node !state]}]
                 (let [{:keys [mean-user]} @!state
                       {:keys [profile formatted]} (profile node 50 (user-specific-benchmarks-queries mean-user))]
                   (swap! !state update :profiles assoc :mean-user profile)
                   (println formatted)))}
           {:t :call
            :stage :inspect
            :f (fn [{:keys [node !state]}]
                 (inspect node @!state))}
           {:t :call
            :stage :output-profile-data
            :f (fn [{:keys [!state] :as worker}]
                 (let [{:keys [profiles]} @!state]
                   (b/log-report worker {:profiles profiles})))}]})

(comment
  (try
    (let [random (java.util.Random. 0)
          scale 1.0
          dir (util/->path "/tmp/yakbench")
          clear-dir (fn [^java.nio.file.Path path]
                      (when (util/path-exists path)
                        (log/info "Clearing directory" path)
                        (util/delete-dir path)))]
      (println "Clear dir")
      (clear-dir dir)
      (with-open [node (tu/->local-node {:node-dir dir
                                         :instant-src (java.time.InstantSource/system)})
                  conn (get-conn node)]
        (println "Load data")
        (yakbench/load-data! conn random scale)
        (println "Flush block")
        (b/sync-node node (Duration/ofMinutes 5))
        (tu/flush-block! node)
        (println "Compact")
        (c/compact-all! node nil)
        (println "Get Query Data")
        (let [max-user (get-max-user conn)
              mean-user (get-mean-user conn)
              active-users (get-active-users conn random scale)
              biggest-feed (get-biggest-feed conn random)]

          (println "Profile Global")
          (println (:formatted (profile node 10 (benchmarks-queries active-users biggest-feed))))
          (println "Profile Max User")
          (println (:formatted (profile node 10 (user-specific-benchmarks-queries max-user))))
          (println "Profile Mean User")
          (println (:formatted (profile node 50 (user-specific-benchmarks-queries mean-user))))
          (println "Inspect")
          (inspect node {:max-user max-user
                         :active-users active-users}))))
    (catch Exception e
      (log/error e)))

)
