(ns xtdb.datasets.tpch.ra
  (:require [xtdb.datasets.tpch :as tpch])
  (:import [java.time LocalDate]))

(defn- with-args [q args]
  (vary-meta q assoc ::args args))

(defn args
  "The parameters for plan `q` at `scale-factor`.
   A parameter that depends on the scale factor is stored as a fn of it, and called with it here."
  [q scale-factor]
  (update-vals (::args (meta q)) #(if (fn? %) (% scale-factor) %)))

(def q1-pricing-summary-report
  (-> '[:sort {:order-specs [[l_returnflag] [l_linestatus]]}
        [:group-by {:columns [l_returnflag l_linestatus
                    {sum_qty (sum l_quantity)}
                    {sum_base_price (sum l_extendedprice)}
                    {sum_disc_price (sum disc_price)}
                    {sum_charge (sum charge)}
                    {avg_qty (avg l_quantity)}
                    {avg_price (avg l_extendedprice)}
                    {avg_disc (avg l_discount)}
                    {count_order (row-count)}]}
         [:project {:projections [l_returnflag l_linestatus l_shipdate l_quantity l_extendedprice l_discount l_tax
                                   {disc_price (* l_extendedprice (- 1 l_discount))}
                                   {charge (* (* l_extendedprice (- 1 l_discount))
                                              (+ 1 l_tax))}]}
          [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_returnflag l_linestatus
            {l_shipdate (<= l_shipdate ?ship_date)}
            l_quantity l_extendedprice l_discount l_tax]}]]]]
      (with-args {:ship-date (LocalDate/parse "1998-09-02")})))

(def q2-minimum-cost-supplier
  (-> '[:let {:binding-sym PartSupp}
        [:join {:conditions [{s_suppkey ps_suppkey}]}
         [:join {:conditions [{n_nationkey s_nationkey}]}
          [:join {:conditions [{n_regionkey r_regionkey}]}
           [:project {:projections [{n_nationkey _id} n_name n_regionkey]}
            [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id n_name n_regionkey]}]]
           [:project {:projections [{r_regionkey _id} r_name]}
            [:scan {:db-name "xtdb", :table #xt/table region, :columns [_id {r_name (== r_name ?region)}]}]]]
          [:project {:projections [{s_suppkey _id} s_nationkey s_acctbal s_name s_address s_phone s_comment]}
           [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_nationkey s_acctbal s_name s_address s_phone s_comment]}]]]
         [:scan {:db-name "xtdb", :table #xt/table partsupp, :columns [ps_suppkey ps_partkey ps_supplycost]}]]
        [:sort {:limit 100}
         [:sort {:order-specs [[s_acctbal {:direction :desc}] [n_name] [s_name] [p_partkey]]}
          [:project {:projections [s_acctbal s_name n_name p_partkey p_mfgr s_address s_phone s_comment]}
           [:join {:conditions [{ps_partkey ps_partkey} {ps_supplycost min_ps_supplycost}]}
            [:join {:conditions [{ps_partkey p_partkey}]}
             [:relation {:cte-id PartSupp :col-names [ps_partkey ps_supplycost]}]
             [:project {:projections [{p_partkey _id} p_mfgr p_size p_type]}
              [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id p_mfgr {p_size (== p_size ?size)} {p_type (like p_type "%BRASS")}]}]]]
            [:group-by {:columns [ps_partkey {min_ps_supplycost (min ps_supplycost)}]}
             [:relation {:cte-id PartSupp :col-names [ps_partkey ps_supplycost]}]]]]]]]
      (with-args {:region "EUROPE"
                  ;; :type "BRASS"
                  :size 15})))

(def q3-shipping-priority
  (-> '[:sort {:limit 10}
        [:sort {:order-specs [[revenue {:direction :desc}] [o_orderdate {:direction :desc}]]}
         [:group-by {:columns [l_orderkey
                     {revenue (sum disc_price)}
                     o_orderdate
                     o_shippriority]}
          [:project {:projections [l_orderkey o_orderdate o_shippriority
                                    {disc_price (* l_extendedprice (- 1 l_discount))}]}
           [:join {:conditions [{o_orderkey l_orderkey}]}
            [:join {:conditions [{c_custkey o_custkey}]}
             [:project {:projections [{c_custkey _id} c_mktsegment]}
              [:scan {:db-name "xtdb", :table #xt/table customer, :columns [_id {c_mktsegment (== c_mktsegment ?segment)}]}]]
             [:project {:projections [{o_orderkey _id} o_custkey o_shippriority o_orderdate]}
              [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_custkey o_shippriority
                {o_orderdate (< o_orderdate ?date)}]}]]]
            [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_extendedprice l_discount
              {l_shipdate (> l_shipdate ?date)}]}]]]]]]
      (with-args {:segment "BUILDING"
                  :date (LocalDate/parse "1995-03-15")})))

(def q4-order-priority-checking
  (-> '[:sort {:order-specs [[o_orderpriority]]}
        [:group-by {:columns [o_orderpriority {order_count (row-count)}]}
         [:semi-join {:conditions [{o_orderkey l_orderkey}]}
          [:project {:projections [o_orderpriority {o_orderkey _id} o_orderdate]}
           [:scan {:db-name "xtdb", :table #xt/table orders, :columns [o_orderpriority _id
             {o_orderdate (and (>= o_orderdate ?start_date)
                               (< o_orderdate ?end_date))}]}]]
          [:select {:conjuncts [(< l_commitdate l_receiptdate)]}
           [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_commitdate l_receiptdate]}]]]]]
      (with-args {:start-date (LocalDate/parse "1993-07-01")
                  ;; in the spec this is one date with `+ INTERVAL 3 MONTHS`
                  :end-date (LocalDate/parse "1993-10-01")})))

(def q5-local-supplier-volume
  (-> '[:sort {:order-specs [[revenue {:direction :desc}]]}
        [:group-by {:columns [n_name {revenue (sum disc_price)}]}
         [:project {:projections [n_name {disc_price (* l_extendedprice (- 1 l_discount))}]}
          [:join {:conditions [{s_suppkey l_suppkey} {s_nationkey c_nationkey}]}
           [:project {:projections [{s_suppkey _id} s_nationkey]}
            [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_nationkey]}]]
           [:join {:conditions [{o_orderkey l_orderkey}]}
            [:join {:conditions [{c_custkey o_custkey}]}
             [:join {:conditions [{n_nationkey c_nationkey}]}
              [:join {:conditions [{r_regionkey n_regionkey}]}
               [:project {:projections [{r_regionkey _id} r_name]}
                [:scan {:db-name "xtdb", :table #xt/table region, :columns [_id {r_name (== r_name "ASIA")}]}]]
               [:project {:projections [{n_nationkey _id} n_name n_regionkey]}
                [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id n_name n_regionkey]}]]]
              [:project {:projections [{c_custkey _id} c_nationkey]}
               [:scan {:db-name "xtdb", :table #xt/table customer, :columns [_id c_nationkey]}]]]
             [:project {:projections [{o_orderkey _id} o_custkey o_orderdate]}
              [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_custkey
                {o_orderdate (and (>= o_orderdate ?start_date)
                                  (< o_orderdate ?end_date))}]}]]]
            [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_extendedprice l_discount l_suppkey]}]]]]]]
      (with-args {:start-date (LocalDate/parse "1994-01-01")
                  :end-date (LocalDate/parse "1995-01-01")})))


(def q6-forecasting-revenue-change
  (-> '[:group-by {:columns [{revenue (sum disc_price)}]}
        [:project {:projections [{disc_price (* l_extendedprice l_discount)}]}
         [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [{l_shipdate (and (>= l_shipdate ?start_date)
                            (< l_shipdate ?end_date))}
           l_extendedprice
           {l_discount (and (>= l_discount ?min_discount)
                            (<= l_discount ?max_discount))}
           {l_quantity (< l_quantity 24.0)}]}]]]
      (with-args {:start-date (LocalDate/parse "1994-01-01")
                  :end-date (LocalDate/parse "1995-01-01")
                  :min-discount 0.05
                  :max-discount 0.07})))

(def q7-volume-shipping
  (-> '[:sort {:order-specs [[supp_nation] [cust_nation] [l_year]]}
        [:group-by {:columns [supp_nation cust_nation l_year {revenue (sum volume)}]}
         [:project {:projections [{supp_nation n1/n_name} {cust_nation n2/n_name}
                                   {l_year (extract "YEAR" l_shipdate)}
                                   {volume (* l_extendedprice (- 1 l_discount))}]}
          [:join {:conditions [{o_orderkey l_orderkey}
                                (or (and (== n1/n_name ?nation1)
                                         (== n2/n_name ?nation2))
                                    (and (== n1/n_name ?nation2)
                                         (== n2/n_name ?nation1)))]}
            [:join {:conditions [{c_custkey o_custkey}]}
             [:join {:conditions [{n2/n_nationkey c_nationkey}]}
              [:rename {:prefix n2}
               [:project {:projections [{n_nationkey _id} n_name]}
                [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id {n_name (or (== n_name ?nation1) (== n_name ?nation2))}]}]]]
              [:project {:projections [{c_custkey _id} c_nationkey]}
               [:scan {:db-name "xtdb", :table #xt/table customer, :columns [_id c_nationkey]}]]]
             [:project {:projections [{o_orderkey _id} o_custkey]}
              [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_custkey]}]]]
            [:join {:conditions [{s_suppkey l_suppkey}]}
             [:join {:conditions [{n1/n_nationkey s_nationkey}]}
              [:rename {:prefix n1}
               [:project {:projections [{n_nationkey _id} n_name]}
                [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id {n_name (or (== n_name ?nation1) (== n_name ?nation2))}]}]]]
              [:project {:projections [{s_suppkey _id} s_nationkey]}
               [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_nationkey]}]]]
             [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_extendedprice l_discount l_suppkey
               {l_shipdate (and (>= l_shipdate ?start_date)
                                (<= l_shipdate ?end_date))}]}]]]]]]
      (with-args {:nation1 "FRANCE"
                  :nation2 "GERMANY"
                  :start-date (LocalDate/parse "1995-01-01")
                  :end-date (LocalDate/parse "1996-12-31")})))


(def q8-national-market-share
  (-> '[:sort {:order-specs [[o_year]]}
        [:project {:projections [o_year {mkt_share (/ brazil_revenue revenue)}]}
         [:group-by {:columns [o_year {brazil_revenue (sum brazil_volume)} {revenue (sum volume)}]}
          [:project {:projections [{o_year (extract "YEAR" o_orderdate)}
                                   {brazil_volume (if (== n2/n_name ?nation)
                                                    (* l_extendedprice (- 1 l_discount))
                                                    0.0)}
                                   {volume (* l_extendedprice (- 1 l_discount))}
                                   {nation n2/n_name}]}
           [:join {:conditions [{s_nationkey n2/n_nationkey}]}
             [:join {:conditions [{c_nationkey n1/n_nationkey}]}
              [:join {:conditions [{o_custkey c_custkey}]}
               [:join {:conditions [{l_orderkey o_orderkey}]}
                [:join {:conditions [{l_suppkey s_suppkey}]}
                 [:join {:conditions [{p_partkey l_partkey}]}
                  [:project {:projections [{p_partkey _id} p_type]}
                   [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id {p_type (== p_type ?type)}]}]]
                  [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_extendedprice l_discount l_suppkey l_partkey]}]]
                 [:project {:projections [{s_suppkey _id} s_nationkey]}
                  [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_nationkey]}]]]
                [:project {:projections [{o_orderkey _id} o_custkey o_orderdate]}
                 [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_custkey
                   {o_orderdate (and (>= o_orderdate ?start_date)
                                     (<= o_orderdate ?end_date))}]}]]]
               [:project {:projections [{c_custkey _id} c_nationkey]}
                [:scan {:db-name "xtdb", :table #xt/table customer, :columns [_id c_nationkey]}]]]
              [:join {:conditions [{r_regionkey n1/n_regionkey}]}
               [:project {:projections [{r_regionkey _id} r_name]}
                [:scan {:db-name "xtdb", :table #xt/table region, :columns [_id {r_name (== r_name ?region)}]}]]
               [:rename {:prefix n1}
                [:project {:projections [{n_nationkey _id} n_name n_regionkey]}
                 [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id n_name n_regionkey]}]]]]]
             [:rename {:prefix n2}
              [:project {:projections [{n_nationkey _id} n_name]}
               [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id n_name]}]]]]]]]]
      (with-args {:nation "BRAZIL"
                  :region "AMERICA"
                  :type "ECONOMY ANODIZED STEEL"
                  :start-date (LocalDate/parse "1995-01-01")
                  :end-date (LocalDate/parse "1996-12-31")})))

(def q9-product-type-profit-measure
  (-> '[:sort {:order-specs [[nation] [o_year {:direction :desc}]]}
        [:group-by {:columns [nation o_year {sum_profit (sum amount)}]}
         [:project {:projections [{nation n_name}
                                  {o_year (extract "YEAR" o_orderdate)}
                                  {amount (- (* l_extendedprice (- 1 l_discount))
                                             (* ps_supplycost l_quantity))}]}
           [:join {:conditions [{s_nationkey n_nationkey}]}
            [:join {:conditions [{l_orderkey o_orderkey}]}
             [:join {:conditions [{l_suppkey s_suppkey}]}
              [:join {:conditions [{l_partkey ps_partkey} {l_suppkey ps_suppkey}]}
               [:join {:conditions [{p_partkey l_partkey}]}
                [:project {:projections [{p_partkey _id} p_name]}
                 [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id {p_name (like p_name "%green%")}]}]]
                [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_extendedprice l_discount l_suppkey l_partkey l_quantity]}]]
               [:scan {:db-name "xtdb", :table #xt/table partsupp, :columns [ps_partkey ps_suppkey ps_supplycost]}]]
              [:project {:projections [{s_suppkey _id} s_nationkey]}
               [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_nationkey]}]]]
             [:project {:projections [{o_orderkey _id} o_orderdate]}
              [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_orderdate]}]]]
            [:project {:projections [{n_nationkey _id} n_name]}
             [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id n_name]}]]]]]]
      #_(with-params {:color "green"})))

(def q10-returned-item-reporting
  (-> '[:sort {:limit 20}
        [:sort {:order-specs [[revenue {:direction :desc}]]}
         [:group-by {:columns [c_custkey c_name c_acctbal c_phone n_name c_address c_comment
                     {revenue (sum disc_price)}]}
          [:project {:projections [c_custkey c_name c_acctbal c_phone n_name c_address c_comment
                                    {disc_price (* l_extendedprice (- 1 l_discount))}]}
           [:join {:conditions [{c_nationkey n_nationkey}]}
            [:join {:conditions [{o_orderkey l_orderkey}]}
             [:join {:conditions [{c_custkey o_custkey}]}
              [:project {:projections [{c_custkey _id} c_name c_acctbal c_address c_phone c_comment c_nationkey]}
               [:scan {:db-name "xtdb", :table #xt/table customer, :columns [_id c_name c_acctbal c_address c_phone c_comment c_nationkey]}]]
              [:project {:projections [{o_orderkey _id} o_custkey o_orderdate]}
               [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_custkey
                 {o_orderdate (and (>= o_orderdate ?start_date)
                                   (< o_orderdate ?end_date))}]}]]]
             [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey {l_returnflag (== l_returnflag "R")} l_extendedprice l_discount]}]]
            [:project {:projections [{n_nationkey _id} n_name]}
             [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id n_name]}]]]]]]]
      (with-args {:start-date (LocalDate/parse "1993-10-01")
                  :end-date (LocalDate/parse "1994-01-01")})))

(def q11-important-stock-identification
  (-> '[:let {:binding-sym PartSupp}
        [:project {:projections [ps_partkey {value (* ps_supplycost ps_availqty)}]}
         [:join {:conditions [{s_suppkey ps_suppkey}]}
          [:join {:conditions [{n_nationkey s_nationkey}]}
           [:project {:projections [{n_nationkey _id} n_name]}
            [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id {n_name (== n_name ?nation)}]}]]
           [:project {:projections [{s_suppkey _id} s_nationkey]}
            [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_nationkey]}]]]
          [:scan {:db-name "xtdb", :table #xt/table partsupp, :columns [ps_partkey ps_suppkey ps_supplycost ps_availqty]}]]]
        [:sort {:order-specs [[value {:direction :desc}]]}
         [:project {:projections [ps_partkey value]}
          [:join {:conditions [(> value total)]}
           [:group-by {:columns [ps_partkey {value (sum value)}]}
            [:relation {:cte-id PartSupp :col-names [ps_partkey value]}]]
           [:project {:projections [{total (* total ?fraction)}]}
            [:group-by {:columns [{total (sum value)}]}
             [:relation {:cte-id PartSupp :col-names [ps_partkey value]}]]]]]]]
      (with-args {:nation "GERMANY"
                  :fraction tpch/q11-fraction})))

(def q12-shipping-modes-and-order-priority
  (-> '[:sort {:order-specs [[l_shipmode]]}
        [:group-by {:columns [l_shipmode
                    {high_line_count (sum high_line)}
                    {low_line_count (sum low_line)}]}
         [:project {:projections [l_shipmode
                                   {high_line (if (or (== o_orderpriority "1-URGENT")
                                                      (== o_orderpriority "2-HIGH"))
                                                1
                                                0)}
                                   {low_line (if (and (<> o_orderpriority "1-URGENT")
                                                      (<> o_orderpriority "2-HIGH"))
                                               1
                                               0)}]}
          [:join {:conditions [{o_orderkey l_orderkey}]}
           [:project {:projections [{o_orderkey _id} o_orderpriority]}
            [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_orderpriority]}]]
           [:select {:conjuncts [(< l_commitdate l_receiptdate)
                                 (< l_shipdate l_commitdate)]}
            [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_commitdate l_shipdate
              {l_shipmode (or (== l_shipmode ?ship_mode1)
                              (== l_shipmode ?ship_mode2))}
              {l_receiptdate (and (>= l_receiptdate ?start_date)
                                  (< l_receiptdate ?end_date))}]}]]]]]]
      (with-args {:ship-mode1 "MAIL"
                  :ship-mode2 "SHIP"
                  :start-date (LocalDate/parse "1994-01-01")
                  :end-date (LocalDate/parse "1995-01-01")})))

(def q13-customer-distribution
  (-> '[:sort {:order-specs [[custdist {:direction :desc}] [c_count {:direction :desc}]]}
        [:group-by {:columns [c_count {custdist (row-count)}]}
         [:group-by {:columns [c_custkey {c_count (count o_comment)}]}
          [:left-outer-join {:conditions [{c_custkey o_custkey}]}
           [:project {:projections [{c_custkey _id}]}
            [:scan {:db-name "xtdb", :table #xt/table customer, :columns [_id]}]]
           [:project {:projections [{o_orderkey _id} o_comment o_custkey]}
            [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id {o_comment (not (like o_comment "%special%requests%"))} o_custkey]}]]]]]]
      #_(with-params {:word1 "special"
                      :word2 "requests"})))

(def q14-promotion-effect
  (-> '[:project {:projections [{promo_revenue (* 100 (/ promo_revenue revenue))}]}
        [:group-by {:columns [{promo_revenue (sum promo_disc_price)}
                    {revenue (sum disc_price)}]}
         [:project {:projections [{promo_disc_price (if (like p_type "PROMO%")
                                                      (* l_extendedprice (- 1 l_discount))
                                                      0.0)}
                                  {disc_price (* l_extendedprice (- 1 l_discount))}]}
          [:join {:conditions [{p_partkey l_partkey}]}
           [:project {:projections [{p_partkey _id} p_type]}
            [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id p_type]}]]
           [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_partkey l_extendedprice l_discount
             {l_shipdate (and (>= l_shipdate ?start_date)
                              (< l_shipdate ?end_date))}]}]]]]]
      (with-args {:start-date (LocalDate/parse "1995-09-01")
                  :end-date (LocalDate/parse "1995-10-01")})))

(def q15-top-supplier
  (-> '[:let {:binding-sym Revenue}
        [:group-by {:columns [supplier_no {total_revenue (sum disc_price)}]}
         [:project {:projections [{supplier_no l_suppkey} {disc_price (* l_extendedprice (- 1 l_discount))}]}
           [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_suppkey l_extendedprice l_discount
             {l_shipdate (and (>= l_shipdate ?start_date)
                              (< l_shipdate ?end_date))}]}]]]
        [:project {:projections [s_suppkey s_name s_address s_phone total_revenue]}
         [:join {:conditions [{total_revenue max_total_revenue}]}
          [:join {:conditions [{supplier_no s_suppkey}]}
           [:relation {:cte-id Revenue :col-names [supplier_no total_revenue]}]
           [:project {:projections [{s_suppkey _id} s_name s_address s_phone]}
            [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_name s_address s_phone]}]]]
          [:group-by {:columns [{max_total_revenue (max total_revenue)}]}
           [:relation {:cte-id Revenue :col-names [supplier_no total_revenue]}]]]]]
      (with-args {:start-date (LocalDate/parse "1996-01-01")
                  :end-date (LocalDate/parse "1996-04-01")})))

(def q16-part-supplier-relationship
  (-> '[:sort {:order-specs [[supplier_cnt {:direction :desc}] [p_brand] [p_type] [p_size]]}
        [:group-by {:columns [p_brand p_type p_size {supplier_cnt (count ps_suppkey)}]}
         [:distinct {}
          [:project {:projections [p_brand p_type p_size ps_suppkey]}
           [:join {:conditions [{p_partkey ps_partkey}]}
            [:semi-join {:conditions [{p_size p_size}]}
             [:project {:projections [{p_partkey _id} p_brand p_type p_size]}
              [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id {p_brand (<> p_brand ?brand)} {p_type (not (like p_type "MEDIUM POLISHED%"))} p_size]}]]
             [:table {:param ?sizes}]]
            [:anti-join {:conditions [{ps_suppkey s_suppkey}]}
             [:scan {:db-name "xtdb", :table #xt/table partsupp, :columns [ps_partkey ps_suppkey]}]
             [:project {:projections [{s_suppkey _id} s_comment]}
              [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id {s_comment (like s_comment "%Customer%Complaints%")}]}]]]]]]]]
      (with-args {:brand "Brand#45"
                  ;; :type "MEDIUM POLISHED%"

                  :sizes [{:p_size 49}
                          {:p_size 14}
                          {:p_size 23}
                          {:p_size 45}
                          {:p_size 19}
                          {:p_size 3}
                          {:p_size 36}
                          {:p_size 9}]})))

(def q17-small-quantity-order-revenue
  (-> '[:project {:projections [{avg_yearly (/ sum_extendedprice 7)}]}
        [:group-by {:columns [{sum_extendedprice (sum l_extendedprice)}]}
         [:join {:conditions [{p_partkey l_partkey} (< l_quantity small_avg_qty)]}
          [:project {:projections [{p_partkey _id} p_brand p_container]}
           [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id {p_brand (== p_brand ?brand)} {p_container (== p_container ?container)}]}]]
          [:join {:conditions [{l_partkey l_partkey}]}
           [:project {:projections [l_partkey {small_avg_qty (* 0.2 avg_qty)}]}
            [:group-by {:columns [l_partkey {avg_qty (avg l_quantity)}]}
             [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_partkey l_quantity]}]]]
           [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_partkey l_quantity l_extendedprice]}]]]]]
      (with-args {:brand "Brand#23"
                  :container "MED BOX"})))

(def q18-large-volume-customer
  (-> '[:sort {:limit 100}
        [:sort {:order-specs [[o_totalprice {:direction :desc}] [o_orderdate {:direction :desc}]]}
         [:group-by {:columns [c_name c_custkey o_orderkey o_orderdate o_totalprice {sum_qty (sum l_quantity)}]}
          [:join {:conditions [{o_orderkey l_orderkey}]}
           [:join {:conditions [{o_custkey c_custkey}]}
            [:semi-join {:conditions [{o_orderkey l_orderkey}]}
             [:project {:projections [{o_orderkey _id} o_custkey o_orderdate o_totalprice]}
              [:scan {:db-name "xtdb", :table #xt/table orders, :columns [_id o_custkey o_orderdate o_totalprice]}]]
             [:select {:conjuncts [(> sum_qty ?qty)]}
              [:group-by {:columns [l_orderkey {sum_qty (sum l_quantity)}]}
               [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_quantity]}]]]]
            [:project {:projections [{c_custkey _id} c_name]}
             [:scan {:db-name "xtdb", :table #xt/table customer, :columns [_id c_name]}]]]
           [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_quantity]}]]]]]
      (with-args {:qty 300})))

(def q19-discounted-revenue
  (-> '[:group-by {:columns [{revenue (sum disc_price)}]}
        [:project {:projections [{disc_price (* l_extendedprice (- 1 l_discount))}]}
         [:select {:conjuncts [(or (and (== p_brand ?brand1)
                                        (or (== p_container "SM CASE")
                                            (== p_container "SM BOX")
                                            (== p_container "SM PACK")
                                            (== p_container "SM PKG"))
                                        (>= l_quantity ?qty1)
                                        (<= l_quantity (+ ?qty1 10))
                                        (>= p_size 1)
                                        (<= p_size 5))
                                   (and (== p_brand ?brand2)
                                        (or (== p_container "MED BAG")
                                            (== p_container "MED BOX")
                                            (== p_container "MED PACK")
                                            (== p_container "MED PKG"))
                                        (>= l_quantity ?qty2)
                                        (<= l_quantity (+ ?qty2 10))
                                        (>= p_size 1)
                                        (<= p_size 10))
                                   (and (== p_brand ?brand3)
                                        (or (== p_container "LG CASE")
                                            (== p_container "LG BOX")
                                            (== p_container "LG PACK")
                                            (== p_container "LG PKG"))
                                        (>= l_quantity ?qty3)
                                        (<= l_quantity (+ ?qty3 10))
                                        (>= p_size 1)
                                        (<= p_size 15)))]}
          [:join {:conditions [{p_partkey l_partkey}]}
           [:project {:projections [{p_partkey _id} p_brand p_container p_size]}
            [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id p_brand p_container p_size]}]]
           [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_partkey l_extendedprice l_discount l_quantity
             {l_shipmode (or (== l_shipmode "AIR") (== l_shipmode "AIR REG"))}
             {l_shipinstruct (== l_shipinstruct "DELIVER IN PERSON")}]}]]]]]
      (with-args {:qty1 1, :qty2 10, :qty3 20
                  :brand1 "Brand#12", :brand2 "Brand#23", :brand3 "Brand#34"})))

(def q20-potential-part-promotion
  (-> '[:sort {:order-specs [[s_name]]}
        [:project {:projections [s_name s_address]}
         [:semi-join {:conditions [{s_suppkey ps_suppkey}]}
          [:join {:conditions [{n_nationkey s_nationkey}]}
           [:project {:projections [{n_nationkey _id} n_name]}
            [:scan {:db-name "xtdb", :table #xt/table nation, :columns [_id {n_name (== n_name ?nation)}]}]]
           [:project {:projections [{s_suppkey _id} s_name s_address s_nationkey]}
            [:scan {:db-name "xtdb", :table #xt/table supplier, :columns [_id s_name s_address s_nationkey]}]]]
          [:join {:conditions [{ps_partkey l_partkey} {ps_suppkey l_suppkey} (> ps_availqty sum_qty)]}
           [:semi-join {:conditions [{ps_partkey p_partkey}]}
            [:scan {:db-name "xtdb", :table #xt/table partsupp, :columns [ps_suppkey ps_partkey ps_availqty]}]
            [:project {:projections [{p_partkey _id} p_name]}
             [:scan {:db-name "xtdb", :table #xt/table part, :columns [_id {p_name (like p_name "forest%")}]}]]]
           [:project {:projections [l_partkey l_suppkey {sum_qty (* 0.5 sum_qty)}]}
            [:group-by {:columns [l_partkey l_suppkey {sum_qty (sum l_quantity)}]}
             [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_partkey l_suppkey l_quantity
               {l_shipdate (and (>= l_shipdate ?start_date)
                                (< l_shipdate ?end_date))}]}]]]]]]]
      (with-args {;:color "forest"
                  :start-date (LocalDate/parse "1994-01-01")
                  :end-date (LocalDate/parse "1995-01-01")
                  :nation "CANADA"})))

(def q21-suppliers-who-kept-orders-waiting
  (-> '[:let {:binding-sym L1}
        [:join {:conditions [{l1/l_orderkey l2/l_orderkey} (<> l1/l_suppkey l2/l_suppkey)]}
         [:join {:conditions [{l1/l_suppkey s_suppkey}]}
          [:join {:conditions [{l1/l_orderkey o_orderkey}]}
           [:rename {:prefix l1} [:select {:conjuncts [(> l_receiptdate l_commitdate)]}
             [:scan {:db-name "xtdb", :for-valid-time [:at :now], :table #xt/table lineitem, :columns [l_orderkey l_suppkey l_receiptdate l_commitdate]}]]]
           [:project {:projections [{o_orderkey _id} o_orderstatus]}
            [:scan {:db-name "xtdb", :for-valid-time [:at :now], :table #xt/table orders, :columns [_id {o_orderstatus (== o_orderstatus "F")}]}]]]
          [:semi-join {:conditions [{s_nationkey n_nationkey}]}
           [:project {:projections [{s_suppkey _id} s_nationkey s_name]}
            [:scan {:db-name "xtdb", :for-valid-time [:at :now], :table #xt/table supplier, :columns [_id s_nationkey s_name]}]]
           [:project {:projections [{n_nationkey _id} n_name]}
            [:scan {:db-name "xtdb", :for-valid-time [:at :now], :table #xt/table nation, :columns [_id {n_name (== n_name ?nation)}]}]]]]
         [:rename {:prefix l2} [:scan {:db-name "xtdb", :for-valid-time [:at :now], :table #xt/table lineitem, :columns [l_orderkey l_suppkey]}]]]
        [:sort {:limit 100}
         [:sort {:order-specs [[numwait {:direction :desc}] [s_name]]}
          [:group-by {:columns [s_name {numwait (row-count)}]}
           [:distinct {}
            [:project {:projections [s_name l1/l_orderkey]}
             [:anti-join {:conditions [{l1/l_orderkey l3/l_orderkey}]}
              [:relation {:cte-id L1 :col-names [l_orderkey l_suppkey l_receiptdate l_commitdate]}]
              [:join {:conditions [{l1/l_orderkey l3/l_orderkey} (<> l3/l_suppkey l1/l_suppkey)]}
               [:relation {:cte-id L1 :col-names [l_orderkey l_suppkey l_receiptdate l_commitdate]}]
               [:select {:conjuncts [(> l3/l_receiptdate l3/l_commitdate)]}
                [:rename {:prefix l3} [:scan {:db-name "xtdb", :table #xt/table lineitem, :columns [l_orderkey l_suppkey l_receiptdate l_commitdate]}]]]]]]]]]]]
      (with-args {:nation "SAUDI ARABIA"})))

(def q22-global-sales-opportunity
  (-> '[:let {:binding-sym Customer}
        [:semi-join {:conditions [{cntrycode cntrycode}]}
         [:project {:projections [c_custkey {cntrycode (substring c_phone 1 2)} c_acctbal]}
          [:project {:projections [{c_custkey _id} c_phone c_acctbal]}
           [:scan {:db-name "xtdb", :for-valid-time [:at :now], :table #xt/table customer, :columns [_id c_phone c_acctbal]}]]]
         [:table {:param ?cntrycodes}]]
        [:sort {:order-specs [[cntrycode]]}
         [:group-by {:columns [cntrycode {numcust (row-count)} {totacctbal (sum c_acctbal)}]}
          [:anti-join {:conditions [{c_custkey o_custkey}]}
           [:join {:conditions [(> c_acctbal avg_acctbal)]}
            [:relation {:cte-id Customer :col-names [c_custkey cntrycode c_acctbal]}]
            [:group-by {:columns [{avg_acctbal (avg c_acctbal)}]}
             [:select {:conjuncts [(> c_acctbal 0.0)]}
              [:relation {:cte-id Customer :col-names [c_custkey cntrycode c_acctbal]}]]]]
           [:scan {:db-name "xtdb", :for-valid-time [:at :now], :table #xt/table orders, :columns [o_custkey]}]]]]]
      (with-args {:cntrycodes [{:cntrycode "13"}
                               {:cntrycode "31"}
                               {:cntrycode "23"}
                               {:cntrycode "29"}
                               {:cntrycode "30"}
                               {:cntrycode "18"}
                               {:cntrycode "17"}]})))

(def queries
  [#'q1-pricing-summary-report
   #'q2-minimum-cost-supplier
   #'q3-shipping-priority
   #'q4-order-priority-checking
   #'q5-local-supplier-volume
   #'q6-forecasting-revenue-change
   #'q7-volume-shipping
   #'q8-national-market-share
   #'q9-product-type-profit-measure
   #'q10-returned-item-reporting
   #'q11-important-stock-identification
   #'q12-shipping-modes-and-order-priority
   #'q13-customer-distribution
   #'q14-promotion-effect
   #'q15-top-supplier
   #'q16-part-supplier-relationship
   #'q17-small-quantity-order-revenue
   #'q18-large-volume-customer
   #'q19-discounted-revenue
   #'q20-potential-part-promotion
   #'q21-suppliers-who-kept-orders-waiting
   #'q22-global-sales-opportunity])
