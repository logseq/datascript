(ns datascript.test.storage
  (:require
   [clojure.edn :as edn]
   #_[clojure.java.io :as io]
   [clojure.test :as t :refer [is are deftest testing]]
   #_[cognitect.transit :as transit]
   [datascript.core :as d]
   [datascript.db :as db]
   [datascript.storage :as storage]
   [me.tonsky.persistent-sorted-set :as pss]
   #_[datascript.test.core :as tdc]))

(defrecord Storage [*disk *reads *writes *deletes]
  storage/IStorage
  (-store [_ addr+data-seq _delete-addrs]
    (doseq [[addr data] addr+data-seq]
      (vswap! *disk assoc addr (pr-str data))
      (when *writes (vswap! *writes conj addr))))

  (-restore [_ addr]
    (when *reads
      (vswap! *reads conj addr))
    (-> @*disk (get addr) edn/read-string))

  #_(-list-addresses [_]
                     (keys @*disk))

  #_(-delete [_ addrs-seq]
             (doseq [addr addrs-seq]
               (vswap! *disk dissoc addr)
               (when *deletes
                 (vswap! *deletes conj addr)))))

(defn make-storage [& [opts]]
  (map->Storage
   {:*disk    (volatile! {})
    :*reads   (when (:stats opts)
                (volatile! []))
    :*writes  (when (:stats opts)
                (volatile! []))
    :*deletes (when (:stats opts)
                (volatile! []))}))

(defn reset-stats [storage]
  (vreset! (:*reads storage) [])
  (vreset! (:*writes storage) [])
  (vreset! (:*deletes storage) []))

(defn small-db [& [opts]]
  (-> (d/empty-db nil (merge {:branching-factor 32, :ref-type :strong} opts))
      (d/db-with [[:db/add 1 :name "Ivan"]
                  [:db/add 2 :name "Oleg"]
                  [:db/add 3 :name "Petr"]])))

(defn large-db [& [opts]]
  (d/db-with
   (d/empty-db nil (merge {:branching-factor 32, :ref-type :strong} opts))
   (map #(vector :db/add % :str (str %)) (range 1 1001))))

(deftest mixed-avet-roundtrip
  (doseq [n [3 6 33 384]]
    (let [storage (make-storage)
          values [9 "m" (js/Date. 1)]
          ids (range 1 (inc n))
          value #(nth values (mod (dec %) 3))
          facts (mapv #(d/datom % :x (value %)) ids)
          db (d/init-db facts {:x {:db/index true}})
          ;; Native comparisons allow 9 < "m" < #inst 1ms < 9. Preserve that
          ;; physical sequence across pages rather than sorting it in CLJS.
          avet (pss/from-sorted-array db/cmp-datoms-avet (to-array facts))
          reopen (fn [db] (d/store db storage) (d/restore storage))
          before (reopen (assoc db :avet avet))
          survivors (filter odd? ids)]
      (doseq [v values]
        (let [expected (filter #(= v (value %)) ids)]
          (is (= expected (map :e (d/datoms before :avet :x v))))
          (is (= (set expected)
                 (set (d/q '[:find [?e ...] :in $ ?v :where [?e :x ?v]] before v))))))
      (let [after (d/db-with before (for [e ids :when (even? e)]
                                      [:db/retract e :x (value e)]))
            reopened (reopen after)
            added (reopen (d/db-with reopened [[:db/add 2 :x "m"]]))
            removed (reopen (d/db-with added [[:db/retract 2 :x]]))]
        (is (= (range 5 (inc n) 6) (map :e (d/datoms after :avet :x "m"))))
        (is (= (range 2 (inc n) 3) (map :e (d/datoms before :avet :x "m"))))
        (is (= survivors (map :e (d/datoms reopened :avet :x))))
        (is (= (cons 2 (range 5 (inc n) 6)) (map :e (d/datoms added :avet :x "m"))))
        (is (= survivors (map :e (d/datoms removed :avet :x))))))))

(deftest single-type-survivors
  (let [storage (make-storage)
        facts (mapv #(d/datom %1 :x %2) (range 1 5) [9 "m" (js/Date. 1) 2])
        db (d/init-db facts {:x {:db/index true}})
        avet (pss/from-sorted-array db/cmp-datoms-avet (to-array facts))]
    (d/store (assoc db :avet avet) storage)
    (d/store (d/db-with (d/restore storage) [[:db/retract 2 :x] [:db/retract 3 :x]]) storage)
    (let [reopened (d/restore storage)]
      (is (= [9 2] (map :v (d/datoms reopened :avet :x))))
      (is (= [4] (map :e (d/datoms reopened :avet :x 2)))))))

(deftest test-basics
  (testing "empty db"
    (let [db      (d/empty-db)
          storage (make-storage {:stats true})]
      (d/store db storage)
      (is (= 5 (count @(:*writes storage))))
      (let [db' (d/restore storage)]
        (is (= 2 (count @(:*reads storage))))   ;; read root + tail
        (is (= db db'))                         ;; read eavt
        (is (= 3 (count @(:*reads storage)))))))

  (testing "small db"
    (let [db      (small-db)
          storage (make-storage {:stats true})]
      (testing "store"
        (d/store db storage)
        (is (= 0 (count @(:*reads storage))))
        (is (= 5 (count @(:*writes storage)))))  ;; write root, tail + 1 level * 3 indexes
      (testing "restore"
        (let [db' (d/restore storage)]
          (is (= 2 (count @(:*reads storage)))) ;; read root + tail
          (is (= db db'))                       ;; read eavt
          (is (= 3 (count @(:*reads storage))))
          (vec (d/datoms db' :aevt))            ;; read aevt
          (is (= 4 (count @(:*reads storage))))
          (vec (d/datoms db' :avet))            ;; read avet
          (is (= 5 (count @(:*reads storage)))))

        (testing "count"
          (reset-stats storage)
          (let [db' (d/restore storage)]
            (count db')
            (is (= 2 (count @(:*reads storage))))))

        (testing "settings"
          (let [db' (d/restore storage)]
            (is (= {:branching-factor 32, :ref-type :strong} (d/settings db'))))))))

  (testing "large db"
    (let [db      (large-db)
          storage (make-storage {:stats true})]

      (testing "store"
        (d/store db storage)
        (is (= 135 (count @(:*writes storage))))  ;; root, tail, avet root + 66 * 2 indexes

        (d/store db)
        (is (= 135 (count @(:*writes storage))))) ;; store nothing if nothing changed

      (testing "restore"
        (let [db' (d/restore storage)]
          (is (= 2 (count @(:*reads storage)))) ;; read root + tail

          (is (= [1 :str "1"] (-> (d/datoms db' :eavt) first ((juxt :e :a :v)))))
          ;; TODO: lazy compute the `till` path for set/-slice
          (is (= 7 (count @(:*reads storage)))) ;; eavt root + 2 levels

          (first (d/datoms db' :eavt))
          (is (= 7 (count @(:*reads storage)))) ;; second time no read

          (vec (d/datoms db' :eavt))
          (is (= 68 (count @(:*reads storage))))

          (vec (d/datoms db' :eavt))
          (is (= 68 (count @(:*reads storage)))) ;; second time no read

          (is (= db db'))
          (is (= (:eavt db) (:eavt db')))
          (is (= (:aevt db) (:aevt db')))
          (is (= (:avet db) (:avet db')))))

      (testing "count"
        (reset-stats storage)
        (let [db' (d/restore storage)]
          (= 1000 (count db'))
          (is (= 2 (count @(:*reads storage))))))

      (testing "incremental store"
        (reset-stats storage)
        (let [db' (d/db-with db [[:db/add 1001 :str "1001"]])]
          (d/store db')
          (is (= 8 (count @(:*writes storage))))))) ;; root, tail + 3 leves * 2 indexes
    ))

(deftest test-db-with-tail
  (testing "db-with-tail retracts stale cardinality/one values when replaying tail datoms"
    (let [schema {:block/updated-at {:db/index true}}
          db     (-> (d/empty-db schema)
                     (d/db-with [[:db/add 1 :block/updated-at 2]]))
          tail   [[(db/datom 1 :block/updated-at 1772979060646 536870915 true)]
                  [(db/datom 1 :block/updated-at 1772979061145 536870916 true)]]
          db'    (storage/db-with-tail db tail)]
      (is (= [1772979061145]
             (mapv :v (d/datoms db' :avet :block/updated-at))))))

  (testing "restore replays stored tail without leaving stale cardinality/one values"
    (let [schema  {:block/updated-at {:db/index true}}
          storage (make-storage {:stats true})
          db      (-> (d/empty-db schema {:storage          storage
                                          :branching-factor 32
                                          :ref-type         :strong})
                      (d/db-with [[:db/add 1 :block/updated-at 2]]))
          tail    [[(db/datom 1 :block/updated-at 1772979060646 536870915 true)]
                   [(db/datom 1 :block/updated-at 1772979061145 536870916 true)]]]
      (d/store db)
      (storage/store-tail db tail)
      (is (= [1772979061145]
             (mapv :v (d/datoms (d/restore storage) :avet :block/updated-at))))))

  (testing "restore drops tail groups rejected by unique constraints"
    (let [schema  {:block/uuid  {:db/unique :db.unique/identity}
                   :block/title {}}
          storage (make-storage {:stats true})
          db      (-> (d/empty-db schema {:storage          storage
                                          :branching-factor 32
                                          :ref-type         :strong})
                      (d/db-with [[:db/add 1 :block/uuid "u1"]]))
          tail    [[(db/datom 2 :block/uuid "u1" 536870915 true)
                    (db/datom 2 :block/title "Title" 536870915 true)]
                   [(db/datom 3 :block/title "Later" 536870916 true)]]]
      (d/store db)
      (storage/store-tail db tail)
      (let [db' (d/restore storage)]
        (is (= [1]
               (mapv :e (d/datoms db' :avet :block/uuid "u1"))))
        (is (= []
               (mapv (juxt :e :a :v) (d/datoms db' :eavt 2))))
        (is (= [[3 :block/title "Later"]]
               (mapv (juxt :e :a :v) (d/datoms db' :eavt 3))))
        (is (= 536870916 (:max-tx db')))))))

;; Commented out test-gc test-file-storage tests and helpers b/c they are not implemented in cljs

;; (defmacro with-dir [dir & body]
;;   `(let [dir# ^java.io.File (io/file ~dir)]
;;      (try
;;        (.mkdirs dir#)
;;        ~@body
;;        (finally
;;          (doseq [file# (reverse (file-seq dir#))]
;;            (.delete ^java.io.File file#))))))

;; (def temp-dir
;;   "target/test_storage")

;; (defn streaming-edn-storage [dir]
;;   (d/file-storage dir))

;; (defn inmemory-edn-storage [dir]
;;   (d/file-storage dir
;;     {:freeze-fn pr-str
;;      :thaw-fn   edn/read-string}))

;; (defn streaming-transit-json-storage [dir]
;;   (d/file-storage dir
;;     {:read-fn  (fn [is]
;;                  (transit/read (transit/reader is :json)))
;;      :write-fn (fn [os o]
;;                  (transit/write (transit/writer os :json) o))}))

;; (defn inmemory-transit-json-storage [dir]
;;   (d/file-storage dir
;;     {:freeze-fn tdc/transit-write-str
;;      :thaw-fn tdc/transit-read-str}))

;; (defn streaming-transit-msgpack-storage [dir]
;;   (d/file-storage dir
;;     {:read-fn  (fn [is]
;;                  (transit/read (transit/reader is :msgpack)))
;;      :write-fn (fn [os o]
;;                  (transit/write (transit/writer os :msgpack) o))}))

#_(deftest test-file-storage
    (doseq [[format storage] [["streaming-edn"             (streaming-edn-storage temp-dir)]
                              ["inmemory-edn"              (inmemory-edn-storage temp-dir)]
                              ["streaming-transit-json"    (streaming-transit-json-storage temp-dir)]
                              ["inmemory-transit-json"     (inmemory-transit-json-storage temp-dir)]
                              ["streaming-transit-msgpack" (streaming-transit-msgpack-storage temp-dir)]]
            ref       [:strong :soft :weak]
            order     [32 64 512]
            :let      [opts {:branching-factor order, :ref-type ref}]
            [size db] [["empty" (d/empty-db nil opts)
                        "small" (small-db opts)
                        "large" (large-db opts)]]]
      (testing (str "storage: " format)
        (testing (str "ref-type: " ref)
          (testing (str "branching-factor: " order)
            (testing (str "size: " size)
              (with-dir temp-dir
                (d/store db storage)
                (let [db'     (d/restore storage)]
                  (is (= db db'))
                  (is (= (:eavt db) (:eavt db')))
                  (is (= (:aevt db) (:aevt db')))
                  (is (= (:avet db) (:avet db')))))))))))

#_(deftest test-gc
    (let [storage (make-storage {:stats true})]
      (let [db (large-db {:storage storage})]
        (d/store db)
        (is (= 135 (count (d/addresses db))))
        (is (= 135 (count (storage/-list-addresses storage))))
        (is (= (d/addresses db) (set (storage/-list-addresses storage))))

        (let [db' (d/db-with db [[:db/add 1001 :str "1001"]])]
          (d/store db')
          (is (> (count (storage/-list-addresses storage))
                 (count (d/addresses db'))))

        ;; no GC because both dbs are alive
          (d/collect-garbage storage)
          (is (= (into (set (d/addresses db))
                       (set (d/addresses db')))
                 (set (storage/-list-addresses storage))))
          (is (= 0 (count @(:*deletes storage))))))

    ;; if we lose other refs, GC will happen
      (let [db'' (d/restore storage)]
        (d/collect-garbage storage)
        (is (= (d/addresses db'') (set (storage/-list-addresses storage))))
        (is (= 6 (count @(:*deletes storage)))))

      (testing "don’t delete currently stored db"
        (System/gc)
        (d/collect-garbage storage)
        (is (pos? (count (storage/-list-addresses storage)))))))

(deftest test-store-keeps-older-db-readable
  (testing "storing a newer db does not rewrite the nodes an older stored db points at"
    (let [storage (make-storage)
          db0     (large-db)
          _       (d/store db0 storage)
          root0   (-> @(:*disk storage) (get 0))
          db1     (d/db-with db0 (map #(vector :db/add % :str (str "changed " %)) (range 1 301)))
          _       (d/store db1)
          ;; the storage as it is now, read through db0's root record
          view    (reify storage/IStorage
                    (-store [_ _ _] nil)
                    (-restore [_ addr]
                      (case addr
                        0 (edn/read-string root0)
                        1 []
                        (-> @(:*disk storage) (get addr) edn/read-string))))
          db0'    (d/restore view)]
      (is (= (vec (map (juxt :e :a :v) (d/datoms db0 :eavt)))
             (vec (map (juxt :e :a :v) (d/datoms db0' :eavt))))))))

(deftest test-conn
  (let [storage (make-storage {:stats true})
        conn    (d/create-conn nil {:storage          storage
                                    :branching-factor 32
                                    :ref-type         :strong})]
    (is (= 5 (count @(:*writes storage)))) ;; initial store

    (d/transact! conn [[:db/add 1 :name "Ivan"]])
    (is (= 6 (count @(:*writes storage))))
    (is (= @#'storage/tail-addr (last @(:*writes storage))))

    ;; only writing tail
    (d/transact! conn [[:db/add 2 :name "Oleg"]])
    (is (= 7 (count @(:*writes storage))))
    (is (= @#'storage/tail-addr (last @(:*writes storage))))
    (is (= 2 (count (:tx-tail @(:atom conn)))))
    (is (= 2 (count (apply concat (:tx-tail @(:atom conn))))))

    ;; bigger tx, still writing tail
    (d/transact! conn (mapv #(vector :db/add % :name (str %)) (range 3 33)))
    (is (= 8 (count @(:*writes storage))))
    (is (= @#'storage/tail-addr (last @(:*writes storage))))
    (is (= 3 (count (:tx-tail @(:atom conn)))))
    (is (= 32 (count (apply concat (:tx-tail @(:atom conn))))))

    ;; tail overflows, flush db
    (d/transact! conn [[:db/add 33 :name "Petr"]])
    (is (= 16 (count @(:*writes storage))))

    ;; and start over
    (d/transact! conn [[:db/add 34 :name "Anna"]])
    (is (= 17 (count @(:*writes storage))))
    (is (= @#'storage/tail-addr (last @(:*writes storage))))

    ;; restore conn with tail
    (let [conn' (d/restore-conn storage)]
      (is (= @conn @conn'))

      ;; transact keeps working on restored conn
      (d/transact! conn' [[:db/add 35 :name "Vera"]])
      (is (= 18 (count @(:*writes storage))))
      (is (= @#'storage/tail-addr (last @(:*writes storage))))

      ;; overflow keeps working on restored conn
      (d/transact! conn' (mapv #(vector :db/add % :name (str %)) (range 36 80)))
      (is (= 28 (count @(:*writes storage))))
      (is (= @#'storage/tail-addr (last @(:*writes storage))))

      ;; restore conn without tail
      (let [conn'' (d/restore-conn storage)]
        (is (= @conn' @conn''))

        (d/transact! conn'' [[:db/add 80 :name "Ilya"]])
        (is (= 29 (count @(:*writes storage))))
        (is (= @#'storage/tail-addr (last @(:*writes storage))))

        ;; gc on conn
        #_(is (> (count (storage/-list-addresses storage))
                 (count (d/addresses @(:db-last-stored (meta conn''))))))

        #_(d/collect-garbage storage)
        #_(is (= (count (storage/-list-addresses storage))
                 (count (d/addresses @(:db-last-stored (meta conn''))))))

        (let [conn''' (d/restore-conn storage)]
          (is (= @conn'' @conn''')))))))


; (t/test-ns *ns*)
; (t/run-test-var #'test-conn)

#_(comment
  (let [serializable (with-open [is (io/input-stream (io/file "/Users/tonsky/ws/roam/db_3M.json_transit"))]
                       (transit/read (transit/reader is :json)))]
    (def db (d/from-serializable serializable {:branching-factor 512}))
    (count db))

  (count db)

  (def storage
    (streaming-edn-storage "target/db_streaming_edn")
    #_(inmemory-edn-storage "target/db_inmemory_edn")
    #_(streaming-transit-json-storage "target/db_streaming_transit_json")
    #_(inmemory-transit-json-storage "target/db_inmemory_transit_json")
    #_(streaming-transit-msgpack-storage "target/db_streaming_transit_msgpack"))

  (d/store db storage)

  (def db'
    (d/restore storage))

  (count (d/addresses db))
  (count (d/addresses db'))
  (count (storage/-list-addresses storage))
  (d/collect-garbage storage)

  (first (:eavt db'))

  (->> (:eavt db')
       (drop 5000)
       (take 5000)))
