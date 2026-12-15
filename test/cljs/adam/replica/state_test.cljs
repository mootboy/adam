(ns adam.replica.state-test
  (:require [adam.replica.state :as state]
            [cljs.test :refer [deftest is]]
            ["node:fs" :refer [mkdirSync mkdtempSync readFileSync rmSync statSync writeFileSync]]
            ["node:os" :refer [tmpdir]]
            ["node:path" :refer [dirname join]]
            ["yaml" :as yaml]))

(def test-uuid "0199a11d-0fe1-7000-8000-000000000001")

(defn- read-yaml! [path]
  (js->clj (.parse yaml (readFileSync path "utf8")) :keywordize-keys true))

(defn- write-yaml-state! [path user-uuid]
  (mkdirSync (dirname path) #js {:recursive true :mode 448})
  (writeFileSync path (str "version: 1\nuser-uuid: " user-uuid "\n") "utf8"))

(deftest identity-is-created-once-in-yaml-with-owner-only-permissions
  (let [agent-dir (mkdtempSync (join (tmpdir) "adam-state-test-"))]
    (try
      (let [created (state/load-or-create! agent-dir (constantly test-uuid))
            loaded (state/load-or-create! agent-dir
                                          (fn [] (throw (js/Error. "must not replace state"))))
            config-path (join agent-dir "adam" "config.yaml")
            parsed (read-yaml! config-path)]
        (is (= created loaded))
        (is (= {:version 1
                :user-uuid test-uuid
                :path config-path}
               created))
        ;; On-disk keys are standard Clojure kebab-case.
        (is (= {:version 1 :user-uuid test-uuid} parsed))
        (when-not (= "win32" js/process.platform)
          (is (= 384 (bit-and 511 (.-mode (statSync config-path)))))))
      (finally
        (rmSync agent-dir #js {:recursive true :force true})))))

(deftest existing-identity-is-retained-across-load
  (let [agent-dir (mkdtempSync (join (tmpdir) "adam-retain-test-"))]
    (try
      (let [config-path (join agent-dir "adam" "config.yaml")]
        (write-yaml-state! config-path test-uuid)
        (let [loaded (state/load-or-create! agent-dir
                                            (fn [] (throw (js/Error. "must not regenerate identity"))))]
          (is (= test-uuid (:user-uuid loaded)))
          (is (= config-path (:path loaded)))))
      (finally
        (rmSync agent-dir #js {:recursive true :force true})))))

(deftest host-load-creates-identity-at-the-config-home
  (let [root (mkdtempSync (join (tmpdir) "adam-host-state-test-"))]
    (try
      (let [config-home (join root "config")
            config-path (join config-home "adam" "config.yaml")
            loaded (state/load-or-create-host!
                    {:config-home config-home :uuid-fn (constantly test-uuid)})]
        (is (= test-uuid (:user-uuid loaded)))
        (is (= config-path (:path loaded)))
        (is (= {:version 1 :user-uuid test-uuid} (read-yaml! config-path))))
      (finally
        (rmSync root #js {:recursive true :force true})))))

(deftest concurrent-creator-returns-the-published-identity
  (let [root (mkdtempSync (join (tmpdir) "adam-concurrent-test-"))]
    (try
      (let [loaded (state/load-or-create-host!
                    {:config-home root
                     :uuid-fn (fn []
                                ;; Publish a competing identity after the first read missed.
                                (state/load-or-create-host!
                                 {:config-home root :uuid-fn (constantly test-uuid)})
                                "discarded-uuid")})]
        (is (= test-uuid (:user-uuid loaded)))
        (is (= {:version 1 :user-uuid test-uuid} (read-yaml! (:path loaded)))))
      (finally
        (rmSync root #js {:recursive true :force true})))))

(deftest malformed-canonical-state-fails-without-regenerating-the-identity
  (let [root (mkdtempSync (join (tmpdir) "adam-malformed-test-"))
        config-path (join root "adam" "config.yaml")]
    (try
      (mkdirSync (dirname config-path) #js {:recursive true :mode 448})
      (doseq [payload ["version: [unterminated" "version: one\nuser-uuid: invalid\n"]]
        (writeFileSync config-path payload "utf8")
        (is (thrown-with-msg?
             js/Error
             #"invalid adam identity"
             (state/load-or-create-host!
              {:config-home root
               :uuid-fn (fn [] (throw (js/Error. "must not regenerate identity")))})))
        (is (= payload (readFileSync config-path "utf8"))))
      (finally
        (rmSync root #js {:recursive true :force true})))))

(deftest non-file-canonical-state-does-not-create-a-new-identity
  (let [root (mkdtempSync (join (tmpdir) "adam-unreadable-test-"))
        config-path (join root "adam" "config.yaml")
        generated? (atom false)]
    (try
      (mkdirSync config-path #js {:recursive true :mode 448})
      (is (thrown? js/Error
                   (state/load-or-create-host!
                    {:config-home root
                     :uuid-fn (fn [] (reset! generated? true) test-uuid)})))
      (is (false? @generated?))
      (is (.isDirectory (statSync config-path)))
      (finally
        (rmSync root #js {:recursive true :force true})))))