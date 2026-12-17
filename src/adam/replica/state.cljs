(ns adam.replica.state
  (:require [clojure.string :as string]
            [cljs.spec.alpha :as s]
            ["node:crypto" :refer [randomUUID]]
            ["node:fs" :refer [chmodSync closeSync fsyncSync linkSync mkdirSync
                               openSync readFileSync rmSync writeFileSync]]
            ["node:os" :refer [homedir]]
            ["node:path" :as node-path :refer [join]]
            ["yaml" :as yaml]))

(def ^:private state-version 1)

;; Core identity is a non-secret permanent user UUID, persisted as closed YAML 1.2
;; in the same style as connection.yaml and derivations.yaml. Keys use standard
;; Clojure kebab-case so the on-disk shape matches the Clojure keywords directly.

(defn- bounded-text [limit]
  (s/and string? #(not (string/blank? %))
         #(<= (.byteLength js/Buffer % "utf8") limit)))

(s/def ::version #{1})
(s/def ::user-uuid (bounded-text 4096))
(s/def ::state (s/and (s/keys :req-un [::version ::user-uuid])
                      #(every? #{:version :user-uuid} (keys %))))

(defn- parse-state [config-path]
  (let [document (.parseDocument yaml
                                 (readFileSync config-path "utf8")
                                 #js {:version "1.2" :uniqueKeys true :merge false})]
    (when (seq (.-errors document))
      (throw (js/Error. (str "invalid adam identity YAML at " config-path))))
    (let [parsed (js->clj (.toJS document #js {:maxAliasCount 0}) :keywordize-keys true)]
      (when-not (s/valid? ::state parsed)
        (throw (js/Error. (str "invalid adam identity at " config-path))))
      {:version (:version parsed)
       :user-uuid (:user-uuid parsed)
       :path config-path})))

(defn- read-state-if-present [config-path]
  (try
    (parse-state config-path)
    (catch :default error
      ;; ENOENT means "no state yet"; any other error (malformed, unreadable,
      ;; schema-invalid) fails visible rather than silently regenerating the
      ;; permanent principal.
      (if (= "ENOENT" (.-code error))
        nil
        (throw error)))))

(defn- create-state-if-absent! [config-path user-uuid]
  (when-not (and (string? user-uuid) (not (string/blank? user-uuid)))
    (throw (js/Error. "generated adam user UUID is empty")))
  (let [state-dir (.dirname node-path config-path)
        temp-path (str config-path "." js/process.pid "." (randomUUID) ".tmp")]
    (mkdirSync state-dir #js {:recursive true :mode 448})
    (let [payload (str (.stringify yaml
                                   (clj->js {:version state-version :user-uuid user-uuid})
                                   #js {:version "1.2" :lineWidth 0}))
          fd (openSync temp-path "wx" 384)]
      (try
        (writeFileSync fd payload "utf8")
        (fsyncSync fd)
        (finally (closeSync fd))))
    ;; linkSync is atomic: a concurrent creator wins the name and this process
    ;; observes EEXIST, then reads back the winner's identity instead of
    ;; minting a second principal.
    (try
      (linkSync temp-path config-path)
      (chmodSync config-path 384)
      (catch :default create-error
        (when-not (= "EEXIST" (.-code create-error))
          (throw create-error))))
    (try
      (rmSync temp-path #js {:force true})
      (catch :default _ nil))
    (read-state-if-present config-path)))

(defn load-or-create!
  ([agent-dir]
   (load-or-create! agent-dir randomUUID))
  ([agent-dir uuid-fn]
   (let [config-path (join agent-dir "adam" "config.yaml")]
     (or (read-state-if-present config-path)
         (create-state-if-absent! config-path (uuid-fn))))))

(defn- configured-config-home []
  (let [configured (aget js/process.env "XDG_CONFIG_HOME")]
    (if (and configured (not (string/blank? configured)))
      configured
      (join (homedir) ".config"))))

(defn load-or-create-host!
  ([]
   (load-or-create-host! {}))
  ([{:keys [config-home uuid-fn]
     :or {config-home (configured-config-home)
          uuid-fn randomUUID}}]
   (load-or-create! config-home uuid-fn)))