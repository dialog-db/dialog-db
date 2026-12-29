; meta: what branches a device holds and what they track, from tonk's
; rust/tonk-core/assets/library/meta.yaml at 1d7b904. Read after core, whose
; `:replica/subject`, `:branch/name` and `:branch/replica` name dialog's own
; facts: these are tonk's, written to a repository's `meta` branch, and have
; names of their own here.
;
; Nothing is seeded: the worker writes these rows.

; A serialized `SiteAddress` a peer is reachable at. Zero or more, on the entity
; that `:held/profile` names.
(concept :peer/address :the tonk.dialog.peer/address :as bytes)

; The repository this replica is a view of.
(concept :held/subject :the xyz.tonk.replica/subject :as entity)

; The peer holding it.
(concept :held/profile :the xyz.tonk.replica/profile :as entity)

; A peer's copy of a repository, derived from its profile and subject.
(concept :meta/replica :the xyz.tonk.meta/replica :as {:subject entity :profile entity})
(rule (deduce (?this :meta/replica {:subject ?subject :profile ?profile}))
  (?this :held/subject ?subject)
  (?this :held/profile ?profile))

; The branch's name on this replica.
(concept :track/name :the xyz.tonk.branch/name :as text)

; The replica this branch lives on.
(concept :track/replica :the xyz.tonk.branch/replica :as entity)

; A branch of a repository on this device, derived from its replica and name.
; Its revision is dialog's own fact, in the session.
; GAP: the YAML's `dialog.branch/revision` says no layer.
(concept :meta/branch :the xyz.tonk.meta/branch :as {:name text :replica entity :revision entity})
(rule (deduce (?this :meta/branch {:name ?name :replica ?replica :revision ?revision}))
  (?this :track/name ?name)
  (?this :track/replica ?replica)
  (?this :branch/revision ?revision :in :session))

; The branch a local branch follows.
(concept :branch/upstream :the tonk.dialog.branch/upstream :as entity)

; The branch a replica is on. One value: a second replaces the first.
(concept :replica/active-branch :the tonk.dialog.replica/active-branch :as entity)
