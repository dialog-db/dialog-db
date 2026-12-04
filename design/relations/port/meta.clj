; meta: the `meta` branch, what branches exist and what they track, ported
; from tonk's rust/tonk-core/assets/library/meta.yaml (129 lines). Form by
; form, in the source's order. Conventions: FINDINGS.md.
;
; PROPOSED: descriptions are comments, as in issue.clj (1 attribute, 13
; concept fields, 4 concepts).

; The `meta` branch — what branches exist and what they track.
;
; Every repository has a content branch that replicates and a `meta`
; branch that does not. `meta` is this device's bookkeeping about the
; repository: which branches it has, what each one tracks, and which
; one is active.
;
; The vocabulary is dialog's wherever dialog has one. Which branch is
; active and what a branch tracks are tonk's, under `tonk.dialog.*`
; until dialog adopts them.
;
; Nothing here is seeded. These declarations name rows the worker
; writes to a `meta` branch.

; Where a peer is reachable.
;
; A peer and a profile are one entity in two roles:
; `dialog.replica/peer` names the peer holding a replica — this
; device locally, a serving service remotely — so the address is an
; attribute on that entity rather than a concept of its own.
;
; A serialized dialog `SiteAddress`: dag-cbor bytes the capability
; layer dials directly. Zero or more, since a peer may be reachable
; several ways — including locally, `idb:` in a browser and `file:///`
; natively.
;
; [...] A serialized `SiteAddress` a peer is reachable at — the opaque
; payload used to locate it. Zero or more, on the entity that
; `xyz.tonk.replica/profile` names.
;
; The source says "zero or more" twice but declares no `pick: :all`, so
; it reads the newest claim. Ported as written (`:one`); this looks like
; a bug in the source, not a notation question. YAML 15-38.
(claim (entity :peer/address bytes)
  {:the :tonk.dialog.peer/address :cardinality :one})

; A replica — a peer's copy of a repository.
;
; Derived from `(profile, subject)`: the same pair always names the
; same replica, and two peers holding one repository have different
; ones. Spelled `xyz.tonk.*`, not `dialog.*`: the `dialog.` namespace is
; reserved [...]. YAML 40-64.

; The repository this replica is a view of.
(claim (entity :replica/subject entity)
  {:the :xyz.tonk.replica/subject :cardinality :one})

; The peer holding it; `profile` is dialog's word for it.
(claim (entity :replica/profile entity)
  {:the :xyz.tonk.replica/profile :cardinality :one})

; A peer's copy of a repository — `this` is the replica, derived from its
; profile and subject.
;
; The derivation "from its profile and subject" is the worker's, not a
; rule's; in the source it is implied by asserting `replica!:` without
; `this:`. Nothing here says it; see FINDINGS.md "entity derivation".
(query (?replica :replica {:subject ?subject :profile ?profile})
  (?replica :replica/subject ?subject
            :replica/profile ?profile))

; A branch of a repository on this device.
;
; Derived from `(replica, name)`. Asking which branches a replica has
; means asking for these; `meta` enumerates itself among them.
;
; `revision` is where the branch currently points — git's lowercase
; "head", distinct from which branch is active. YAML 66-89.

; The branch's name on this replica.
;
; `:branch/name` here is `xyz.tonk.branch/name`; version-control.yaml reads
; `dialog.branch/name` under the same field label `name` of a branch. The
; first port named both claims `:branch/name`, a collision of short names
; over two attributes. Fixed by naming every `dialog.*` claim after its
; attribute (`:dialog.branch/name`). See FINDINGS.md "short names".
(claim (entity :branch/name text)
  {:the :xyz.tonk.branch/name :cardinality :one})

; The replica this branch lives on.
(claim (entity :branch/replica entity)
  {:the :xyz.tonk.branch/replica :cardinality :one})

; The current revision — where this branch is now.
;
; `dialog.branch/revision` is also declared by version-control.yaml
; (`version-control/head`) and core.yaml (`db/branch`). Each library
; claims it again under its own short name; see FINDINGS.md "one
; attribute, several claims".
(claim (entity :dialog.branch/revision entity)
  {:the :dialog.branch/revision :cardinality :one})

; A branch of a repository on this device — `this` is the branch, derived
; from its replica and name.
(query (?branch :branch {:name ?name :replica ?replica :revision ?revision})
  (?branch :branch/name ?name
           :branch/replica ?replica
           :dialog.branch/revision ?revision))

; What a local branch tracks.
;
; One attribute, entity to entity: this branch follows that one. Both
; are ordinary branches on ordinary replicas, differing only in which
; peer holds them.
;
; Everything else about the upstream is a traversal:
;
;   upstream -> branch/replica -> replica/subject   which repository
;                              -> replica/profile   which peer
;                                 -> peer/address   where to reach it
;
; Dialog holds this relationship in a cell rather than as facts, so
; there is no `dialog.*` attribute to reuse.
;
; The upstream a local branch follows — `this` is the local branch doing
; the following.
;
; A one-field concept in the source (`branch/upstream` with field
; `upstream`). Here the claim is the whole of it: no query is needed to
; read or write it. YAML 91-113.
(claim (entity :branch/upstream entity)
  {:the :tonk.dialog.branch/upstream :cardinality :one})

; The traversal the comment above describes, which the source leaves as
; prose, is one query here. Added for illustration and marked so; it is
; not in the source. NOT IN SOURCE.
; (query (?branch :branch/reachable-at ?address)
;   (?branch :branch/upstream ?upstream)
;   (?upstream :branch/replica ?replica)
;   (?replica :replica/profile ?peer)
;   (?peer :peer/address ?address))

; Which branch this replica is on.
;
; Named `active` after Mercurial's active bookmark; git's `HEAD` means
; two things, and `dialog.branch/revision` is already the other one.
;
; Cardinality-one makes "one active branch" a property of the data: a
; second assert supersedes the first.
;
; The branch a replica is currently on — `this` is the replica.
; A one-field concept in the source; the claim is the whole of it.
; YAML 115-129.
(claim (entity :replica/active-branch entity)
  {:the :tonk.dialog.replica/active-branch :cardinality :one})
