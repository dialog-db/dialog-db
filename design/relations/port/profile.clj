; profile: the Tonk Hub's library, seeded onto the PROFILE repository's
; meta branch. Ported from tonk's
; rust/tonk-core/assets/library/profile.yaml (9,241 lines). Form by form,
; in the source's order. Conventions: FINDINGS.md and the ports beside
; this file (prose-editor.clj, version-control.clj, table.clj,
; tree-inspector.clj, notebook.clj).
;
; PROPOSED: descriptions are comments, as in issue.clj.
;
; Tonk profile library — the minimal standard library seeded onto the
; profile repository's meta branch.
;
; The profile branch only backs the Tonk Hub at `/`: a picker over the
; spaces this profile can open. It does NOT render workspaces, boards,
; sheets, inspectors, or any artifact view — those live on each space's
; own content branch and are seeded from the full `core.yaml`. [...]
;
; Lowering runs `analyze_local` (no running system), so every `&anchor` /
; bare-name reference must resolve within this file. [...] YAML 1-14.
;
; Which branch this file is on decides one convention, used throughout.
; core.clj is NOT installed on the profile branch: the source says over and
; over that a definition living only in core.yaml "is unreachable from
; here". So every attribute profile.yaml re-declares from core (the site,
; route, element, session, repository and intent attributes) is claimed
; again here, under the SAME short name core.clj uses, as version-control.clj
; and meta.clj re-claim `:branch/revision`. Two identical claims of one
; attribute, one per branch. See FINDINGS.md "one attribute, several claims".
;
; Names. A claim is named after its stored attribute without `xyz.tonk.`
; (`xyz.tonk.space/name` is `:space/name`), as in tree-inspector.clj. A
; one-field concept is just its claim; where the concept's name differs from
; its attribute's (`account/active` over `xyz.tonk.account/activated-at`),
; the concept's name survives only as the prefix of the relations its views
; hang off (`:account.active/recovery-setup`). A view facet other than `ui`
; is its own relation, `:<model>/<facet>` or `:<model.path>/<facet>`.

; A space the account has access to. These convergent directory records
; live on the profile repository's main branch — one per repository across
; the account, with `local` overlaid by each device. The Hub queries them in
; the top site's `with="main@profile:tonk"` context so the user can pick
; which space to open or replicate locally.
;
; Pinned to `tonk:space`; the relation name stands for the pin (PROPOSED,
; as in prose-editor.clj). YAML 16-143.

; The repository's subject DID (its stable identity). The Hub card links to
; `/space/{subject}`; the route reads the routing key as the suffix after
; the last `:`. These `xyz.tonk.space/*` attributes hang on the repository's
; own entity — NOT on a per-device replica row. [...] The directory entry is
; asserted once per space and every device converges on it.
(claim (entity :space/subject entity)
  {:the :xyz.tonk.space/subject :cardinality :one})

; The providing account, when it is the account registered on this branch.
; Derived by a rule from `provider`, so a row can tell a space this account
; hosts (removing it deletes the hosted copy) from one it was invited to
; (removing it leaves).
(claim (entity :space/owner entity)
  {:the :xyz.tonk.space/owner :cardinality :one})

; Where this space stands ON THIS DEVICE: case:remote when no replica is
; held here, case:replicating while one is being pulled, case:seeding while
; its content branch is still being seeded, case:replicated once it is. [...]
; Derived by the rules below from this device's replica rather than stored,
; so it cannot drift from it. Every rule states a case positively; the field
; reads the first listed case any rule derives, so a replica that is seeding
; reads as seeding although it is also a replica, and a space nothing else
; speaks for reads as remote. The Hub card reflects this via [data-presence].
;
; PROPOSED: `case:` entities as the members of an enumerated type. The
; sketch's enumeration is of keywords (`[:done :pending]`); the source's
; cases are entities other facts compare against (`case:remote`), written
; here as literal URIs, as notebook.clj writes `case:none`.
;
; DOES NOT FIT: the RANKED pick. The source's value type is an ORDERED list
; of cases, and the field reads "the first listed case any rule derives":
; four positive rules may all derive a case for one space, and the order of
; the type picks the winner. A claim here has `:cardinality :one` (the
; newest claim) or `:many` (all of them); neither is "the best-ranked of
; what was derived", and the order of a vector type means nothing in the
; sketch. The nearest the notation can say is a rule per case that negates
; every better case (`(unless …)`), which is the encoding the source's
; comments say they chose this ranking to avoid ("A deductive rule states its
; case positively and never negates"). Source:
;   presence:
;     the: xyz.tonk.space/presence
;     as: [case:seeding, case:replicating, case:replicated, case:remote]
(claim (entity :space/presence [case:seeding case:replicating case:replicated case:remote])
  {:the :xyz.tonk.space/presence :cardinality :one})

; The directory mirror of the space's display name — written at create and
; kept current by the rename command — so a device that has not replicated
; the space can still label its card.
(claim (entity :space/name text)
  {:the :xyz.tonk.space/name :cardinality :one})

; How this space syncs FROM THIS DEVICE, as the hub row's sync disc draws
; it: case:paused when its sync is paused here, case:synced when it syncs
; through an upstream, case:local when it lives only on this device. Derived
; by the `space/sync` rules below, so it cannot drift from the facts it reads.
;
; PROPOSED: `case:` members, as above. DOES NOT FIT: the ranked pick, as
; for `presence` above.
(claim (entity :space/sync [case:paused case:synced case:local])
  {:the :xyz.tonk.space/sync :cardinality :one})

; The optional account-directory mirror of the space's short description.
; The repository copy remains authoritative; this mirror keeps the Hub from
; mounting every space to render its cards.
(claim (entity :space/description text)
  {:the :xyz.tonk.space/description :cardinality :one})

; The account providing this space with the access service. Its presence
; records that the space is provisioned (its remote is served) [...]. The
; sync engine retracts it when the service answers that the subject is no
; longer served, returning the space to local-only. The value is the
; providing account's DID entity — identical from every replica [...].
(claim (entity :space/provider entity)
  {:the :xyz.tonk.space/provider :cardinality :one})

; The sync endpoint this space is served from — the UCAN address `main`'s
; upstream syncs through. The queryable twin of the `home.address` the
; space's grants carry in their signed meta [...]. Absent for a local-only
; space.
(claim (entity :space/home-address text)
  {:the :xyz.tonk.space/home-address :cardinality :one})

; When this account created the space. Its presence distinguishes a
; local-only space made here from a space joined through somebody else's
; invite; hosted ownership is still decided by `provider`.
;
; PROPOSED: a sized type, `natural:64`, as in version-control.clj.
(claim (entity :space/founded-at natural:64)
  {:the :xyz.tonk.space/founded-at :cardinality :one})

; The symbol this account shows for the space in the desktop sidebar, as an
; SF Symbol name from the desktop's own short list. A personal label [...].
; Absent means the default icon.
(claim (entity :space/icon text)
  {:the :xyz.tonk.space/icon :cardinality :one})

; The tint this account gives the space's sidebar icon, as a named color
; token such as `blue` or `orange`. [...] Absent means the sidebar's default
; tint.
(claim (entity :space/color text)
  {:the :xyz.tonk.space/color :cardinality :one})

; A space on this account. `subject` is required, the rest `maybe:` in the
; source; the option is on the read here, as the sketch puts it.
(query (?space :space {:subject ?subject :owner ?owner :presence ?presence
                       :name ?name :sync ?sync :description ?description
                       :provider ?provider :home-address ?home-address
                       :founded-at ?founded-at :icon ?icon :color ?color})
  (?space :space/subject ?subject
          :space/owner (option ?owner)
          :space/presence (option ?presence)
          :space/name (option ?name)
          :space/sync (option ?sync)
          :space/description (option ?description)
          :space/provider (option ?provider)
          :space/home-address (option ?home-address)
          :space/founded-at (option ?founded-at)
          :space/icon (option ?icon)
          :space/color (option ?color)))

; The chat model this account last chose in the desktop. Only the choice
; syncs: API keys stay in each Mac's Keychain, and executable paths and base
; URLs stay on the Mac they describe, so a Mac without a key for the chosen
; provider keeps its own.
;
; ENTITY: the account's root DID.
;
; The desktop chat provider and model this account uses. Pinned to
; `tonk:model-choice` (PROPOSED, as for `space`). YAML 145-167.

; The provider token the desktop understands, such as `claude`, `chatGPT`,
; `anthropic` or `disabled`. A desktop that does not know the token ignores
; it.
(claim (entity :model-choice/provider text)
  {:the :xyz.tonk.model-choice/provider :cardinality :one})

; The provider's model ID. Absent means the provider's default.
(claim (entity :model-choice/model text)
  {:the :xyz.tonk.model-choice/model :cardinality :one})

(query (?account :model-choice {:provider ?provider :model ?model})
  (?account :model-choice/provider ?provider
            :model-choice/model (option ?model)))

; The Add Space command. The Hub's named creation dialogs submit this
; shape. The worker records the replica, seeds the repository, and navigates
; the creator. The command is transient and is swept before the durable
; commit. The worker also publishes a per-command completion receipt for
; subscribers.
;
; DOES NOT FIT: an event declaration no template in this library binds.
; `on/space-create` is a named, durable fact the source declares once; no
; view here writes `on:space-create=…` (the `<space-create>` element posts
; the command from JavaScript instead, below), so there is no markup for it
; to be inline in. An event here exists only as an `:on<type>` attribute in
; some hiccup; one that is declared for a binding elsewhere (another
; library, the host) has no form. Source, kept:
;   event!: &on/space-create
;     type: "submit"
;     prevent-default: true
;     # The collection is nested in the Hub view, which also binds this
;     # command. Only the nearest view may dispatch this submit.
;     stop-propagation: true
;     where:
;       name: ".currentTarget.elements.name.value"
;       description: ".currentTarget.elements.description.value"
;       open: ".currentTarget.elements.open.value"
; YAML 169-182.

; A request to create a new space.
;   name: The space name supplied by the Hub creation dialog. Legacy callers
;     may send "Untitled", which the worker uniquifies [...].
;   open: Whether to navigate into the space once it exists. Absent means
;     create only [...]. Creating and opening are separate wants [...].
;   description (maybe): The optional short description to persist.
;   copy-from (maybe): Duplicate the current main-branch content of this
;     space into a fresh identity. [...] Cannot be combined with seed.
;   template (maybe): A published template catalog URL with the selected
;     slug as its fragment. [...]
;   seed (maybe): The URL of a notation document to evaluate into the new
;     space, on top of the standard library. [...] a seed is somebody
;     else's content, often code.
;
; PROPOSED: optional members of a command's record, `(option text)` in the
; TYPE. The sketch puts `option` on a read; a command's `maybe:` fields are
; members its writer may leave out, which only the type can say.
;
; The source's command is six attributes (`xyz.tonk.command.create-space/
; name` …); here it is one, `xyz.tonk.command/create-space`, holding the
; record (as in prose-editor.clj). No rule in this library reads it: the
; worker's handler (Rust) does, and it decodes the six attributes. So does
; `<space-create>`, which posts it from JavaScript by those six attribute
; names (YAML 3167-3188, below). Both break. YAML 184-230.
(claim ([:action] :space/create {:name text :open text
                                 :description (option text)
                                 :copy-from (option entity)
                                 :template (option text)
                                 :seed (option text)})
  {:the :xyz.tonk.command/create-space :in :control :cardinality :many})

; Pull a space the account has but this device does not. The Hub's remote
; rows are hollow [...] and replication used to be implicit [...]. This makes
; it something you can ASK for. [...]
;
; Carries its target `space` rather than firing on the dispatch origin: the
; affordance is a Hub card on the profile branch, naming precisely the space
; this device has no replica of.
;
; Pull a space this device holds no replica of.
;   space: The space to pull, as its subject DID.
; Pinned to `tonk:space/replicate` (PROPOSED, as for `space`). YAML 232-249.
(claim ([:action] :space/replicate {:space entity})
  {:the :xyz.tonk.command/replicate-space :in :control :cardinality :many})

; The device-local Remove Space command. A joined-space leave or local-only
; delete submits this transient; the worker's `RemoveSpaceHandler` retracts
; the replica record from this branch, evicts the space from the reactor
; [...], and deletes its local storage. An owned hosted space does NOT submit
; it [...].
;
; The COMMAND's field used to be `dataset/remove` too, deliberately NOT
; `dataset/subject`: `tonk/rename-repository` transients already carried
; `dataset/subject`, and a remove matched on that attribute alone would have
; decoded every rename — turning each rename into a deletion. [...]
; `xyz.tonk.command.remove-space/subject` is that distinctness by
; construction [...].
;
; How the confirm's submit fills it. The source is the form's `data-remove`
; [...] because that attribute is load-bearing for something else [...].
;
; The history above is the hazard a one-attribute command removes: two
; commands can no longer be confused by a shared field attribute.
;
; DOES NOT FIT: `on/space-remove` is bound by no template here (the remove
; form in the space row carries no `on:`; `<space-remove>` posts the command
; from JavaScript), as for `on/space-create`. Source, kept:
;   event!: &on/space-remove
;     type: "submit"
;     prevent-default: true
;     where:
;       subject: ".currentTarget.dataset.remove"
; YAML 251-283.

; A request to remove a space from this device (its list entry and local
; data).
;   subject: The subject DID of the space to remove. YAML 285-291.
(claim ([:action] :space/remove {:subject entity})
  {:the :xyz.tonk.command/remove-space :in :control :cardinality :many})

; Named field attributes, so the palette's arguments can point at them. The
; descriptors are unchanged, and so is the command's identity.
;
; Rename a space from the profile Hub.
;   name: The new repository name. (`role: :goal`)
;   space: The target space DID. (`role: :object`)
;
; DOES NOT FIT: the palette metadata, as in notebook.clj: `action: ["rename",
; "rename space"]` and each field's `role:`. Here also the two named field
; attributes (`&rename-space/name`, `&rename-space/space`) that exist only so
; a rule can derive one of them onto an intent (YAML 8706-8713, below); a
; command here has no per-field attribute to name. Source:
;   attribute!: &rename-space/name
;     the: xyz.tonk.command.rename-repository/name
;     as: text
;     role: :goal
;   attribute!: &rename-space/space
;     the: xyz.tonk.rename-repository/space
;     as: entity
;     role: :object
;   command!: &tonk/rename-repository
;     action: ["rename", "rename space"]
;     with: { name: rename-space/name, space: rename-space/space }
; YAML 293-313.
(claim ([:action] :tonk/rename-repository {:name text :space entity})
  {:the :xyz.tonk.command/rename-repository :in :control :cardinality :many})

; Load the requesting tab's site for its current path. Mirrors core.yaml's
; `&tonk/load` — seeded here too because the top-level `<tonk-site>` stamps
; onto the PROFILE branch [...]. The worker's `LoadHandler` matches `path`
; against this branch's `route!` table and stamps `tonk:site` onto the
; element-supplied `this`.
;
; Stamp the requesting tab's site for its current path on this branch.
;   path: The route path the tab is at, matched against the route table.
;
; PROPOSED: a control-layer claim on a non-`:action` subject, as in
; tree-inspector.clj: the element supplies the command's `this` (the site),
; so the command is a fact ON THE SITE.
;
; DOES NOT FIT: one attribute in two layers. The command's one field IS
; `xyz.tonk.site/path`, the attribute the site's own `path` is stored under
; (`:site/path`, below). As a command it is a transient control fact; as the
; site's path it is a session fact. A claim declares an attribute once, with
; one `:in`; two claims of one attribute with two layers say nothing about
; which a given write is. Written as a second claim; the conflict stands.
; Source:
;   command!: &tonk/load
;     this: tonk:load
;     with:
;       path: { the: xyz.tonk.site/path, as: text }
; YAML 315-327.
(claim (entity :tonk/load text)
  {:the :xyz.tonk.site/path :in :control :cardinality :one})

; `view` is a BUILT-IN concept (tonk-schema's registry, beside `concept`,
; `command`, `event` and `rule`). [...] What lives in the libraries are its
; INSTANCES: the `view!:` blocks below. YAML 329-338.

; The Hub directory view: the picker shown at `/`. One card per space,
; linking to its `/space/{subject}` page. [...] The card's name is NOT read
; from this profile-side record — it is read from the listed space's OWN
; repository [...]. Rendered as a directory (no entity) over the `space`
; model on the profile meta branch. YAML 340-1068.
;
; The source's `view!` for `space` carries a `style:` dictionary (three
; stylesheets) beside `show:` (two facets, `directory` and `downloading`).
;
; Tonk's look and the hub, vendored unchanged from gooey (see the header of
; each file for the revision). `ui` below draws what the mocks have not
; reached yet. The hub chrome: the space directory at `/` and the /settings
; route. Both views render it [...], so it is declared once here and
; embedded by both — `/settings` reads it as `ui@space`, which is why a
; change lands on both pages or neither.
;
; PROPOSED: a view's stylesheets as a keyed dictionary of facts about the
; model, `:view/style`, asserted on the model's relation name as a subject.
; A relation name as a value is already proposed (version-control.clj);
; here it is the SUBJECT of stored facts, because the source hangs the
; styles on the model entity (`tonk:space`), and a relation has no entity
; of its own. YAML 351-967.
(assert (:space :view/style
          {:look (include/text "./gooey/tonk-look.css")
           :hub (include/text "./gooey/in-browser/hub.css")
           :ui "…"})) ; CSS, YAML 359-967, unchanged

; One row of the directory. `data-id={this}` designates the repeat row —
; the WRAPPER, not the link, so the verbs travel with the row while staying
; outside it [...]. Each per-space consumer carries its OWN subject [...].
;
; The source's `directory` facet is ONE template: the `<hub-collection>`
; wrapper, and a row inside it the renderer repeats because it carries
; `data-id={this}`. Here, as in table.clj, that is two relations: the row,
; with an entity, and the wrapper, with the model's name as its subject.
;
; Optional fields bound into attributes (`data-presence={presence}`,
; `data-space-owner={owner}`) are left off when unbound (PROPOSED, as in
; version-control.clj). Text built in markup, `(str …)`, for
; `href="/space/{subject}"`, `id="remove-{subject}"`,
; `html:value="Copy of {name}"` (PROPOSED, as in notebook.clj). `{name}` as
; TEXT with `name` absent renders as nothing in the source; here a text
; child whose variable is unbound is the same reading as an attribute's
; (PROPOSED, as above). `:html/form` and `:html/value` for `html:form` and
; `html:value` (PROPOSED, as in version-control.clj).
;
; The remove form (`data-remove={subject}`) carries no event binding: the
; `space/remove` command is posted by `<space-remove>`'s JavaScript (see the
; event above). Likewise rename (`<space-actions>`) and duplicate
; (`<space-create>`). Every write this row makes is outside the notation.
(query (?space :space/directory-row ?view)
  (?space :space {:subject ?subject :presence ?presence :sync ?sync
                  :name ?name :provider ?provider :founded-at ?founded-at
                  :owner ?owner})
  (?view :html/render
    [:div {:class "hub-row space-card" :data-presence ?presence
           :data-space-subject ?subject :data-id ?space}
      ; The sync disc, then the name. [...]
      [:div {:class "hub-row-line"}
        [:a {:class "hub-open" :href (str "/space/" ?subject)}
          [:span {:class "hub-disc" :role "img" :data-sync-case ?sync}]
          [:span {:class "hub-name" :title ?name} ?name]]
        ; The chevron: a button of its own [...].
        [:button {:type "button" :class "hub-toggle" :aria-expanded "false"
                  :aria-controls (str "body-" ?subject)
                  :aria-label (str "links and details of " ?name)}
          [:svg "…"]]] ; static markup, YAML 993, unchanged
      ; What unfolds: the space's details (its links). [...]
      [:div {:class "hub-fold"}
        [:div {:class "hub-fold-in"}
          [:div {:class "hub-body" :id (str "body-" ?subject) :inert true}
            [:space-links {:data-space ?subject :data-name ?name}]
            [:space-actions {:class "hub-own"}
              [:button {:class "hub-btn" :type "button" :data-space-copy-link true
                        :data-space ?subject}
                [:span {:data-copy-label "idle"} "copy link"]
                [:span {:data-copy-label "copied"} "copied"]
                [:span {:data-copy-label "failed"} "couldn't copy"]]
              [:button {:class "hub-btn" :type "button" :data-space-rename-open true} "rename"]
              [:button {:class "hub-btn" :type "button" :data-space-duplicate-open true} "duplicate"]
              [:space-remove {:data-space-subject ?subject :data-space-name ?name
                              :data-space-provider ?provider
                              :data-space-founded ?founded-at
                              :data-space-owner ?owner}
                [:button {:class "hub-btn" :type "button" :data-space-remove-open true
                          :disabled true} "checking…"]
                [:hub-row-task {:hidden true :role "group" :class "hub-ask"
                                :data-space-remove-dialog true
                                :aria-label "confirm leaving space"}
                  [:form {:id (str "remove-" ?subject) :class "remove-form"
                          :data-remove ?subject}
                    "Leave " ?name "? This removes the space and its local data from this device. You'll need another invite link to join again. Other members keep access."]
                  [:p {:class "space-create-error" :data-space-remove-error true :role "alert"}]
                  [:button {:class "hub-btn" :type "button" :data-row-cancel true} "not now"]
                  [:button {:class "hub-btn hub-btn--main" :type "submit"
                            :html/form (str "remove-" ?subject)
                            :data-space-remove-submit true :aria-live "polite"}
                    "leave space"]]]
              [:space-create {:data-space-duplicate true}
                [:hub-row-task {:hidden true :role "group" :class "hub-linkform"
                                :data-space-create-dialog true :aria-label "duplicate space"}
                  [:form {:id (str "duplicate-" ?subject) :class "space-create-form"
                          :data-space-create-form true}
                    [:p {:class "space-create-help"} "Copy the data and app into a new space. Members and shared access won't carry over."]
                    [:label {:class "space-create-field"}
                      [:span "space name"]
                      [:input {:name "name" :type "text"
                               :html/value (str "Copy of " ?name)
                               :required true :maxlength "100" :autocomplete "off"}]]
                    [:input {:name "description" :type "hidden" :value ""}]
                    [:input {:name "open" :type "hidden" :value "true"}]
                    [:input {:name "copyFrom" :type "hidden" :value ?subject}]
                    [:p {:class "space-create-error" :data-space-create-error true :role "alert"}]]
                  [:button {:class "hub-btn" :type "button" :data-row-cancel true} "not now"]
                  [:button {:class "hub-btn hub-btn--main" :type "submit"
                            :html/form (str "duplicate-" ?subject)
                            :data-space-create-submit true}
                    [:span {:data-duplicate-label true} "make copy"]
                    [:span {:data-duplicating-label true} "duplicating…"]]]]
              [:hub-row-task {:hidden true :role "group" :class "hub-linkform"
                              :data-space-rename-dialog true :aria-label "rename space"}
                [:form {:id (str "rename-" ?subject) :class "space-create-form"
                        :data-space-rename-form true :data-space ?subject}
                  [:label {:class "space-create-field"}
                    [:span "space name"]
                    [:input {:name "name" :type "text" :value ?name :required true
                             :maxlength "100" :autocomplete "off"
                             :data-space-rename-input true}]]
                  [:p {:class "space-create-error" :data-space-rename-error true :role "alert"}]]
                [:button {:class "hub-btn" :type "button" :data-row-cancel true} "not now"]
                [:button {:class "hub-btn hub-btn--main" :type "submit"
                          :html/form (str "rename-" ?subject)
                          :data-space-rename-submit true}
                  "rename space"]]]]]]]))

; The wrapper, once, splicing every row.
;
; DOES NOT FIT: `with="main@profile:tonk"`, as in version-control.clj, here
; naming another REPOSITORY outright (the profile's main branch), not a
; route's. Kept as markup, which is all it is for the elements inside; the
; rows are read from this branch.
;
; DOES NOT FIT: `with:src="look"` (three times). The renderer resolves it to
; a URL serving the named entry of the RENDERING view's own `style`
; dictionary. A view here is the value of a query, not an entity with a
; dictionary; "the style of the view this markup is in" has no address in
; the notation. Kept as markup, beside the `:view/style` fact above, with
; nothing joining them.
;
; PROPOSED: a relation of no entity, as in prose-editor.clj.
(query (:space :space/directory ?view)
  (?space :space/directory-row {:html/render ?row})
  (?view :html/render
    [:hub-collection {:class "hub-rows" :with "main@profile:tonk"
                      :data-spaces-view true :aria-label "spaces"}
      [:link {:rel "stylesheet" :with:src "look"}]
      [:link {:rel "stylesheet" :with:src "hub"}]
      [:link {:rel "stylesheet" :with:src "ui"}]
      ... ?row]))

; The space page's waiting room. Reached only when the space's own content
; has not arrived but the account's DIRECTORY ROW for it has — so this
; device knows the space exists and is entitled to it, and the bytes are
; simply still coming. Named `downloading` because that is the whole
; message: no error, no invitation advice.
;
; The name is the directory mirror (`xyz.tonk.space/name`) [...].
;
; A third HTML view of `space` (after `directory` and, below, `name` and
; `label`): its own relation.
(query (?space :space/downloading ?view)
  (?space :space {:name ?name})
  (?view :html/render
    [:div {:class "space-unknown"}
      [:tab-title {:text (str ?name " — Tonk")}]
      [:a {:class "space-unknown-mast" :href "/" :aria-label "Tonk home"}
        [:img {:src "/images/tonk-wordmark.svg" :alt ""}]]
      [:div {:class "space-unknown-wall"}
        [:h1 {:class "space-unknown-statement"} "downloading " ?name]
        [:p {:class "space-unknown-narrator"} "Syncing this space. It will open automatically."]]]))

; FAB — floating action button view (rendered in the FAB portal iframe).
;
; These declarations live on the profile branch because the FAB portal is
; scoped to it (`with="main@profile:tonk"`). The guest renders
; `tonk:profile/fab` via a `<tonk-display>` mounted by the shell's FAB
; portal content string.
;
; Identity note (V1 — not yet wired): [...] The `did={dom.host/data-did}`
; and `{dom.host/data-name}` template slots below are placeholders [...].
; (No such template is in this file.) YAML 1071-1085.

; The member's display name, read directly from THIS (profile meta) branch
; — the durable `ProfileName` override the worker stamps on `profile/rename`
; (attribute `xyz.tonk.profile/display-name`, keyed by the profile DID).
; [...] Absent until the user renames [...].
;
; The member's display-name override on the profile meta branch. The chosen
; display name. A one-field concept; the claim is the whole of it. Pinned
; to `tonk:profile/name`. YAML 1087-1102.
(claim (entity :profile/display-name text)
  {:the :xyz.tonk.profile/display-name :cardinality :one})

; Rename the signed-in member (set their display name). Lives here as well
; as in core.yaml because the FAB is sealed to the profile/meta branch:
; [...] the command must be present here for the editable's rename binding
; to fire. The worker's globally-registered `ProfileRenameHandler` does the
; work [...] — this descriptor only has to decode the new name.
;
; It used to carry a `tonk:profile` marker as well, because this and
; `tonk/rename-repository` both read `currentTarget.value` and a shape
; matched on that attribute alone made every space rename also rename the
; profile. Each command's own attribute namespace keeps them disjoint now.
; The editable commits on `change` [...]. Mirrors `on/repository-rename`.
;
; DOES NOT FIT: two event declarations bound by no template in this
; library (the binding view is the FAB's, elsewhere), as for
; `on/space-create`. Source, kept:
;   event!: &on/profile-rename
;     type: "change"
;     where: { name: ".currentTarget.value" }
;   event!: &on/profile-rename-submit
;     type: "submit"
;     prevent-default: true
;     where: { name: ".currentTarget.elements.name.value" }
; YAML 1104-1130.

; Rename the signed-in member (set their display name).
;   name: The new name, read from the editable's value on commit.
; YAML 1132-1138.
(claim ([:action] :profile/rename {:name text})
  {:the :xyz.tonk.command/profile-rename :in :control :cardinality :many})

; The worker answers each request on its command entity with
; `xyz.tonk.resend-activation/{status,detail}` (overlay, per tab):
; `requested` or `failed`. `<resend-activation>` dispatches it under its own
; receipt so it can show that answer.
;
; Ask the account service to send the pending activation email again.
;   at: The click timestamp, so every resend is a distinct request.
;
; DOES NOT FIT: a receipt on the command's entity. The page mints the
; command's entity (`this: 'urn:uuid:…'`, YAML 5695) and subscribes to the
; worker's answer ON IT before sending. A command here is a claim of
; `:action`; it has no entity of its own, so there is no subject for the
; answer to be written on or for the page to watch. (`entity/from` over the
; record derives an entity; the page cannot name it in advance, and two
; identical requests share it.)
;
; The answer is also in a layer chosen at run time: "overlay, per tab", the
; asking tab's. The answer has an entity (the command), a value and a
; run-time layer, so, were there an entity to hang it on, it would be
; PROPOSED: `(?command :resend-activation/status (in ?tab ?status))`. Not
; written as a form: the worker writes it, the library never declares the
; two receipt attributes (the element names them in JavaScript, YAML
; 5706-5707), and the subject does not exist here. Source:
;   command!: &account/resend-activation
;     with: { at: { the: xyz.tonk.resend-activation/at, as: natural:64 } }
;   # answered as xyz.tonk.resend-activation/{status,detail} ON the command
; YAML 1140-1150.
(claim ([:action] :account/resend-activation {:at natural:64})
  {:the :xyz.tonk.command/resend-activation :in :control :cardinality :many})

; Toggle auto-sync (pause ⇄ resume) for a space. Dispatched by the FAB's
; `<ui-sync-status onpause=…>` cap on alt/option-click. Defined here on the
; PROFILE branch [...]. The `space` field names WHICH replica to flip; the
; worker's PauseSyncHandler reads it in place of the dispatch origin. `time`
; makes each click a distinct transient so the toggle reliably re-fires.
;
; It used to carry a marker field too, whose only job was to keep this shape
; distinct from `tonk:invite`'s identical {this, time}. [...]
;
; (A comment in the source with no form under it; `tonk/pause-sync` is
; declared at YAML 1273.) YAML 1152-1163.

; Ask whether a newer seed is waiting for a space, without installing it.
; The command fetches the space's own seed source, compares the bytes
; against what it is running, and asserts the answer as an OVERLAY fact
; [...]. `time` makes each ask a distinct transient.
;
; Ask whether a newer seed is waiting for a space.
;   time: The click's timestamp; makes each ask a distinct transient.
;   space: The space to check, as its subject DID.
; Pinned to `tonk:check-update`. YAML 1165-1182.
(claim ([:action] :tonk/check-update {:time float:64 :space entity})
  {:the :xyz.tonk.command/check-update :in :control :cardinality :many})

; A seed-update check IN FLIGHT on this device, keyed on the replica [...].
;
; Presence IS the state: the attribute is asserted before the fetch and
; retracted when the check settles [...]. It holds the check's own transient
; entity rather than a boolean, so a marker stranded by a crashed worker is
; identifiable and a second check cannot silently clobber the first.
;
; A seed-update check in flight on this device. The dispatched check's
; transient entity. (One-field concept.)
;
; DOES NOT FIT: the value is a COMMAND'S ENTITY. A command here has no
; entity (its subject is `:action`), so "the check's own transient entity"
; is nothing a fact can hold; the stranded-marker reasoning above depends on
; it. Written as `entity`; nothing in the notation fills it. YAML 1184-1203.
(claim (entity :replica/checking entity)
  {:the :xyz.tonk.replica/checking :cardinality :one})

; When the last check COMPLETED on this device. Separate from the in-flight
; marker above so it survives the next check starting [...].
; When this device last completed a seed-update check. The completing
; check's timestamp. (One-field concept.) YAML 1205-1216.
(claim (entity :replica/checked float:64)
  {:the :xyz.tonk.replica/checked :cardinality :one})

; Why the last check FAILED, asserted only on failure and retracted on the
; next success. Text rather than a case [...]. A space that never recorded a
; seed is NOT a failure [...].
; Why this device's last seed-update check failed. What went wrong, as
; reported to the person. (One-field concept.) YAML 1218-1230.
(claim (entity :replica/check-failure text)
  {:the :xyz.tonk.replica/check-failure :cardinality :one})

; A seed that EXISTS and where its bytes came from — global, durable, and
; silent about whether anything installed it. The entity is the content
; hash of the bytes, so two devices fetching the same library converge on
; one entity without coordinating.
;
; `seed/installed` below adds the install-specific fields on this same
; entity. Keeping them apart means a fetched-but-uninstalled seed can never
; look half-installed [...]. YAML 1232-1259.

; Where these bytes were fetched from. The entity is the content hash alone,
; so the source rides alongside because a custom seed is a different URL at
; the same shape.
(claim (entity :seed/source text)
  {:the :xyz.tonk.seed/source :cardinality :one})

; The installed seed this one would supersede — the backlink that makes an
; available seed answerable on its own [...].
(claim (entity :seed/replaces entity)
  {:the :xyz.tonk.seed/replaces :cardinality :one})

; A seed that exists, and where its bytes came from. Pinned to
; `tonk:seed/available`.
(query (?seed :seed/available {:source ?source :replaces ?replaces})
  (?seed :seed/source ?source
         :seed/replaces ?replaces))

; Toggle auto-sync (pause ⇄ resume) for a space.
;   time: The click's timestamp; makes each dispatch a distinct transient.
;     (`role: :now`)
;   space: The target space DID — the replica whose auto-sync is flipped.
;     (`role: :object`)
;
; DOES NOT FIT: the palette metadata, as in notebook.clj: `action: ["pause
; sync", "resume sync"]`, and the roles, here including `:now` (fill with the
; moment the command runs). Source:
;   attribute!: &pause-sync/time
;     the: xyz.tonk.command.pause-sync/time
;     as: float:64
;     role: :now
;   attribute!: &pause-sync/space
;     the: xyz.tonk.pause-sync/space
;     as: entity
;     role: :object
;   command!: &tonk/pause-sync
;     this: tonk:pause-sync
;     action: ["pause sync", "resume sync"]
;     with: { time: pause-sync/time, space: pause-sync/space }
; YAML 1261-1279.
(claim ([:action] :tonk/pause-sync {:time float:64 :space entity})
  {:the :xyz.tonk.command/pause-sync :in :control :cardinality :many})

; Publishing a space, from the bar or the palette: the worker's
; `space/publish` delegates reads of the space to the public principal and
; leaves the ticket a visitor to its bare address claims; `space/unpublish`
; takes the ticket back and revokes the delegation. Only someone who runs the
; space may do either; the worker refuses anyone else.
;
; Make a space readable by anyone who opens its address.
;   space: The space to make readable by anyone. (`role: :object`)
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata, as above (`action: ["make space public",
; "publish space"]`, roles on `&publish/space` and `&publish/time`).
; YAML 1281-1303.
(claim ([:action] :space/publish {:space entity :time float:64})
  {:the :xyz.tonk.command/publish :in :control :cardinality :many})

; Make a published space private again, and stop its readers reading.
;   space: The space to make private again. (`role: :object`)
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata, as above (`action: ["make space private",
; "unpublish space"]`, roles on `&unpublish/space`, `&unpublish/time`).
; YAML 1305-1322.
(claim ([:action] :space/unpublish {:space entity :time float:64})
  {:the :xyz.tonk.command/unpublish :in :control :cardinality :many})

; Letting someone into a space from the palette: `invite <agent>` or
; `invite <email>`, said of the space the page shows ("to <space>" anywhere
; else). Both make the invitee a writer, and neither hands anyone a link.
;
; An agent's grant is kept in the agent's own space [...]. An address is
; resolved to the account registered under it [...].
;
; Let one of your agents read and write a space.
;   agent: The agent to let in, by its agent space's DID. (`role: :object`)
;   space: The space to let it into. (`role: :goal`)
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata, as above (`action: ["invite", "invite
; agent"]`, roles on three named attributes). YAML 1324-1359.
(claim ([:action] :space/invite-agent {:agent entity :space entity :time float:64})
  {:the :xyz.tonk.command/invite-agent :in :control :cardinality :many})

; Let the account registered under an email address read and write a space.
;   email: The address of the account to let in. (`role: :object`)
;   space: The space to let it into. (`role: :goal`)
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata, as above (`action: ["invite", "invite by
; email"]`, roles on three named attributes). YAML 1361-1385.
(claim ([:action] :space/invite-email {:email text :space entity :time float:64})
  {:the :xyz.tonk.command/invite-email :in :control :cardinality :many})

; Take the page back to the hub.
;   time: The moment it was asked; makes each dispatch a distinct transient.
;     (`role: :now`)
; Pinned to `tonk:home`.
;
; DOES NOT FIT: palette metadata (`action: ["home", "go home", "go to tonk
; home"]`, the role on `&home/time`). YAML 1387-1398.
(claim ([:action] :tonk/home {:time float:64})
  {:the :xyz.tonk.command/home :in :control :cardinality :many})

; The bar's own acts, as commands: each records a request on the asking
; tab's site (`site/request`), which that tab's bar performs.
;
; Start adding an account to this profile, from the bar.
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata (`action: ["add an account"]`, the role on
; `&add-account/time`). YAML 1400-1412.
(claim ([:action] :account/add {:time float:64})
  {:the :xyz.tonk.command/add-account :in :control :cardinality :many})

; Copy a link that invites someone into this space, from the bar.
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata (`action: ["copy share link", "share"]`,
; the role on `&share-link/time`). YAML 1414-1424.
(claim ([:action] :space/share-link {:time float:64})
  {:the :xyz.tonk.command/share-link :in :control :cardinality :many})

; Show who is in this space, in the bar.
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata (`action: ["view members", "members"]`, the
; role on `&view-members/time`). YAML 1426-1436.
(claim ([:action] :space/view-members {:time float:64})
  {:the :xyz.tonk.command/view-members :in :control :cardinality :many})

; Invite an agent to work in this space, from the bar.
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata (`action: ["connect agent", "copy agent
; link"]`, the role on `&connect-agent/time`). YAML 1438-1448.
(claim ([:action] :agent/connect {:time float:64})
  {:the :xyz.tonk.command/connect-agent :in :control :cardinality :many})

; The bar's condition: "connect this space" while it is local-only,
; "confirm your email" while the account waits on it. The bar does nothing
; when it offers neither.
;
; Connect this space, or confirm the email that would, from the bar.
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata (`action: ["connect this space", "confirm
; your email"]`, the role on `&connect-space/time`). YAML 1450-1463.
(claim ([:action] :space/connect {:time float:64})
  {:the :xyz.tonk.command/connect-space :in :control :cardinality :many})

; Look inside the page. Opens the introspection overlay in the asking tab:
; every display on the page is outlined, and choosing one opens the
; inspector on it [...]. Recorded on the tab's site like the bar's acts, but
; answered by the overlay in the frame that holds the displays [...].
;
; Pick something on this page and look inside it.
;   time: When it was asked, so asking again re-fires. (`role: :now`)
;
; DOES NOT FIT: palette metadata (`action: ["inspect", "inspect this page",
; "devtools"]`, the role on `&inspect/time`). YAML 1465-1480.
(claim ([:action] :devtools/inspect {:time float:64})
  {:the :xyz.tonk.command/inspect :in :control :cardinality :many})

; The FAB fallback seat — the nearest corner restored on the next page load,
; stored on `state:fab`. The live page keeps the exact point along the
; nearest edge; element.rs persists this compatible corner after every
; pointer-up drop.
;
; Persisted FAB dock (profile-meta claim). The fallback corner restored on
; the next page load. (One-field concept, pinned to `tonk:fab/dock`.)
; YAML 1482-1492.
(claim (entity :fab/dock entity)
  {:the :xyz.tonk.fab/dock :cardinality :one})

; JOIN — redeem an invite at /join (runs on the profile meta branch).
; YAML 1494-1496.

; Redeem an invite URL. Fired by `<page-mount on:join=tonk:join>` on the
; /join view: the element reads the page location (the service worker can't
; see the `#fragment`, where an open invite's seed rides) and delivers it in
; the mount event's `detail` [...]. The worker's `JoinHandler` reads the
; complete `href`, claims the invite, and drives the overlay-only
; `tonk:join/status` (pending → failed, or retract + durable replica on
; success). Lives here, not in core.yaml [...].
; How the page element's mount fills it: the complete href, fragment and
; all, off the mount event's `detail`.
;
; The `event!: &on/join` declaration (type "mount", url from `.detail.href`)
; is inline in the three views that bind it (YAML 3919, 3928, 4467): three
; copies of one declaration. YAML 1498-1512.

; Redeem an invite URL and join its space.
;   url: The complete invite URL, including any fragment.
; Pinned to `tonk:join`. YAML 1514-1521.
(claim ([:action] :tonk/join {:url text})
  {:the :xyz.tonk.command/join :in :control :cardinality :many})

; The in-flight join, overlay-only, at the fixed `tonk:join/status` entity.
; Just `status` (`tonk:pending` while claiming, `tonk:failed` on error) so it
; resolves the moment a join starts — a concept also requiring reason/kind
; would only resolve once those exist (never in pending). On success the
; handler retracts this and asserts the durable replica instead [...].
;
; An in-flight join attempt's state (overlay-only). The attempt state,
; either pending or failed. A one-field concept; the claim is all of it, and
; its name is the concept's.
;
; The source's reason for splitting `join/status` from `join/failure` ("a
; concept also requiring reason/kind would only resolve once those exist")
; is the reason `option` is on the read here: one query with optional
; reason and kind would do. The split is kept because the views hang off
; it. YAML 1523-1536.
(claim (entity :join/status entity)
  {:the :xyz.tonk.join/status :in :session :cardinality :one})

; The failure detail for a join, at the same `tonk:join/status` entity —
; asserted alongside `status: tonk:failed`. A separate concept so the
; pending state (status only) still resolves; the view reads this for the
; message when failed. Overlay-only, so `:in :session` (PROPOSED, as
; above). YAML 1538-1555.

; Human-readable failure message.
(claim (entity :join/reason text)
  {:the :xyz.tonk.join/reason :in :session :cardinality :one})

; The failure class: malformed, audience-mismatch, expired, revoked,
; unavailable, refused, or claim-failed.
(claim (entity :join/kind text)
  {:the :xyz.tonk.join/kind :in :session :cardinality :one})

; Why a join attempt failed (overlay-only). Pinned to `tonk:join/failure`.
(query (?status :join/failure {:reason ?reason :kind ?kind})
  (?status :join/reason ?reason
           :join/kind ?kind))

; The /join view — a directory view for `tonk:join/status`, mounted by a
; no-entity `<tonk-display model=tonk:join/status>` [...]. Directory chrome
; renders even with zero instances, so the `<page-mount>` trigger mounts and
; fires `tonk:join` on load before any status exists. The per-instance
; repeat shows the shared pulse while pending and the failure callout
; (`model=tonk:join/failure`) once a join fails. On success there is no
; status to show [...]. YAML 1557-1585.
;
; The row (`data-id={this}` marks the repeat row, so the opening and failure
; surfaces are per-status). The nested `<tonk-display entity={this}
; model=tonk:join/failure>` is a read of the failure view on this status,
; optional: a pending status has none, and the source's empty `no-entity`
; slot says "render nothing then". PROPOSED: `option` on a destructured
; member, `{:html/render (option ?failure)}`; the sketch puts `option` on a
; whole value.
;
; DOES NOT FIT: the display-state slots `no-model` and `loading` (both
; empty here, to suppress the host's default). They name states of the
; HOST's live read (the model is not defined on this branch; the read is
; in flight), not anything in the data; a query has no such states.
(query (?status :join.status/row ?view)
  (?status :join/status ?state
           :join/failure {:html/render (option ?failure)})
  (?view :html/render
    [:div {:class "join-status" :data-id ?status}
      [:div {:class "join-opening" :aria-live "polite"}
        [:span {:class "join-opening-status"} "opening this space"]
        [:span {:class "tonk-pulse" :aria-hidden "true"}]]
      ?failure]))

; The chrome, once.
;
; DOES NOT FIT: "directory chrome renders even with zero instances". A
; query yields a row only where its premises match; with no join status the
; read of `:join.status/row` matches nothing and the wrapper is not rendered
; at all. The sketch's splice has no "zero of them". The nearest form,
; PROPOSED here and used throughout this file: `(option PREMISE)`, a read
; that may match nothing and then splices nothing. Here it is not even
; enough: the source relies on the chrome being present to mount the
; trigger that CREATES the first status (the trigger itself sits in the
; route view, YAML 3919, so the port survives it; the dependency is the
; source's). PROPOSED: a relation of no entity, as in prose-editor.clj.
(query (:join/status :join.status/directory ?view)
  (option (?status :join.status/row {:html/render ?row}))
  (?view :html/render [:div {:class "join-card-wrap"} ... ?row]))

; The failure view — the default view for `tonk:join/failure`, so the join
; directory's per-instance `<tonk-display model=tonk:join/failure>` renders
; it only when a failure exists (i.e. status: failed). Shows the reason.
;
; Revoked and deleted intentionally share this one screen, the mock's
; #link-off (gooey task-page.html). The diagnostic reason remains in the
; console/worker status; rendering it here would reveal whether the space
; still exists. [...] Bind the wall to the failure row: static chrome
; renders even on an empty frame while the join is pending or the entity
; query is still resolving.
;
; The `ui` facet: a second definition under `:join/failure`. The template
; reads none of the failure's fields, only `{this}`. YAML 1587-1607.
(query (?status :join/failure ?view)
  (?status :join/failure {:reason ?reason})
  (?view :html/render
    [:section {:class "fabb-task tonk-task join-closed" :data-id ?status
               :aria-labelledby "edge-closed-title"}
      [:header {:class "fabb-task-head"}
        [:h1 {:class "fabb-task-title" :id "edge-closed-title" :tabindex "-1"} "join a space"]]
      [:tonk-message {:kind "error" :heading "this passlink was turned off" :tabindex "-1"}
        "Whoever shared it turned it off, so it can’t be used to join. Ask them for a new one."]
      [:div {:class "fabb-actions"} [:a {:href "/"} "your spaces"]]]))

; ---------------------------------------------------------------------------
; From here on (YAML 1609 to the end) the port is continued by the session
; that ported core.clj; the forms above were written under the same brief.
; ---------------------------------------------------------------------------

; ROUTING (profile branch) — mirrors core.yaml, scoped to the profile.
;
; The profile is itself a routable target: `<tonk-site path=…>` posts to
; `/api/repository/profile:tonk/branch/main/site`, the SW asserts this tab's
; `tonk:site` on this branch, and the element renders `<tonk-display
; entity=site:… model=tonk:site>`. The site view nests the matched
; `{concept}` on the same site entity — the same indirection a space uses.
;
; A tab's location + the route concept it renders. Mirrors core.yaml's
; `&site`.
;
; The source declares `site` a SECOND time, field for field (one
; description longer), because "a guest resolves a definition by querying
; THIS branch" (the reason it gives at `element`, YAML 2052-2062). The
; claims are core.clj's (`:site/path` … `:site/selection`); a claim
; declared once cannot be read on a branch that does not have it either,
; so whether a library on the profile branch must restate core's claims is
; the same question, unanswered by the sketch. Here: not restated, read by
; name. Each restated concept is listed in the report. YAML 1609-1675.
(query (?site :site {:path ?path :anchor ?anchor :space ?space :branch ?branch
                     :branch-entity ?branch-entity :profile-branch ?profile-branch
                     :replica ?replica :route ?route :concept ?concept
                     :selection ?selection})
  (?site :site/path ?path
         :site/anchor ?anchor
         :site/space ?space
         :site/branch ?branch
         :site/branch-entity ?branch-entity
         :site/profile-branch ?profile-branch
         :site/replica ?replica
         :site/route ?route
         :site/concept ?concept
         :site/selection (option ?selection)))

; What the page in a tab has selected. [...] Report what the page in a tab
; has selected. Restated from core (`site/select`, same attributes); the
; claim is core.clj's `:site/select`. YAML 1677-1696.

; The site view: render the matched route concept on this same site
; entity.
;
; DOES NOT FIT: a relation named by the value of `:site/concept`, as in
; core.clj. Source:
;   view!:
;     this: tonk:site
;     show:
;       ui: |
;         <tonk-display entity={this} model={concept} />
; YAML 1698-1702.

; What a tab's bar was last asked to do. The bar's own acts (add an
; account, copy a share link, view members, connect an agent) are commands
; like any other; what their handlers can do is record the request here, on
; the asking tab's site, in the session overlay. The bar that tab shows
; subscribes to its own site and, on a newer request, performs it as a
; press of the matching control would. A separate concept from `&site`, so
; the route stamp keeps its identity.
;
; The bar action a tab was last asked to perform, and when.
;   request: The act — `account`, `share`, `members` or `agent`.
;   time: When it was asked, so the same act asked twice is two requests.
;
; "A separate concept from `&site`, so the route stamp keeps its
; identity": a reason only concepts have (a concept's identity is its
; attributes). Here they are two claims on the site entity. The overlay is
; the session layer (PROPOSED `:in :session`, as in tree-inspector.clj).
; Four known words, typed text in the source; kept text. YAML 1704-1722.
(claim (entity :site/request text)
  {:the :xyz.tonk.site/request :in :session :cardinality :one})
(claim (entity :site/request-time float)
  {:the :xyz.tonk.site/request-time :in :session :cardinality :one})

(query (?site :site/requested {:request ?request :time ?time})
  (?site :site/request ?request
         :site/request-time ?time))

; The route table concept. Mirrors core.yaml's `&route`. Restated in the
; source; the claims are core.clj's. YAML 1724-1737.

; What a seed version seeded [...]. `route` doubles as the router's
; precedence signal: a route named here came from the seed, and one that
; is not came from the space, which wins an equal-specificity tie.
;
; The seed a space is running — what an upgrade withdraws. Restated from
; core (`seed/installed`, with a longer `version` description: "This is
; the whole upgrade mechanism: nothing tags individual definitions, so an
; upgrade reads THIS commit's history, inverts its assertions into
; retractions, and applies them alongside the new library in one atomic
; commit."). The claims and query are core.clj's.
;
; The comment above the concept describes "one attribute per component
; kind" (views, concepts, rules, routes) that the concept below does not
; declare: a comment left behind by an older shape. YAML 1739-1768.

; The profile's only route for now: `/` renders the Hub.
;
; `this: id:tonk:route/home` AND the anchor `&route/home`: a pinned entity
; that is also published under a name. PROPOSED forms as in
; version-control.clj; the name is a second fact. YAML 1770-1776.
(assert [(id:tonk:route/home :route/path "/" :route/concept :hub)
         (id:route/home :name/entity id:tonk:route/home)])

; The account's page: the same hub view with the account section showing
; its choices — settings, the other accounts on this browser, adding one —
; or, with no account here, signing up. YAML 1778-1784.
(assert [(id:tonk:route/account :route/path "/account" :route/concept :hub)
         (id:route/account :name/entity id:tonk:route/account)])

; PROFILE SWITCHER — the accounts this browser holds.
;
; One row of the account switcher.
;
; One row per branch of the profile: the account it follows, named off
; that branch, and where the account is served from. OVERLAY facts the
; worker republishes each time it reads the roster. They have to be: they
; describe OTHER branches, which a sealed guest cannot reach. [...]
; Overlay rather than a durable mirror is what keeps them honest [...].
;
; A branch of this profile to switch to. YAML 1786-1823.

; The branch's name — what a switch activates.
(claim (entity :roster/name text)
  {:the :xyz.tonk.roster/name :in :session :cardinality :one})
; The account name to show, as of this read.
(claim (entity :roster/label text)
  {:the :xyz.tonk.roster/label :in :session :cardinality :one})
; The access service the account is attached to. Empty for a local
; workspace.
(claim (entity :roster/provider text)
  {:the :xyz.tonk.roster/provider :in :session :cardinality :one})
; Whether this is the profile the browser is using now.
(claim (entity :roster/active boolean)
  {:the :xyz.tonk.roster/active :in :session :cardinality :one})

(query (?row :profile/row {:name ?name :label ?label :provider ?provider :active ?active})
  (?row :roster/name ?name
        :roster/label ?label
        :roster/provider ?provider
        :roster/active ?active))

; Switching reads the row's own handle off the clicked button, so a command
; can only ever name a profile this device already has.
; (`event!: &on/switch-profile`: click, prevent-default, handle
; `.currentTarget.dataset.handle`, time `.timeStamp`. Inline in the two
; switcher views below.) YAML 1825-1831.

; Adding an account rotates onto a fresh profile and opens the regular
; signup ceremony on it. The rotation is worker work; the ceremony is a
; top-page passkey dialog the worker asks the page to raise.
;
; (`event!: &on/add-profile`: click, prevent-default, time. Bound in the
; hub view, YAML 3423ff.) YAML 1833-1838.

; Rotate onto a fresh profile and open the account ceremony.
; Pinned `tonk:add-profile`.
;   time: The click's timestamp, so a retry after a cancelled ceremony
;   re-fires. YAML 1840-1847.
(claim ([:action] :profile/add {:time float:64})
  {:the :xyz.tonk.command/add-profile :in :control :cardinality :many})

; Make another branch of this profile the active one.
; Pinned `tonk:switch-profile`.
;   handle: The name of the branch to switch to.
;   time: The click's timestamp, so switching back re-fires.
; YAML 1849-1860.
(claim ([:action] :profile/switch {:handle text :time float:64})
  {:the :xyz.tonk.command/switch-profile :in :control :cardinality :many})

; The settings page's acts. Each is a command the page fires with a click;
; the worker does the work and reports where it got to as a
; `state:ceremony` row the page reads back. Nothing here answers the click
; with a response body.
;
; (`event!: &on/sign-out`: click, prevent-default, time.) YAML 1862-1871.

; Sign this device out of the account on the active branch.
; Pinned `tonk:sign-out`.
;   time: The click's timestamp, so signing out again re-fires.
; YAML 1873-1880.
(claim ([:action] :profile/sign-out {:time float:64})
  {:the :xyz.tonk.command/sign-out :in :control :cardinality :many})

; The account entity is read off the control rather than typed here,
; because a command field is a fact the click asserts, not a constant.
; (`event!: &on/add-passkey`: click, prevent-default, account
; `.currentTarget.dataset.account`.) YAML 1882-1888.

; Seal the account under another passkey, proving with the current one.
; Pinned `tonk:add-passkey`.
;   account: The account, read off the control. YAML 1890-1897.
(claim ([:action] :account/add-passkey {:account entity})
  {:the :xyz.tonk.command/add-passkey :in :control :cardinality :many})

; Setting up the recovery phrase. The page has generated it, shown the
; words once and had them confirmed, and holds them in memory; they never
; ride on this command, which is recorded. Same click shape as adding a
; passkey, its own namespace.
; (`event!: &on/add-recovery-phrase`: click, prevent-default, account.)
; YAML 1899-1907.

; Seal the account under the recovery phrase the page staged, proving with
; the passkey. Pinned `tonk:add-recovery-phrase`.
;   account: The account, read off the control. YAML 1909-1916.
(claim ([:action] :account/add-recovery-phrase {:account entity})
  {:the :xyz.tonk.command/add-recovery-phrase :in :control :cardinality :many})

; The address rides on the control that armed the deletion, stamped there
; by the registration view: the command carries the verified email so the
; worker can bind it into the purge it signs.
; (`event!: &on/delete-account`: click, prevent-default, email
; `.currentTarget.dataset.email`.) YAML 1918-1925.

; Delete this account from every service and this device.
; Pinned `tonk:delete-account`.
;   email: The verified address the deletion is for. YAML 1927-1934.
(claim ([:action] :account/delete {:email text})
  {:the :xyz.tonk/delete-account :in :control :cardinality :many})

; A terminal's request rides the location (`/settings/link?audience=…`);
; the element copies it onto the approve control so the click can assert
; it. `expected-account` is blank when the terminal named none, and a blank
; field is omitted rather than asserted.
; (`event!: &on/authorize-device`: click, prevent-default; audience,
; callback, name, expected-account from `.currentTarget.dataset.*`.)
; YAML 1936-1947.

; Delegate the account to a waiting terminal. Pinned `tonk:authorize-device`.
;   audience: The terminal's DID.
;   callback: Where the terminal listens, base58 over the URL: a bare URL
;     carries a `:` and would decode as an entity.
;   name: What the terminal calls itself.
;   expected-account: The account the terminal expects, when it named one.
;
; "A blank field is omitted rather than asserted": `expected-account` is
; optional, though the source does not put it under `maybe:` (a rule
; premise naming it would match nothing; the worker reads the command
; directly). PROPOSED: `(option entity)` in the command's record, as in
; core.clj. YAML 1949-1974.
(claim ([:action] :device/authorize {:audience entity :callback text :name text
                                     :expected-account (option entity)})
  {:the :xyz.tonk/authorize-device :in :control :cardinality :many})

; Signing this browser in through another deployment, the browser's `tonk
; account login --via`. `/settings/link?via=<origin>` shows the ask; the
; pane copies the origin onto its continue control so the click can assert
; it. (`event!: &on/sign-in-via`: click, prevent-default, via.)
; YAML 1976-1980.

; Sign this browser in through another deployment that holds the account.
; Pinned `tonk:sign-in-via`.
;   via: The origin of the deployment holding the account. YAML 1982-1989.
(claim ([:action] :account/sign-in-via {:via text})
  {:the :xyz.tonk.command/sign-in-via :in :control :cardinality :many})

; That deployment's answer, read off the location the way `/join` reads an
; invite: the grant rides the fragment, which the service worker never
; sees, so the pane dispatches the whole address in the event's `detail`.
; (`event!: &on/finish-sign-in-via`: type "sign-in-via-return", url
; `.detail.href`.) YAML 1991-1997.

; Install the grant another deployment approved for this browser.
; Pinned `tonk:finish-sign-in-via`.
;   url: The address the answer came back on, fragment included.
; YAML 1999-2006.
(claim ([:action] :account/finish-sign-in-via {:url text})
  {:the :xyz.tonk.command/finish-sign-in-via :in :control :cardinality :many})

; The switcher list. Renders every profile but the active one: the active
; account is already named in the bar above, and offering to switch to
; where you are is a no-op the worker would reject anyway.
;
; One `view!` with two facets, `directory` and `settings`: two HTML views
; of `profile/row`, two relations. "Renders every profile but the active
; one" is CSS in the source (`html:data-active`); the template renders all
; rows. Ported as written.
;
; The source's directory facet renders one button per row, and the
; renderer repeats it because it carries `data-id={this}`; the wrapper
; once. Row and wrapper are two relations, as in table.clj.
; YAML 2008-2026.
(query (?row :profile/row-button ?view)
  (?row :profile/row {:name ?name :label ?label :active ?active})
  (?view :html/render
    [:button {:class "account-menu__row" :type "button" :data-id ?row
              :data-profile ?name :data-handle ?name :html/data-active ?active
              :onclick {:assert (:action :profile/switch {:handle ?name :time .timeStamp})
                        :prevent-default true}}
      [:span {:class "account-menu__name"} ?label]]))

; PROPOSED: the event's flag, `{:assert … :prevent-default true}`. The
; source reads the handle off `.currentTarget.dataset.handle`; here it is
; the row's own `?name`, which the template already stamps there.
(query (:profile/row :profile/row-directory ?view)
  (?row :profile/row-button {:html/render ?button})
  (?view :html/render
    [:div {:class "account-menu__profiles" :aria-label "other accounts on this browser"}
      ... ?button]))

; The `settings` facet: the same row as a settings-page button. A second
; HTML view of one model, computed only where the settings page reads it.
(query (?row :profile/row-settings ?view)
  (?row :profile/row {:name ?name :label ?label :active ?active})
  (?view :html/render
    [:button {:class "switch-account" :type "button" :data-id ?row
              :data-settings-profile true :data-profile ?name
              :data-handle ?name :data-active ?active
              :onclick {:assert (:action :profile/switch {:handle ?name :time .timeStamp})
                        :prevent-default true}}
      [:span ?label]
      [:span {:class "switch-state" :data-switch-state true} "switch"]]))

; The signup ceremony's progress, as the worker reports it.
;
; The hub used to hold "a signup is up" on the document body, because the
; route view re-renders whenever profile facts land [...]. An overlay row
; survives re-renders by not living in the DOM at all.
;
; Where a passkey-gated ceremony got to. Pinned `state:ceremony`.
;   ceremony: Which ceremony this row describes.
;   state: Where it got to — pending-ceremony, working, done, failed,
;     refused. (Five words, typed text; kept text.)
;   detail: What refused or failed it, empty otherwise.
;
; The concept is pinned to `state:ceremony`, and the row lives on that
; same singleton entity in the session overlay: a fact with no entity of
; its own, kept in a fixed layer. That is close to the maintainer's
; layer-as-subject sketch, but the layer is fixed (session), not chosen at
; run time, so it is written as claims `:in :session` on the literal
; subject `state:ceremony`. YAML 2028-2050.
(claim (entity :ceremony/ceremony text)
  {:the :xyz.tonk.ceremony/ceremony :in :session :cardinality :one})
(claim (entity :ceremony/state text)
  {:the :xyz.tonk.ceremony/state :in :session :cardinality :one})
(claim (entity :ceremony/detail text)
  {:the :xyz.tonk.ceremony/detail :in :session :cardinality :one})

(query (state:ceremony :ceremony/status {:ceremony ?ceremony :state ?state :detail ?detail})
  (state:ceremony :ceremony/ceremony ?ceremony
                  :ceremony/state ?state
                  :ceremony/detail ?detail))

; ELEMENTS — custom elements this branch defines.
;
; The same concept `core.yaml` declares, repeated here for the same reason
; `profile/rename` is: the hub and FAB are sealed to the profile meta
; branch, and a guest resolves a definition by querying THIS branch. A
; concept that lives only in core.yaml is unreachable from here, however
; correct it is there.
;
; Kept verbatim rather than trimmed. The two copies describe one shape,
; and a copy that has been edited down is one that has started to
; disagree.
;
; The `element` claims are core.clj's; not restated (see `site` above).
; YAML 2052-2202.

; A roving-focus menu — arrows move, Escape closes, focus returns to the
; opener. Attribute `open` "false"; methods items, move, opener, place,
; open, close, connected, released. Same element form as core.clj
; (`:element/attribute`, `:element/method {symbol text}`). YAML 2204-2316.
(assert (id:hub-menu :element/description "A roving-focus menu — arrows move, Escape closes, focus returns to the opener."
                     :element/attribute {:open "false"}
                     :element/method {:items "…" ; JS, YAML 2212-2216, unchanged
                                      :move "…" ; JS, YAML 2217-2240, unchanged
                                      :opener "…" ; JS, unchanged
                                      :place "…" ; JS, unchanged
                                      :open "…" ; JS, unchanged
                                      :close "…" ; JS, unchanged
                                      :connected "…" ; JS, unchanged
                                      :released "(self) => self.close(false)"}))

; A passkey registered for this account.
;
; Directory-shaped: one row per passkey, so the settings page lists them by
; iterating rather than by an element reading an array out of a fetch.
;
; A passkey that can recover this account. Pinned `tonk:account/passkey`.
; YAML 2318-2335.
; The device or browser the passkey was made on.
(claim (entity :passkey/created-on text)
  {:the :xyz.tonk.recovery/created-on :cardinality :one})
; When it was made, unix seconds. PROPOSED sized type, as in core.clj.
(claim (entity :passkey/created-at natural:64)
  {:the :xyz.tonk.recovery/created-at :cardinality :one})

(query (?passkey :account/passkey {:created-on ?on :created-at ?at})
  (?passkey :passkey/created-on ?on
            :passkey/created-at ?at))

; The settings page's account pane.
;
; Every value here is a fact the worker already publishes: the name and
; address off `tonk:account/registered`, the passkeys as their own rows.
; The acts are commands. What is left for an element is the passkey
; ceremony, which needs a live `navigator.credentials` call.
;
; Four facets of `account/registered` (concept at YAML 4632): link-email,
; email, settings, deletion. YAML 2337-2403.
(query (?account :account/registered-link-email ?view)
  (?account :account/registered {:email ?email})
  (?view :html/render [:span {:data-link-account true} ?email]))

(query (?account :account/registered-email ?view)
  (?account :account/registered {:email ?email})
  (?view :html/render
    [:div {:class "hub-kv"} [:span {:class "hub-kv-l"} "email"]
      [:span {:class "hub-kv-text" :data-settings-email true} ?email]]))

; The settings facet nests four displays with a constant model and no
; entity (`<tonk-display model="tonk:account/name" view="editable">`,
; `model="tonk:account/passkey"`, `model="recovery:phrase"`,
; `model="tonk:account/active" view="recovery-setup"`). A display with a
; constant model is a read of the named relation, every subject, spliced:
; that fits. Written as reads, the nested facts join the outer view's
; query, so the pane renders only when every one of them matches. The
; source's displays render independently (each with its own empty slot);
; `option` per read keeps that, at the cost of one optional read per
; nested display.
;
; `data-account="tonk:add-passkey"`: the control stamps the COMMAND's pin
; as the account the command is for. The event reads
; `.currentTarget.dataset.account`, so `add-passkey` is asserted with
; `account: tonk:add-passkey`. Ported as written; a question for the
; maintainer (it is either a placeholder the worker ignores or a bug).
(query (?account :account/registered-settings ?view)
  (?account :account/registered {:email ?email})
  (option (?name :account/name-editable {:html/render ?name-field}))
  (option (?passkey :account/passkey-directory {:html/render ?passkey-row}))
  (option (?phrase :recovery/phrase-directory {:html/render ?phrase-row}))
  (option (?active :account/active-recovery-setup {:html/render ?setup}))
  (?view :html/render
    [:div {:data-account-registered true}
      [:section {:class "hub-sec" :aria-labelledby "sec-details"}
        [:div {:class "hub-sec-h"} [:h3 {:id "sec-details"} "your details"]]
        ?name-field
        [:div {:class "hub-kv"} [:span {:class "hub-kv-l"} "email"]
          [:span {:class "hub-kv-text" :data-settings-email true} ?email]]
        [:p {:class "hub-note"} "People and agents in your spaces see this name. Changes save when you leave the field."]]
      [:section {:class "hub-sec" :aria-labelledby "sec-passkeys"}
        [:div {:class "hub-sec-h"} [:h3 {:id "sec-passkeys"} "passkeys"]
          [:button {:class "hub-btn" :type "button" :data-add-passkey true
                    :data-account "tonk:add-passkey"
                    :onclick {:assert (:action :account/add-passkey {:account tonk:add-passkey})
                              :prevent-default true}}
            "add a passkey"]]
        [:div {:class "hub-items passkey-list"} ... ?passkey-row]
        [:p {:class "hub-note" :data-passkeys-note true} "Your device, browser or password manager stores your passkey."]]
      ; One phrase per account, ever: once one exists its row shows and the
      ; setup is hidden. [...] The words are shown by the top document,
      ; never in this frame.
      [:section {:class "hub-sec recovery-panel" :aria-labelledby "sec-recovery" :data-recovery-panel true}
        [:div {:class "hub-sec-h"} [:h3 {:id "sec-recovery"} "recovery phrase"]]
        [:div {:class "hub-items passkey-list"} ... ?phrase-row]
        ?setup
        [:p {:class "hub-note recovery-inactive"} "Confirm your email to set up a recovery phrase."]]]))

; Deleting the account stands apart, under the sections [...]. The answer
; is `delete with passkey`; the command carries the verified address
; stamped here.
(query (?account :account/registered-deletion ?view)
  (?account :account/registered {:email ?email})
  (option (:space :space/owned-deletion {:html/render ?owned}))
  (?view :html/render
    [:section {:class "hub-sec hub-apart" :aria-label "delete account"}
      [:p {:class "hub-note" :data-delete-scope true} "Deletes your account and the spaces you own."]
      [:span {:data-delete-owned true :hidden true} ?owned]
      [:button {:class "hub-btn" :type "button" :data-delete-account-open true} "delete account"]
      [:div {:class "hub-ask" :role "group" :aria-label "Delete your account? This can’t be undone." :data-delete-ask true :hidden true}
        [:p "Delete your account? This can’t be undone."]
        [:div {:class "hub-ask-acts"}
          [:button {:class "hub-btn" :type "button" :data-ask-keep true} "keep account"]
          [:button {:class "hub-btn hub-btn--ring" :type "button" :data-delete-account-submit true :data-email ?email
                    :onclick {:assert (:action :account/delete {:email ?email}) :prevent-default true}}
            [:span {:data-delete-submit-label true} "delete with passkey"]]]]]))

; The name, editable in place: a text input whose `change` (Enter or blur)
; is the rename command. Its own view because it is its own concept, and
; because the FAB edits the same fact the same way.
;
; The name as the hub bar shows it: the text and nothing else [...].
; YAML 2405-2409.
(query (?account :account/name-directory ?view)
  (?account :account/name {:name ?name})
  (?view :html/render [:span {:data-account-name true :data-of ?account} ?name]))

; The editable facet. "Whose `change` is the rename command": the template
; binds no event; element script finds `data-profile-rename-form` and posts
; the command. A third instance of the kind (event declared or meant, bound
; by no template). YAML 2411-2424.
(query (?account :account/name-editable ?view)
  (?account :account/name {:name ?name})
  (?view :html/render
    [:form {:class "hub-kv" :data-profile-rename-form true :novalidate true}
      [:label {:class "hub-kv-l" :for "account-display-name"} "name"]
      [:div [:input {:id "account-display-name" :name "name" :type "text" :data-settings-name true :value ?name
                     :maxlength "50" :autocomplete "name" :spellcheck "false"
                     :aria-describedby "account-display-name-error"}]
            [:p {:id "account-display-name-error" :class "hub-err" :data-profile-rename-error true :role "alert"}]]]))

; The recovery phrase setup, shown only for an activated account [...].
; The button stays disabled until the person says they understand it
; cannot be revoked (by `<recovery-phrase-gate>`, YAML 5664). The same
; `data-account` stamped with a command pin as above. YAML 2426-2439.
(query (?account :account/active-recovery-setup ?view)
  (?account :account/active _)
  (?view :html/render
    [:recovery-phrase-gate {:data-recovery-setup true}
      [:p {:class "hub-note"} "Use your recovery phrase to sign in without a passkey. Anyone with the phrase can sign in as you."]
      [:label {:class "recovery-ack"} [:input {:type "checkbox" :data-recovery-ack true}]
        [:span "I understand I can’t revoke or replace this phrase."]]
      [:button {:class "hub-btn" :type "button" :data-add-recovery-phrase true
                :data-account "tonk:add-recovery-phrase" :disabled true
                :onclick {:assert (:action :account/add-recovery-phrase {:account tonk:add-recovery-phrase})
                          :prevent-default true}}
        "set up a recovery phrase"]]))

; `this: recovery/phrase` names the model by its anchor (the concept is
; pinned `recovery:phrase`, YAML 5188-5189, and the settings view displays
; `model="recovery:phrase"`). Two names for one model in the source; one
; relation name here. YAML 2441-2445.
(query (?phrase :recovery/phrase-directory ?view)
  (?phrase :recovery/phrase {:created-at ?at})
  (?view :html/render
    [:div {:class "hub-item" :data-recovery-phrase-row true :data-id ?phrase}
      [:span {:class "hub-item-name"} "recovery phrase"]
      [:span {:class "hub-item-meta"} "set up " [:span {:data-settings-passkey-created true} ?at] "; it cannot be revoked"]]))

; YAML 2447-2451.
(query (?passkey :account/passkey-directory ?view)
  (?passkey :account/passkey {:created-on ?on :created-at ?at})
  (?view :html/render
    [:div {:class "hub-item" :data-id ?passkey}
      [:span {:class "hub-item-name" :data-settings-passkey-device true} ?on]
      [:span {:class "hub-item-meta"} "added " [:span {:data-settings-passkey-created true} ?at]]]))

; Deals the decorative collection frames from stable space identities.
; [...] A space-card collection with cached blurred home previews and
; decorative fallbacks. Methods hash, frame, deal, previews, words,
; unfold, fold, details, count, connected, disconnected. YAML 2453-2644.
(assert (id:hub-collection :element/description "A space-card collection with cached blurred home previews and decorative fallbacks."
                           :element/method {:hash "…" :frame "…" :deal "…" :previews "…" :words "…"
                                            :unfold "…" :fold "…" :details "…" :count "…"
                                            :connected "…" :disconnected "…"})) ; JS, YAML 2457-2644, unchanged

; Holds the user's spaces sheet and keeps an agent's own space out of it.
; 17 methods. YAML 2646-3066.
;
; DOES NOT FIT, three ways, all inside the script:
; - `agents`, `agents-revoke`, `watch-list` read and act through HTTP
;   (`fetch(`${origin}/api/agents`)`, `…/revoke`, YAML 2656, 2752, 2784),
;   not through facts: the agents list is not a relation anywhere.
; - `follow` subscribes to an attribute whose name is built from a string
;   at run time: `the: `xyz.tonk.${outcome}/status``, YAML 2957. A
;   relation named by data, inside a subscription.
; - `follow` reads that status on the command's own entity (`this: id`),
;   the receipt-on-the-command kind.
(assert (id:hub-discover :element/description "Holds the user's spaces sheet and keeps an agent's own space out of it."
                         :element/method {:agents "…" :agents-render "…" :agents-revoke "…" :agents-watch "…"
                                          :list "…" :list-retry "…" :receipt "…" :note "…" :fail "…"
                                          :waiting "…" :undo "…" :follow "…" :start-help "…"
                                          :copy-start-prompt "…" :watch-list "…" :styled "…"
                                          :connected "…"})) ; JS, YAML 2646-3066, unchanged

; Owns one New Space opener and its dialog. [...] Opens and validates a
; named space creation dialog. YAML 3066-3319.
;
; DOES NOT FIT: `create` posts the `create-space` command by its per-field
; attributes (`xyz.tonk.command.create-space/name`, …/open,
; …/description, and seed, template, copy-from only when the form has
; them), on a fresh `urn:uuid:` entity, then subscribes to
; `xyz.tonk.space-creation/status` and /detail on that same entity
; (YAML 3161-3207). Two known kinds at once: a command posted as fields
; (one command, a record, cannot be asserted with members left out unless
; they are `(option …)`), and a receipt on the command's entity.
(assert (id:space-create :element/description "Opens and validates a named space creation dialog."
                         :element/method {:open "…" :fold "…" :validate "…" :create "…" :made "…"
                                          :disconnected "…" :connected "…" :released "…"})) ; JS, YAML 3066-3319, unchanged

; The hub's bar — two links, the account's page and home; the cell for
; where the page is reads as current. Attribute `path` "/". Listens to
; `tonk:context` on window (YAML 3381). YAML 3321-3396.
(assert (id:hub-bar :element/description "The hub's bar — two links, the account's page and home; the cell for where the page is reads as current."
                    :element/attribute {:path "/"}
                    :element/method {:route "…" :toggle-account "…" :option-account "…"
                                     :connected "…" :disconnected "…" :released "…"})) ; JS, YAML 3321-3396, unchanged

; The hub's account bar and menu.
;
; The account name comes from `tonk:account/name`, the switcher list from
; `tonk:profile/row`, and whether a signup is up from the ceremony row —
; all of them facts, so a re-render rebuilds the bar instead of losing it.
; The Hub route model + its view: the space directory over this (profile)
; branch. `tonk:hub` is the concept the `/` route resolves to; its view
; renders the `space` directory view, the same picker the legacy
; `<tonk-hub>` element mounted.
;
; The Tonk Hub — a picker over the profile's spaces. Pinned `tonk:hub`.
;   path: The active path, picked off the site. (Picked off the site
;     entity. The hub view renders the `space` directory and doesn't read
;     it, but a `concept!` must declare at least one field, and `path` is
;     the natural one a route model carries.)
;   profile-branch (maybe): The branch the profile is on, picked off the
;     site entity: the latent bar's command line talks to the profile.
;
; "A `concept!` must declare at least one field" forces a field the view
; never reads. A query has no such rule: the hub is the site with a path,
; and the view below reads only `profile-branch`. YAML 3396-3421.
(query (?site :hub {:path ?path :profile-branch ?profile-branch})
  (?site :site/path ?path
         :site/profile-branch (option ?profile-branch)))

; The hub's one view: a 387-line page. Ported in outline; the static
; markup (the help folds, the four task pages drawn over the hub, the
; signed-out wall, the mobile nav, the logotype SVG) is elided with its
; YAML range. What it shows that is new or newly pressing:
;
; - DOES NOT FIT: `<tonk-fab with="{profile-branch}@profile:tonk" latent>`
;   and `<command-palette profile="{profile-branch}@profile:tonk">`
;   (YAML 3431-3433): a display or element pointed at another branch named
;   by a field. Known kind (`with="{branch}@{repo}"`).
; - `<link rel="stylesheet" with:src="look@space">`, `hub@space`,
;   `ui@space` (YAML 3438-3440): an entry of a relation's style
;   dictionary, by name. Ported as reads of the PROPOSED fact about the
;   relation name, `(:space :view/style {:look ?look …})`, as above.
; - Seven displays with a constant model and no entity, each with
;   display-state slots: `state:account-link` view `label` (slot `empty`,
;   twice), `tonk:account/status` view `notice`, `space` (slots `loading`,
;   `empty`, `offline`), `tonk:account/registered` views `settings`,
;   `deletion`, `link-email` (slots `loading`, `no-entity`),
;   `state:ceremony` with `entity="state:ceremony"` view `settings`.
;   The reads fit; the slots do not: `empty` is "the read matched
;   nothing", which `(option …)` plus a template that tests the unbound
;   variable could say, but `loading` and `offline` are states of the
;   reader, not of the facts, and have no place in a query. Known kind
;   (display-state slots); this view uses all four.
; - `model="state:ceremony" entity="state:ceremony" view="settings"`: the
;   concept's own pin is the entity it is read on (YAML 3764). The view
;   named, `settings`, is declared at YAML 6764 as a facet of
;   `state:ceremony`. So `state:ceremony` is a model name and a subject at
;   once; here, `(state:ceremony :ceremony/status …)`.
; - Events: `on:sign-out=tonk:sign-out` (YAML 3610),
;   `on:authorize-device` with four `data-*` fields stamped empty, filled
;   by element script from the location (YAML 3658-3659),
;   `on:sign-in-via` with `data-via=""` (YAML 3711-3712), and
;   `on:finish-sign-in-via` on a hidden span that script dispatches a
;   custom event at (YAML 3713). Three of four take their fields from DOM
;   attributes that script writes after render, so the values in the
;   template are not the values asserted. Written with the attribute
;   reads, as in core.clj (`.currentTarget.dataset.audience`).
; - The "connections" and "agents" sections are empty lists element
;   script fills from `/api/agents` (YAML 3577-3581, 3601-3606): not
;   facts. Same DOES NOT FIT as hub-discover.
; - PROPOSED: `(or ?x fallback)` in markup, for a display's `empty` slot:
;   the fallback renders when the optional read left `?x` unbound. Used
;   twice below (the account label, the spaces list).
; YAML 3423-3810.
(query (?site :hub-ui ?view)
  (?site :hub {:profile-branch ?profile-branch})
  (:space :view/style {:look ?look :hub ?hub :ui ?ui})
  (option (state:account-link :account/link-label {:html/render ?account-label}))
  (option (?status :account/status-notice {:html/render ?notice}))
  (option (:space :space/directory {:html/render ?spaces}))
  (option (?account :account/registered-settings {:html/render ?settings}))
  (option (?account :account/registered-deletion {:html/render ?deletion}))
  (option (?account :account/registered-link-email {:html/render ?link-email}))
  (option (state:ceremony :ceremony/status-settings {:html/render ?ceremony}))
  (?view :html/render
    [:div {:class "hub-page tonk-hub" :style "visibility:hidden" :data-styling true}
      ; DOES NOT FIT: with="{profile-branch}@profile:tonk", kept as text.
      [:tonk-fab {:with (str ?profile-branch "@profile:tonk") :latent true}
        [:command-palette {:slot "command" :profile (str ?profile-branch "@profile:tonk")}]]
      [:link {:rel "stylesheet" :href ?look}]
      [:link {:rel "stylesheet" :href ?hub}]
      [:link {:rel "stylesheet" :href ?ui}]
      [:tab-title {:text "Tonk"}]
      [:hub-bar {:class "hub-top"}
        [:svg {:class "hub-logo"} "…"] ; logotype, YAML 3445, unchanged
        [:a {:class "hub-me account-trigger" :href "/settings" :data-account-trigger true :role "button"
             :aria-expanded "false" :aria-controls "account-sheet"}
          [:span {:data-account-label true} (or ?account-label "add an account")]
          [:svg {:class "hub-ic"} "…"]]]
      [:main
        [:h1 {:class "hub-sr"} "your spaces and account"]
        ?notice
        [:hub-discover {:data-spaces-view true :collection "spaces"}
          [:section {:class "hub-sheet" :data-start-sheet true :aria-labelledby "start-title"}
            "…"] ; "connect an agent app", copy prompt, six help folds, YAML 3474-3530, unchanged
          [:section {:class "hub-sheet" :data-spaces-sheet true :aria-label "your spaces"}
            [:div {:class "hub-sr" :role "status" :aria-live "polite" :data-hub-live true}]
            [:space-create {:data-inline true} "…"] ; line, new-space form, YAML 3537-3556, unchanged
            ; DOES NOT FIT: slots `loading` and `offline` (states of the
            ; reader); `empty` is the `or` below.
            (or ?spaces [:div {:class "hub-empty"} [:p "No spaces yet."]])]
          [:section {:class "contacts-collection" :aria-label "your agents"} "…"] ; filled from /api/agents
          [:style {:data-agent-spaces true}]]
        [:section {:class "settings chrome" :data-settings-view true}
          [:a {:class "settings-back" :href "/" :data-return-spaces true} "‹ back to spaces"]
          [:h1 {:class "settings-title"} "account settings"]
          [:account-settings
            [:div {:class "s-body"}
              [:div {:class "pane" :data-pane "account"}
                [:section {:class "hub-sheet" :id "account-sheet" :data-account-sheet true :aria-label "account settings"}
                  "…" ; live region and line, YAML 3595-3599, unchanged
                  [:div {:class "hub-account"}
                    ?settings
                    [:section {:class "hub-sec" :aria-labelledby "sec-conn" :data-agent-connections true :hidden true} "…"]
                    [:section {:class "hub-sec" :aria-labelledby "sec-device"}
                      [:div {:class "hub-sec-h"} [:h3 {:id "sec-device"} "this device"]
                        [:button {:class "hub-btn" :type "button" :data-sign-out-open true} "sign out on this device"]]
                      [:div {:class "hub-ask" :role "group" :data-sign-out-ask true :hidden true}
                        [:p "Sign out on this device? Your spaces stay in your account."]
                        [:div {:class "hub-ask-acts"}
                          [:button {:class "hub-btn" :type "button" :data-ask-keep true} "stay signed in"]
                          [:button {:class "hub-btn hub-btn--ring" :type "button" :data-sign-out-submit true
                                    :onclick {:assert (:action :profile/sign-out {:time .timeStamp})
                                              :prevent-default true}}
                            "sign out"]]]]
                    ?deletion]]]
              [:style "…"] ; YAML 3620-3628, unchanged
              [:div {:class "pane fabb-page" :data-pane "link" :hidden true :data-link-approval true}
                "…" ; header, request ledger (?account-label, ?link-email), YAML 3630-3656
                [:button {:type "button" :data-link-approve true
                          :data-audience "" :data-callback "" :data-name "" :data-expected-account ""
                          :data-wait "connecting"
                          :onclick {:assert (:action :device/authorize
                                              {:audience .currentTarget.dataset.audience
                                               :callback .currentTarget.dataset.callback
                                               :name .currentTarget.dataset.name
                                               :expected-account .currentTarget.dataset.expectedAccount})
                                    :prevent-default true}}
                  "allow whole account"]
                "…"] ; connected, denied, expired steps, YAML 3661-3677
              [:div {:class "pane fabb-page" :data-pane "local-link" :hidden true :data-local-link-approval true}
                "…"] ; YAML 3679-3695; its approve button posts nothing the template binds
              [:div {:class "pane fabb-page" :data-pane "via" :hidden true :data-via-approval true}
                "…" ; YAML 3697-3709
                [:button {:type "button" :data-via-continue true :data-via ""
                          :onclick {:assert (:action :account/sign-in-via {:via .currentTarget.dataset.via})
                                    :prevent-default true}}
                  "continue"]
                [:span {:hidden true :data-via-return true
                        :onsign-in-via-return (:action :account/finish-sign-in-via {:url .detail.href})}]]
              [:div {:class "pane fabb-page" :data-pane "agent" :hidden true :data-agent-approval true :data-agent-step "agent"}
                "…"] ; the OAuth steps, YAML 3719-3761; all driven by script
              [:p {:class "expl" :data-ceremony-status true :role "status" :aria-live "polite" :hidden true}]
              ?ceremony
              [:div {:data-custody-seat true :aria-hidden "true"}]]
            [:style "…"]
            [:div {:class "fabb-page signed-out-wall" :data-signed-out-wall true} "…"]]]] ; YAML 3773-3792
      [:nav {:class "mobile-nav" :aria-label "main navigation"} "…"]])) ; a second <space-create> in a dialog, YAML 3796-3810

; The /settings route is the hub with its settings section showing: the
; same view as `/`, so moving between them is a path change the view
; re-renders in place, not a page swap. YAML 3812-3817.
(assert [(id:tonk:route/settings :route/path "/settings" :route/concept :hub)
         (id:route/settings :name/entity id:tonk:route/settings)])

; `/settings/link` is the same page: a terminal opened it to ask for
; access, and the settings panel reads the request off the location.
; YAML 3819-3825.
(assert [(id:tonk:route/settings/link :route/path "/settings/link" :route/concept :hub)
         (id:route/settings/link :name/entity id:tonk:route/settings/link)])

; `/settings/agent` is the same page too: an app signing in over OAuth
; (`/authorize` on this origin) sends the browser here with its pending
; request, and the settings panel asks which spaces its agent may reach.
; YAML 3827-3832.
(assert [(id:tonk:route/settings/agent :route/path "/settings/agent" :route/concept :hub)
         (id:route/settings/agent :name/entity id:tonk:route/settings/agent)])

; The /join route. [...] The site's router routes every path against this
; table, so without an entry `/join` matched nothing and the site rendered
; an empty `tonk:site` ("required attribute missing"). Mirrors the Hub:
; `/join` → `tonk:join/route`, whose entity view (on the site entity)
; mounts the no-entity `<tonk-display model="tonk:join/status">`
; directory. That directory's chrome carries the `<page-mount
; on:join=tonk:join>` trigger, which reads the page location (the SW can't
; see the `#fragment` seed) and fires `tonk:join`.
;
; A bare `/join` is where a link from another host is pasted: its
; `<join-paste>` form fires `tonk:join` itself, with this host's
; `/join/<link>` address, so the join runs here against the link's own
; host and the seed never reaches the address bar. YAML 3834-3849.
(assert [(id:tonk:route/join :route/path "/join" :route/concept :join/route)
         (id:route/join :name/entity id:tonk:route/join)])

; `/join/<link>` carries another host's link to this one, the way
; `/seed/<url>` carries a definitions URL [...]. A `{*url}` span may not
; capture nothing, so the bare form above is its own route. YAML 3851-3860.
(assert [(id:tonk:route/join-link :route/path "/join/{*url}" :route/concept :join/route)
         (id:route/join-link :name/entity id:tonk:route/join-link)])

; The /join page — redeem an invite on the profile meta branch. Pinned
; `tonk:join/route`.
;   path: The active path, picked off the site. (The hub carries `path` for
;     the same reason: a route model must declare at least one field, and
;     the view doesn't read it.)
;   profile-branch (maybe): as `hub`.
;
; The source's comment says the view does not read `path`; the view below
; does (`data-path="{path}"`, YAML 3891), and its CSS depends on it. The
; same record as `:hub`; a second name for one query. YAML 3862-3879.
(query (?site :join/route {:path ?path :profile-branch ?profile-branch})
  (?site :hub {:path ?path :profile-branch ?profile-branch}))

; The /join page. Shows nothing not shown above, except that the event
; `on:join` (type `mount`, YAML 1509-1512) is bound on two elements: on
; `<page-mount>`, which dispatches `mount` itself when the page loads, and
; on `<join-paste>`, whose form dispatches the same event type with the
; pasted link. One event declaration, two dispatchers, both custom
; elements: the template states the binding, script decides when it fires.
; YAML 3881-3943.
(query (?site :join/route-ui ?view)
  (?site :join/route {:path ?path :profile-branch ?profile-branch})
  (option (:join/status :join.status/directory {:html/render ?status}))
  (?view :html/render
    [:div {:class "display-view-slot"}
      ; DOES NOT FIT: with="{profile-branch}@profile:tonk", as in the hub.
      [:tonk-fab {:with (str ?profile-branch "@profile:tonk") :latent true}
        [:command-palette {:slot "command" :profile (str ?profile-branch "@profile:tonk")}]]
      [:tab-title {:text "Tonk"}]
      [:main {:class "join-view fabb-page" :data-path ?path}
        [:style "…"] ; CSS, YAML 3892-3915, unchanged
        [:header {:class "fabb-top"} "…"]
        [:page-mount {:onmount (:action :tonk/join {:url .detail.href})}]
        ; DOES NOT FIT: slots `loading` and `no-entity`; `empty` is the
        ; option above.
        [:div {:class "join-status-slot"} ?status]
        [:join-paste {:class "join-paste" :onmount (:action :tonk/join {:url .detail.href})}
          [:section {:class "fabb-task join-paste-task" :aria-labelledby "join-paste-title"} "…"]]]])) ; YAML 3927-3939

; The /inspector route: the same query-inspector view a space exposes, but
; pinned to the PROFILE branch [...]. Both take that `with` from the SITE,
; exactly as core.yaml's route views do, rather than naming the profile
; endpoint literally. The site's `repo` is a LOCATION TOKEN [...], so
; `{branch}@{repo}` is the one spelling that resolves in either context —
; which is what lets the same view be written once. YAML 3945-3958.
(assert [(id:tonk:route/inspector :route/path "/inspector" :route/concept :inspector/route)
         (id:route/inspector :name/entity id:tonk:route/inspector)])

; The /inspector page — a query inspector over the profile DB.
; (The inspector needs no entity — it inspects the whole branch — but it
; does need the branch, so `repo`/`branch` are what the model declares.)
; `:site/repo` is core.clj's claim of `xyz.tonk.site/repo`. YAML 3960-3984.
(query (?site :inspector/route {:path ?path :repo ?repo :branch ?branch :profile-branch ?profile-branch})
  (?site :site/path ?path
         :site/repo ?repo
         :site/branch ?branch
         :site/profile-branch (option ?profile-branch)))

; VIEW LISTED, not ported: inspector/route `ui`, YAML 3986-3997 — repeats
; the latent bar of `:join/route-ui` (above) and core.clj's inspector route
; view (`<tonk-inspector with="{branch}@{repo}">`, DOES NOT FIT there).

; The /seed route: `/seed/<url>` offers to create a space from the
; definitions at <url> [...]. Nothing happens on arrival but the question.
; The page opens the same New-space dialog the Hub uses, with the source
; shown and a warning that the definitions can carry code, and a hidden
; `seed` field that makes the dialog's `space/create` seed the new space
; from that URL. [...] YAML 3999-4014.
(assert [(id:tonk:route/seed :route/path "/seed/{*url}" :route/concept :seed/route)
         (id:route/seed :name/entity id:tonk:route/seed)])

; The /seed page — create a space from the definitions at a URL.
;   url: The URL of the definitions, captured from the path.
;
; The route's `{*url}` capture is stamped on the site as
; `xyz.tonk.site/url`: the capture's NAME picks the attribute. Every route
; capture works this way (`{id}` → `xyz.tonk.site/id`, `{rest}` →
; `xyz.tonk.site/rest`, below). Written as claims it fits; but the link
; between a path pattern and the attributes it writes is a name built from
; data, which no claim states. DOES NOT FIT, the route-capture case of
; "a relation named by data". YAML 4016-4030.
(claim (entity :site/url text)
  {:the :xyz.tonk.site/url :cardinality :one})

(query (?site :seed/route {:url ?url :profile-branch ?profile-branch})
  (?site :site/url ?url
         :site/profile-branch (option ?profile-branch)))

; VIEW LISTED, not ported: seed/route `ui`, YAML 4032-4085 — the hub's
; latent bar and `with:src` style links (`:hub-ui`, above) around a
; `<space-create autoopen>` dialog whose hidden `seed` input carries
; `{url}`; the command is posted by `space-create`'s script (DOES NOT FIT
; there).

; The space route: the profile routes ANY `/space/{id}/...` to the same UI
; — a full-size repo portal with the FAB floating on top — and hands the
; rest of the path to a NESTED `<tonk-site>` [...]. Two routes, same
; concept [...].
;
; The view keeps `<tonk-site path={rest}>` even when `rest` is absent
; because `rest` is a scalar (`pick: :last`) field: `<tonk-display>`
; stamps the concept's scalar field names onto the `<tonk-view>`
; (`data-scalar-fields`), so the planner renders them as plain
; substitutions rather than iteration axes that would clone the host zero
; times — and drop it — when the value is empty.
;
; "`pick: :last`": the comment names a pick the concept below does not
; write (it declares `rest` under `maybe:` with no pick). The pick it means
; is the default for a cardinality-one field. Not counted as a pick.
; YAML 4087-4104.
(assert [(id:tonk:route/space-root :route/path "/space/{id}" :route/concept :space/chrome)
         (id:route/space-root :name/entity id:tonk:route/space-root)
         (id:tonk:route/space-sub :route/path "/space/{id}/{*rest}" :route/concept :space/chrome)
         (id:route/space-sub :name/entity id:tonk:route/space-sub)])

; The profile's own repository, as the space chrome reads any space.
;
; The chrome below decides a space is here by resolving `tonk:repository`
; on the space's own branch [...]. The same shape `core.yaml` declares for
; a space, so the name is read the same way if the profile's repository is
; ever given one.
;
; Restated from core (the profile's repository, addressed as a space;
; `xyz.tonk.repo/name`). The claim is core.clj's `:repo/name`; the query:
; YAML 4106-4125.
(query (?repo :repository {:name ?name})
  (?repo :repo/name ?name))

; YAML 4127-4130.
(query (?repo :repository-title ?view)
  (?repo :repository {:name ?name})
  (?view :html/render [:tab-title {:text (str ?name " — Tonk")}]))

; A branch a page asks for that the space does not have yet.
;
; `/space/{branch}@{did}` names a branch as well as a space. When the space
; is here but that branch has no head, the worker stamps
; `space-branch-state` on the tab's site, and the chrome mounts this
; concept on the site [...]. The state is a session fact on the profile
; site, like the rest of the site, so it goes with the tab and clears when
; the branch is made.
;
; A branch the tab asks for that its space does not have yet.
;   state: Why the branch cannot be shown; `missing` when it has no head.
;   space-repo: The repository the tab's space segment names.
;   space-branch: The branch the tab's space segment names.
;
; "A session fact on the profile site": the source does not say so in the
; declaration; the worker decides the layer when it writes. Here the layer
; is stated, `:in :session`, for `state`. `space-repo` and `space-branch`
; are stamped by the router with the rest of the site, so they take the
; site's layer (core.clj gives the site claims no layer; see FINDINGS on
; core). YAML 4132-4160.
(claim (entity :site/space-branch-state text)
  {:the :xyz.tonk.site/space-branch-state :in :session :cardinality :one})
(claim (entity :site/space-repo text)
  {:the :xyz.tonk.site/space-repo :cardinality :one})
(claim (entity :site/space-branch text)
  {:the :xyz.tonk.site/space-branch :cardinality :one})

(query (?site :space/missing-branch {:state ?state :space-repo ?repo :space-branch ?branch})
  (?site :site/space-branch-state ?state
         :site/space-repo ?repo
         :site/space-branch ?branch))

; Make a branch the space does not have. The handler starts it from the
; branch of the same name on the space's remote when there is one [...];
; otherwise from `base`: `main` as it is now, or `empty` (the standard
; library alone). [...]
;
; Give a space a branch it does not have yet. (Not pinned.)
;   space: The space (its subject DID) to make the branch in.
;   name: The new branch's name.
;   base: What the branch starts from without a remote one: `main` or
;     `empty`.
;   site: The tab's site that asked, whose missing-branch state is cleared.
; YAML 4162-4186.
(claim ([:action] :space/create-branch {:space entity :name text :base text :site entity})
  {:the :xyz.tonk.command/create-branch :in :control :cardinality :many})

; The panel's form: the space, the branch and the site ride the form's data
; attributes, and the button pressed says which base.
; (`event!: &on/branch-create`: submit, prevent-default; space, name, site
; off `.currentTarget.dataset.*`, base off `.submitter.value`.)
;
; The command's `:the` is invented (the source's command has no pin and
; its fields carry the attributes); as for every unpinned command in
; core.clj. YAML 4188-4195.

; One form, two submit buttons: which one was pressed is the `base` field.
; The template has the value of each button; the event reads it off the
; submitter. YAML 4197-4223.
(query (?site :space/missing-branch-ui ?view)
  (?site :space/missing-branch {:space-repo ?repo :space-branch ?branch})
  (?view :html/render
    [:div {:class "space-unknown branch-missing"}
      [:tab-title {:text (str ?branch " — Tonk")}]
      [:a {:class "space-unknown-mast" :href "/" :aria-label "Tonk home"} [:img {:src "/images/tonk-wordmark.svg" :alt ""}]]
      [:form {:class "space-unknown-wall" :data-space ?repo :data-branch ?branch :data-site ?site
              :onsubmit {:assert (:action :space/create-branch
                                   {:space ?repo :name ?branch :base .submitter.value :site ?site})
                         :prevent-default true}}
        [:h1 {:class "space-unknown-statement"} "there is no branch " ?branch " here yet"]
        [:p {:class "branch-missing-narrator"} "Make it from main as it is now, or start it empty with only the standard library. If the space's remote already has a branch of this name, that one is used instead."]
        [:div {:class "space-unknown-run"}
          [:button {:type "submit" :name "base" :value "main" :class "space-unknown-home"} "branch off main" [:span {:aria-hidden "true"} "▸"]]]
        [:div {:class "space-unknown-run"}
          [:button {:type "submit" :name "base" :value "empty" :class "space-unknown-home"} "start empty" [:span {:aria-hidden "true"} "▸"]]]
        [:a {:class "space-unknown-back" :href "/"} "go to home"]]]))

; The space chrome model. `{id}` (the space segment) and `{rest}` (the
; sub-path) are captured from the path and stamped on the site. `{id}` is
; the segment as written, `[{branch}@][{label}:]{did}`, so the view reads
; the repository and branch it names from `space-repo` and `space-branch`,
; which the worker stamps by the same grammar it routes by. `rest` is
; optional [...].
;
; The space chrome — repo portal with the FAB on top. Pinned
; `tonk:space/chrome`.
;   id: The space segment of the path, as written.
;   space-repo: The repository the space segment names (its full
;     `did:key`).
;   space-branch: The branch the space segment names; `main` when it names
;     none.
;   profile-branch: [...] the FAB and the access guidance talk to the
;     profile, and the profile is on its account's branch, not on `main`.
;   rest (maybe): The sub-path within the space, picked off the site.
;
; Two concepts read `space-repo` and `space-branch` with different
; descriptions ("the repository the tab's space segment names" above;
; "its full `did:key`" here): one claim each, the descriptions merged.
; YAML 4225-4252.
(claim (entity :site/id text)
  {:the :xyz.tonk.site/id :cardinality :one})
(claim (entity :site/rest text)
  {:the :xyz.tonk.site/rest :cardinality :one})

(query (?site :space/chrome {:id ?id :space-repo ?repo :space-branch ?branch
                             :profile-branch ?profile-branch :rest ?rest})
  (?site :site/id ?id
         :site/space-repo ?repo
         :site/space-branch ?branch
         :site/profile-branch ?profile-branch
         :site/rest (option ?rest)))

; The space chrome's one view. Ported in outline, because it is the
; densest use of display states in Tonk, and it decides what to show from
; them:
;
; - The outer `<tonk-display with="{space-branch}@{space-repo}"
;   entity={space-repo} model=tonk:repository view=title>` reads the
;   space's own branch. "A repository this device has not replicated
;   answers every query with the EMPTY SET, so `tonk:repository` resolves
;   to nothing and this display lands in `no-model`." The page then
;   branches on WHY: a nested display over the profile's `space` row says
;   whether the account holds the space (it is downloading) or not (a
;   wall). So the template distinguishes three absences: no definition on
;   the branch (`no-model`), no row (`no-entity`), no facet (`no-view`),
;   and the comments explain at length which slot child suppresses which
;   built-in red callout.
;
;   DOES NOT FIT. In this notation a relation not declared on a branch is
;   not an empty relation; it is an error in the rule that reads it, at
;   load time. That a reader can ask "is this relation defined here?" and
;   branch on it is a reflection the notation does not have. The two
;   facts the page wants are both expressible on the profile branch
;   (the replica row exists; the space's `tonk:repository` row has been
;   pulled), so the honest port is a query on the profile branch that
;   says "held, not yet here" without asking the other branch anything.
;   Written so below, PROPOSED: it reads `:space :space/downloading` (the
;   facet core.clj and this file give `space`) and the absence of a
;   repository name, which needs a read across branches anyway.
;
; - Four `with=` clauses: `{space-branch}@{space-repo}` (twice, the nested
;   site and the title display), `{profile-branch}@profile:tonk` (four
;   times). DOES NOT FIT, known kind; six occurrences in one view.
; - `<tonk-site path={rest}>`: a nested router, given the rest of the
;   path. The nested site is a different entity on a different branch.
; - `<tonk-display … entity={this} model=tonk:space/missing-branch>`: the
;   missing-branch panel, read on the profile with the site as subject.
;   Fits: `(?site :space/missing-branch-ui ?panel)`.
; YAML 4254-4520.
(query (?site :space/chrome-ui ?view)
  (?site :space/chrome {:space-repo ?repo :space-branch ?branch
                        :profile-branch ?profile-branch :rest ?rest})
  (option (?site :space/missing-branch-ui {:html/render ?missing}))
  (?view :html/render
    [:div
      [:style "…"] ; CSS, YAML 4258-4385, unchanged
      ; DOES NOT FIT: with="{space-branch}@{space-repo}".
      [:tonk-site {:data-space-preview true
                   :with (str ?branch "@" ?repo) :allow (str ?branch "@" ?repo)
                   :path ?rest}]
      ?missing
      [:tonk-fab {:with (str ?profile-branch "@profile:tonk") :space ?repo}
        [:command-palette {:slot "command" :space ?repo :branch ?branch
                           :profile (str ?profile-branch "@profile:tonk")}]]
      ; DOES NOT FIT: the title display on the space's branch, and its
      ; `no-model` / `no-entity` / `no-view` slots (the absent-space wall,
      ; the downloading panel, the join mount for a ticket link, the
      ; signed-out guidance), YAML 4398-4520. Kept as the source's text.
      "<tonk-display with=\"{space-branch}@{space-repo}\" entity={space-repo} model=tonk:repository view=title> … </tonk-display>"]))

; PROPOSED: the absent-space case as facts on the profile branch, in place
; of the `no-model` slot. A space this account holds and has not yet pulled
; is a `space` row with no repository name read through to it. It needs
; one read across branches (the repository's name lives on the space's
; branch), which the notation has no way to say; written here as if
; `:repository` could be read for any repository the profile holds.
(query (?site :space/chrome-absent ?view)
  (?site :space/chrome {:space-repo ?repo})
  (?space :space {:subject ?repo})
  (unless (?space :repository _))
  (?space :space/downloading {:html/render ?view}))

; The catch-all: any path no static/`/space/…` route claims lands here.
; The router matches most-specific-first, so this `{*rest}` span never
; shadows `/`, `/join`, `/inspector`, or `/space/{id}` [...]. Without it
; such a path matches no route, the site is never stamped, and the shell
; spins forever. YAML 4522-4531.
(assert [(id:tonk:route/not-found :route/path "/{*rest}" :route/concept :not-found)
         (id:route/not-found :name/entity id:tonk:route/not-found)])

; The 404 page — a path the profile has no route for. Pinned
; `tonk:not-found`. The fourth route model with this exact record (path,
; maybe profile-branch): `hub`, `join/route`, `not-found`, plus
; `seed/route` with `url` for `path`. YAML 4533-4548.
(query (?site :not-found {:path ?path :profile-branch ?profile-branch})
  (?site :hub {:path ?path :profile-branch ?profile-branch}))

; VIEW LISTED, not ported: not-found `ui`, YAML 4550-4570 — the latent bar
; of `:join/route-ui` around a static wall showing `{path}` in a
; `data-path` attribute.

; ACCOUNT FACTS
;
; Everything below is true about the ACCOUNT rather than about one space or
; one device: who the account is, which devices may act for it, what holds
; its secret, how it is registered with an access service, and which
; profiles this device can open. These live on the account branch and
; replicate with it, so a new device learns them by pulling rather than by
; asking a service.
;
; Not every concept here is read through its declaration today — the FAB
; subscribes to the raw `xyz.tonk.*` attributes instead, deliberately, so a
; space seeded from an older library does not break the read (see
; `tonk-fab/src/member_roster.rs`). That is a fine reason to query by
; attribute. It is not a reason to leave the schema undocumented: the
; declaration is what says a fact exists and what it means.
;
; (In this notation the claim IS the attribute: reading
; `xyz.tonk.account/display-name` and reading `:account/name` are one read,
; so the reason the FAB bypasses the concept is gone.) YAML 4572-4589.

; The account-wide display name, keyed by the immutable account subject.
;
; Cardinality-one, so two devices renaming concurrently converge on one
; deterministic value. No wall-clock ordering is implied: this is dialog's
; merge, not last-write-wins.
;
; The account's display name. ENTITY: the account's own DID.
;   name: The authoritative account display name
;     (xyz.tonk.account/display-name). Distinct from `tonk:profile/name`,
;     which is one device's own override.
; A one-field concept becomes its claim; `:account/name` with a record is
; kept as a query because views destructure `{:name …}`. YAML 4591-4608.
(claim (entity :account/display-name text)
  {:the :xyz.tonk.account/display-name :cardinality :one})

(query (?account :account/name {:name ?name})
  (?account :account/display-name ?name))

; The account's registration with an access service.
;
; Registration state as a FACT, not as a cached HTTP answer [...].
; Registration, activation and suspension are three INDEPENDENT facts,
; each written once by the act that proves it and never rewritten.
;
; They compose rather than replace [...] — absence of the concept is the
; signal, so nothing needs a field that is sometimes missing.
;
; This replaces a single cardinality-one `status` string, which had two
; faults. [...] Adding a fact only ever narrows, so concurrent writers
; converge instead of fighting.
;
; The account enrolled an address with an access service. ENTITY: the
; account's own DID.
;   registered-at: When enrollment recorded the address, unix seconds.
;   email: The address enrollment named.
;   provider: Where this account syncs: the UCAN endpoint its spaces attach
;     their remotes to. [...] That is what makes activation observable
;     without asking: the remote answers 403 while the customer is
;     unconfirmed and 200 once the emailed link is opened [...].
; YAML 4610-4664.
(claim (entity :account/registered-at natural:64)
  {:the :xyz.tonk.account/registered-at :cardinality :one})
(claim (entity :account/customer-email text)
  {:the :xyz.tonk.account/customer-email :cardinality :one})
(claim (entity :account/provider-address text)
  {:the :xyz.tonk.account/provider-address :cardinality :one})

(query (?account :account/registered {:registered-at ?at :email ?email :provider ?provider})
  (?account :account/registered-at ?at
            :account/customer-email ?email
            :account/provider-address ?provider))

; Activation. Its PRESENCE is what makes an account served; nothing has to
; overwrite the registration to say so. (This comment sits above
; `account/linking`; the activation concept is two forms later, YAML 4705.)
;
; The account is being LINKED on this device right now — overlay-only.
; Login finishes as soon as custody is recovered, so between then and the
; account branch arriving there is a real window where the person is
; signed in but their spaces are not here yet. [...]
;
; Presence is the whole signal, and overlay because the window is
; temporary: a worker that dies mid-link leaves nothing to clear.
;
; This device is linking the account right now. ENTITY: the account's DID.
;   linking: Always true while the link runs; dropped when it settles.
; A boolean that is only ever true: presence is the signal, so the value
; carries nothing. YAML 4666-4684.
(claim (entity :account/linking boolean)
  {:the :xyz.tonk.account/linking :in :session :cardinality :one})

; Whether THIS DEVICE holds the account's authority on this branch.
; Overlay-only, published by the worker: the facts on a branch describe the
; account and stay after a sign-out there, so a bar that read them would
; call a signed-out branch linked. This row is what "linked" means.
;
; This device is linked to an account on the active branch. Pinned
; `state:account-link`, and read with `entity` unset (YAML 3456) or with
; the pin as its entity, as `state:ceremony` is: one singleton row.
;   account: The linked account's DID. YAML 4686-4697.
(claim (entity :link/account entity)
  {:the :xyz.tonk.link/account :in :session :cardinality :one})

(query (state:account-link :account/link {:account ?account})
  (state:account-link :link/account ?account))

; The hub bar's account cell: a hidden marker the bar keys on, and the
; account's name rendered THROUGH the link, so a branch whose link is gone
; offers "add an account" however much it still knows about the account
; it followed. Pinned to `this` so no row renders nothing.
;
; `this: account/link`: the model named by its anchor, as
; `recovery/phrase` above. The nested display passes `entity={account}`:
; a read of the name ON the linked account, which is a join and fits.
; YAML 4699-4703.
(query (?link :account/link-label ?view)
  (?link :account/link {:account ?account})
  (option (?account :account/name-directory {:html/render ?name}))
  (?view :html/render
    [:span {:data-account-link-row true :data-of ?link}
      [:span {:data-account-linked true :hidden true}]
      ?name]))

; The account confirmed its address and is served. ENTITY: the account's
; DID.
;   activated-at: When the emailed link was opened and the service
;     confirmed it, unix seconds. YAML 4705-4716.
(claim (entity :account/activated-at natural:64)
  {:the :xyz.tonk.account/activated-at :cardinality :one})

(query (?account :account/active {:activated-at ?at})
  (?account :account/activated-at ?at))

; Suspension: the service withdrew. The service withdrew from serving this
; account. ENTITY: the account's DID.
;   suspended-at: When the withdrawal took effect, unix seconds. A support
;     conversation starts with when service stopped.
;   reason: Why the service withdrew, in words a person can act on.
; YAML 4718-4733.
(claim (entity :account/suspended-at natural:64)
  {:the :xyz.tonk.account/suspended-at :cardinality :one})
(claim (entity :account/suspension-reason text)
  {:the :xyz.tonk.account/suspension-reason :cardinality :one})

(query (?account :account/suspended {:suspended-at ?at :reason ?reason})
  (?account :account/suspended-at ?at
            :account/suspension-reason ?reason))

; The onboarding account: a real account this device minted for itself,
; custodied locally, before anyone signed up. ENTITY: the onboarding
; account's own DID. [...] INTERIM: nothing recovers it elsewhere, and
; signing up rotates every custodied seed onto the real account and
; retires this one. [...] `custodian` names it so the arrangement is at
; least visible.
;
; A locally custodied account, held until a real one replaces it.
;   minted-at: When this device minted the onboarding account.
;   custodian (maybe): The local keypair holding this account [...].
;   retired-at (maybe): When a real account took over, unix seconds. Its
;     presence is what says this account is no longer the one in use [...].
; YAML 4735-4795.
(claim (entity :account/onboarding-minted-at natural:64)
  {:the :xyz.tonk.account/onboarding-minted-at :cardinality :one})
(claim (entity :account/onboarding-custodian entity)
  {:the :xyz.tonk.account/onboarding-custodian :cardinality :one})
(claim (entity :account/onboarding-retired-at natural:64)
  {:the :xyz.tonk.account/onboarding-retired-at :cardinality :one})

(query (?account :account/onboarding {:minted-at ?at :custodian ?custodian :retired-at ?retired})
  (?account :account/onboarding-minted-at ?at
            :account/onboarding-custodian (option ?custodian)
            :account/onboarding-retired-at (option ?retired)))

; The account's status, DERIVED from the facts above. ENTITY: the account's
; DID.
;
; Deductive (`assert:`, no bang), so it is computed on read and never
; stored. [...] Each rule below states one case from the fact that proves
; it, and the field reads the first listed case any rule derives, so the
; cases rank rather than exclude one another:
;
;   case:suspended   the service withdrew
;   case:active      activated
;   case:registered  enrolled
;   case:retired     an onboarding account a real one replaced
;   case:onboarding  a locally custodied account
;
; The account's status, derived from its registration facts.
;   status: `case:suspended` … `case:onboarding` — an entity label rather
;     than text, so a typo cannot silently read as a different state. The
;     first listed case any rule derives is the status.
;
; PROPOSED: `case:` members, as for `space/presence`. DOES NOT FIT: the
; ranked pick, as for `space/presence`.
;
; With the maintainer's pick-at-the-read form, the ranking is a pick, and
; the claim can be plain `:many` (every derived case). The read that wants
; one status picks the first in the type's order:
;   (?account :account/status (first ?status))
; PROPOSED, and the third reading the pick wrapper would need (`max`,
; `min` by value; `first` by the listed order of an enumerated type). The
; source's three ranked fields (`space/presence`, `space/sync`,
; `account/status`) are all this case. Not used below: the rules that
; follow derive cases and do not read the status. YAML 4797-4825.
(claim (entity :account/status [case:suspended case:active case:registered case:retired case:onboarding])
  {:the :xyz.tonk.account/status :cardinality :one})

; The notice reads `status` only into `data-account-status`; the sentence
; is the same for every case, and CSS decides when it shows. So the view
; renders for any status. `<resend-activation>` is the element at YAML
; 5684. YAML 4827-4834.
(query (?account :account/status-notice ?view)
  (?account :account/status ?status)
  (?view :html/render
    [:aside {:class "account-email-notice" :data-account-status ?status :aria-label "account activation"}
      [:span "Check your email to finish setting up this account."]
      [:resend-activation
        [:button {:type "button" :data-resend-activation true} "resend activation email"]
        [:span {:class "resend-status" :data-resend-status true :role "status"}]]]))

; An onboarding account that has not been handed over is interim. (A
; comment with no form under it, YAML 4836.)
;
; PRESENCE — where a space stands on THIS device
;
; Derived rather than stored so they cannot drift from the replica they
; describe.
;
; The replica is resolved FORWARD from the session: a replica entity is
; derived from `(profile, subject)`, so binding the space and the
; session's profile determines the row.
;
; A deductive rule states its case positively and never negates: the
; `presence` field lists its cases best first, so `remote` is the rule
; every space with a session satisfies, and any better-ranked case a
; replica supports wins over it.
;
; Seeding is genuinely per-replica: only the device that CREATED a space
; ever sees it mid-seed, since any other device holding it pulled content
; that already carries the seed. YAML 4837-4855.

; Database session information. Pinned `concept:session`, anchored
; `db/session:` (trailing colon in the source, as in core).
;
; DOES NOT FIT: core.yaml declares this concept, under the same pin and
; anchor, with three fields (profile, operator, branch, YAML core 1575-
; 1594); this copy has one (profile). A concept's identity is its
; attributes, so the two files declare two different concepts that share
; a pin, which is exactly what the source warns of at `element` ("a copy
; that has been edited down is one that has started to disagree"). Here a
; query of one name has one record: core.clj's `:db/session` has three
; members, and the rules below read only `:dialog.session/profile`
; directly rather than redefine the query.
;   profile: Profile entity (as did:key) representing persistent identity
;     on this device. (`:dialog.session/profile`, core.clj's claim.)
; YAML 4846-4855.

; A device profile's replica of a space.
;   subject: The space this replica is a view of.
;   profile: The device profile holding it.
; `xyz.tonk.replica/subject` is core.clj's `:replica/subject`.
; YAML 4857-4868.
(claim (entity :replica/profile entity)
  {:the :xyz.tonk.replica/profile :cardinality :one})

(query (?replica :space/replica {:subject ?subject :profile ?profile})
  (?replica :replica/subject ?subject
            :replica/profile ?profile))

; A replica's seeding status.
;   status: `tonk:blank` while seeding, `tonk:initialized` after.
; YAML 4870-4877.
(claim (entity :replica/status entity)
  {:the :xyz.tonk.replica/status :cardinality :one})

; A pull IN FLIGHT on this device, overlay-only. Asserted before the mount
; starts and retracted when it settles, so its PRESENCE is the state —
; which is why it is overlay rather than durable: a worker killed mid-pull
; leaves nothing to clear [...].
;
; A replication in flight on this device, keyed on the replica.
;   subject: The space being pulled. Carried so a rule can join this
;     marker to the directory row: during the pull that CREATES the
;     replica there is no replica record to join through yet.
;   replicating: Always true while a pull runs; retracted when it settles.
;
; DOES NOT FIT: one attribute in two layers, a second time.
; `xyz.tonk.replica/subject` is the durable replica's subject (above, and
; core) and, here, the overlay marker's. A claim has one layer; this
; attribute is written in two. Ported as a second, session-layer claim of
; the same attribute under its own name, which is what the notation would
; need to allow. YAML 4879-4900.
(claim (entity :replicating/subject entity)
  {:the :xyz.tonk.replica/subject :in :session :cardinality :one})
(claim (entity :space/replicating boolean)
  {:the :xyz.tonk.space/replicating :in :session :cardinality :one})

(query (?marker :space/replicating-pull {:subject ?subject})
  (?marker :replicating/subject ?subject
           :space/replicating true))

; A space with a providing account: `provider` is optional on `space`, so
; a rule binds it through this required field.
;
; A space an account provides through the access service.
;   provider: The providing account's DID.
;
; A concept that exists to make an optional field required. In a query
; the premise `(?space :space/provider ?provider)` already requires it;
; the concept has no work to do. `:space/provider` is claimed with `space`
; above. YAML 4902-4913.

; A space the account on this branch provides. Removing such a space
; releases its hosted copy, where removing an invited one only leaves it,
; so the Hub row has to know which it is looking at — and reads it off the
; facts rather than asking the worker who is signed in.
;
; A space the account registered on this branch provides.
;   owner: The providing account, registered on this branch.
; `:space/owner` is claimed with `space` above. YAML 4915-4922.

; A space provided by the account registered on this branch is owned.
; `account/registered` read with only `this`: all three of its fields
; must be present, which the destructure says. YAML 4924-4934.
(deduce [(?space :space/owner ?owner)]
  (?space :space/provider ?owner)
  (?owner :account/registered _))

; Where a space stands on this device.
;   presence: `case:seeding`, `case:replicating`, `case:replicated` or
;     `case:remote`: the first listed case any rule derives.
; Claimed with `space` above (DOES NOT FIT: the ranked pick, there).
; YAML 4936-4949.

; Every space with a session is remote until a better-ranked case says
; otherwise. A space with a session is remote [...].
;
; The session read binds `?profile` and uses it nowhere: the premise only
; requires that a session exists. The subject is not given in the source;
; `_` here. YAML 4951-4968.
(deduce [(?space :space/presence case:remote)]
  (?space :space {:subject _})
  (_ :dialog.session/profile _))

; A pull in flight, whether an explicit `space/replicate` asked for it or
; the lazy first-use path tripped it. Distinct from `case:seeding`: that
; is the CREATING device writing its own first content, this is pulling
; content someone else authored. [...] A space being pulled onto this
; device is replicating. YAML 4970-4991.
(deduce [(?space :space/presence case:replicating)]
  (?space :space {:subject ?subject})
  (_ :dialog.session/profile _)
  (?space :space/replicating-pull {:subject ?subject}))

; A replica still seeding its content branch. YAML 4993-5018.
(deduce [(?space :space/presence case:seeding)]
  (?space :space {:subject ?subject})
  (_ :dialog.session/profile ?profile)
  (?replica :space/replica {:subject ?subject :profile ?profile})
  (?replica :replica/status tonk:blank))

; A replica is replicated; while it is still seeding, the seeding case
; outranks this one. A replica held on this device is replicated.
; YAML 5020-5040.
(deduce [(?space :space/presence case:replicated)]
  (?space :space {:subject ?subject})
  (_ :dialog.session/profile ?profile)
  (?replica :space/replica {:subject ?subject :profile ?profile}))

; ACCOUNT STATUS — one positive rule per case; the field ranks them.
; A locally custodied account is onboarding. YAML 5042-5052.
(deduce [(?account :account/status case:onboarding)]
  (?account :account/onboarding _))

; Retirement is the presence of `retired-at`: a positive fact, read by
; binding it. An onboarding account a real one replaced is retired.
; YAML 5053-5063.
(deduce [(?account :account/status case:retired)]
  (?account :account/onboarding {:retired-at _}))

; An enrolled account is registered. YAML 5064-5073.
(deduce [(?account :account/status case:registered)]
  (?account :account/registered _))

; An activated account is active. YAML 5075-5083.
(deduce [(?account :account/status case:active)]
  (?account :account/active _))

; A suspended account is suspended. YAML 5085-5093.
(deduce [(?account :account/status case:suspended)]
  (?account :account/suspended _))

; Where anything sealed for this account is addressed.
;
; A device that holds a space seed seals it to this address and publishes
; the result as a `secret:message`, which a `secret:principal` names as its
; seed; only a live passkey ceremony derives the private half and can open
; one. So every device can deposit and none can read [...].
;
; An address, not a store: nothing is kept here. [...] Written by the
; ceremony that creates the account secret, and again at rotation.
;
; The address anything sealed for this account is sent to. ENTITY: the
; account's DID.
;   address: The X25519 `did:key:z6LS…` as an entity — the public half of
;     the account secret [...]. Cardinality-one: sealed rows name their own
;     recipient, so no history is needed here.
; One-field concept: its claim. YAML 5095-5121.
(claim (entity :account/sealed-inbox entity)
  {:the :xyz.tonk.account/sealed-inbox :cardinality :one})

; A passkey that can recover this account.
;
; ENTITY: the custody DID — the principal the passkey's PRF output
; derives. The same entity that is the `to` of the `secret:message`
; holding that passkey's sealed envelope, so the two join on `this`.
;
; One row per passkey, which is the point. [...] No `account` field: the
; envelope already says which account this recovers. [...] Enumerating an
; account's passkeys therefore means querying `secret:message` by `sender`
; and reading the `to`s [...].
;
; Pinned `recovery:passkey`.
;   credential-id: The credential id the authenticator returns [...].
;   created-at: Unix seconds at credential creation.
;   created-on: Browser and operating-system label, e.g. "Chrome on macOS".
;   name (maybe): The WebAuthn `user.name` this credential was created with
;     — the address, where one was given. [...]
;   display-name (maybe): The WebAuthn `user.displayName`. [...]
;
; `created-at` and `created-on` are the attributes `account/passkey`
; (YAML 2318) declares too: two concepts over one pair of attributes, one
; with the credential id and one without. Here the claims are made once
; (above, `:passkey/created-on`, `:passkey/created-at`) and each concept
; is a query over them; `:account/passkey` is then every recovery passkey,
; credential id or not. YAML 5123-5186.
(claim (entity :passkey/credential-id text)
  {:the :xyz.tonk.recovery/credential-id :cardinality :one})
(claim (entity :passkey/name text)
  {:the :xyz.tonk.recovery/name :cardinality :one})
(claim (entity :passkey/display-name text)
  {:the :xyz.tonk.recovery/display-name :cardinality :one})

(query (?custody :recovery/passkey {:credential-id ?id :created-at ?at :created-on ?on
                                    :name ?name :display-name ?display})
  (?custody :passkey/credential-id ?id
            :passkey/created-at ?at
            :passkey/created-on ?on
            :passkey/name (option ?name)
            :passkey/display-name (option ?display)))

; The account's recovery phrase: twelve words that open the account the
; way a passkey does. Keyed on the custody DID the words derive [...]. Its
; own attribute namespace, so a phrase never reads as a passkey.
;
; A phrase cannot be revoked [...], so an account has at most one, and
; this row existing is what tells settings not to offer another. No words
; or checksum are stored [...].
;
; Pinned `recovery:phrase`.
;   created-at: When the phrase was set up, unix seconds.
; YAML 5188-5203.
(claim (entity :phrase/created-at natural:64)
  {:the :xyz.tonk.recovery.phrase/created-at :cardinality :one})

(query (?custody :recovery/phrase {:created-at ?at})
  (?custody :phrase/created-at ?at))

; DEVICE LINKS
;
; A device link: the authorization one device holds to act for this
; account, and what the linked-device list renders. [...]
;
; `this` IS THE DELEGATION — its blob hash, as dialog keyed it when the
; chain was retained. [...] Dialog decomposes the proof onto that same
; entity — `dialog.ucan/issuer`, `/audience`, `/subject`, `/command`,
; `/expiration` — so the row and the proof share one subject. [...]
; Revoking the delegation takes this row with it [...].
;
; One device's authorization to act for this account. ENTITY: THE
; DELEGATION.
;   created-at: When the authorization was minted, unix seconds. [...]
;   title: Human label, e.g. "Chrome on macOS". [...]
;   reason: Why the delegation exists — `case:device-link` for a device.
;     An entity label rather than text [...]. Duplicated from the
;     delegation's signed `meta` because `meta` is NOT decomposed into
;     facts [...].
;
; `reason` is typed `entity` in the source, where `account/status` lists
; its cases; one known case, typed loosely. Kept `entity`.
; YAML 5205-5268.
(claim (entity :device/created-at natural:64)
  {:the :xyz.tonk.device/created-at :cardinality :one})
(claim (entity :device/title text)
  {:the :xyz.tonk.device/title :cardinality :one})
(claim (entity :device/reason entity)
  {:the :xyz.tonk.device/reason :cardinality :one})

(query (?delegation :account/device-link {:created-at ?at :title ?title :reason ?reason})
  (?delegation :device/created-at ?at
               :device/title ?title
               :device/reason ?reason))

; SEALED MESSAGES
;
; A sealed message: ciphertext only its recipient can open.
;
; ENTITY: derived from the MESSAGE itself, not from the parties. Sealing
; is randomized [...], so sealing the same plaintext twice yields
; different bytes and therefore a different entity. [...]
;
; Deliberately general — nothing here is about accounts or seeds. [...]
;
; Pinned `secret:message`.
;   to: Who can open it — the recipient the bytes were sealed to. [...]
;   message: The sealed bytes.
;   from (maybe): Who sealed it, when that is known and worth recording.
;     [...] this is description, never authority.
;
; "ENTITY: derived from the MESSAGE itself" is the content-derived entity
; the PROPOSED premise-less assert form gives (`({…} entity/from ?e)`).
; The type `bytes` is new to these ports; kept. YAML 5270-5304.
(claim (entity :secret/to entity)
  {:the :xyz.tonk.secret/to :cardinality :one})
(claim (entity :secret/message bytes)
  {:the :xyz.tonk.secret/message :cardinality :one})
(claim (entity :secret/sender entity)
  {:the :xyz.tonk.secret/sender :cardinality :one})

(query (?message :secret.message {:to ?to :message ?bytes :from ?from})
  (?message :secret/to ?to
            :secret/message ?bytes
            :secret/sender (option ?from)))

; A principal whose ed25519 seed is held sealed, so it can be re-derived.
;
; ENTITY: the principal's own DID. One row per principal [...]. Sealing
; the same seed to a second recipient [...] adds a second `secret:message`
; and a second `seed` relation here [...].
;
; Pinned `secret:principal`.
;   kind: `tonk:space` for a space's signing key, `tonk:invite` for an
;     invite principal's.
;   seed: The `secret:message` whose plaintext is this principal's seed.
;
; "A second `seed` relation here": the source says a principal may have
; two seeds, and declares `seed` with no cardinality, which is one. The
; prose needs `:many`; the declaration says `:one`. Claimed `:many`, as
; the prose describes. YAML 5306-5333.
(claim (entity :secret/kind entity)
  {:the :xyz.tonk.secret/kind :cardinality :one})
(claim (entity :secret/seed entity)
  {:the :xyz.tonk.secret/seed :cardinality :many})

(query (?principal :secret.principal {:kind ?kind :seed ?seed})
  (?principal :secret/kind ?kind
              :secret/seed ?seed))

; DELEGATIONS
;
; A delegation this branch retained: the proof itself, as dialog stores it.
; [...] NOT a tonk concept in the usual sense: every field here is
; dialog's own decomposition, written when the chain was retained
; (`dialog.ucan/*`). Declared so an inspector can see them at all [...].
;
; `expiration` and `not-before` are optional because dialog omits them
; entirely for a delegation that never expires or has no lower bound [...].
;
; A delegation retained on this branch. Pinned `ucan:delegation`.
;   issuer: Who signed it.
;   audience: Who receives the authority.
;   subject: What the authority is over. A powerline [...] carries the
;     any-subject DID rather than being absent [...].
;   command: The delegated command path, e.g. `/use/get`.
;   expiration (maybe): Unix seconds, absent when the delegation never
;     expires.
;
; "`dialog.ucan/notBefore` is deliberately not declared: the notation's
; attribute parser rejects a camelCase last segment, and that is the name
; dialog writes." In this notation the attribute is a keyword,
; `:dialog.ucan/notBefore`, and a claim can name it: a misfit of the
; source that the relation notation does not have. Claimed below.
; `expiration` is `natural`, unsized, where every other time here is
; `natural:64`. YAML 5335-5390.
(claim (entity :dialog.ucan/issuer text) {:the :dialog.ucan/issuer :cardinality :one})
(claim (entity :dialog.ucan/audience text) {:the :dialog.ucan/audience :cardinality :one})
(claim (entity :dialog.ucan/subject text) {:the :dialog.ucan/subject :cardinality :one})
(claim (entity :dialog.ucan/command text) {:the :dialog.ucan/command :cardinality :one})
(claim (entity :dialog.ucan/expiration natural) {:the :dialog.ucan/expiration :cardinality :one})
(claim (entity :dialog.ucan/notBefore natural) {:the :dialog.ucan/notBefore :cardinality :one})

(query (?delegation :ucan/delegation {:issuer ?issuer :audience ?audience :subject ?subject
                                      :command ?command :expiration ?expiration
                                      :not-before ?not-before})
  (?delegation :dialog.ucan/issuer ?issuer
               :dialog.ucan/audience ?audience
               :dialog.ucan/subject ?subject
               :dialog.ucan/command ?command
               :dialog.ucan/expiration (option ?expiration)
               :dialog.ucan/notBefore (option ?not-before)))

; PROFILES THIS DEVICE KNOWS
;
; One profile this browser can open.
;
; ENTITY: the profile's own DID [...].
;
; DEVICE-LOCAL. Alone in this file, this never replicates — it is the list
; of profiles that exist on THIS browser, which is not a fact about any
; account.
;
; One field, because one is all that is original here. [...] Nothing here
; says whether the profile is SIGNED IN, and nothing should. Being signed
; in is a delegation that exists and verifies [...]. Signing out REVOKES
; that delegation and retracts it [...].
;
; A profile this device can open. Pinned `device:profile`.
;   name: The storage name the profile opens under — its activation
;     handle. [...]
;
; DOES NOT FIT: one attribute in two layers, a third time.
; `xyz.tonk.roster/name` is the overlay roster row's `name` (YAML 1802,
; `:roster/name :in :session` above) and this device-local, never-
; replicated fact. A third fixed layer: neither session (it persists) nor
; the branch (it never replicates). Written `:in :device` (PROPOSED, a
; layer name the sketch does not have), as a second claim of the
; attribute, as for `xyz.tonk.replica/subject`. YAML 5392-5431.
(claim (entity :device/profile text)
  {:the :xyz.tonk.roster/name :in :device :cardinality :one})

; "Being signed in is a delegation that exists and verifies: the `account
; -> profile` device link, whose `dialog.ucan/audience` is this profile and
; whose `dialog.ucan/issuer` is an account that is itself active." The
; source states this rule in prose only. It fits as written, except that
; `audience` and `issuer` are typed `text` and the profile and account
; are entities: the join needs the DID as text to equal the entity.
; PROPOSED, `(str ?entity)` as a premise term, to say that.
(query (?profile :device/signed-in {:account ?account})
  (?profile :device/profile _)
  (?link :account/device-link _)
  (?link :ucan/delegation {:audience (str ?profile) :issuer (str ?account)})
  (?account :account/active _))

; ELEMENTS
;
; Custom elements carried as branch data. Each replaced a Rust element that
; only ever needed the DOM: a method is a JS function of `self`,
; `connected` and `disconnected` are its lifecycle, and a `getter` or
; `setter` is a property. YAML 5422-5427.
;
; The twelve elements below are element facts of the shape core.clj ports
; (`:element/description`, `:element/attribute`, `:element/method`,
; `:element/getter`, `:element/setter`). Bodies are JS, unchanged, elided
; with their YAML range. What each does that is about facts is said
; above it; nothing else in them bears on the notation.

; A headless element that names the browser tab. [...] its only job is to
; push its `text` to the host page, which owns `document.title` — a sealed
; guest cannot set it. YAML 5429-5463.
(assert (id:tab-title :element/description "Names the browser tab from its `text` attribute, through the host page."
                      :element/method {:push "…" :connected "…" :attribute-changed "…"}))

; Dispatches the parsed current location as a bubbling `mount` event: the
; dispatcher of `on/join` (`.detail.href`). YAML 5465-5540.
(assert (id:page-mount :element/description "Dispatches the parsed current location as a bubbling `mount` event."
                       :element/method {:location "…" :mount "…" :moved "…" :ready "…"
                                        :connected "…" :disconnected "…"}))

; Joins a pasted share link by firing a `mount` event carrying it as
; `/join/<link>`: a second dispatcher of the same event type, so the one
; declaration `on/join` serves both. YAML 5542-5612.
(assert (id:join-paste :element/description "Joins a pasted share link by firing a `mount` event carrying it as `/join/<link>`."
                       :element/method {:link "…" :settle "…" :join "…" :connected "…"}))

; A contenteditable line of text with input-like `value` and `change`.
; YAML 5614-5662.
(assert (id:inline-editable :element/description "A contenteditable line of text with input-like `value` and `change`."
                            :element/getter {:value "…"}
                            :element/setter {:value "…"}
                            :element/method {:connected "…"}))

; Enables the recovery phrase setup button only once the person
; acknowledges a phrase cannot be revoked. YAML 5664-5682.
(assert (id:recovery-phrase-gate :element/description "Enables the recovery phrase setup button only once the person acknowledges a phrase cannot be revoked."
                                 :element/method {:connected "…" :disconnected "…" :sync "…"}))

; Requests another activation email and shows the answer.
;
; DOES NOT FIT (the kinds already listed with `resend-activation`'s
; command above): `request` mints a `urn:uuid:` entity, subscribes to
; `xyz.tonk.resend-activation/status` and /detail ON THAT ENTITY, and
; asserts `xyz.tonk.resend-activation/at` there as a transient (YAML
; 5703-5717). A command posted by its field attribute, and its receipt on
; the command's own entity. YAML 5684-5762.
(assert (id:resend-activation :element/description "Requests another activation email and shows the answer."
                              :element/method {:say "…" :request "…" :connected "…" :disconnected "…" :released "…"}))

; A click asks the top page to open account recovery. YAML 5764-5774.
(assert (id:space-login :element/description "A click asks the top page to open account recovery."
                        :element/method {:connected "…"}))

; An inline question or form at the foot of an expanded space row.
; YAML 5776-5803.
(assert (id:hub-row-task :element/description "An inline question or form at the foot of an expanded space row."
                         :element/method {:show "…" :close "…" :connected "…"}))

; Controls the actions at the foot of an expanded space row.
;
; DOES NOT FIT: `rename` posts `tonk/rename-repository` by its field
; attributes on a `urn:uuid:` entity and follows
; `xyz.tonk.repository-rename/status` there (YAML 5856-5885). The two
; fields it posts sit in two namespaces,
; `xyz.tonk.command.rename-repository/name` and
; `xyz.tonk.rename-repository/space` (no `command.`), as the command's
; declaration has them (see `tonk/rename-repository` above). Then it hands
; the id to `hub-discover`'s `follow`, which rebuilds the status attribute
; from the string `'repository-rename'`. YAML 5805-5957.
(assert (id:space-actions :element/description "Controls the actions at the foot of an expanded space row."
                          :element/method {:copy-link "…" :validate "…" :rename "…"
                                           :connected "…" :disconnected "…" :released "…"}))

; Lists, copies, resets and removes a space's links in its open hub row.
;
; DOES NOT FIT: the links are not facts here. Every act is HTTP:
; `/api/repository/{subject}`, `/api/repository/{subject}/invites/{target}
; /revoke`, `/api/account/connections/{target}/revoke` (YAML 5968ff). The
; space's invites exist as facts on the space's branch (core.clj, the
; `tonk/agent-invite` and invite claims), which this element cannot reach
; from the profile, so it asks a service instead. 25 methods.
; YAML 5959-6462.
(assert (id:space-links :element/description "Lists, copies, resets and removes a space's links in its open hub row."
                        :element/method {:api "…" :made "…" :esc "…" :names "…" :views "…" :load "…"
                                         :rows "…" :hub "…" :link-name "…" :shown "…" :whole "…"
                                         :link-form "…" :choose-link "…" :copy-view "…" :render "…"
                                         :ask-html "…" :mint "…" :act "…" :make "…" :make-default "…"
                                         :reset "…" :unlink "…" :copy "…" :opened "…"}))

; DOES NOT FIT: `space-remove` posts `remove-space` by its field attribute
; (`xyz.tonk.command.remove-space/subject`) on a `urn:uuid:` entity and
; follows `xyz.tonk.space-removal/status` there (YAML 6529-6545). The same
; two kinds. YAML 6464-6614.
(assert (id:space-remove :element/description "Names delete or leave for a Hub row and opens its confirmation."
                         :element/method {}))    ; methods, YAML 6466-6614, unchanged

; Drags its contents around the viewport and docks them to an edge.
; Attributes inset "16", dead-zone "4", dock "edges", handle "".
; YAML 6616-6762.
(assert (id:drag-frame :element/description "Drags its contents around the viewport and docks them to an edge."
                       :element/attribute {:inset "16" :dead-zone "4" :dock "edges" :handle ""}
                       :element/method {})) ; methods, YAML 6624-6762, unchanged

; The ceremony row as the settings page reads it: a marker carrying the
; fields, which the element words. Pinned to `this` so a directory with no
; row renders nothing (see the linked marker above). YAML 6760-6767.
(query (state:ceremony :ceremony/status-settings ?view)
  (state:ceremony :ceremony/status {:ceremony ?ceremony :state ?state :detail ?detail})
  (?view :html/render
    [:span {:data-ceremony-row true :data-of state:ceremony :data-ceremony ?ceremony
            :data-ceremony-state ?state :data-ceremony-detail ?detail :hidden true}]))

; What deleting the account deletes: every space this account provides,
; named through the space's own row. `this: space/owned` (anchor), the
; nested display `model="tonk:space" entity={this} view="name"` a read of
; the `name` facet below on the same subject. YAML 6769-6776.
(query (?space :space/owned-deletion ?view)
  (?space :space/owner _)
  (option (?space :space/name-view {:html/render ?name}))
  (?view :html/render [:span {:data-owned-space true :data-of ?space} ?name]))

; Named by its alias, as the hub's own views of it are: a view naming the
; URI is checked against the concept stored on the branch, which on a
; profile still carrying an older library has no `name` yet.
;
; The source's own account of why some views name a model by anchor and
; some by URI (`recovery/phrase`, `account/link`, `space/owned`): the URI
; resolves against the concept stored on the branch, which may be older;
; the alias against the library being loaded. Two names for one model,
; each resolving to a different version of it. A relation here has one
; name and one definition per branch; which definition a reader sees when
; the branch carries an older one is an upgrade question, not a naming
; one. A question for the maintainer. YAML 6778-6786.
(query (?space :space/name-view ?view)
  (?space :space {:name ?name})
  (?view :html/render [:span {:data-space-name true} ?name]))

; The settings panel's element: what a view cannot do. The terminal's
; request is read off the location and copied onto the approve control so
; the click can assert it; the deletion phrase arms the submit; the
; ceremony row is worded; and the seat the top page's passkey cluster
; anchors to is measured, which only this realm can do.
;
; The settings panel's location-bound acts, deletion arming, ceremony
; wording and custody seat. 73 methods, 1476 lines. YAML 6788-8268.
;
; What it does that bears on the notation:
; - DOES NOT FIT: connections, the local-space link and the OAuth agent
;   approval are HTTP (`/api/account/connections`, `…/{id}/revoke`,
;   `/api/local-space-link/describe|approve|provision|complete`,
;   `/api/agent/request/{request}`, `/api/agent/session`,
;   `/api/agent/deny`). Not facts.
; - DOES NOT FIT: `profile-name-save` posts `profile/rename` by its field
;   attribute on a `urn:uuid:` entity and follows
;   `xyz.tonk.profile-rename/status` there (YAML 7836-7856), while the
;   library also declares `on/profile-rename` and
;   `on/profile-rename-submit` for the same command (YAML 1121-1131), bound
;   by no template. Two ways to post one command, one used.
; - `approval-entity` (YAML 7096-7097) derives the entity a ceremony row is
;   written on, in JS, from the request:
;   `urn:tonk:approval:${base58(JSON.stringify([audience, callback]))}`,
;   "Must match router/ceremony.rs authorization_entity". `ceremony-target`
;   picks that entity for a device approval and `state:ceremony`
;   otherwise. So `ceremony/status` has two subjects: the singleton, and a
;   per-request entity derived from content. The derived entity fits:
;   PROPOSED `({:audience ?a :callback ?c} entity/from ?approval)`, as
;   prose-editor.clj proposes. The hub view reads only `state:ceremony`, so
;   the per-approval rows are read by script alone. That the browser and
;   the worker must derive the same entity by two implementations is what
;   `entity/from` would end.
(assert (id:account-settings :element/description "The settings panel's location-bound acts, deletion arming, ceremony wording and custody seat."
                             :element/method {})) ; 73 methods, YAML 6797-8268, unchanged

(query (?approval :ceremony/approval {:audience ?audience :callback ?callback})
  ({:audience ?audience :callback ?callback} entity/from ?approval)
  (?approval :ceremony/state _))

; THE COMMAND PALETTE (profile branch)
;
; The palette's vocabulary (`action:`, `role:`, field rules, concepts) for
; the profile's commands. See core.yaml for the prose. YAML 8262-8269.
;
; Restated from core, as `element` and `site` are, so a palette on the
; profile branch can read them: `intent/action`, `intent/interpret`,
; `intent/expression`, `intent`, `intent/suggest`, `intent/answer`,
; `intent/reading`. Compared attribute for attribute with core.yaml: the
; same attributes and types (one field moved, `intent/suggest`'s `now`).
; Their claims and queries are core.clj's, with its three DOES NOT FITs
; for the palette (said of a command; `role:` on a field; rules concluding
; one field). Not repeated here.
;
; `intent/action`'s `name` is `pick: :all` (YAML 8276), the only pick in
; profile.yaml (core.yaml has the same pick on the same field, core 1594
; and 2702). With the pick written at the read, `:all` needs no wrapper:
; the claim is `:many` (core.clj, `:intent.action/name`), and a read
; `(?command :intent.action/name ?word)` yields every word. A pick that
; is the default reading of a `:many` claim is no pick. Counted, not
; written.
;
; Two concepts are NEW here, the palette's memory of what was run (they
; are `memory` in `intent/suggest`, "kept on another branch", the
; profile).

; A command run from the palette, and the words typed for its verb.
;   command: The command that was run.
;   input: The words typed for the verb; empty when it was suggested from
;     a noun.
;   time: When it was run, so two runs are two choices.
;
; `command` is typed `entity` and holds a command. Here a command is a
; relation; its value is a relation name, type `keyword` (PROPOSED, as for
; `:intent/command` in core.clj). No pin: an unpinned concept with no
; entity of its own; its rows are on fresh entities. YAML 8279-8293.
(claim (entity :intent.choice/command keyword)
  {:the :tonk.dialog.intent.choice/command :cardinality :one})
(claim (entity :intent.choice/input text)
  {:the :tonk.dialog.intent.choice/input :cardinality :one})
(claim (entity :intent.choice/time float)
  {:the :tonk.dialog.intent.choice/time :cardinality :one})

(query (?choice :intent/choice {:command ?command :input ?input :time ?time})
  (?choice :intent.choice/command ?command
           :intent.choice/input ?input
           :intent.choice/time ?time))

; An entity a command run from the palette was given, for ranking the
; values the palette lists for that command.
;   command: The command that was run.
;   value: The entity one of its arguments was filled with.
;   time: When it was run, so two runs are two picks.
; (The concept is named `intent/pick`, no relation to a pick at a read.)
; YAML 8295-8309.
(claim (entity :intent.pick/command keyword)
  {:the :tonk.dialog.intent.pick/command :cardinality :one})
(claim (entity :intent.pick/value entity)
  {:the :tonk.dialog.intent.pick/value :cardinality :one})
(claim (entity :intent.pick/time float)
  {:the :tonk.dialog.intent.pick/time :cardinality :one})

(query (?pick :intent/pick {:command ?command :value ?value :time ?time})
  (?pick :intent.pick/command ?command
         :intent.pick/value ?value
         :intent.pick/time ?time))

; `intent/interpret` (YAML 8311-8339), `intent/expression` (8341-8360),
; `intent` (8362-8373), `intent/suggest` (8375-8419), `intent/answer`
; (8421-8431), `intent/reading` (8433-8484): restated from core; see
; core.clj.
;
; `intent/suggest`'s `memory` is "What was run from the palette, kept on
; another branch, as JSON with `choices` and `picks`, each a list of rows":
; the page reads `intent/choice` and `intent/pick` off the profile and
; hands them to a command on the space's branch as a JSON string, because
; a rule on one branch cannot read another. DOES NOT FIT: facts carried
; across branches as text inside a command field.

; The directory row IS the repository's own entity (its subject DID),
; which is what the space commands take: a space's label is what names it
; there. YAML 8486-8492.
(query (?space :space/label ?view)
  (?space :space {:name ?name})
  (?view :html/render ?name))

; What the space commands can be said of: the spaces on this account. On a
; space's page the parser takes that space, the one the page shows;
; anywhere else, a space has to be named.
;
; DOES NOT FIT: palette field-concluding rules, as in core.clj (reason 3).
; Written as core.clj writes them: the conclusion is the command field's
; own attribute (`xyz.tonk.pause-sync/space`), which the command's record
; claim does not declare. YAML 8494-8504.
(deduce [(?intent :pause-sync/space ?space)]
  (?intent :intent/command :tonk/pause-sync)
  (?space :space _))

; A space on this account is one "make space public" from the palette can
; name. YAML 8506-8513.
(deduce [(?intent :publish/space ?space)]
  (?intent :intent/command :space/publish)
  (?space :space _))

; A space on this account is one "make space private" from the palette can
; name. YAML 8515-8522.
(deduce [(?intent :unpublish/space ?space)]
  (?intent :intent/command :space/unpublish)
  (?space :space _))

; A space that syncs: `home-address` is optional on `space`, absent for a
; local-only space, so a rule binds it through this required field. Only a
; space that syncs can be shared: an invitee reaches it through its
; upstream, so "invite" is said only of these.
;
; A space on this account whose main branch syncs through an upstream.
;   home-address: The sync endpoint the space is served from.
;
; The second concept that exists to make an optional field required
; (`space/provided` is the first). A premise on `:space/home-address`
; does it; claimed with `space` above. YAML 8524-8538.

; The auto-sync preference this device keeps for a replica: `false` while
; its sync is paused here (`tonk:pause-sync`). Private to the device, like
; every replica fact, so pausing never pauses anyone else.
;
; Whether this device syncs a replica, or has paused it.
;   enabled: `true` while the replica syncs, `false` while it is paused.
;
; "Private to the device, like every replica fact": replica facts are on
; the profile, which replicates to the account's other devices; what
; keeps them private is that each is keyed on this device's replica
; entity, not a layer. No layer here. YAML 8540-8551.
(claim (entity :replica/sync-enabled boolean)
  {:the :xyz.tonk.sync/enabled :cardinality :one})

; The hub row's sync disc: one case per space, read from the facts this
; device holds. Ranked like `presence`: every rule states a case, and the
; first listed case any rule derives wins, so a paused space that has an
; upstream reads as paused, and a space nothing better speaks for is local.
;
; How a space syncs from this device.
;   sync: `case:paused`, `case:synced` or `case:local`: the first listed
;     case any rule derives.
; Claimed with `space` above. PROPOSED `case:` members; DOES NOT FIT: the
; ranked pick (or PROPOSED, `(first ?sync)` at the read, as at
; `account/status`). YAML 8553-8565.

; A space with no upstream lives only on this device. ("No upstream" is
; not a premise: every space derives `case:local`, and the ranking hides
; it.) YAML 8567-8577.
(deduce [(?space :space/sync case:local)]
  (?space :space _))

; A space whose main branch syncs through an upstream is synced.
; YAML 8579-8589.
(deduce [(?space :space/sync case:synced)]
  (?space :space/home-address _))

; A synced space whose replica is paused on this device is paused.
; YAML 8591-8617.
(deduce [(?space :space/sync case:paused)]
  (?space :space {:subject ?subject})
  (?space :space/home-address _)
  (_ :dialog.session/profile ?profile)
  (?replica :space/replica {:subject ?subject :profile ?profile})
  (?replica :replica/sync-enabled false))

; A space on this account that syncs is one "invite" from the palette can
; let an agent into. YAML 8619-8628.
(deduce [(?intent :invite-agent/space ?space)]
  (?intent :intent/command :space/invite-agent)
  (?space :space _)
  (?space :space/home-address _))

; A space on this account that syncs is one "invite" from the palette can
; let an account into. YAML 8630-8639.
(deduce [(?intent :invite-email/space ?space)]
  (?intent :intent/command :space/invite-email)
  (?space :space _)
  (?space :space/home-address _))

; The agent-space mark, as the profile holds it: the same fact the agent
; space carries on its own content branch (`tonk/agent-space` in
; core.yaml), written here too on the agent space's directory entity, so
; what is on the profile can tell an agent from a space. The worker writes
; it when it makes an agent, and again whenever it lists the account's
; agents [...].
;
; A space on this account that is an agent's identity.
;   kind: What kind of space this is — `case:agent` for an agent space.
;
; The same attribute, `xyz.tonk.repo/kind`, on two branches, written twice
; by the worker so each branch can read it: what the hub-discover script
; and `intent/suggest`'s `memory` show from the other side. One claim (in
; core.clj, `tonk/agent-space`), asserted on both branches. YAML 8641-8659.
(claim (entity :repo/kind entity)
  {:the :xyz.tonk.repo/kind :cardinality :one})

; An agent of this account, by its DID, named as its space is: what
; "invite" can be said of. Derived on query from the mark and the
; directory row, so nothing is stored and a renamed agent reads by its new
; name.
;
; An agent of this account, by its DID.
;   name: The agent's name, its space's name.
;
; The concept declares an attribute, `xyz.tonk.agent/name`, that the rule
; derives and nothing stores. A derived relation needs no attribute; the
; query is the concept. YAML 8661-8667.

; A marked space on this account is an agent, named by its space. The
; hub's agents tab says the same of an agent with no name: `coalesce`,
; fallback "Unnamed agent". PROPOSED: a fallback is two definitions plus
; `unless`, as in core.clj. The source reads `space`'s `name`, which is
; required on `space`, so the unnamed case can only be a space whose
; concept failed to match, which is no row at all; the fallback branch
; cannot fire as the source writes it. Ported as written. YAML 8669-8681.
(query (?space :agent {:name ?name})
  (?space :repo/kind case:agent)
  (?space :space {:name ?name}))

(query (?space :agent {:name "Unnamed agent"})
  (?space :repo/kind case:agent)
  (unless (?space :space/name _)))

; YAML 8683-8687.
(query (?agent :agent/label ?view)
  (?agent :agent {:name ?name})
  (?view :html/render ?name))

; An agent of this account is one "invite" from the palette can name.
; YAML 8689-8696.
(deduce [(?intent :invite-agent/agent ?agent)]
  (?intent :intent/command :space/invite-agent)
  (?agent :agent _))

; A space on this account is one "rename space" from the palette can name.
; YAML 8698-8705.
(deduce [(?intent :rename-repository/space ?space)]
  (?intent :intent/command :tonk/rename-repository)
  (?space :space _))

; The command palette is the FABB's command mode. Cmd/Ctrl+K (or
; Cmd/Ctrl+Shift+P) puts the bar in it [...]. With nothing typed the list
; is what can run as it is; as you type, what the typing says. [...]
;
; It only queries and transacts. What the line could mean is the command
; `intent/suggest` [...] asked of the space branch and of the profile,
; whose readings are merged by score. On a page with no space (the hub,
; settings, join) the bar is `latent`, hidden until the chord, and only the
; profile is asked. Running one transacts its `claim` on the branch it came
; from, as a button bound to that command would, and records a
; `intent/choice` on the profile. [...]
;
; Not `tonk-palette`: the element runtime leaves `tonk-` and `wa-` tags to
; their built-in definitions and never announces them, so an author
; element with either prefix would stay inert.
;
; The FABB's command line, over the palette verbs and nouns of the space
; and profile. 13 methods. YAML 8707-9241.
;
; What it does that bears on the notation:
; - DOES NOT FIT: it posts `intent/interpret`, `intent/suggest` and
;   `intent/choice` / `intent/pick` by their field attributes, each built
;   from a string (`tonk.dialog.intent.suggest/${name}`, YAML 9046;
;   `tonk.dialog.intent.interpret/${name}`, 8974; `tonk.dialog.intent.
;   ${domain}/${name}`, 9200), with only the fields that have a value.
;   The known kind, and the relation named by data inside script.
; - DOES NOT FIT: the ask's entity is `ask:${crypto.randomUUID()}` (YAML
;   9102), and the answer rows name it: the receipt on the command's
;   entity, as in core.clj's `intent/suggest`.
; - The ask is transacted on a branch chosen at run time, `{ with: branch
;   }` (YAML 9104), once on the space's and once on the profile's, and
;   each branch's provider answers into ITS `session:` layer. Then a
;   reading's `claim` (a transact request stored as JSON text in
;   `intent/reading`) is transacted on the branch it came from (YAML
;   9234). Not a run-time layer in the maintainer's sense (a layer the
;   tab owns) but its nearest neighbour: the same fact asked of two
;   places chosen when the page runs. If the run-time layer form were
;   extended to branches it would read
;     (?ask :intent/suggest (in ?branch {:input ?input …}))
;   written here only in this comment, not counted as an occurrence.
; - DOES NOT FIT: a reading carries the claim that runs it as JSON text
;   (`intent/reading`'s `claim`): a command held as a value, then
;   transacted by script. Core.clj names the same field.
(assert (id:command-palette :element/description "The FABB's command line, over the palette verbs and nouns of the space and profile."
                            :element/method {:connected "…" :disconnected "…" :summon "…" :dismiss "…"
                                             :build "…" :key "…" :suggest "…" :accept "…" :reset "…"
                                             :update "…" :render "…" :remember "…" :run "…"})) ; JS, YAML 8737-9241, unchanged
