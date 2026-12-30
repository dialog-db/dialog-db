; core: from tonk's rust/tonk-core/assets/library/core.yaml at 1d7b904, without
; its 29 views, 8 events and 5 elements.
;
; How it is written:
; - A concept is a relation of its own, named in full after its pin: `this:
;   tonk:seed/install` is `xyz.tonk.seed/install`, and `tonk:site` is
;   `xyz.tonk/site`. A route or a command is named by that name as a value.
; - A concept of one field that is its attribute's own name, `invocation/answered`,
;   is the claim alone.
; - A command is one record in the channel, `:member/expel!`, where the YAML's is
;   a fact for each field.
; - What the worker writes into the session is read `:in :session`. The YAML's
;   fields say no layer and read every one; a premise here that says none reads
;   `:memory` alone, and answers no row where the fact is in the session.
; - `; GAP:` marks what has no spelling or answers otherwise.

; The repository's subject DID (the replica's subject).
(concept :replica/subject :the dialog.replica/subject :as entity)

; A lean repo's empty starting canvas.
(concept :tonk/blank :the xyz.tonk/blank :as {:subject entity})
(rule (deduce (?this :tonk/blank {:subject ?subject}))
  (?this :replica/subject ?subject :in :session))

; Mint a repo invite — generates a membership keypair and delegation.
;   :time - The activation's timestamp; makes each dispatch distinct so a repeat click reliably re-fires the handler and rotates the credential.
(concept :tonk/invite :the xyz.tonk/invite :as {:space (option entity) :time float})

; Stamp the requesting tab's site for its current path on this branch.
;   :path - The route path the tab is at, matched against the route table.
(concept :tonk/load :the xyz.tonk/load :as {:path text})

; base58 delegation chain — the `?access=` part of the invite URL.
(concept :authorization/proof :the xyz.tonk.authorization/proof :as text)

; Legacy sync-endpoint URL suffix. Empty for invites minted since the endpoint moved into the delegation chain's signed `home.address` meta.
(concept :authorization/remote :the xyz.tonk.authorization/remote :as text)

; A delegation chain granting access to a repo, keyed by membership DID.
(concept :tonk/authorization :the xyz.tonk/authorization :as {:proof text :remote text})
(rule (deduce (?this :tonk/authorization {:proof ?proof :remote ?remote}))
  (?this :authorization/proof ?proof)
  (?this :authorization/remote ?remote))

; base58 keypair seed — the `#` fragment of the invite URL.
(concept :credential/seed :the xyz.tonk.credential/seed :as text)

; The complete invite URL, shortened when the shortcut service answered.
(concept :credential/link :the xyz.tonk.credential/link :as text)

; The private ed25519 seed of a membership principal, and its invite URL (overlay-only).
(concept :tonk/credential :the xyz.tonk/credential :as {:seed text :link text})
(rule (deduce (?this :tonk/credential {:seed ?seed :link ?link}))
  (?this :credential/seed ?seed :in :session)
  (?this :credential/link ?link :in :session))

; An invite that can be used to join a space (authorization + credential).
(concept :tonk/invitation :the xyz.tonk/invitation :as {:link text :access text :remote text :code text})
(rule (deduce (?this :tonk/invitation {:link ?link :access ?access :remote ?remote :code ?code}))
  (?this :credential/link ?link :in :session)
  (?this :authorization/proof ?access)
  (?this :authorization/remote ?remote)
  (?this :credential/seed ?code :in :session))

; Request an agent invitation to this space, scoped to the current browser account.
;   :time - The time this handoff was requested.
(concept :tonk/agent-handoff :the xyz.tonk/agent-handoff :as {:time float})

; Ready marker or a pending or failure explanation.
(concept :agent-handoff/status :the xyz.tonk.agent-handoff/status :as text)

; Scoped invitation URL when ready, otherwise empty.
(concept :agent-handoff/link :the xyz.tonk.agent-handoff/link :as text)

; Required account for legacy handoffs; a profile placeholder for bearer invitations.
(concept :agent-handoff/account :the xyz.tonk.agent-handoff/account :as entity)

; Session-only agent invitation response, independent of ordinary sharing.
(concept :tonk/agent-handoff-state :the xyz.tonk/agent-handoff-state :as {:status text :link text :account entity})
(rule (deduce (?this :tonk/agent-handoff-state {:status ?status :link ?link :account ?account}))
  (?this :agent-handoff/status ?status :in :session)
  (?this :agent-handoff/link ?link :in :session)
  (?this :agent-handoff/account ?account :in :session))

; Create a separate agent invitation when the user asks for one.
;   :time - The time a separate invitation was explicitly requested.
(concept :tonk/new-agent-invite :the xyz.tonk/new-agent-invite :as {:time float})

; Marker emitted only by the scoped invitation adapter.
(concept :agent-handoff/mode :the xyz.tonk.agent-handoff/mode :as text)

; The invitation's receipt: the agent connection that will confirm it.
(concept :agent-handoff/receipt :the xyz.tonk.agent-handoff/receipt :as text)

; Session-only explicit action for another scoped invitation.
(concept :tonk/connection-invite-controls :the xyz.tonk/connection-invite-controls :as {:mode text})
(rule (deduce (?this :tonk/connection-invite-controls {:mode ?mode}))
  (?this :agent-handoff/mode ?mode :in :session))

; The repository's display name.
(concept :repo/name :the xyz.tonk.repo/name :as text)

; The complete agent invitation URL.
(concept :agent-invite/link :the xyz.tonk.agent-invite/link :as text)

; The account required by legacy handoffs; unused by bearer invitations.
(concept :agent-invite/account :the xyz.tonk.agent-invite/account :as entity)

; An agent invitation joined with the repository name for the copied prompt.
(concept :tonk/agent-invite :the xyz.tonk/agent-invite :as {:name text :link text :account entity})
(rule (deduce (?this :tonk/agent-invite {:name ?name :link ?link :account ?account}))
  (?this :repo/name ?name)
  (?this :agent-invite/link ?link :in :session)
  (?this :agent-invite/account ?account :in :session))

; Stable refusal class.
(concept :share/blocked :the xyz.tonk.share/blocked :as text)

; Human-readable refusal reason.
(concept :share/detail :the xyz.tonk.share/detail :as text)

; Timestamp of the invite request this refusal answers.
(concept :share/time :the xyz.tonk.share/time :as float)

; Why the latest invite request could not produce a shareable link.
(concept :tonk/share-blocked :the xyz.tonk.share/blocked-record :as {:blocked text :detail text :time float})
(rule (deduce (?this :tonk/share-blocked {:blocked ?blocked :detail ?detail :time ?time}))
  (?this :share/blocked ?blocked :in :session)
  (?this :share/detail ?detail :in :session)
  (?this :share/time ?time :in :session))

; Joins the repository name with its ready agent invitation.
(rule (deduce (?this :tonk/agent-invite {:name ?name :link ?link :account ?account}))
  (?this :tonk/repository {:name ?name})
  (?this :tonk/agent-handoff-state {:status "ready" :link ?link :account ?account}))

; Human-readable acknowledgement of a completed agent connection.
(concept :agent-connection/status :the xyz.tonk.agent-connection/status :as text)

; Confirmation that an agent CLI pulled this space and sent a reply.
(concept :tonk/agent-connection :the xyz.tonk/agent-connection :as {:status text})
(rule (deduce (?this :tonk/agent-connection {:status ?status}))
  (?this :agent-connection/status ?status))

; The member account's DID (the `member` of the Membership)
(concept :membership/member :the xyz.tonk.membership/member :as entity)

; The member's role: tonk:founder (creator) or tonk:member (joiner)
(concept :membership/role :the xyz.tonk.membership/role :as entity)

; The member's self-asserted display name for this space
(concept :membership/name :the xyz.tonk.membership/name :as text)

; A member of a space — an account on the roster.
(concept :tonk/member :the xyz.tonk/member :as {:member entity :role entity :name text})
(rule (deduce (?this :tonk/member {:member ?member :role ?role :name ?name}))
  (?this :membership/member ?member)
  (?this :membership/role ?role)
  (?this :membership/name ?name))

; Unix milliseconds at mint. A space's links list oldest first, so its first open link (its default) stays first as newer ones are made.
(concept :invitation-execution/minted-at :the xyz.tonk.invitation-execution/minted-at :as natural)

; When an invitation to this space was minted.
(concept :invitation/minted :the xyz.tonk.invitation/minted :as {:minted-at natural})
(rule (deduce (?this :invitation/minted {:minted-at ?minted-at}))
  (?this :invitation-execution/minted-at ?minted-at))

; Unix milliseconds: the place (listed-at, else minted-at) of the link this one replaced. A list orders by it before minted-at.
(concept :invitation-execution/listed-at :the xyz.tonk.invitation-execution/listed-at :as natural)

; Where an invitation that replaced another lists among its space's links.
(concept :invitation/listed :the xyz.tonk.invitation/listed :as {:listed-at natural})
(rule (deduce (?this :invitation/listed {:listed-at ?listed-at}))
  (?this :invitation-execution/listed-at ?listed-at))

; Remove a member from this space.
;   :member - The DID of the member to remove.
(concept :member/expel :the xyz.tonk.member/expel :as {:member entity})

(assert (:xyz.tonk.member/expel :action/name* "expel"))

(assert (:xyz.tonk.member/expel :action/name* "remove member"))

; The subject DID the history was adopted from
(concept :transplant/origin :the xyz.tonk.transplant/origin :as entity)

; The origin's last published head record, byte-exact. The record is operator-signed, so the endpoint of the adopted history stays verifiable after the origin's own stores are gone.
(concept :transplant/revision :the xyz.tonk.transplant/revision :as any)

; The tree root the transplant adopted
(concept :transplant/tree :the xyz.tonk.transplant/tree :as text)

; A record of this space adopting its history from another subject.
(concept :tonk/transplant :the xyz.tonk/transplant :as {:origin entity :revision any :tree text})
(rule (deduce (?this :tonk/transplant {:origin ?origin :revision ?revision :tree ?tree}))
  (?this :transplant/origin ?origin)
  (?this :transplant/revision ?revision)
  (?this :transplant/tree ?tree))

; A short description written by the space owner.
(concept :repo/description :the xyz.tonk.repo/description :as text)

; A shared repository which is the subject of a tonk/replica.
(concept :tonk/repository :the xyz.tonk/repository :as {:name text :description (option text)})
(rule (deduce (?this :tonk/repository {:name ?name :description (option ?description)}))
  (?this :repo/name ?name)
  (?this :repo/description (option ?description)))

; Markdown working context for agents using this repository. Keep durable concepts, workflows, decisions, and recurring pitfalls here; omit credentials, invite links, transient status, and one-off completions.
(concept :repo/agents :the xyz.tonk.repo/agents :as text)

; AGENTS.md context attached to the repository subject DID.
(concept :tonk/agents :the xyz.tonk/agents :as {:markdown text})
(rule (deduce (?this :tonk/agents {:markdown ?markdown}))
  (?this :repo/agents ?markdown))

; What kind of space this is — `case:agent` for an agent space.
(concept :repo/kind :the xyz.tonk.repo/kind :as entity)

; A space that is an agent's identity.
(concept :tonk/agent-space :the xyz.tonk/agent-space :as {:kind entity})
(rule (deduce (?this :tonk/agent-space {:kind ?kind}))
  (?this :repo/kind ?kind))

; The provider, `claude` or `chatgpt`.
(concept :agent-space/provider :the xyz.tonk.agent-space/provider :as text)

; Which LLM provider's apps an agent space is for.
(concept :tonk/agent-provider :the xyz.tonk/agent-provider :as {:provider text})
(rule (deduce (?this :tonk/agent-provider {:provider ?provider}))
  (?this :agent-space/provider ?provider))

; When the session was minted, unix seconds. The delegation has no validity window to read this from: it records the act.
(concept :agent-session/created-at :the xyz.tonk.agent-session/created-at :as natural)

; Human label for the session — the client it was minted for, e.g. "Claude". Kept here so a list renders offline.
(concept :agent-session/title :the xyz.tonk.agent-session/title :as text)

; Why the delegation exists — `case:agent-session`. An entity label rather than text, so a typo cannot silently read as a different reason. Lets a list filter without opening envelopes.
(concept :agent-session/reason :the xyz.tonk.agent-session/reason :as entity)

; One session key's authorization to act for this agent.
(concept :agent/session :the xyz.tonk.agent/session :as {:created-at natural :title text :reason entity})
(rule (deduce (?this :agent/session {:created-at ?created-at :title ?title :reason ?reason}))
  (?this :agent-session/created-at ?created-at)
  (?this :agent-session/title ?title)
  (?this :agent-session/reason ?reason))

; Rename the repository.
;   :space - The repository being renamed, by its subject.
;   :name - The new name.
(concept :tonk/rename-repository :the xyz.tonk/rename-repository :as {:space entity :name text})

; Renames the repository from a rename-repository command
(induce {:when   #{(_ :tonk/rename-repository! {:space ?this :name ?name})}
         :assert #{(?this :repo/name ?name)}})

; The self profile DID (feeds the sigil glyph).
(concept :identity/did :the xyz.tonk.identity/did :as entity)

; The self display name shown (and edited) in the chip.
(concept :identity/name :the xyz.tonk.identity/name :as text)

; The signed-in member's own identity for this space.
(concept :tonk/identity :the xyz.tonk/identity :as {:did entity :name text})
(rule (deduce (?this :tonk/identity {:did ?did :name ?name}))
  (?this :identity/did ?did :in :session)
  (?this :identity/name ?name :in :session))

; Rename the signed-in member (set their display name).
;   :name - The new name, read from the editable's value on commit.
(concept :profile/rename :the xyz.tonk.profile/rename :as {:name text})

; Space name to inspect (passed through as the source attribute)
(concept :inspector/source :the xyz.tonk.inspector/source :as text)

; An inspector tile body — renders <tonk-inspector source="…">
(concept :tonk/inspector :the xyz.tonk/inspector :as {:source text})
(rule (deduce (?this :tonk/inspector {:source ?source}))
  (?this :inspector/source ?source))

; HTML document written into the portal iframe
(concept :portal/content :the xyz.tonk.portal/content :as text)

; Imperative HTML rendered in an isolated iframe
(concept :tonk/portal :the xyz.tonk/portal :as {:content text})
(rule (deduce (?this :tonk/portal {:content ?content}))
  (?this :portal/content ?content))

; What this element is for, in the author's own words — the same
; thing a concept's `description` carries, and required for the
; same reason: an element is read by people and by agents that
; have only the branch to go on, and a tag name alone does not
; say what `<tally-widget>` is meant to do.
;
; It is an ordinary field, but it does reach the entity digest
; along with the methods, so two elements that differ only in
; their description are two different values. That is the right
; reading: the description is part of what the definition says.
(concept :element/description :the xyz.tonk.element/description :as text)

; The element's methods, keyed by name, each a JS arrow-function
; expression taking the element as its first argument.
;
; Four keys are dispatched by the DOM lifecycle: `connected`,
; `disconnected`, `adopted` — all `(self) => …` — and
; `attribute-changed`, `(self, name, before, after) => …`.
;
; Two more cover a definition being REPLACED while instances are
; live, which the DOM has no notion of. `released`, `(self) =>
; …`, runs on the OUTGOING definition before the swap: undo what
; `connected` set up, and stash anything worth keeping on the
; element. `swapped`, `(self) => …`, runs on the incoming one and
; takes over the live instance; without it the runtime re-runs
; `connected`, which is right only when nothing needed undoing.
;
; The reserved `define` key is the escape hatch for what a method
; table cannot express (`static formAssociated`, extending a
; built-in): `() => class extends HTMLElement { … }`, whose
; returned class the runtime registers INSTEAD of the generated
; wrapper, ignoring every other key. Any other key becomes a
; method on the element, callable as `el.<name>()`; a key that
; would shadow a member of `HTMLElement.prototype` is refused.
;
; That is also how one method calls another — `self.total()`
; inside `connected`. The call resolves through the live table
; rather than through the definition it was written in, so
; re-authoring `total` alone changes what an untouched
; `connected` computes.
;
; There is no `observedAttributes` to declare.
; `attribute-changed` is driven by a `MutationObserver` over
; every attribute; `attributeChangedCallback`'s list is read once
; when the tag is registered and so could never grow with an
; edited method.
(concept :element/method :the xyz.tonk.element.method :as {text text})

; Property reads, keyed by property name, each `(self) => …`.
;
; `value: (self) => …` makes `el.value` read through the branch's
; current definition the way `el.total()` calls through it, so a
; re-authored getter changes what a page already reading the
; property sees. A method could not do this job: `el.value` and
; `el.value()` are different things, and a consumer written
; against the DOM expects the first.
;
; Its own dictionary rather than a prefix inside `method`,
; because a getter, a setter and a method have three different
; signatures and a key like `get.value` could not be told apart
; from a method genuinely called that. The cost is one more live
; query per watched tag.
;
; A key that would shadow a member every element already has is
; refused, the same as a method key.
(concept :element/getter :the xyz.tonk.element.getter :as {text text})

; Property writes, keyed by property name, each
; `(self, next) => …`.
;
; Paired with `getter` by name: declaring both makes the property
; read-write, `getter` alone makes it read-only, and `setter`
; alone makes it write-only — which is a real shape (a sink that
; takes a value and renders it) rather than a mistake, so it is
; allowed.
(concept :element/setter :the xyz.tonk.element.setter :as {text text})

; Default values for the element's attributes, keyed by
; attribute name. An instance missing one has it written on
; before `connected` runs, so every hook, every CSS rule and
; every `getAttribute` reads the same value whether the view
; supplied it or not.
;
; This is NOT `observedAttributes`, and it narrows nothing.
; `attribute-changed` fires for every attribute whether or not
; it appears here, because the runtime watches them with a
; `MutationObserver` rather than declaring a list up front.
; Narrowing to a declared list would only restore the footgun
; that observer exists to avoid: an attribute left out of the
; list goes silently unnoticed. So an attribute needs no entry
; here to work — it needs one to have a DEFAULT, which is the
; only thing this map supplies.
;
; An attribute whose default is empty is written `size: ""` —
; present and empty, like `<input disabled="">`.
;
; Most elements declare none, and the map is then simply absent.
; That is what a keyed collection means: zero-or-more, so an
; `element!:` body omitting it is complete, not partial.
;
; What all four dictionaries here cost, stated once: a GENERIC
; concept query binds every field the concept declares, and a
; keyed collection with no entries binds nothing — so `tonk query
; element` answers only for an element that declares ALL FOUR,
; which almost none do. `tonk element` reads the domains directly
; and lists them all, which is why it exists, and the browser
; registry runs one query per dictionary for the same reason.
; Fixing it properly means teaching the query layer to widen an
; empty collection, which is a dialog-query change rather than a
; schema one.
(concept :element/attribute :the xyz.tonk.element.attribute :as {text text})

; A custom element definition carried as branch data
; GAP: a member of a record that is a keyed collection, `method`, `getter`,
; `setter` and `attribute`: each is read through its own claim above.
(concept :tonk/element :the xyz.tonk/element :as {:description text})
(rule (deduce (?this :tonk/element {:description ?description}))
  (?this :element/description ?description))

; JS module source. Runs once per realm; guard definitions with
; `customElements.get(name) ||` since a name can't be redefined
; (replacing a component takes effect on the next page load).
(concept :component/module :the xyz.tonk.component/module :as text)

; A JS module defining web components for the branch's views
(concept :tonk/component :the xyz.tonk/component :as {:module text})
(rule (deduce (?this :tonk/component {:module ?module}))
  (?this :component/module ?module))

; Profile entity (as did:key) representing persistent identity on this device
(concept :session/profile :the dialog.session/profile :as entity)

; Operator entity (as did:key) representing an identifier used in this session to query and commit
(concept :session/operator :the dialog.session/operator :as entity)

; Active branch(es) in this session. Can be multiple when overlays are used.
(concept :session/branch :the dialog.session/branch :as entity)

; Database session information
(concept :db/session :the xyz.tonk.db/session :as {:profile entity :operator entity :branch entity})
(rule (deduce (?this :db/session* {:profile ?profile :operator ?operator :branch ?branch}))
  (?this :session/profile ?profile :in :session)
  (?this :session/operator ?operator :in :session)
  (?this :session/branch* ?branch :in :session))

; The branch name
(concept :branch/name :the dialog.branch/name :as text)

; The replica this branch belongs to
(concept :branch/replica :the dialog.branch/replica :as entity)

; The tree root of this branch
(concept :branch/tree :the dialog.branch/tree :as entity)

; The current revision entity of this branch
(concept :branch/revision :the dialog.branch/revision :as entity)

; Causal depth (Lamport edition) of the current revision
(concept :branch/edition :the dialog.branch/edition :as natural)

; A branch on some replica (see `tonk:replica`). Individual replicas can
; create same-named branches that sit at different revisions, which is
; why a branch is unique per replica rather than per repository.
(concept :db/branch :the xyz.tonk.db/branch :as {:name text :replica entity :tree entity :revision entity :edition natural})
(rule (deduce (?this :db/branch {:name ?name :replica ?replica :tree ?tree :revision ?revision :edition ?edition}))
  (?this :branch/name ?name :in :session)
  (?this :branch/replica ?replica :in :session)
  (?this :branch/tree ?tree :in :session)
  (?this :branch/revision ?revision :in :session)
  (?this :branch/edition ?edition :in :session))

; Local name of the space, used in its `/space/{name}` URL
(concept :replica/name :the xyz.tonk.replica/name :as text)

; The repository's subject DID (stable identity)
(concept :tonk-replica/subject :the xyz.tonk.replica/subject :as entity)

; tonk:repository for a real space, tonk:profile for the profile's own self-replica. The Hub view hides the latter in CSS via [data-kind].
(concept :replica/kind :the xyz.tonk.replica/kind :as entity)

; A repository this profile can open, by its local name.
(concept :tonk/space :the xyz.tonk/space :as {:name text :subject entity :kind entity})
(rule (deduce (?this :tonk/space {:name ?name :subject ?subject :kind ?kind}))
  (?this :replica/name ?name)
  (?this :tonk-replica/subject ?subject)
  (?this :replica/kind ?kind))

; Where a name points until the space points it itself.
;   :entity - The entity the name points at until then.
(concept :seed/name :the xyz.tonk.seed/name :as {:entity entity})

; The entity a name refers to.
(concept :name/referent :the db.name/referent :as entity)

; A name the library ships applies until the space points the name itself.
(induce {:when   #{(?this :seed/name! {:entity ?entity})
                   (unless (?this :name/referent _))}
         :assert #{(?this :name/referent ?entity)}})

(assert (id:tonk/space :seed/name! {:entity :xyz.tonk/blank}))

; Profile entity (as did:key) representing persistent identity on this device
(concept :replica/peer :the dialog.replica/peer :as entity)

; Replica of the shared repositiory on this device. It is unique per device
; and can be used to associate device specific metadata about the repository.
(concept :tonk/replica :the xyz.tonk/replica :as {:subject entity :profile entity})
(rule (deduce (?this :tonk/replica {:subject ?subject :profile ?profile}))
  (?this :replica/subject ?subject :in :session)
  (?this :replica/peer ?profile :in :session))

; Live observation — sync:idle | sync:pending | sync:offline | sync:local | sync:paused.
(concept :sync/status :the xyz.tonk.sync/status :as entity)

; This device's live sync status for the space in scope.
(concept :tonk/sync :the xyz.tonk/sync :as {:status entity})
(rule (deduce (?this :tonk/sync {:status ?status}))
  (?this :sync/status ?status :in :session))

; Currently active path on this site.
(concept :site/path :the xyz.tonk.site/path :as text)

; Currently active anchor (URL hash) on this site.
(concept :site/anchor :the xyz.tonk.site/anchor :as text)

; The space (repository name) on this site.
(concept :site/space :the xyz.tonk.site/space :as text)

; The active branch name on this site (defaults to "main").
(concept :site/branch :the xyz.tonk.site/branch :as text)

; Currently active replica on this site.
(concept :site/replica :the xyz.tonk.site/replica :as entity)

; The same branch as an entity, so a view can walk from where the tab is to what that branch follows. The name beside it is a location token; this is the graph node.
(concept :site/branch-entity :the xyz.tonk.site/branch-entity :as entity)

; The branch the profile is on, whichever repository this tab is on: what reaches the profile as `{profile-branch}@profile:tonk`.
(concept :site/profile-branch :the xyz.tonk.site/profile-branch :as text)

; Matched route of this site.
(concept :site/route :the xyz.tonk.site/route :as entity)

; Matched route's concept (the model the shell mounts).
(concept :site/concept :the xyz.tonk.site/concept :as entity)

; The text selected in the tab's page, as the page reports it through `site/select`. Absent when nothing is selected. A session fact like the rest of the site: it goes with the tab.
(concept :site/selection :the xyz.tonk.site/selection :as text)

; A tab's location and the route concept it renders.
(concept :tonk/site :the xyz.tonk/site :as {:path text :anchor text :space text :branch text :replica entity :branch-entity entity :profile-branch text :route entity :concept entity :selection (option text)})
(rule (deduce (?this :tonk/site {:path ?path :anchor ?anchor :space ?space :branch ?branch :replica ?replica :branch-entity ?branch-entity :profile-branch ?profile-branch :route ?route :concept ?concept :selection (option ?selection)}))
  (?this :site/path ?path :in :session)
  (?this :site/anchor ?anchor :in :session)
  (?this :site/space ?space :in :session)
  (?this :site/branch ?branch :in :session)
  (?this :site/replica ?replica :in :session)
  (?this :site/branch-entity ?branch-entity :in :session)
  (?this :site/profile-branch ?profile-branch :in :session)
  (?this :site/route ?route :in :session)
  (?this :site/concept ?concept :in :session)
  (?this :site/selection (option ?selection) :in :session))

; Report what the page in a tab has selected.
;   :site - The tab's site entity (`window.tonk.context.site`).
;   :text - The selected text; empty when the selection was cleared.
;   :time - When it changed, so reporting the same selection again re-fires.
(concept :tonk/site-select :the xyz.tonk/site-select :as {:site entity :text text :time float})

; The axum/matchit path pattern.
(concept :route/path :the xyz.tonk.route/path :as text)

; The route model to render when this path matches.
(concept :route/concept :the xyz.tonk.route/concept :as entity)

; A route — maps a path pattern to the model the SW mounts.
(concept :tonk/route :the xyz.tonk/route :as {:path text :concept entity})
(rule (deduce (?this :tonk/route {:path ?path :concept ?concept}))
  (?this :route/path ?path)
  (?this :route/concept ?concept))

; A route this library ships, unless a route already claims its path.
;   :path - The axum/matchit path pattern.
;   :concept - The route model to render at the path.
(concept :seed/route :the xyz.tonk.seed/route :as {:path text :concept entity})

; A route the library ships applies where no route claims its path.
(induce {:when   #{(?this :seed/route! {:path ?path :concept ?concept})
                   (unless (_ :route/path ?path))}
         :assert #{(?this :route/path ?path :route/concept ?concept)}})

; Where these bytes were fetched from. The entity is the content hash alone, so the source rides alongside because a custom seed is a different URL at the same shape.
(concept :seed/source :the xyz.tonk.seed/source :as text)

; The installed seed this one would supersede — the backlink that makes an available seed answerable on its own ("this is an update to what you are running") rather than only by joining it against the space's install record.
(concept :seed/replaces :the xyz.tonk.seed/replaces :as entity)

; A seed that exists, and where its bytes came from.
(concept :seed/available :the xyz.tonk.seed/available :as {:source text :replaces entity})
(rule (deduce (?this :seed/available {:source ?source :replaces ?replaces}))
  (?this :seed/source ?source)
  (?this :seed/replaces ?replaces))

; The seed this one replaced, or `seed:none` on a first install — present on every seed rather than absent on the first, so the chain reads uniformly.
(concept :seed/prior :the xyz.tonk.seed/prior :as entity)

; The version of the commit that installed this seed, which holds every claim of its library.
(concept :seed/install-version :the xyz.tonk.seed/install-version :as text)

; The seed a space is running, installed in a commit that holds its whole library.
(concept :seed/install :the xyz.tonk.seed/install :as {:prior entity :version text})
(rule (deduce (?this :seed/install {:prior ?prior :version ?version}))
  (?this :seed/prior ?prior)
  (?this :seed/install-version ?version))

; The version of the commit that installed this seed. A version, not a revision: a revision includes the tree its commit produces, so a fact inside a commit can never name it, while a version is knowable before the batch is written — which is what lets this record ride the same commit as the claims it describes.
; It is also the record of WHAT the seed installed, since a commit's history lists every claim it wrote.
(concept :seed/version :the xyz.tonk.seed/version :as text)

; The seed a space is running — what an upgrade withdraws.
(concept :seed/installed :the xyz.tonk.seed/installed :as {:prior entity :version text})
(rule (deduce (?this :seed/installed {:prior ?prior :version ?version}))
  (?this :seed/prior ?prior)
  (?this :seed/version ?version))

; The space repository, picked off the site entity.
(concept :site/repo :the xyz.tonk.site/repo :as text)

; The space's default page.
(concept :space/route :the xyz.tonk.space/route :as {:replica entity :repo text :branch text})
(rule (deduce (?this :space/route {:replica ?replica :repo ?repo :branch ?branch}))
  (?this :site/replica ?replica :in :session)
  (?this :site/repo ?repo :in :session)
  (?this :site/branch ?branch :in :session))

; What the move from 0.5 could not say in 0.6, on the thing it is of: the facet
; of a view, where it is one, and the reason. What it was stands as it was.
(concept :migration/kept :the xyz.tonk.migration/kept :as text)

; What a view was moved without: a style, a font, an attribute of an element.
(concept :migration/without :the xyz.tonk.migration/without :as text)

; The name a person gave such a thing.
(concept :migration/name :the xyz.tonk.migration/name :as entity)
(rule (deduce (?item :migration/name (min ?name)))
  (?name :name/referent ?item))

; How many things were kept so.
(concept :migration/left :the xyz.tonk.migration/left :as natural)
(rule (deduce (tonk:migration :migration/left (count ?item)))
  (?item :migration/kept* _))

; How many views were moved without a part of them.
(concept :migration/reduced :the xyz.tonk.migration/reduced :as natural)
(rule (deduce (tonk:migration :migration/reduced (count ?item)))
  (?item :migration/without* _))

; Two-portal workspace shell — content portal plus FAB overlay.
(concept :workspace/shell :the xyz.tonk.workspace/shell :as {:space text :branch text :replica entity :repo text})
(rule (deduce (?this :workspace/shell {:space ?space :branch ?branch :replica ?replica :repo ?repo}))
  (?this :site/space ?space :in :session)
  (?this :site/branch ?branch :in :session)
  (?this :site/replica ?replica :in :session)
  (?this :site/repo ?repo :in :session))

; The model name from the path, picked off the site entity.
(concept :site/model :the xyz.tonk.site/model :as text)

; A model directory page (`/space/{name}/{model}`).
(concept :directory/route :the xyz.tonk.directory/route :as {:model text :repo text :branch text})
(rule (deduce (?this :directory/route {:model ?model :repo ?repo :branch ?branch}))
  (?this :site/model ?model :in :session)
  (?this :site/repo ?repo :in :session)
  (?this :site/branch ?branch :in :session))

; The target entity from the path, picked off the site entity.
(concept :site/entity :the xyz.tonk.site/entity :as entity)

; A single artifact page (`/space/{name}/{entity}@{model}`).
(concept :artifact/route :the xyz.tonk.artifact/route :as {:entity entity :model text :repo text :branch text})
(rule (deduce (?this :artifact/route {:entity ?entity :model ?model :repo ?repo :branch ?branch}))
  (?this :site/entity ?entity :in :session)
  (?this :site/model ?model :in :session)
  (?this :site/repo ?repo :in :session)
  (?this :site/branch ?branch :in :session))

; The show facet from the path, picked off the site entity.
(concept :site/view :the xyz.tonk.site/view :as text)

; An entity rendered with an explicit view (`{entity}@{model}!{view}`).
(concept :adhoc/route :the xyz.tonk.adhoc/route :as {:entity entity :model text :view text :repo text :branch text})
(rule (deduce (?this :adhoc/route {:entity ?entity :model ?model :view ?view :repo ?repo :branch ?branch}))
  (?this :site/entity ?entity :in :session)
  (?this :site/model ?model :in :session)
  (?this :site/view ?view :in :session)
  (?this :site/repo ?repo :in :session)
  (?this :site/branch ?branch :in :session))

(assert (tonk:route/shell :seed/route! {:path "/" :concept :xyz.tonk.workspace/shell}))

(assert (tonk:route/adhoc :seed/route! {:path "/{*entity}@{*model}!{*view}" :concept :xyz.tonk.adhoc/route}))

(assert (tonk:route/artifact :seed/route! {:path "/{*entity}@{*model}" :concept :xyz.tonk.artifact/route}))

; The inspector of the space's own branch: a page to ask it in the notation.
(concept :inspector/page :the xyz.tonk.inspector/page :as {:repo text :branch text})
(rule (deduce (?this :inspector/page {:repo ?repo :branch ?branch}))
  (?this :site/repo ?repo :in :session)
  (?this :site/branch ?branch :in :session))

(assert (tonk:route/inspector :seed/route! {:path "/inspector" :concept :xyz.tonk.inspector/page}))

(assert (tonk:route/directory :seed/route! {:path "/{*model}" :concept :xyz.tonk.directory/route}))

; MIME type of the blob's content
(concept :blob/content-type :the xyz.tonk.blob/content-type :as text)

; Human-readable file name
(concept :blob/name :the xyz.tonk.blob/name :as text)

; A content-addressed binary blob (image, file, media)
(concept :tonk/blob :the xyz.tonk/blob :as {:content-type text :name text})
(rule (deduce (?this :tonk/blob {:content-type ?content-type :name ?name}))
  (?this :blob/content-type ?content-type)
  (?this :blob/name ?name))

; Media type of the asset's content, such as image/png
(concept :asset/media-type :the tonk.dialog.asset/media-type :as text)

; Human-readable file name
(concept :asset/name :the tonk.dialog.asset/name :as text)

; The asset's own address as text. An upload's event says it as `.detail.blob`: a rule finds by it the asset that was uploaded, since a page reads no entity off an event.
(concept :asset/address :the tonk.dialog.asset/address :as text)

; A content-addressed asset (image, file, media) with its media type and name
(concept :tonk/asset :the xyz.tonk/asset :as {:media-type text :name text})
(rule (deduce (?this :tonk/asset {:media-type ?media-type :name ?name}))
  (?this :asset/media-type ?media-type)
  (?this :asset/name ?name))

; A blob recorded with the legacy attributes is an asset.
(rule (deduce (?this :tonk/asset {:media-type ?type :name ?name}))
  (?this :tonk/blob {:content-type ?type :name ?name}))

; An asset is a blob, so views that render blobs render it.
(rule (deduce (?this :tonk/blob {:content-type ?type :name ?name}))
  (?this :tonk/asset {:media-type ?type :name ?name}))

; A word or phrase the command answers to.
(concept :action/name :the tonk.dialog.intent.action/name :as text)

; What the palette does with a member of a command's record, on the command
; itself.
;   :member - The member's name.
;   :role - The part it plays in what is typed: "object", "goal", "source",
;     "location", "instrument", "format", "modifier" or "alias". "now" is not
;     typed: it is the moment the command is run.
(concept :action/role :the tonk.dialog.intent.action/role :as {:member text :role text})

; Words that say a command. Asserted on the command itself.
(concept :intent/action :the xyz.tonk.intent/action :as {:name text})
(rule (deduce (?this :intent/action* {:name ?name}))
  (?this :action/name* ?name))

; Interpret what was typed in the command palette, where it was opened.
;   :expression - The palette opening it belongs to, made by the page.
;   :input - Exactly what is typed.
;   :site - The tab's site entity.
;   :time - When it was typed, so typing the same line again re-fires.
(concept :tonk/intent-interpret :the xyz.tonk/intent-interpret :as {:expression entity :input text :site entity :time float})

; What is typed.
(concept :expression/input :the tonk.dialog.intent.expression/input :as text)

; The tab's site, where the palette was opened.
(concept :expression/site :the tonk.dialog.intent.expression/site :as entity)

; When the line was last interpreted.
(concept :expression/time :the tonk.dialog.intent.expression/time :as float)

; The text selected in the tab's page, when there was some.
(concept :expression/selection :the tonk.dialog.intent.expression/selection :as text)

; One opening of the command palette, as interpreted so far. Session facts.
(concept :tonk/expression :the xyz.tonk.intent/expression :as {:input text :site entity :time float :selection (option text)})
(rule (deduce (?this :tonk/expression {:input ?input :site ?site :time ?time :selection (option ?selection)}))
  (?this :expression/input ?input :in :session)
  (?this :expression/site ?site :in :session)
  (?this :expression/time ?time :in :session)
  (?this :expression/selection (option ?selection) :in :session))

; The expression it was read from.
(concept :intent/expression :the tonk.dialog.intent/expression :as entity)

; The command it would run.
(concept :intent/command :the tonk.dialog.intent/command :as entity)

; What an expression could mean as one command. Rules derive the command's field values onto it.
(concept :tonk/intent :the xyz.tonk/intent :as {:expression entity :command entity})
(rule (deduce (?this :tonk/intent {:expression ?expression :command ?command}))
  (?this :intent/expression ?expression :in :session)
  (?this :intent/command ?command :in :session))

; What a member of a command can be, where the palette was opened: rules derive
; them onto the command's intent. An entity member takes no typed text, so only
; what is derived here can be named.
;   :member - The member's name.
;   :is - The entity.
;   :label - What a person calls it; its entity is shown where it has none.
(concept :intent/value :the tonk.dialog.intent/value :as {:member text :is entity :label (option text)})

; Ask what a line typed in the command palette could mean.
;   :now - The caller's clock in milliseconds, for arguments that take the moment the command runs.
;   :input - What was typed; empty asks what can be done without saying more; absent when `expression` names the interpreted line, whose recorded input stands in.
;   :max - How many readings at most; a default when absent.
;   :subject - The entity the page shows, what "this" means, and the default for an argument it can fill.
;   :site - The tab's site, whose selection is tried in every reading.
;   :expression - The palette opening `intent/interpret` recorded; its intents and what rules derived onto them fill the readings.
;   :memory - What was run from the palette, kept on another branch, as JSON with `choices` and `picks`, each a list of rows.
(concept :tonk/intent-suggest :the xyz.tonk/intent-suggest :as {:now float :input (option text) :max (option natural) :subject (option entity) :site (option entity) :expression (option entity) :memory (option text)})

; The `intent/suggest` command it answers.
(concept :answer/ask :the tonk.dialog.intent.answer/ask :as entity)

; How many readings the answer has; none is an answer too.
(concept :answer/readings :the tonk.dialog.intent.answer/readings :as natural)

; How an `intent/suggest` was answered. Session facts, one per asker, replaced by the next ask.
(concept :intent/answer :the xyz.tonk.intent/answer :as {:ask entity :readings natural})
(rule (deduce (?this :intent/answer {:ask ?ask :readings ?readings}))
  (?this :answer/ask ?ask :in :session)
  (?this :answer/readings ?readings :in :session))

; The `intent/suggest` command it answers.
(concept :reading/ask :the tonk.dialog.intent.reading/ask :as entity)

; Its place among the answer's readings, from 0.
(concept :reading/rank :the tonk.dialog.intent.reading/rank :as natural)

; How well it reads, higher is better.
(concept :reading/score :the tonk.dialog.intent.reading/score :as float)

; The command it would run.
(concept :reading/command :the tonk.dialog.intent.reading/command :as entity)

; The reading as plain text.
(concept :reading/text :the tonk.dialog.intent.reading/text :as text)

; Its segments, as JSON.
(concept :reading/display :the tonk.dialog.intent.reading/display :as text)

; Role to kind of thing, as JSON.
(concept :reading/nouns :the tonk.dialog.intent.reading/nouns :as text)

; Whether it is one of the values listed for an argument nothing was typed for.
(concept :reading/listed :the tonk.dialog.intent.reading/listed :as boolean)

; The entities its arguments are filled with, as JSON.
(concept :reading/entities :the tonk.dialog.intent.reading/entities :as text)

; The words the reading took for its verb, when it took any.
(concept :reading/input :the tonk.dialog.intent.reading/input :as text)

; The input extended by this reading, when it extends it.
(concept :reading/completion :the tonk.dialog.intent.reading/completion :as text)

; The invocation that runs it, `{"command", "record"}` as JSON, once nothing is missing.
(concept :reading/claim :the tonk.dialog.intent.reading/claim :as text)

; One reading of what was typed, as `intent/suggest` answered it. Session facts, best first by rank.
(concept :intent/reading :the xyz.tonk.intent/reading :as {:ask entity :rank natural :score float :command entity :text text :display text :nouns text :listed boolean :entities text :input (option text) :completion (option text) :claim (option text)})
(rule (deduce (?this :intent/reading {:ask ?ask :rank ?rank :score ?score :command ?command :text ?text :display ?display :nouns ?nouns :listed ?listed :entities ?entities :input (option ?input) :completion (option ?completion) :claim (option ?claim)}))
  (?this :reading/ask ?ask :in :session)
  (?this :reading/rank ?rank :in :session)
  (?this :reading/score ?score :in :session)
  (?this :reading/command ?command :in :session)
  (?this :reading/text ?text :in :session)
  (?this :reading/display ?display :in :session)
  (?this :reading/nouns ?nouns :in :session)
  (?this :reading/listed ?listed :in :session)
  (?this :reading/entities ?entities :in :session)
  (?this :reading/input (option ?input) :in :session)
  (?this :reading/completion (option ?completion) :in :session)
  (?this :reading/claim (option ?claim) :in :session))

; The display name the member uses in this space.
(concept :account/name :the xyz.tonk.member.account/name :as text)

; A member account of this space, by its DID.
(concept :member/account :the xyz.tonk.member/account :as {:name text})
(rule (deduce (?this :member/account {:name ?name}))
  (?this :account/name ?name))

; Every roster member is an account, named by its membership.
; An account may have several memberships of different names. The star keeps
; them all, and a read of `:member/account` gives the newest.
(rule (deduce (?account :member/account* {:name ?name}))
  (_ :tonk/member {:member ?account :name ?name}))

; The component's name, the file it is in without `.yaml`.
(concept :component/name :the xyz.tonk.library.component/name :as text)

; A library component a space can install.
(concept :library/component :the xyz.tonk.library/component :as {:name text})
(rule (deduce (?this :library/component {:name ?name}))
  (?this :component/name ?name))

(assert (tonk:library/code-editor :component/name "code-editor"))

(assert (tonk:library/issue :component/name "issue"))

(assert (tonk:library/meta :component/name "meta"))

(assert (tonk:library/notebook :component/name "notebook"))

(assert (tonk:library/prose-editor :component/name "prose-editor"))

(assert (tonk:library/table :component/name "table"))

(assert (tonk:library/tree-inspector :component/name "tree-inspector"))

(assert (tonk:library/tasks :component/name "tasks"))

(assert (tonk:library/version-control :component/name "version-control"))

; Install a library component into this space, or update it.
;   :component - Which component to install, `tonk:library/<name>`.
;   :time - The moment it was asked; makes each dispatch a distinct transient.
(concept :library/install :the xyz.tonk.library/install :as {:component entity :time float})

(assert (:xyz.tonk.library/install :action/name* "install"))

(assert (:xyz.tonk.library/install :action/role* {:member "component" :role "object"}))
(assert (:xyz.tonk.library/install :action/role* {:member "time" :role "now"}))

; A library component is one an install from the palette can name.
(rule (deduce (?intent :intent/value* {:member "component" :is ?component :label ?name}))
  (?intent :tonk/intent {:command :xyz.tonk.library/install})
  (?component :library/component {:name ?name}))

(assert (:xyz.tonk.member/expel :action/role* {:member "member" :role "object"}))

; A member of this space is someone an expel from its palette can name.
(rule (deduce (?intent :intent/value* {:member "member" :is ?member :label ?name}))
  (?intent :tonk/intent {:command :xyz.tonk.member/expel})
  (?member :member/account {:name ?name}))

; When the invoker ran it, in milliseconds since the epoch, by its own clock.
(concept :command/invoked-at :the xyz.tonk.command/invoked-at :as float)

; The concept of the command that was run.
(concept :command/concept :the xyz.tonk.command/concept :as entity)

; A followed command as it lands, in `control:` for one tick.
(concept :command/invoked :the xyz.tonk.command/invoked :as {:at float :concept entity})
(rule (deduce (?this :command/invoked {:at ?at :concept ?concept}))
  (?this :command/invoked-at ?at :in :channel)
  (?this :command/concept ?concept :in :channel))

; The concept whose provider answered it.
(concept :command/answered :the dialog.command/answered :as entity)

; A provider answered the command; dialog's row, for one tick.
(concept :tonk/command-answered :the xyz.tonk.command/answered :as {:by entity})
(rule (deduce (?this :tonk/command-answered* {:by ?by}))
  (?this :command/answered* ?by :in :channel))

; Why it failed, in the provider's words.
(concept :command/failed :the dialog.command/failed :as text)

; A provider failed the command; dialog's row, for one tick.
(concept :tonk/command-failed :the xyz.tonk.command/failed :as {:reason text})
(rule (deduce (?this :tonk/command-failed* {:reason ?reason}))
  (?this :command/failed* ?reason :in :channel))

; Always true.
(concept :command/unhandled :the dialog.command/unhandled :as boolean)

; No provider claimed the command; dialog's row, for one tick.
(concept :tonk/command-unhandled :the xyz.tonk.command/unhandled :as {:unhandled boolean})
(rule (deduce (?this :tonk/command-unhandled {:unhandled ?unhandled}))
  (?this :command/unhandled ?unhandled :in :channel))

; The state it is in, an entity with a `status`.
(concept :command/progress :the dialog.command/progress :as entity)

; A provider said what the command is doing; dialog's row, for one tick.
(concept :tonk/command-progress :the xyz.tonk.command/progress :as {:state entity})
(rule (deduce (?this :tonk/command-progress {:state ?state}))
  (?this :command/progress ?state :in :channel))

; When the invoker ran it, in milliseconds since the epoch.
(concept :invocation/invoked :the xyz.tonk.invocation/invoked :as float)

; The concept of the command that was run, whose `status` view renders it.
(concept :invocation/of :the xyz.tonk.invocation/of :as entity)

; A command someone ran and follows, on the command's own entity, kept
; in the stack's `session:` layer for the session.
(concept :tonk/invocation :the xyz.tonk/invocation :as {:invoked float :of entity})
(rule (deduce (?this :tonk/invocation {:invoked ?invoked :of ?of}))
  (?this :invocation/invoked ?invoked :in :session)
  (?this :invocation/of ?of :in :session))

; The concept whose provider answered it.
(concept :invocation/answered :the xyz.tonk.invocation/answered :as entity)

; `invocation/answered`: the claim `:invocation/answered` above is the concept.

; Why it failed, in words a person can be shown.
(concept :invocation/failed :the xyz.tonk.invocation/failed :as text)

; `invocation/failed`: the claim `:invocation/failed` above is the concept.

; Always true.
(concept :invocation/unhandled :the xyz.tonk.invocation/unhandled :as boolean)

; `invocation/unhandled`: the claim `:invocation/unhandled` above is the concept.

; A state entity with a `status`.
(concept :invocation/state :the xyz.tonk.invocation/state :as entity)

; `invocation/state`: the claim `:invocation/state` above is the concept.

; The entity the command made or acted on.
(concept :invocation/output :the xyz.tonk.invocation/output :as entity)

; `invocation/output`: the claim `:invocation/output` above is the concept.

; What it is, in words a person can be shown.
(concept :state/status :the xyz.tonk.state/status :as text)

; Something a command can be doing, and the words for it: a provider's
; progress, such as `status:creating-space`. Kept in `session:`.
(concept :tonk/state :the xyz.tonk/state :as {:status text})
(rule (deduce (?this :tonk/state {:status ?status}))
  (?this :state/status ?status :in :session))

; What the state is, in words a person can be shown.
(concept :state/reported :the xyz.tonk.state/reported :as text)

; `state/reported`: the claim `:state/reported` above is the concept.

; A followed command that lands starts its invocation.
(induce {:when   #{(?this :command/invoked {:at ?invoked :concept ?of})}
         :assert #{(?this :invocation/invoked ?invoked :in :session)
                   (?this :invocation/of ?of :in :session)}})

; A followed command a provider answered says so.
(induce {:when   #{(?this :command/answered* ?answered :in :channel)
                   (?this :tonk/invocation _)}
         :assert #{(?this :invocation/answered ?answered :in :session)}})

; A followed command a provider failed says why.
(induce {:when   #{(?this :command/failed* ?failed :in :channel)
                   (?this :tonk/invocation _)}
         :assert #{(?this :invocation/failed ?failed :in :session)}})

; A followed command no provider claimed says so.
(induce {:when   #{(?this :command/unhandled ?unhandled :in :channel)
                   (?this :tonk/invocation _)}
         :assert #{(?this :invocation/unhandled ?unhandled :in :session)}})

; A followed command keeps the state its provider last reported.
(induce {:when   #{(?this :command/progress ?state :in :channel)
                   (?this :tonk/invocation _)}
         :assert #{(?this :invocation/state ?state :in :session)}})

; A state a provider reported keeps its words for the session.
(induce {:when   #{(?this :state/reported ?status :in :channel)}
         :assert #{(?this :state/status ?status :in :session)}})
