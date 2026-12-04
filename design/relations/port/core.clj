; core: Tonk's standard library, the built-in concepts, views, commands and
; rules the runtime seeds into a repository at creation. Ported from tonk's
; rust/tonk-core/assets/library/core.yaml (3000 lines). Form by form, in the
; source's order. Conventions: FINDINGS.md.
;
; PROPOSED: descriptions are comments, as in issue.clj.
;
; Layers. Core declares no layer on any claim. It names four in prose
; only: the "session overlay" (`credential`, the agent handoff state, the
; site), "session facts" (`intent/expression`, `intent/answer`,
; `intent/reading`), the `state:here` overlay on the space branch
; (`tonk/sync`), and the `state:self` overlay (`tonk/identity`). The port
; follows the source and declares none either; with `:in` available they
; would be `:in :session` (PROPOSED, as in tree-inspector.clj). Nothing
; here writes to a layer chosen at run time, so the layer-as-subject form
; `(claim (?layer :x {…}) {:in ?layer})` has no use in core.
;
; Long `<style>` and inline `<script type="tonk/module">` bodies are text the
; notation has nothing to say about; they are written `"…"` with the source
; lines they hold, and the markup around them is written in full.
;
; Two source sections, formerly `tonk-workspace/bootstrap.yaml` and
; `tonk-board/bootstrap.yaml`. The `view` concept is shared between them
; (pinned to `tonk:view`) and declared once here.
;
; Relations of the built-ins this file and every library read, which core
; itself does not declare (`view`, `event`, `concept`, `command`, `rule`
; and `name` are built into tonk-schema):
;
; PROPOSED: `:name/entity`, the built-in `name` concept's one field
; (`dialog.meta/name`), so `&anchor` can be written as a fact. Every
; library's element uses it.
(claim (entity :name/entity entity)
  {:the :dialog.meta/name :cardinality :one})

; VIEW
;
; `view` is a BUILT-IN concept (tonk-schema's registry, beside `concept`,
; `command`, `event` and `rule`). [...] What lives in the libraries are its
; INSTANCES: the `view!:` blocks below.
;
; In this notation there is no `view` concept: a view is a query whose value
; has `:html/render`. The `view` concept's instances are the queries.

; The default directory view: `this: tonk:_` matches any model whose own
; `show` dictionary has no `directory` entry. `tonk:_` is the wildcard-model
; sentinel — a valid entity URI standing in for "no specific model".
; <tonk-display> with no `entity` reads the model's own `directory` facet
; first; finding none, it falls back to this. It renders the model's
; instances in a <wa-carousel>, one slide per instance, each a nested
; single-entity <tonk-display> (which then resolves its own view, or the
; notation fallback). The nested `model` is threaded from the host via
; `{dom.host/model}`, since an instance carries no pointer to its own model.
;
; DOES NOT FIT: a view of EVERY relation that has no directory of its own.
; It needs (1) a relation named by a variable (the model whose instances
; are shown, and whose view each slide renders) and (2) "every relation
; lacking a `…/directory` definition", a question about the set of
; definitions rather than about facts. Neither has a form. Source:
;   view!:
;     this: tonk:_
;     show:
;       directory: |
;         <wa-carousel class="vertical seamless" pagination orientation="vertical">
;           <wa-carousel-item subject={this}>
;             <tonk-display entity={this} model={dom.host/model} />
;           </wa-carousel-item>
;         </wa-carousel>
; YAML 31-49.

; EVENTS
;
; `event` is a BUILT-IN concept, not a library one — an `event!:`
; declaration is schema an author writes [...]. What lives here are its
; INSTANCES: the DOM event set. A terminal seeds its own.
;
; An `event!:` declaration is the seam between a host's input model and a
; command's domain shape: it names the platform event to listen for,
; whether to suppress the platform's default handling, and a `where:` map
; from COMMAND FIELD NAME to source. [...] Here the command stays
; domain-shaped and every platform difference lives in one artifact whose
; whole job is platform difference.
;
; A `where:` source is one of three forms: `{field}` (template
; interpolation, `{this}` the subject itself), `.path` (a property of the
; live event), `"text"` (a literal).
;
; The five built-in declarations have no form here: an event is written
; inline where it is bound, `:onclick (:action :x {:subject ?row})`, and the
; three source kinds become a query variable, an event path `.timeStamp`,
; and a literal. What is lost is the one place a host keeps its DOM
; knowledge: inline events put it in every view, and a terminal host can no
; longer "seed its own" declarations for the same commands; it has its own
; `:tui/render` views instead. See FINDINGS.md "events inline".
;
;   on/click        type "click",  subject {this}
;   on/click-once   type "click",  subject {this}, time .timeStamp
;   on/submit       type "submit", subject {this}, prevent-default
;   on/change       type "change", subject {this}, value .currentTarget.value
;   on/toggle       type "change", subject {this}, checked .currentTarget.checked
; YAML 51-140.

; WORKSPACE

; The blank canvas: what a lean (no-template) repo renders. It is the
; default target of the `tonk/space` alias (below). [...]
;
; A lean repo's empty starting canvas.
;   subject: The repository's subject DID (the replica's subject).
;
; A concept pinned to `tonk:blank` whose one field is `dialog.replica/subject`.
; Its whole use is to be a MODEL the `tonk/space` name points at, so the
; home page renders its view. A relation name is not an entity a name can
; point at; see FINDINGS.md "relation names as values". YAML 145-157.
(claim (entity :dialog.replica/subject entity)
  {:the :dialog.replica/subject :cardinality :one})

(query (?replica :blank {:subject ?subject})
  (?replica :dialog.replica/subject ?subject))

; YAML 159-173.
(query (?replica :blank ?view)
  (?replica :dialog.replica/subject ?subject)
  (?view :html/render
    [:div {:class "blank-canvas"}
      [:style "…"]])) ; CSS, YAML 164-172, unchanged

; The Enable-sync command. Submitting the sync chip's "Enable sync" form
; asserts this transient command; the worker's `CreateSpaceHandler` (which
; serves both this and `space/create`, keyed on the shared `name`
; attribute) idempotently attaches the remote to the named space [...].
;
; It carries `create-space`'s attributes deliberately: the two ARE one
; command as far as the worker is concerned (`CreateSpaceHandler` serves
; both, keyed on the shared `name`). Two notation names, one shape.
;
; A request to attach a sync remote to the current space.
;   name: The space's local repository name, stamped into the hidden `name`
;     input.
;   remote: The sync URL, read from the form's `remote` input on submit.
;
; DOES NOT FIT: two command names over one set of attributes. The source
; gives `space/enable-sync` the attributes of `space/create`
; (`xyz.tonk.command.create-space/name`, `/remote`) so that one Rust
; handler, which reads those attributes, serves both. A command here is one
; claim with one `:the`; giving `:space/enable-sync` the `:the` of
; `space/create` makes them one attribute with two short names, and the
; handler would read a record, not two attributes. Written with its own
; `:the`, which changes what the worker reads. YAML 175-208.
(claim ([:action] :space/enable-sync {:name text :remote text})
  {:the :xyz.tonk.command/create-space :in :control :cardinality :many})

; Mint a repository invite. Clicking Share submits this transient; the
; worker's `InviteHandler` generates a fresh membership keypair, delegates
; the *origin* repository's access to its DID, asserts a durable
; `tonk:authorization` fact and asserts the private seed as a
; `tonk:credential` into the reactor's session overlay (never replicated).
;
; How the share affordance's mount fills it: `<page-mount>` raises `mount`
; as a CustomEvent, so its `timeStamp` is what makes each dispatch
; distinct. (`event!: &on/invite`, type "mount", time `.timeStamp`: inline
; where it is bound.) YAML 210-222.

; Mint a repo invite — generates a membership keypair and delegation.
;   time: The activation's timestamp; makes each dispatch distinct so a
;     repeat click reliably re-fires the handler and rotates the credential.
;     [...] Each command now owns its attribute namespace, so the two are
;     disjoint and the marker is gone.
;
; A command with no rule: a Rust handler reads it. Pinned `tonk:invite`.
; PROPOSED: sized type `float:64`. YAML 224-240.
(claim ([:action] :tonk/invite {:time float:64})
  {:the :xyz.tonk.command/invite :in :control :cardinality :many})

; Load the requesting tab's site for its current path. Asserted transiently
; by `<tonk-site>` instead of a `/site` fetch: the element supplies its own
; minted `site:<uuid>` as `this` and the route `path`. [...] The worker's
; `LoadHandler` matches `path` against this branch's `route!` table and
; stamps the resolved `tonk:site` onto `this` in this branch's overlay.
; One field, so it keeps decoding against an older seeded descriptor.
;
; Stamp the requesting tab's site for its current path on this branch.
;   path: The route path the tab is at.
;
; DOES NOT FIT: a command whose subject is not `:action`. `<tonk-site>`
; asserts `xyz.tonk.site/path` ON ITS OWN SITE ENTITY in the control layer;
; the command's entity is the tab. And its one attribute is the SAME
; attribute as the site's stored `path` (`xyz.tonk.site/path`), in another
; layer. Written as a control claim on an entity subject (PROPOSED, as for
; dialog's probe in tree-inspector.clj); a second claim of
; `:xyz.tonk.site/path` under another name and layer is the only way to
; say it. YAML 242-258.
(claim (entity :tonk/load entity)
  {:the :xyz.tonk.site/path :in :control :cardinality :one})

; NOTE: `tonk:pause-sync` is defined on the PROFILE branch (profile.yaml),
; not here. YAML 260-264.

; The durable, public half of an invite: the base58 delegation chain the
; handler minted, keyed by the membership DID. Replicates like any fact —
; a delegation chain is a scoped capability, not a secret. YAML 266-289.

; base58 delegation chain — the `?access=` part of the invite URL.
(claim (entity :authorization/proof text)
  {:the :xyz.tonk.authorization/proof :cardinality :one})

; Legacy sync-endpoint URL suffix. Empty for invites minted since the
; endpoint moved into the delegation chain's signed `home.address` meta.
(claim (entity :authorization/remote text)
  {:the :xyz.tonk.authorization/remote :cardinality :one})

; A delegation chain granting access to a repo, keyed by membership DID.
(query (?membership :authorization {:proof ?proof :remote ?remote})
  (?membership :authorization/proof ?proof
               :authorization/remote ?remote))

; The private, ephemeral half of an invite: the membership keypair's seed
; and the finished URL built from it. Asserted only into the reactor's
; session overlay (never written to the branch tree, never replicated) [...].
; Keyed by the same membership DID as its `tonk:authorization`, so
; `tonk:invitation` joins the two. YAML 291-311.
;
; The source says "session overlay" in prose and declares no layer. Here
; too: a claim's `:in` would say it, but the source does not, so neither
; does the port.

; base58 keypair seed — the `#` fragment of the invite URL.
(claim (entity :credential/seed text)
  {:the :xyz.tonk.credential/seed :cardinality :one})

; The complete invite URL, shortened when the shortcut service answered.
(claim (entity :credential/link text)
  {:the :xyz.tonk.credential/link :cardinality :one})

; The private ed25519 seed of a membership principal, and its invite URL
; (overlay-only).
(query (?membership :credential {:seed ?seed :link ?link})
  (?membership :credential/seed ?seed
               :credential/link ?link))

; The invite, as a join of the public `tonk:authorization` and the
; overlay-only `tonk:credential` on the membership DID. Declaring the
; attributes of both halves makes this concept resolve only an entity that
; has both [...].
;
; `link` is the whole URL, assembled (and shortened) by the mint handler.
; Views render it directly. `access`/`remote`/`code` remain the raw parts.
;
; An invite that can be used to join a space (authorization + credential).
;
; The source re-declares all four attributes, two of them under new labels
; (`access` for `proof`, `code` for `seed`), each with its description
; repeated. Here it is a join of four claims, renamed in the record.
; YAML 313-343.
(query (?membership :invitation {:link ?link :access ?access :remote ?remote :code ?code})
  (?membership :credential/link ?link
               :authorization/proof ?access
               :authorization/remote ?remote
               :credential/seed ?code))

; The invite-link view — the default view for the `invitation` model, so
; `<tonk-display model=invitation>` mounts it with no explicit `view=`. It
; renders only once the handler has asserted both halves for the repo's
; subject. The readonly input shows `{link}` [...]. `<wa-copy-button>`
; copies the same value. YAML 345-371.
(query (?membership :invitation ?view)
  (?membership :invitation {:link ?link})
  (?view :html/render
    [:div {:class "invite-link"}
      [:style "…"] ; CSS, YAML 351-359, unchanged
      [:wa-input {:class "invite-link__url" :label "Share link"
                  :readonly true :value ?link}
        [:wa-copy-button {:slot "end" :class "invite-link__copy"
                          :value ?link}]]]))

; Agent handoffs have separate command and overlay attributes from ordinary
; sharing.
;
; Request an agent invitation scoped to the current browser account.
;   time: The time this handoff was requested.
;
; Declared a `concept!` (pinned, unanchored), not a `command!`, but bound
; as one: `on:invite=tonk:agent-handoff` posts it. A worker handler reads
; it. Here it is a command.
;
; DOES NOT FIT (as for `space/enable-sync`): `tonk:new-agent-invite` below
; carries the same `xyz.tonk.agent-handoff/time` plus `fresh`, so in the
; source a new-agent-invite post also matches this concept: one post, both
; shapes, which the worker relies on to tell an explicit request from an
; automatic one. Two command claims here share nothing. YAML 373-380.
(claim ([:action] :tonk/agent-handoff {:time float:64})
  {:the :xyz.tonk/agent-handoff :in :control :cardinality :many})

; Session-only agent invitation response, independent of ordinary sharing.
; YAML 382-397.

; Ready marker or a pending or failure explanation.
(claim (entity :agent-handoff/status text)
  {:the :xyz.tonk.agent-handoff/status :cardinality :one})

; Scoped invitation URL when ready, otherwise empty.
(claim (entity :agent-handoff/link text)
  {:the :xyz.tonk.agent-handoff/link :cardinality :one})

; Required account for legacy handoffs; a profile placeholder for bearer
; invitations.
(claim (entity :agent-handoff/account entity)
  {:the :xyz.tonk.agent-handoff/account :cardinality :one})

(query (?repo :tonk/agent-handoff-state {:status ?status :link ?link :account ?account})
  (?repo :agent-handoff/status ?status
         :agent-handoff/link ?link
         :agent-handoff/account ?account))

; The state's view nests `<tonk-display entity={this}
; model=tonk:connection-invite-controls>` with a `slot="no-entity"`
; fallback: what to show when that model has no row for this entity.
;
; A fallback is two definitions: one when the controls relation holds, one
; under `unless` when it does not. The helper below is NOT IN SOURCE; the
; source says it with a slot. YAML 399-407.
(query (?repo :tonk/agent-handoff-controls ?controls)
  (?repo :tonk/connection-invite-controls {:html/render ?controls}))

(query (?repo :tonk/agent-handoff-controls ?controls)
  (unless (?repo :tonk/connection-invite-controls {:mode _}))
  (?controls :html/render [:span {:slot "no-entity" :hidden true}]))

(query (?repo :tonk/agent-handoff-state ?view)
  (?repo :tonk/agent-handoff-state {:status ?status})
  (?repo :tonk/agent-handoff-controls {:html/render ?controls})
  (?view :html/render
    [:div
      [:p {:data-agent-handoff-status true} ?status]
      ?controls]))

; Explicit new invitation; automatic mount requests omit this marker.
; (`event!: &on/new-agent-invite`: type "click", time `.timeStamp`, fresh
; the literal "new". Inline where bound.) YAML 409-413.

; Create a separate agent invitation when the user asks for one.
;   time: The time a separate invitation was explicitly requested.
;   fresh: Explicit new-invitation marker; absent from automatic mounts.
; Same `time` attribute as `tonk:agent-handoff`; see the DOES NOT FIT
; there. YAML 415-427.
(claim ([:action] :tonk/new-agent-invite {:time float:64 :fresh text})
  {:the :xyz.tonk.agent-handoff/new :in :control :cardinality :many})

; New-mode controls also remain reachable when a transient link is
; unavailable.
;
; Session-only explicit action for another scoped invitation.
;   mode: Marker emitted only by the scoped invitation adapter.
; A one-field concept, pinned: the claim, and the view below under the
; pinned name. YAML 429-436.
(claim (entity :agent-handoff/mode text)
  {:the :xyz.tonk.agent-handoff/mode :cardinality :one})

(query (?repo :tonk/connection-invite-controls {:mode ?mode})
  (?repo :agent-handoff/mode ?mode))

; The controls: an inline `<tonk-component>` module defining
; `<tonk-agent-invite-controls>`, then the element with four buttons.
;
; `on:invite=tonk:agent-handoff` and three `on:new-agent-invite=
; tonk:new-agent-invite`: the first posts the handoff on the element's
; `mount` event; the others post a new invite, with the literal "new".
; YAML 438-503.
(query (?repo :tonk/connection-invite-controls ?view)
  (?repo :tonk/connection-invite-controls {:mode ?mode})
  (?view :html/render
    [:div
      [:tonk-component
        [:script {:type "tonk/module"} "…"]] ; JS, YAML 443-484, unchanged
      [:tonk-agent-invite-controls
        {:mode ?mode
         :onmount (:action :tonk/agent-handoff {:time .timeStamp})}
        [:button {:class "connection-invite-new" :data-invite-account true
                  :data-invite-action "account activation" :hidden true}
          "create an account or sign in"]
        [:button {:class "connection-invite-new" :data-invite-action "retry" :hidden true
                  :onclick (:action :tonk/new-agent-invite {:time .timeStamp :fresh "new"})}
          "try again"]
        [:button {:class "connection-invite-new" :data-invite-action "new" :hidden true
                  :onclick (:action :tonk/new-agent-invite {:time .timeStamp :fresh "new"})}
          "new invite"]
        [:button {:class "connection-invite-new" :data-invite-action "sync" :hidden true
                  :onclick (:action :tonk/new-agent-invite {:time .timeStamp :fresh "new"})}
          "turn on sync"]]
      [:style "…"]])) ; CSS, YAML 492-503, unchanged

; An agent invitation joined with the repository name for the copied
; prompt.
;   name: The repository's display name. (`xyz.tonk.repo/name`, the same
;     attribute `tonk/repository` reads.)
;   link: The complete agent invitation URL.
;   account: The account required by legacy handoffs.
;
; Only a ready invitation response can produce an agent prompt. Its derived
; attributes must differ from the response attributes, or a pending
; response with an empty link satisfies the prompt concept directly.
;
; Joins the repository name with its ready agent invitation.
;
; The source declares a concept with two new attributes
; (`xyz.tonk.agent-invite/link`, `/account`) and a derive-on-query rule
; that copies the handoff state's link and account into them, so that the
; prompt view has a model whose fields a pending response cannot satisfy.
; The comment above is about that workaround. Here it is one query: the
; condition `status "ready"` is in it, no attribute is derived, and there
; is nothing a pending response could match. Concept, rule and two
; attributes become one form. YAML 505-525, 595-611.
(query (?repo :tonk/agent-invite {:name ?name :link ?link :account ?account})
  (?repo :repo/name ?name)
  (?repo :tonk/agent-handoff-state {:status "ready" :link ?link :account ?account}))

; A refused invite mint, asserted into the session overlay by the worker.
; The empty-canvas and empty-sheet agent-link panels use it as the fallback
; behind `tonk:agent-invite`: while neither exists they show a short pending
; label; if minting is refused they replace that label with the
; worker-owned reason sentence.
;
; Why the latest invite request could not produce a shareable link.
; YAML 527-542.

; Stable refusal class.
(claim (entity :share/blocked text)
  {:the :xyz.tonk.share/blocked :cardinality :one})
; Human-readable refusal reason.
(claim (entity :share/detail text)
  {:the :xyz.tonk.share/detail :cardinality :one})
; Timestamp of the invite request this refusal answers.
(claim (entity :share/time float:64)
  {:the :xyz.tonk.share/time :cardinality :one})

; The concept is named `share/blocked`, the same as its first field's
; claim. The query's value is a record, the claim's text, so a read
; `(?x :share/blocked {:detail ?d})` takes the query and `(?x :share/blocked
; ?class)` the claim: a claim and a query under ONE name, told apart by the
; value. The sketch shows two queries under one name; whether a claim and a
; query may share one is not said. (Renaming the query avoids it; kept to
; show the case.)
(query (?repo :share/blocked {:blocked ?blocked :detail ?detail :time ?time})
  (?repo :share/blocked ?blocked
         :share/detail ?detail
         :share/time ?time))

; YAML 544-593.
(query (?repo :share/blocked ?view)
  (?repo :share/blocked {:detail ?detail})
  (?view :html/render
    [:div {:class "local-invite-notice"}
      [:style "…"] ; CSS, YAML 549-588, unchanged
      [:span {:class "local-invite-notice__label"} "sharing unavailable"]
      [:p ?detail]]))

; Human-facing invitation; the machine instructions live only in the copy
; value.
;
; The copy button's `value` is a 20-line prompt with `{name}` and `{link}`
; interpolated into it. PROPOSED: `(str …)` in markup, as in notebook.clj.
; YAML 613-754.
(query (?repo :tonk/agent-invite ?view)
  (?repo :tonk/agent-invite {:name ?name :link ?link})
  (?view :html/render
    [:div
      [:tonk-component
        [:script {:type "tonk/module"} "…"]] ; JS, YAML 618-653, unchanged
      [:tonk-agent-prompt {:link ?link}
        [:div {:class "agent-prompt"}
          [:style "…"] ; CSS, YAML 656-731, unchanged
          [:div {:data-agent-mode "unsupported" :hidden true}
            [:p {:class "agent-prompt__note"}
              "this tool link is no longer supported. reload tonk, then create a new link and use "
              [:code "tonk join"] "."]
            [:button {:class "agent-prompt__new"
                      :onclick (:action :tonk/new-agent-invite {:time .timeStamp :fresh "new"})}
              "new link"]]
          [:div {:data-agent-mode "scoped" :hidden true}
            [:p "copy the prompt and give it to your tool. then tell it what you want to build."]
            [:p {:class "agent-prompt__note"}
              "anyone with this link can read and change this space until it expires or you revoke it. keep it private. you can close tonk after copying."]
            [:div {:class "agent-prompt__action"}
              [:wa-copy-button
                {:class "agent-prompt__copy" :copy-label "copy prompt"
                 :success-label "prompt copied" :error-label "could not copy"
                 :value (str "You're helping build the \"" ?name "\" Tonk space.\n\n"
                             "Connect to the exact space this prompt came from:\n\n"
                             "  npx --yes @tonk/cli join '" ?link "'\n\n"
                             "…")} ; the rest of the prompt, YAML 746-750, unchanged
                [:span {:slot "copy-icon" :aria-hidden "true"} "copy prompt"]
                [:span {:slot "success-icon" :aria-hidden "true"} "prompt copied"]
                [:span {:slot "error-icon" :aria-hidden "true"} "could not copy"]]]]]]]))

; Connection receipt, written only after the CLI has pulled this space. A
; durable acknowledgement, deliberately not an online/heartbeat signal.
;
; Confirmation that an agent CLI pulled this space and sent a reply.
;   status: Human-readable acknowledgement of a completed agent connection.
; YAML 756-764.
(claim (entity :agent-connection/status text)
  {:the :xyz.tonk.agent-connection/status :cardinality :one})

; Receipts are durable access-management data. Connection feedback belongs
; to the initiating session's FAB, never to the shared space's rendered
; content.
;
; One `view!:` with two facets: `directory` (every receipt, each through
; its `ui`) and `ui`. YAML 765-779.
(query (?receipt :tonk/agent-connection ?view)
  (?receipt :agent-connection/status _)
  (?view :html/render
    [:p {:data-this ?receipt}
      "agent setup confirmed — this confirms a completed sync, not whether the agent is online."]))

(query (:tonk/agent-connection :tonk/agent-connection-directory ?view)
  (?receipt :tonk/agent-connection {:html/render ?item})
  (?view :html/render
    [:div {:class "agent-connection-receipts" :aria-label "Agent connection receipts"}
      ... ?item]))

; A space member, as seen in the "shared with" roster. Reads the
; `Membership` + `MemberRole` facts the worker records on the content
; branch. `member` is the member account's DID entity; `role` is
; `tonk:founder` for the creator or `tonk:member` for invite claimers.
; Declaring both attributes makes an instance resolve only once its role is
; stamped.
;
; A member of a space — an account on the roster. YAML 781-802.

; The member account's DID (the `member` of the Membership).
(claim (entity :membership/member entity)
  {:the :xyz.tonk.membership/member :cardinality :one})

; The member's role: tonk:founder (creator) or tonk:member (joiner).
;
; Two known values, but the source types it `entity` (the values are
; entities `tonk:founder`, `tonk:member`), so not a listed set.
(claim (entity :membership/role entity)
  {:the :xyz.tonk.membership/role :cardinality :one})

; The member's self-asserted display name for this space.
(claim (entity :membership/name text)
  {:the :xyz.tonk.membership/name :cardinality :one})

(query (?membership :tonk/member {:member ?member :role ?role :name ?name})
  (?membership :membership/member ?member
               :membership/role ?role
               :membership/name ?name))

; When an invitation was minted. ENTITY: the invitation, the same entity
; its `xyz.tonk.invitation-execution/kind` rides on. Kept apart from that
; record so invitations minted before mint times were recorded still read;
; they have no row here.
;
; When an invitation to this space was minted.
;   minted-at: Unix milliseconds at mint. A space's links list oldest
;   first [...].
;
; A one-field concept kept apart "so invitations minted before mint times
; were recorded still read": the partial-concept workaround for an
; optional field. Here the claim is all of it; a reader takes it with
; `(option …)`. YAML 804-816.
(claim (entity :invitation/minted-at natural:64)
  {:the :xyz.tonk.invitation-execution/minted-at :cardinality :one})

; Where an invitation that replaced another lists. ENTITY: the invitation.
; A reset default passlink takes the place of the one it replaced, so it
; stays its space's default.
;
; Where an invitation that replaced another lists among its space's links.
;   listed-at: Unix milliseconds: the place (listed-at, else minted-at) of
;   the link this one replaced. A list orders by it before minted-at.
; YAML 818-830.
(claim (entity :invitation/listed-at natural:64)
  {:the :xyz.tonk.invitation-execution/listed-at :cardinality :one})

; A single roster row — the default view for `model: tonk:member` [...].
;
; Removing a member. Acts on the space it fires in. The worker's handler
; does the chain work [...].
;
; The field is a named attribute rather than an inline one so the
; palette's rule below can conclude it. The descriptor is the same, so the
; command's identity is unchanged.
;
; The DID of the member to remove. (`role: :object`.)
; Remove a member from this space. (`action: ["expel", "remove member"]`.)
;
; DOES NOT FIT: palette metadata (`action:` words, `role:`) on a command
; and its field, as in notebook.clj. Source:
;   attribute!: &expel-member/member
;     the: xyz.tonk.command.expel-member/member
;     as: entity
;     role: :object
;   command!: &member/expel
;     action: ["expel", "remove member"]
;     with:
;       member: expel-member/member
; YAML 832-864.
(claim ([:action] :member/expel {:member entity})
  {:the :xyz.tonk.command/expel-member :in :control :cardinality :many})

; YAML 866-879.
(query (?membership :tonk/member ?view)
  (?membership :tonk/member {:member ?member :role ?role :name ?name})
  (?view :html/render
    [:div {:class "roster__row" :data-role ?role}
      [:span {:class "roster__identity"}
        [:span {:class "roster__name"} ?name]
        [:span {:class "roster__did" :title ?member} [:bdi ?member]]]
      [:span {:class "roster__role" :data-role ?role} ?role]]))

; The roster — every `tonk:member` instance rendered as a row. Mounted in
; the invite panel via `<tonk-display model=tonk:member>`.
;
; DOES NOT FIT: `model={dom.host/model}`, as in prose-editor.clj; written
; out as `:tonk/member`. YAML 881-1000.
(query (:tonk/member :tonk/member-directory ?view)
  (?membership :tonk/member {:html/render ?row})
  (?view :html/render
    [:div {:class "roster"}
      [:style "…"] ; CSS, YAML 886-997, unchanged
      ... ?row]))

; NOTE: the FAB's pause affordance is no longer a space-side view. [...]
; YAML 1002-1006.

; A transplant scar: this space adopted its history from another subject,
; re-rooted under a fresh key. Written by `tonk space transplant` in the
; first commit minted under the new subject, so the record sits at the
; origin boundary and the seam stays queryable. `origin` is the old
; subject's DID entity [...].
;
; A record of this space adopting its history from another subject.
; YAML 1008-1029.

; The subject DID the history was adopted from.
(claim (entity :transplant/origin entity)
  {:the :xyz.tonk.transplant/origin :cardinality :one})
; The origin's last published head record, byte-exact. [...]
(claim (entity :transplant/revision bytes)
  {:the :xyz.tonk.transplant/revision :cardinality :one})
; The tree root the transplant adopted.
(claim (entity :transplant/tree text)
  {:the :xyz.tonk.transplant/tree :cardinality :one})

(query (?subject :tonk/transplant {:origin ?origin :revision ?revision :tree ?tree})
  (?subject :transplant/origin ?origin
            :transplant/revision ?revision
            :transplant/tree ?tree))

; The repository's own name, stored in its content branch so the repo is
; self-describing [...]. The banner reads it via `<tonk-display
; model=tonk:repository entity={subject}>`; `tonk/rename-repository` edits
; it. The concept is pinned to `tonk:repository` so the display can resolve
; its view, but its *instances* are keyed by the replica's `subject` DID.
; The banner falls back to "Untitled" when unset.
;
; A shared repository which is the subject of a tonk/replica.
; YAML 1031-1059.

; The repository's display name. Seeded at creation [...].
(claim (entity :repo/name text)
  {:the :xyz.tonk.repo/name :cardinality :one})

; A short description written by the space owner. (`maybe:` in the source.)
(claim (entity :repo/description text)
  {:the :xyz.tonk.repo/description :cardinality :one})

(query (?subject :tonk/repository {:name ?name :description ?description})
  (?subject :repo/name ?name
            :repo/description (option ?description)))

; Agent working context carried by the repository itself. Keyed by the same
; stable repository subject DID as `tonk/repository`.
;
; Markdown working context for agents using this repository. Keep durable
; concepts, workflows, decisions, and recurring pitfalls here; omit
; credentials, invite links, transient status, and one-off completions.
;
; AGENTS.md context attached to the repository subject DID. (One-field
; concept `tonk/agents` over this attribute: the claim.) YAML 1061-1075.
(claim (entity :repo/agents text)
  {:the :xyz.tonk.repo/agents :cardinality :one})

; Agent spaces. What kind of space a repository is, when it is a special
; one. Keyed by the repository's subject DID [...]. An entity label rather
; than a boolean [...]: a typo cannot silently read as a different kind,
; and a second kind needs no new attribute.
;
; A space that is an agent's identity.
;   kind: What kind of space this is — `case:agent` for an agent space.
;
; The source makes this an open entity, not the set `[:agent]`, so that a
; second kind needs no new attribute; a listed set would close it. One-field
; concept: the claim. YAML 1077-1098.
(claim (entity :repo/kind entity)
  {:the :xyz.tonk.repo/kind :cardinality :one})

; Which LLM provider's apps an agent space is for (`claude`, `chatgpt`), on
; the same subject DID as the mark.
;   provider: The provider, `claude` or `chatgpt`.
; Text in the source. One-field concept: the claim. YAML 1100-1112.
(claim (entity :agent-space/provider text)
  {:the :xyz.tonk.agent-space/provider :cardinality :one})

; One session of an agent: the authorization one session key holds to act
; for the agent space, and what a session list renders.
;
; The same shape as `account/device-link`, for the same reasons: `this` IS
; THE DELEGATION [...]. The powerline never expires [...].
;
; The attributes are `xyz.tonk.agent-session/*` rather than reusing
; `xyz.tonk.device/*`: a concept's identity is the attributes it reads, so
; sharing them would make every session row a device link and every device
; link a session.
;
; (That reason is gone here: a relation is told apart by its name. The
; attributes stay distinct because they are stored.)
;
; One session key's authorization to act for this agent. YAML 1114-1171.

; When the session was minted, unix seconds. [...]
(claim (entity :agent-session/created-at natural:64)
  {:the :xyz.tonk.agent-session/created-at :cardinality :one})
; Human label for the session — the client it was minted for, e.g.
; "Claude". Kept here so a list renders offline.
(claim (entity :agent-session/title text)
  {:the :xyz.tonk.agent-session/title :cardinality :one})
; Why the delegation exists — `case:agent-session`. An entity label rather
; than text [...].
(claim (entity :agent-session/reason entity)
  {:the :xyz.tonk.agent-session/reason :cardinality :one})

(query (?delegation :agent/session {:created-at ?created-at :title ?title :reason ?reason})
  (?delegation :agent-session/created-at ?created-at
               :agent-session/title ?title
               :agent-session/reason ?reason))

; Rename the current repository. The editable banner input dispatches this
; on commit (blur/enter); `name` reads the input's value and `subject`
; reads the repository identity stamped on the banner so the rule below
; knows which repository to rename.
;
; How the banner input's commit fills the rename. `subject` stays a
; `data-*` read rather than `{this}` [...]. (`event!:
; &on/repository-rename`: type "change", subject
; `.currentTarget.dataset.subject`, name `.currentTarget.value`. Inline
; below; here the subject is the query's own `?subject`, so the `data-*`
; read is not needed.) YAML 1173-1180.
;
; Named attributes for the same reason as `member/expel`'s: the palette's
; arguments below point at them.
;   subject: The repository being renamed. name: The new name.
;
; DOES NOT FIT: palette metadata, as for `member/expel`: the two named
; attributes exist so `intent/reading` rules (below) can conclude each
; field alone. YAML 1182-1200.
(claim ([:action] :tonk/rename-repository {:subject entity :name text})
  {:the :xyz.tonk.rename-repository :in :control :cardinality :many})

; Apply the rename: assert the new `tonk/repository` name against the
; repository entity named by the command's `subject`. Binding `subject` to
; `?this` makes the command's subject DID the head's entity directly, so
; the (cardinality-one) name overwrites in place on that repository.
;
; Renames the repository from a rename-repository command.
;
; The source's head is the whole `tonk/repository` concept, whose `name`
; is the only required field; the rule writes one. YAML 1202-1209.
(assert (?subject :repo/name ?name)
  (:action :tonk/rename-repository {:subject ?subject :name ?name}))

; The repository-name banner: a borderless text input that looks like
; plain title text until focused. It shows the current `{name}` and carries
; the repository's identity on `data-subject` so the command can read it.
; [...] a repo whose name fact has not landed yet resolves no model, and the
; mount's `slot="no-model"` renders "Untitled" until it does.
;
; `tonk:repository` has three HTML views in the source: `ui` (this),
; `label` and `title` (below). Three relations here. YAML 1211-1229.
(query (?subject :tonk/repository ?view)
  (?subject :repo/name ?name)
  (?view :html/render
    [:inline-editable
      {:class "workspace__title-input"
       :value ?name
       :data-subject ?subject
       :onchange (:action :tonk/rename-repository {:subject ?subject
                                                   :name .currentTarget.value})
       :aria-label "Space name"}]))

; SELF-IDENTITY CHIP
;
; The signed-in member's own identity for this space. Resolves against the
; `state:self` overlay the worker stamps on this space branch [...]. `did`
; feeds the sigil; `name` is the editable display name. YAML 1231-1261.

; The self profile DID (feeds the sigil glyph).
(claim (entity :identity/did entity)
  {:the :xyz.tonk.identity/did :cardinality :one})
; The self display name shown (and edited) in the chip.
(claim (entity :identity/name text)
  {:the :xyz.tonk.identity/name :cardinality :one})

(query (?self :tonk/identity {:did ?did :name ?name})
  (?self :identity/did ?did
         :identity/name ?name))

; Rename the signed-in member (set their display name). The editable chip
; input dispatches this on commit (blur/Enter). No rule: a typed-Rust
; handler in tonk-worker reacts (it must reach the profile meta branch).
; [...] Separate attribute namespaces do that now.
;
; Rename the signed-in member (set their display name).
;   name: The new name, read from the editable's value on commit.
; YAML 1263-1281.
(claim ([:action] :profile/rename {:name text})
  {:the :xyz.tonk.command/profile-rename :in :control :cardinality :many})

; The repository's name, as two extra facets of `tonk:repository`'s
; dictionary. `label` — plain, non-editable text [...]. `title` — the
; browser tab's title [...]. Distinct facets, so the editable banner, the
; plain text, and the title never collide under the default `ui`
; resolution.
;
; Two more HTML views of `tonk:repository`, each a relation. `label` is
; plain text: its render value is a string, not markup. YAML 1271-1293.
(query (?subject :tonk/repository-label ?view)
  (?subject :repo/name ?name)
  (?view :html/render ?name))

(query (?subject :tonk/repository-title ?view)
  (?subject :repo/name ?name)
  (?view :html/render [:tab-title {:text (str ?name " — Tonk")}]))

; An inspector tile body — renders <tonk-inspector source="…">.
;   source: Space name to inspect (passed through as the source attribute).
; YAML 1295-1302.
(claim (entity :inspector/source text)
  {:the :xyz.tonk.inspector/source :cardinality :one})

; The imperative escape hatch: `<tonk-portal>` writes an author-supplied
; HTML document into a sandboxed iframe, for work the declarative template
; stack can't express (canvas, WebGL, widgets). The `content` is
; first-class dialog data, fetched by a nested `<tonk-display model=portal>`
; like any other concept.
;
; Imperative HTML rendered in an isolated iframe.
;   content: HTML document written into the portal iframe. YAML 1304-1315.
(claim (entity :portal/content text)
  {:the :xyz.tonk.portal/content :cardinality :one})

; One view per concept, keyed by `model`. Each nested `<tonk-display>`
; passes only `model=…` (and `entity=…`); with no `view` attribute it
; resolves the view whose `model` matches. [...]
;
; `inspector` and `portal` are one-field concepts: the claim, and views
; under the concept's name. YAML 1317-1333.
(query (?tile :inspector ?view)
  (?tile :inspector/source ?source)
  (?view :html/render [:tonk-inspector {:source ?source}]))

; The `directory` facet of `inspector`: a single element, no instances read.
; Its subject is the constant naming the model (PROPOSED). YAML 1330-1333.
(query (:inspector :inspector/directory ?view)
  (?view :html/render [:tonk-inspector]))

; The canonical bridge from the `portal` concept to the `<tonk-portal>`
; element. `html:` forces the binding through setAttribute so
; `attributeChangedCallback` fires. Users never write this; nesting a
; `<tonk-display model=portal>` over a portal entity resolves it by model
; and renders it. YAML 1335-1345.
(query (?portal :portal ?view)
  (?portal :portal/content ?content)
  (?view :html/render [:tonk-portal {:html/content ?content}]))

; An author-defined custom element carried as branch data.
;
; `element!: &tally-widget` publishes `id:tally-widget` pointing at the
; entity the assertion derives, and the browser resolves a tag through that
; name the moment it first meets the tag in the DOM. [...]
;
; The entity is DERIVED, so it is a digest of the whole body, methods
; included. An element is a value [...]. The tag is the mutable part — a
; name pointing at whichever value it currently means.
;
; That bears on DERIVATION, not on editing. [...] Editing in place is
; untouched: name the entity and assert only the key you are changing.
;
; The tag itself is deliberately NOT a field. It lives in the anchor [...].
;
; `method` is a keyed dictionary, the same construct as a view's `show`.
;
; `description` is the only field a body must set. Both dictionaries below
; are keyed collections, which are zero-or-more [...].
;
; A custom element definition carried as branch data. YAML 1347-1543.
;
; The source's own note on what this costs: "a GENERIC concept query binds
; every field the concept declares, and a keyed collection with no entries
; binds nothing — so `tonk query element` answers only for an element that
; declares ALL FOUR, which almost none do." Here there is no `element`
; concept to query; each claim is read on its own, and a query that wants
; them together reads the dictionaries with `(option …)`. That is the fix
; the comment says needs "a dialog-query change rather than a schema one".

; What this element is for, in the author's own words [...]. It is an
; ordinary field, but it does reach the entity digest along with the
; methods [...].
(claim (entity :element/description text)
  {:the :xyz.tonk.element/description :cardinality :one})

; The element's methods, keyed by name, each a JS arrow-function expression
; taking the element as its first argument. Four keys are dispatched by the
; DOM lifecycle [...]. Two more cover a definition being REPLACED while
; instances are live [...]. The reserved `define` key is the escape hatch
; [...]. There is no `observedAttributes` to declare. [...]
;
; PROPOSED: a keyed dictionary type `{symbol text}`, `:the` naming the
; family `xyz.tonk.element.method/<key>`. The source spells the type
; `{[symbol]: text}`.
(claim (entity :element/method {symbol text})
  {:the :xyz.tonk.element.method :cardinality :one})

; Property reads, keyed by property name, each `(self) => …`. [...]
(claim (entity :element/getter {symbol text})
  {:the :xyz.tonk.element.getter :cardinality :one})

; Property writes, keyed by property name, each `(self, next) => …`. [...]
(claim (entity :element/setter {symbol text})
  {:the :xyz.tonk.element.setter :cardinality :one})

; Default values for the element's attributes, keyed by attribute name.
; [...] This is NOT `observedAttributes`, and it narrows nothing. [...]
(claim (entity :element/attribute {symbol text})
  {:the :xyz.tonk.element.attribute :cardinality :one})

; What `tonk query element` would want, with every dictionary optional, so
; an element with only a description still answers. NOT IN SOURCE as a
; form (the source's concept is the four required dictionaries).
(query (?element :element {:description ?description
                           :method ?method :getter ?getter
                           :setter ?setter :attribute ?attribute})
  (?element :element/description ?description
            :element/method (option ?method)
            :element/getter (option ?getter)
            :element/setter (option ?setter)
            :element/attribute (option ?attribute)))

; The older shape: one anonymous JS module that calls
; `customElements.define` itself. Superseded by `element` for new work but
; still fully supported [...].
;
; A JS module defining web components for the branch's views.
;   module: JS module source. Runs once per realm; guard definitions with
;   `customElements.get(name) ||` [...]. YAML 1545-1559.
(claim (entity :component/module text)
  {:the :xyz.tonk.component/module :cardinality :one})

; The bridge from the `component` concept to the `<tonk-component>` loader
; element. The single-entity view loads one module; the directory view is
; what templates mount (a hidden `<tonk-display model=component />` in
; their shell view) to load every component asserted on the branch.
; YAML 1561-1573.
(query (?component :component ?view)
  (?component :component/module ?module)
  (?view :html/render [:tonk-component {:module ?module}]))

(query (:component :component/directory ?view)
  (?component :component/module ?module)
  (?loader :html/render [:tonk-component {:subject ?component :module ?module}])
  (?view :html/render [:div {:class "component-loader" :hidden true} ... ?loader]))

; Database session information. Pinned `concept:session`, anchored
; `db/session:` (the anchor's trailing colon is in the source).
; YAML 1575-1594.

; Profile entity (as did:key) representing persistent identity on this
; device. (Also claimed by version-control.clj.)
(claim (entity :dialog.session/profile entity)
  {:the :dialog.session/profile :cardinality :one})
; Operator entity (as did:key) representing an identifier used in this
; session to query and commit.
(claim (entity :dialog.session/operator entity)
  {:the :dialog.session/operator :cardinality :one})
; Active branch(es) in this session. Can be multiple when overlays are used.
(claim (entity :dialog.session/branch entity)
  {:the :dialog.session/branch :cardinality :many})

(query (?session :db/session {:profile ?profile :operator ?operator :branch ?branch})
  (?session :dialog.session/profile ?profile
            :dialog.session/operator ?operator
            :dialog.session/branch ?branch))

; A branch on some replica (see `tonk:replica`). Individual replicas can
; create same-named branches that sit at different revisions, which is why
; a branch is unique per replica rather than per repository.
; Pinned `concept:branch`. YAML 1596-1622.

; The branch name. (Also claimed by version-control.clj.)
(claim (entity :dialog.branch/name text)
  {:the :dialog.branch/name :cardinality :one})
; The replica this branch belongs to.
(claim (entity :dialog.branch/replica entity)
  {:the :dialog.branch/replica :cardinality :one})
; The tree root of this branch.
(claim (entity :dialog.branch/tree entity)
  {:the :dialog.branch/tree :cardinality :one})
; The current revision entity of this branch. (Also meta.clj and
; version-control.clj.)
(claim (entity :dialog.branch/revision entity)
  {:the :dialog.branch/revision :cardinality :one})
; Causal depth (Lamport edition) of the current revision.
(claim (entity :dialog.branch/edition natural)
  {:the :dialog.branch/edition :cardinality :one})

(query (?branch :db/branch {:name ?name :replica ?replica :tree ?tree
                            :revision ?revision :edition ?edition})
  (?branch :dialog.branch/name ?name
           :dialog.branch/replica ?replica
           :dialog.branch/tree ?tree
           :dialog.branch/revision ?revision
           :dialog.branch/edition ?edition))

; A space (replica) the profile has access to. These records live on the
; profile repository's main branch — one per repository this device has
; joined or created. The Tonk Hub at `/` queries them on the profile main
; branch (`with="main@profile:tonk"`) so the user can pick which space to
; open.
;
; A repository this profile can open, by its local name. YAML 1624-1646.

; Local name of the space, used in its `/space/{name}` URL.
(claim (entity :replica/name text)
  {:the :xyz.tonk.replica/name :cardinality :one})
; The repository's subject DID (stable identity). The same attribute and
; short name meta.clj claims: claimed twice.
(claim (entity :replica/subject entity)
  {:the :xyz.tonk.replica/subject :cardinality :one})
; tonk:repository for a real space, tonk:profile for the profile's own
; self-replica. The Hub view hides the latter in CSS via [data-kind].
(claim (entity :replica/kind entity)
  {:the :xyz.tonk.replica/kind :cardinality :one})

(query (?replica :space {:name ?name :subject ?subject :kind ?kind})
  (?replica :replica/name ?name
            :replica/subject ?subject
            :replica/kind ?kind))

; The space's default content: the blank canvas. The space route mounts
; `<tonk-display entity={replica} model=tonk/space>`, and `tonk/space`
; points at the blank canvas until the space points it at its own root
; model, which takes over the space home.
;
; A `seed/name` command rather than a `name!`. Every upgrade reverts what
; the last install wrote and installs the library again, and a `name!`
; would point the alias back at the canvas each time, over the home the
; space chose. The rule writes the name only while nothing names the
; alias [...]. The command is transient: nothing of it stays but the name
; the rule wrote.
;
; Where a name points until the space points it itself.
;   entity: The entity the name points at until then.
;
; The source puts the NAME in the command's `this:` (`seed/name!: this:
; id:tonk/space`), so the command's entity is the name it seeds. A command
; here has no entity of its own; the name becomes a field, `:name`.
; PROPOSED: a command field for what the source writes as the command's
; `this:`. YAML 1648-1666.
(claim ([:action] :seed/name {:name entity :entity entity})
  {:the :xyz.tonk/seed-name :in :control :cardinality :many})

; A name the library ships applies until the space points the name itself.
; YAML 1668-1679.
(assert (?name :name/entity ?entity)
  (:action :seed/name {:name ?name :entity ?entity})
  (unless (?name :name/entity _)))

; The seed: `id:tonk/space` points at `tonk:blank` until the space says
; otherwise. `tonk:blank` was the blank canvas's CONCEPT; the name points
; at a model. Here the model is the relation `:blank`, so the name points at
; a relation name (PROPOSED: relation names as values, as in
; version-control.clj). YAML 1681-1683.
(assert (:action :seed/name {:name id:tonk/space :entity :blank}))

; Replica of the shared repositiory on this device. It is unique per device
; and can be used to associate device specific metadata about the
; repository. YAML 1685-1707.

; The repository subject (as did:key) representing it's unique identifier.
; (`dialog.replica/subject`, claimed above for `blank`.)

; Profile entity (as did:key) representing persistent identity on this
; device.
(claim (entity :dialog.replica/peer entity)
  {:the :dialog.replica/peer :cardinality :one})

(query (?replica :tonk/replica {:subject ?subject :profile ?profile})
  (?replica :dialog.replica/subject ?subject
            :dialog.replica/peer ?profile))

; This device's live sync STATUS — the observation the chip renders. The
; worker stamps it into an overlay on the SPACE branch keyed on the
; well-known singleton `state:here` [...].
;
; This device's live sync status for the space in scope.
;   status: Live observation — sync:idle | sync:pending | sync:offline |
;   sync:local | sync:paused.
;
; Five known values, typed `entity` in the source (`sync:idle` …); kept an
; entity, not `[:idle :pending …]`, since the worker writes those
; entities. One-field concept: the claim. YAML 1709-1718.
(claim (entity :sync/status entity)
  {:the :xyz.tonk.sync/status :cardinality :one})

; SITE — a tab's location and what it renders.
;
; `tonk:site` is the per-tab entity (a `site:<uuid>` minted by the host).
; The service worker stamps the tab's location + matched route on it; the
; rendering shell reads them from it. Multiple tabs coexist as distinct
; site entities in the same branch overlay, isolated by entity URI.
;
; A tab's location and the route concept it renders. YAML 1720-1781.
;
; Every route model in every library declares two or three of these site
; attributes again (`repo`, `branch`, `entity`, with descriptions). Here
; they are claimed once, and route models read them.

; Currently active path on this site.
(claim (entity :site/path text)
  {:the :xyz.tonk.site/path :cardinality :one})
; Currently active anchor (URL hash) on this site.
(claim (entity :site/anchor text)
  {:the :xyz.tonk.site/anchor :cardinality :one})
; The space (repository name) on this site.
(claim (entity :site/space text)
  {:the :xyz.tonk.site/space :cardinality :one})
; The active branch name on this site (defaults to "main").
(claim (entity :site/branch text)
  {:the :xyz.tonk.site/branch :cardinality :one})
; Currently active replica on this site.
(claim (entity :site/replica entity)
  {:the :xyz.tonk.site/replica :cardinality :one})
; The same branch as an entity, so a view can walk from where the tab is
; to what that branch follows. [...]
(claim (entity :site/branch-entity entity)
  {:the :xyz.tonk.site/branch-entity :cardinality :one})
; The branch the profile is on, whichever repository this tab is on: what
; reaches the profile as `{profile-branch}@profile:tonk`.
(claim (entity :site/profile-branch text)
  {:the :xyz.tonk.site/profile-branch :cardinality :one})
; Matched route of this site.
(claim (entity :site/route entity)
  {:the :xyz.tonk.site/route :cardinality :one})
; Matched route's concept (the model the shell mounts).
;
; PROPOSED: its value is a relation name (`:notebook/route`), as
; `:route/concept` below.
(claim (entity :site/concept keyword)
  {:the :xyz.tonk.site/concept :cardinality :one})
; The text selected in the tab's page, as the page reports it through
; `site/select`. Absent when nothing is selected. (`maybe:`.)
(claim (entity :site/selection text)
  {:the :xyz.tonk.site/selection :cardinality :one})

; Not declared by `site` in the source but stamped by the worker and read
; by route models in every library (guide-routes.md, "Params on the
; site"): the repository, the captured `entity`, `model` and `view`
; params. Each route model in the source declares them; here once.
; NOT IN SOURCE as core declarations.
(claim (entity :site/repo text)
  {:the :xyz.tonk.site/repo :cardinality :one})
(claim (entity :site/entity entity)
  {:the :xyz.tonk.site/entity :cardinality :one})
(claim (entity :site/model text)
  {:the :xyz.tonk.site/model :cardinality :one})
(claim (entity :site/view text)
  {:the :xyz.tonk.site/view :cardinality :one})

(query (?site :site {:path ?path :anchor ?anchor :space ?space :branch ?branch
                     :replica ?replica :branch-entity ?branch-entity
                     :profile-branch ?profile-branch :route ?route
                     :concept ?concept :selection ?selection})
  (?site :site/path ?path
         :site/anchor ?anchor
         :site/space ?space
         :site/branch ?branch
         :site/replica ?replica
         :site/branch-entity ?branch-entity
         :site/profile-branch ?profile-branch
         :site/route ?route
         :site/concept ?concept
         :site/selection (option ?selection)))

; What the page in a tab has selected. The page (`bootstrap.js` in every
; guest) reports it as it settles; the handler records it on the tab's
; site as `selection`, in the session overlay [...]. An empty `text`
; clears it.
;
; Report what the page in a tab has selected. Pinned `tonk:site-select`.
;   site: The tab's site entity (`window.tonk.context.site`).
;   text: The selected text; empty when the selection was cleared.
;   time: When it changed, so reporting the same selection again re-fires.
; YAML 1783-1802.
(claim ([:action] :site/select {:site entity :text text :time float:64})
  {:the :xyz.tonk.command/site-select :in :control :cardinality :many})

; A site renders the route model it matched. The shell mounts a fixed
; `<tonk-display entity=site:… model=tonk:site>`; this view nests into the
; matched `{concept}` on the SAME site entity, so the route model resolves
; on the site and its own view renders. One indirection: site → its
; matched route model.
;
; DOES NOT FIT: the relation to read is the VALUE of `:site/concept`.
; `(?site ?concept {:html/render ?page})` reads a relation named by a
; variable, which the notation does not have. This is the view every page
; of every space goes through. Source:
;   view!:
;     this: tonk:site
;     show:
;       ui: |
;         <tonk-display entity={this} model={concept} />
; YAML 1804-1812.

; ROUTING — routes are models picked by the SW per tab.
;
; A `route!` maps a path pattern to a route MODEL. [...]
;
; Route models are distinct PINNED concepts (`tonk:space/route`, …). Two
; routes with the same field shape stay distinct by their pinned `this`, so
; their views never collide — `model` discriminates.
;
; (In this notation route models are relations, distinct by name.)

; The durable route table the SW reads to build its matchit router: a path
; pattern → the route model to render. `route!` instances populate it.
;
; A route — maps a path pattern to the model the SW mounts.
;   path: The axum/matchit path pattern.
;   concept: The route model to render when this path matches.
; YAML 1830-1848.
(claim (entity :route/path text)
  {:the :xyz.tonk.route/path :cardinality :one})

; PROPOSED: a claim whose value is a relation name. The source's type is
; `entity` (a pinned concept); there is no concept entity here, so the
; type is written `keyword`, a type the sketch does not list.
(claim (entity :route/concept keyword)
  {:the :xyz.tonk.route/concept :cardinality :one})

(query (?route :route {:path ?path :concept ?concept})
  (?route :route/path ?path
          :route/concept ?concept))

; The routes this library ships are `seed/route` commands, not routes. The
; rule writes a route for each one whose path no route claims yet, and
; nothing of the command stays. An upgrade reverts everything the previous
; install wrote [...].
;
; A route this library ships, unless a route already claims its path.
;   path: The axum/matchit path pattern.
;   concept: The route model to render at the path. YAML 1850-1862.
(claim ([:action] :seed/route {:path text :concept keyword})
  {:the :xyz.tonk/seed-route :in :control :cardinality :many})

; A route the library ships applies where no route claims its path.
;
; The source's route takes the command's own entity (`this: ?this`); here
; it is derived from the command's record. YAML 1864-1876.
(assert (?route :route/path ?path :route/concept ?concept)
  (:action :seed/route {:path ?path :concept ?concept})
  (unless (?other :route/path ?path))
  ({:path ?path :concept ?concept} entity/from ?route))

; A seed that EXISTS and where its bytes came from — global, durable, and
; silent about whether anything installed it. The entity is the content
; hash of the bytes, so two devices fetching the same library converge on
; one entity without coordinating.
;
; `seed/install` below adds the install-specific fields on this same
; entity. Keeping them apart means a fetched-but-uninstalled seed can never
; look half-installed, and the version never has an absent case a reader
; has to interpret.
;
; A seed that exists, and where its bytes came from. YAML 1878-1905.

; Where these bytes were fetched from. [...]
(claim (entity :seed/source text)
  {:the :xyz.tonk.seed/source :cardinality :one})
; The installed seed this one would supersede — the backlink [...].
(claim (entity :seed/replaces entity)
  {:the :xyz.tonk.seed/replaces :cardinality :one})

(query (?seed :seed/available {:source ?source :replaces ?replaces})
  (?seed :seed/source ?source
         :seed/replaces ?replaces))

; The seed a space is RUNNING — the install-specific half, asserted on the
; same entity as `seed/available`. [...]
;
; The seed a space is running, installed in a commit that holds its whole
; library. YAML 1907-1940.

; The seed this one replaced, or `seed:none` on a first install — present
; on every seed rather than absent on the first, so the chain reads
; uniformly. (Declared twice in the source, here and in `seed/installed`,
; with the same description.)
(claim (entity :seed/prior entity)
  {:the :xyz.tonk.seed/prior :cardinality :one})
; The version of the commit that installed this seed, which holds every
; claim of its library.
(claim (entity :seed/install-version text)
  {:the :xyz.tonk.seed/install-version :cardinality :one})

(query (?seed :seed/install {:prior ?prior :version ?version})
  (?seed :seed/prior ?prior
         :seed/install-version ?version))

; How releases before complete installs recorded the seed a space runs. An
; upgrade still reads it [...].
;
; The seed a space is running — what an upgrade withdraws.
;   version: The version of the commit that installed this seed. A version,
;   not a revision [...]. YAML 1942-1968.
(claim (entity :seed/version text)
  {:the :xyz.tonk.seed/version :cardinality :one})

(query (?seed :seed/installed {:prior ?prior :version ?version})
  (?seed :seed/prior ?prior
         :seed/version ?version))

; Route models and their views.
;
; Every route view in core passes `with="{branch}@{repo}"` to a nested
; display (DOES NOT FIT, as in version-control.clj; 5 occurrences in this
; section), and four of the five name the model by a variable or by a
; name's target (DOES NOT FIT, each below).

; The space's default page — a bare `/space/{name}/`. Picks the tab's
; `replica` off the site entity and renders a view of it (the binder, by
; default). YAML 1970-1991.
(query (?site :space/route {:replica ?replica :repo ?repo :branch ?branch})
  (?site :site/replica ?replica
         :site/repo ?repo
         :site/branch ?branch))

; `with=` here, like every other route view [...].
;
; DOES NOT FIT: `model=tonk/space` is a NAME (`id:tonk/space`) whose target
; is the model to render (the blank canvas until the space re-points it).
; The relation read is the value of `(id:tonk/space :name/entity ?model)`:
; a relation chosen by data, as for `site`. Source:
;   <tonk-display with="{branch}@{repo}" entity={replica} model=tonk/space />
; YAML 1993-1997.

; The workspace shell — the declarative two-portal composition the space
; route resolves to. It renders OUTER-side [...]. The shell owns the page
; layout and mounts the CONTENT portal [...].
;
; Two-portal workspace shell — content portal plus FAB overlay.
; YAML 1999-2030.
(query (?site :workspace/shell {:space ?space :branch ?branch :replica ?replica :repo ?repo})
  (?site :site/space ?space
         :site/branch ?branch
         :site/replica ?replica
         :site/repo ?repo))

; The shell mounts the space's content via the `tonk/space` alias on the
; active replica, which resolves to `tonk:blank` until something re-points
; it. [...]
;
; DOES NOT FIT: `model=tonk/space`, as above; and `with=`. The markup
; around it is written; the nested display cannot be. Source:
;   <tonk-display entity={replica} model=tonk/space with="{branch}@{repo}" />
; YAML 2032-2045.
(query (?site :workspace/shell ?view)
  (?site :workspace/shell {:replica ?replica})
  (?view :html/render
    [:div {:class "workspace-shell"
           :style "display:flex; flex-direction:column; min-height:100dvh;"}
      [:div {:class "display-view-slot"}
        "…"]])) ; DOES NOT FIT: the tonk/space display, above

; The directory page — `/space/{name}/{model}`. The `{model}` path param is
; stamped on the site entity and picked here; the view mounts a directory
; `<tonk-display model={model}>`. [...]
;
; A model directory page (`/space/{name}/{model}`). YAML 2047-2068.
(query (?site :directory/route {:model ?model :repo ?repo :branch ?branch})
  (?site :site/model ?model
         :site/repo ?repo
         :site/branch ?branch))

; DOES NOT FIT: `<tonk-display with="{branch}@{repo}" model={model} />`.
; The relation to show is named by TEXT from the URL. This is the generic
; `/<model>` page: no form of a query reads a relation named at run time.
; YAML 2070-2075.

; The artifact page — `/space/{name}/{entity}@{model}`. Binds a concrete
; entity to a model: the view renders that one instance.
; YAML 2077-2102.
(query (?site :artifact/route {:entity ?entity :model ?model :repo ?repo :branch ?branch})
  (?site :site/entity ?entity
         :site/model ?model
         :site/repo ?repo
         :site/branch ?branch))

; DOES NOT FIT: `<tonk-display with="{branch}@{repo}" entity={entity}
; model={model} />`, as for the directory page. YAML 2104-2108.

; The ad-hoc page — `/space/{name}/{entity}@{model}!{view}`. As the
; artifact page, but with an explicit `view` chosen for the entity rather
; than the model's default.
; YAML 2110-2138.
(query (?site :adhoc/route {:entity ?entity :model ?model :view ?view :repo ?repo :branch ?branch})
  (?site :site/entity ?entity
         :site/model ?model
         :site/view ?view
         :site/repo ?repo
         :site/branch ?branch))

; DOES NOT FIT: `<tonk-display … entity={entity} model={model}
; view={view} />`: the relation AND the facet named by text. With facets
; as separate relations (`:x/label`), the facet is part of the relation's
; name, so this is the same misfit twice over. YAML 2140-2144.

; Seeded routes (bootstrap).
;
; The routes every space starts with, shipped as `seed/route` commands: the
; rule above writes each one where no route claims its path. [...]
;
; Commands asserted at install, with no premises. YAML 2146-2175.
(assert [(:action :seed/route {:path "/" :concept :workspace/shell})
         (:action :seed/route {:path "/{*entity}@{*model}!{*view}" :concept :adhoc/route})
         (:action :seed/route {:path "/{*entity}@{*model}" :concept :artifact/route})
         (:action :seed/route {:path "/{*model}" :concept :directory/route})])

; BLOB
;
; Extrinsic metadata for content-addressed blobs. The entity IS the content
; reference (`asset:<base58-hash>`; older ones read `blob:`); its size is
; dialog's `dialog.asset/size` fact.
;
; These are the legacy attributes. Nothing in core writes them any more:
; new assets are described with `asset` (below), and a rule makes every
; asset a blob too [...].
;
; A content-addressed binary blob (image, file, media). YAML 2177-2203.

; MIME type of the blob's content.
(claim (entity :blob/content-type text)
  {:the :xyz.tonk.blob/content-type :cardinality :one})
; Human-readable file name.
(claim (entity :blob/name text)
  {:the :xyz.tonk.blob/name :cardinality :one})

; ASSET
;
; What tonk records about an asset, alongside dialog's own
; `dialog.asset/size`: its media type and file name. [...] two rules join
; the vocabularies: every legacy blob is an asset, and every asset is a
; blob. Nothing is rewritten, views written against either concept see
; every asset [...].
;
; A content-addressed asset (image, file, media) with its media type and
; name. YAML 2205-2232.

; Media type of the asset's content, such as image/png.
(claim (entity :asset/media-type text)
  {:the :tonk.dialog.asset/media-type :cardinality :one})
; Human-readable file name.
(claim (entity :asset/name text)
  {:the :tonk.dialog.asset/name :cardinality :one})

; The source's two rules ("a blob recorded with the legacy attributes is
; an asset", "an asset is a blob, so views that render blobs render it")
; derive each concept's attributes from the other's: mutual recursion
; through stored attributes. Here the join of two vocabularies is two
; definitions under each name, a disjunction, and nothing is derived:
; `:tonk/blob` and `:tonk/asset` are the same union read under two record
; labels. YAML 2234-2247.
(query (?asset :tonk/blob {:content-type ?type :name ?name})
  (?asset :blob/content-type ?type :blob/name ?name))
(query (?asset :tonk/blob {:content-type ?type :name ?name})
  (?asset :asset/media-type ?type :asset/name ?name))

(query (?asset :tonk/asset {:media-type ?type :name ?name})
  (?asset :tonk/blob {:content-type ?type :name ?name}))

; An asset renders the way a blob does: by the rule above it is one.
; (`<tonk-display entity={this} model=tonk:blob>`: a read of the blob view
; on the same entity.) YAML 2249-2253.
(query (?asset :tonk/asset ?view)
  (?asset :tonk/blob {:html/render ?view}))

; BLOB MEDIA VIEW
;
; The standard renderer for `tonk:blob` entities, seeded as ordinary branch
; data so it is overridable: re-assert a view with the same `this:` to
; replace it. [...] The blob route is scoped by the host's `with`
; attribute ("{branch}@{repo}"), forwarded through the `{dom.host/with}`
; binding.
;
; "Overridable: re-assert a view with the same `this:` to replace it." A
; view here is a query; a second `(?asset :tonk/blob ?view)` definition
; does not replace this one, it is a second alternative, and both render.
; Overriding a library's view has no form. See FINDINGS.md "overriding".
;
; DOES NOT FIT: `with={dom.host/with}`, a value the HOST element holds at
; render time (the branch@repo context it was given), not a fact. Written
; as `"…"`. YAML 2255-2387.
(query (?asset :tonk/blob ?view)
  (?asset :tonk/blob {:content-type ?type :name ?name})
  (?view :html/render
    [:div {:subject ?asset}
      [:tonk-component
        [:script {:type "tonk/module"} "…"]] ; JS, YAML 2277-2383, unchanged
      [:tonk-blob-media {:entity ?asset :content-type ?type :name ?name
                         :with "…"}]])) ; DOES NOT FIT: {dom.host/with}

; Elements.
;
; Custom elements carried as branch data. Each replaced a Rust element that
; only ever needed the DOM: a method is a JS function of `self`,
; `connected` and `disconnected` are its lifecycle, and a `getter` or
; `setter` is a property. PROPOSED forms as in prose-editor.clj; JS bodies
; by source line.

; A headless element that names the browser tab. It renders nothing: its
; only job is to push its `text` to the host page, which owns
; `document.title` — a sealed guest cannot set it. Nothing while `hidden`
; [...]. YAML 2383-2403.
(assert
  [(?element :element/description
     "Names the browser tab from its `text` attribute, through the host page."
     :element/method {:push "…"               ; JS, YAML 2392-2398
                      :connected "(self) => self.push()"
                      :attribute-changed "…"}) ; JS, YAML 2401-2403
   (id:tab-title :name/entity ?element)])

; Surfaces the current location as a bubbling `mount` CustomEvent whose
; `detail` is the parsed URL [...] so a view binds a command to it
; (`on:join=tonk:join`) and the handler gets the URL as data. [...] It
; fires once the enclosing display is bound (`data-bound`) [...].
; YAML 2405-2472.
(assert
  [(?element :element/description
     "Dispatches the parsed current location as a bubbling `mount` event."
     :element/method {:location "…"      ; JS, YAML 2419-2435
                      :mount "…"         ; JS, YAML 2436-2439
                      :ready "…"         ; JS, YAML 2440-2441
                      :connected "…"     ; JS, YAML 2442-2461
                      :disconnected "…"}) ; JS, YAML 2462-2467
   (id:page-mount :name/entity ?element)])

; An inline-editable line of text, driven like a native input: its `value`
; property is its text, a double-click makes it editable, Enter commits —
; a blur, which fires `change` when the text changed — and Escape restores
; the text the edit began with [...]. It holds no policy: the commit rides
; on the consuming view's `onchange` binding. YAML 2469-2530.
(assert
  [(?element :element/description
     "A contenteditable line of text with input-like `value` and `change`."
     :element/getter {:value "…"}     ; JS, YAML 2477-2478
     :element/setter {:value "…"}     ; JS, YAML 2480-2483
     :element/method {:connected "…"}) ; JS, YAML 2485-2530
   (id:inline-editable :name/entity ?element)])

; A frame that can be dragged around the viewport. It does not care what it
; holds [...]. It reflects what it knows as attributes — `dragging` while a
; drag is on, `docked` with the edge it rests on, `left`/`top` in pixels
; once placed — and announces `drag-start` and `drag-end` (detail: `left`,
; `top`, `edge`) so a view can persist or react. YAML 2514-2694.
(assert
  [(?element :element/description
     "Drags its contents around the viewport and docks them to an edge."
     :element/attribute {:inset "16" :dead-zone "4" :dock "edges" :handle ""}
     :element/method {:options "…"      ; JS, YAML 2540-2552
                      :handle-of "…"    ; JS, YAML 2553-2559
                      :place "…"        ; JS, YAML 2560-2564
                      :snap "…"         ; JS, YAML 2565-2588
                      :settle "…"       ; JS, YAML 2589-2598
                      :connected "…"    ; JS, YAML 2599-2671
                      :disconnected "…"}) ; JS, YAML 2672-2694
   (id:drag-frame :name/entity ?element)])

; The command palette. [...] the way Ubiquity's Parser 2 did:
;
; - `action:` on a `command!:` — the words that say it (one, or a list),
;   each an `intent/action` fact on the command.
; - `role:` on a command's field — the grammatical slot it fills [...].
; - Rules — what can fill an entity field: a rule concludes the field's
;   attribute on the palette's `intent` (an attribute is a concept with one
;   field). Typed words match those values by the `label` facet of the
;   concept they are rows of. A text field takes what is typed.
;
; The parser is `rust/tonk-lingo`, a port of Ubiquity's Parser 2.
;
; DOES NOT FIT, the whole palette vocabulary, for three reasons that recur
; below:
; 1. `intent/action` facts are asserted ON THE COMMAND, an entity. A
;    command here is a claim of `[:action]`; the notation gives a claim no
;    entity to say things about (no `(:todo/create :intent/action "add")`).
; 2. `role:` is said of a command's FIELD, which here is a member of a
;    record type, not an attribute.
; 3. Palette rules conclude ONE FIELD of a command onto an intent (`assert:
;    install-component/component`), which needs the field to be an
;    attribute of its own; here a command is one record-valued attribute.
; And the parser reads "the `label` facet of the concept they are rows
; of", a relation found by the TYPE of a value: no form.
;
; Words that say a command. Asserted on the command itself.
;   name: A word or phrase the command answers to. `pick: :all`.
; The claim can be written; what it is said OF cannot. YAML 2678-2704.
(claim (entity :intent.action/name text)
  {:the :tonk.dialog.intent.action/name :cardinality :many})

; The command palette's interpretation of what was typed, as session facts.
; The palette makes an `expression` per opening and sends `intent/interpret`
; as the line changes; its handler (the parser) records the expression and
; one `intent` per command the line could mean, in the session overlay.
; Rules derive values for a command's fields onto its intent [...].
;
; Interpret what was typed in the command palette, where it was opened.
; Pinned `tonk:intent-interpret`.
;   expression: The palette opening it belongs to, made by the page.
;   input: Exactly what is typed.
;   site: The tab's site entity.
;   time: When it was typed, so typing the same line again re-fires.
; YAML 2706-2733.
(claim ([:action] :intent/interpret {:expression entity :input text :site entity :time float:64})
  {:the :tonk.dialog/intent-interpret :in :control :cardinality :many})

; One opening of the command palette, as interpreted so far. Session facts.
;
; The source says "session facts" in prose and declares no layer; the port
; follows it. YAML 2735-2754.

; What is typed.
(claim (entity :intent.expression/input text)
  {:the :tonk.dialog.intent.expression/input :cardinality :one})
; The tab's site, where the palette was opened.
(claim (entity :intent.expression/site entity)
  {:the :tonk.dialog.intent.expression/site :cardinality :one})
; When the line was last interpreted.
(claim (entity :intent.expression/time float)
  {:the :tonk.dialog.intent.expression/time :cardinality :one})
; The text selected in the tab's page, when there was some. (`maybe:`.)
(claim (entity :intent.expression/selection text)
  {:the :tonk.dialog.intent.expression/selection :cardinality :one})

(query (?expression :intent/expression {:input ?input :site ?site :time ?time
                                        :selection ?selection})
  (?expression :intent.expression/input ?input
               :intent.expression/site ?site
               :intent.expression/time ?time
               :intent.expression/selection (option ?selection)))

; What an expression could mean as one command. Rules derive the command's
; field values onto it. YAML 2756-2767.

; The expression it was read from.
(claim (entity :intent/expression entity)
  {:the :tonk.dialog.intent/expression :cardinality :one})
; The command it would run. PROPOSED: a relation name as a value (the
; source's value is the command's entity).
(claim (entity :intent/command keyword)
  {:the :tonk.dialog.intent/command :cardinality :one})

; The concept `intent` has the same name as nothing else here, so the
; query is `:intent`. (Its fields' claims are `:intent/expression`,
; `:intent/command`.)
(query (?intent :intent {:expression ?expression :command ?command})
  (?intent :intent/expression ?expression
           :intent/command ?command))

; What the line could mean, asked as a command and answered as session
; facts. The palette asserts `intent/suggest` on each branch it asks [...].
; A stack provider answers it after the commit [...] and writes one
; `intent/reading` per reading, best first, and one `intent/answer` saying
; how many, into the branch's `session:` layer. The rows name the ask (the
; command entity the page minted), so the tab that asked reads its own
; answer and no other's [...].
;
; Ask what a line typed in the command palette could mean.
; Pinned `tonk:intent-suggest`.
;   now: The caller's clock in milliseconds [...].
;   input (maybe): What was typed [...].
;   max (maybe): How many readings at most; a default when absent.
;   subject (maybe): The entity the page shows, what "this" means [...].
;   site (maybe): The tab's site, whose selection is tried in every reading.
;   expression (maybe): The palette opening `intent/interpret` recorded [...].
;   memory (maybe): What was run from the palette, kept on another branch,
;     as JSON with `choices` and `picks`, each a list of rows.
;
; PROPOSED: optional members of a command's record type, `(option text)`.
; The maintainer reads optional as belonging to the read; a command's
; shape is a declaration, and six of its seven fields may be absent. The
; sketch has no way to say it.
;
; DOES NOT FIT: "The rows name the ask (the command entity the page
; minted)". `intent/answer` and `intent/reading` point at the COMMAND'S
; ENTITY; a command here has none (its subject is `:action`). The ask
; would need an identifying field in the record. YAML 2769-2812.
(claim ([:action] :intent/suggest {:now float
                                   :input (option text)
                                   :max (option natural)
                                   :subject (option entity)
                                   :site (option entity)
                                   :expression (option entity)
                                   :memory (option text)})
  {:the :tonk.dialog/intent-suggest :in :control :cardinality :many})

; How an `intent/suggest` was answered. Session facts, one per asker,
; replaced by the next ask. YAML 2814-2824.

; The `intent/suggest` command it answers. (See the DOES NOT FIT above.)
(claim (entity :intent.answer/ask entity)
  {:the :tonk.dialog.intent.answer/ask :cardinality :one})
; How many readings the answer has; none is an answer too.
(claim (entity :intent.answer/readings natural)
  {:the :tonk.dialog.intent.answer/readings :cardinality :one})

(query (?answer :intent/answer {:ask ?ask :readings ?readings})
  (?answer :intent.answer/ask ?ask
           :intent.answer/readings ?readings))

; One reading of what was typed, as `intent/suggest` answered it. Session
; facts, best first by rank. YAML 2826-2879.

(claim (entity :intent.reading/ask entity)        ; The `intent/suggest` it answers.
  {:the :tonk.dialog.intent.reading/ask :cardinality :one})
(claim (entity :intent.reading/rank natural)      ; Its place among the readings, from 0.
  {:the :tonk.dialog.intent.reading/rank :cardinality :one})
(claim (entity :intent.reading/score float)       ; How well it reads, higher is better.
  {:the :tonk.dialog.intent.reading/score :cardinality :one})
(claim (entity :intent.reading/command entity)    ; The command it would run.
  {:the :tonk.dialog.intent.reading/command :cardinality :one})
(claim (entity :intent.reading/text text)         ; The reading as plain text.
  {:the :tonk.dialog.intent.reading/text :cardinality :one})
(claim (entity :intent.reading/display text)      ; Its segments, as JSON.
  {:the :tonk.dialog.intent.reading/display :cardinality :one})
(claim (entity :intent.reading/nouns text)        ; Role to kind of thing, as JSON.
  {:the :tonk.dialog.intent.reading/nouns :cardinality :one})
(claim (entity :intent.reading/listed boolean)    ; Whether it is one of the values listed [...].
  {:the :tonk.dialog.intent.reading/listed :cardinality :one})
(claim (entity :intent.reading/entities text)     ; The entities its arguments are filled with, as JSON.
  {:the :tonk.dialog.intent.reading/entities :cardinality :one})
(claim (entity :intent.reading/input text)        ; (maybe) The words the reading took for its verb.
  {:the :tonk.dialog.intent.reading/input :cardinality :one})
(claim (entity :intent.reading/completion text)   ; (maybe) The input extended by this reading.
  {:the :tonk.dialog.intent.reading/completion :cardinality :one})
(claim (entity :intent.reading/claim text)        ; (maybe) The transact request that runs it, as JSON.
  {:the :tonk.dialog.intent.reading/claim :cardinality :one})

(query (?reading :intent/reading {:ask ?ask :rank ?rank :score ?score :command ?command
                                  :text ?text :display ?display :nouns ?nouns
                                  :listed ?listed :entities ?entities
                                  :input ?input :completion ?completion :claim ?claim})
  (?reading :intent.reading/ask ?ask
            :intent.reading/rank ?rank
            :intent.reading/score ?score
            :intent.reading/command ?command
            :intent.reading/text ?text
            :intent.reading/display ?display
            :intent.reading/nouns ?nouns
            :intent.reading/listed ?listed
            :intent.reading/entities ?entities
            :intent.reading/input (option ?input)
            :intent.reading/completion (option ?completion)
            :intent.reading/claim (option ?claim)))

; A member as the account `member/expel` wants. A roster row is the
; membership, derived from (space, account); the command takes the
; account's DID, which is the row's `member` field. This concept's rows ARE
; the accounts, so a chosen row's entity is the field value as is. Derived
; on query: nothing is stored, and it follows the roster.
;
; A member account of this space, by its DID.
;   name: The display name the member uses in this space.
;
; Every roster member is an account, named by its membership.
;
; The source's concept declares an attribute nothing stores
; (`xyz.tonk.member.account/name`) only so a derive-on-query rule can
; conclude it. Here it is a query: no attribute, no rule. YAML 2881-2897.
(query (?account :member/account {:name ?name})
  (?membership :tonk/member {:member ?account :name ?name}))

; The `label` facet of `member/account`: plain text. YAML 2899-2903.
(query (?account :member/account-label ?view)
  (?account :member/account {:name ?name})
  (?view :html/render ?name))

; The library's components a space can install, each beside the others and
; beside the space's seed: code-editor, issue, meta, notebook,
; prose-editor, table, tree-inspector, version-control [...]. An install is
; recorded like the seed's and brought up to date the same way when the
; space mounts [...].
;
; A library component a space can install.
;   name: The component's name, the file it is in without `.yaml`.
; YAML 2905-2919.
(claim (entity :library.component/name text)
  {:the :xyz.tonk.library.component/name :cardinality :one})

; The `label` facet. YAML 2921-2925.
(query (?component :library/component-label ?view)
  (?component :library.component/name ?name)
  (?view :html/render ?name))

; YAML 2927-2957.
(assert
  [(tonk:library/code-editor :library.component/name "code-editor")
   (tonk:library/issue :library.component/name "issue")
   (tonk:library/meta :library.component/name "meta")
   (tonk:library/notebook :library.component/name "notebook")
   (tonk:library/prose-editor :library.component/name "prose-editor")
   (tonk:library/table :library.component/name "table")
   (tonk:library/tree-inspector :library.component/name "tree-inspector")
   (tonk:library/version-control :library.component/name "version-control")])

; Which component to install, `tonk:library/<name>`. (`role: :object`.)
; The moment it was asked; makes each dispatch a distinct transient.
; (`role: :now`.)
; Install a library component into this space, or update it.
; (`action: ["install"]`.)
;
; DOES NOT FIT: palette metadata, as above. YAML 2959-2977.
(claim ([:action] :library/install {:component entity :time float:64})
  {:the :xyz.tonk.command/install-component :in :control :cardinality :many})

; What "install" can be said of: every component.
;
; A library component is one an install from the palette can name.
;
; DOES NOT FIT: concludes one command field onto an intent, as in
; notebook.clj. The nearest form invents per-field relations the command's
; claim does not declare. Source:
;   rule!:
;     assert: install-component/component
;     when:
;       - assert: intent
;         where: { this: ?this, command: library/install }
;       - assert: library/component
;         where: { this: ?component }
; YAML 2979-2987.
(deduce [(?intent :library.install/component ?component)]
  (?intent :intent/command :library/install)
  (?component :library.component/name _))

; What "expel" can be said of: this space's members.
;
; A member of this space is someone an expel from its palette can name.
;
; DOES NOT FIT: as above. YAML 2989-2996.
(deduce [(?intent :member.expel/member ?member)]
  (?intent :intent/command :member/expel)
  (?member :member/account {:name _}))

; `tonk/rename-repository` has no verb here: the profile's own rename
; (`rename space`, the FABB's) says the same thing, and the palette reads
; both branches, so a verb here would offer every rename twice.
; YAML 2998-3000.
