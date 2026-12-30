; profile: from tonk's rust/tonk-core/assets/library/profile.yaml at 1d7b904,
; without its 28 views, 15 events and 23 elements, which are in
; profile-views.clj.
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

; The repository's subject DID (its stable identity). The Hub card links to `/space/{subject}`; the route reads the routing key as the suffix after the last `:`.
; These `xyz.tonk.space/*` attributes hang on the repository's own entity — NOT on a per-device replica row. Replica rows key on (device profile, subject), and profile main now syncs through the account, so listing them would show one card per device per space. The directory entry is asserted once per space and every device converges on it.
(concept :space/subject :the xyz.tonk.space/subject :as entity)

; Whether this space is pinned in the profile's hub.
(concept :hub/pinned :the xyz.tonk.hub/pinned :as boolean)

; When this profile last opened the space, in Unix milliseconds.
(concept :hub/opened :the xyz.tonk.hub/opened :as float)

; The providing account, when it is the account registered on this branch. Derived by a rule from `provider`, so a row can tell a space this account hosts (removing it deletes the hosted copy) from one it was invited to (removing it leaves).
(concept :space/owner :the xyz.tonk.space/owner :as entity)

; Where this space stands ON THIS DEVICE: case:remote when no replica is held here, case:replicating while one is being pulled, case:seeding while its content branch is still being seeded, case:replicated once it is. A remote row renders as a hollow space that replicates on first visit.
; Derived by the rules below from this device's replica rather than stored, so it cannot drift from it. Every rule states a case positively; the field reads the first listed case any rule derives, so a replica that is seeding reads as seeding although it is also a replica, and a space nothing else speaks for reads as remote. The Hub card reflects this via [data-presence].
(concept :space/presence :the xyz.tonk.space/presence :as entity)

; The directory mirror of the space's display name — written at create and kept current by the rename command — so a device that has not replicated the space can still label its card.
(concept :space/name :the xyz.tonk.space/name :as text)

; How this space syncs FROM THIS DEVICE, as the hub row's sync disc draws it: case:paused when its sync is paused here, case:synced when it syncs through an upstream, case:local when it lives only on this device. Derived by the `space/sync` rules below, so it cannot drift from the facts it reads.
(concept :space/sync :the xyz.tonk.space/sync :as entity)

; The optional account-directory mirror of the space's short description. The repository copy remains authoritative; this mirror keeps the Hub from mounting every space to render its cards.
(concept :space/description :the xyz.tonk.space/description :as text)

; The account providing this space with the access service. Its presence records that the space is provisioned (its remote is served): `/provider/add` runs when the upstream is attached, never per share, and this fact is what a share consults. The sync engine retracts it when the service answers that the subject is no longer served, returning the space to local-only. The value is the providing account's DID entity — identical from every replica, so the record converges where per-device timestamps would not.
(concept :space/provider :the xyz.tonk.space/provider :as entity)

; The sync endpoint this space is served from — the UCAN address `main`'s upstream syncs through. The queryable twin of the `home.address` the space's grants carry in their signed meta, which rides inside the delegation envelope and cannot be queried. Written wherever the mount configuration is mirrored into the directory: attaching an upstream, creating with a remote, and mounting a joined space. Absent for a local-only space.
(concept :space/home-address :the xyz.tonk.space/home-address :as text)

; When this account created the space. Its presence distinguishes a local-only space made here from a space joined through somebody else's invite; hosted ownership is still decided by `provider`.
(concept :space/founded-at :the xyz.tonk.space/founded-at :as natural)

; The symbol this account shows for the space in the desktop sidebar, as an SF Symbol name from the desktop's own short list. A personal label, not part of the space: it lives on the account directory, so every device signed into the account shows the same icon and nobody else sees it. Absent means the default icon.
(concept :space/icon :the xyz.tonk.space/icon :as text)

; The tint this account gives the space's sidebar icon, as a named color token such as `blue` or `orange`. Like `icon`, it is the account's own preference and syncs with the directory. Absent means the sidebar's default tint.
(concept :space/color :the xyz.tonk.space/color :as text)

; A space on this account.
(concept :tonk/space :the xyz.tonk/space :as {:subject entity :pinned (option boolean) :opened (option float) :owner (option entity) :presence (option entity) :name (option text) :sync (option entity) :description (option text) :provider (option entity) :home-address (option text) :founded-at (option natural) :icon (option text) :color (option text)})
(rule (deduce (?this :tonk/space {:subject ?subject :pinned (option ?pinned) :opened (option ?opened) :owner (option ?owner) :presence (option ?presence) :name (option ?name) :sync (option ?sync) :description (option ?description) :provider (option ?provider) :home-address (option ?home-address) :founded-at (option ?founded-at) :icon (option ?icon) :color (option ?color)}))
  (?this :space/subject ?subject)
  (?this :hub/pinned (option ?pinned))
  (?this :hub/opened (option ?opened))
  (?this :space/owner (option ?owner))
  (?this :space/presence (option ?presence))
  (?this :space/name (option ?name))
  (?this :space/sync (option ?sync))
  (?this :space/description (option ?description))
  (?this :space/provider (option ?provider))
  (?this :space/home-address (option ?home-address))
  (?this :space/founded-at (option ?founded-at))
  (?this :space/icon (option ?icon))
  (?this :space/color (option ?color)))

; The provider token the desktop understands, such as `claude`, `chatGPT`, `anthropic` or `disabled`. A desktop that does not know the token ignores it.
(concept :model-choice/provider :the xyz.tonk.model-choice/provider :as text)

; The provider's model ID. Absent means the provider's default.
(concept :model-choice/model :the xyz.tonk.model-choice/model :as text)

; The desktop chat provider and model this account uses.
(concept :tonk/model-choice :the xyz.tonk/model-choice :as {:provider text :model (option text)})
(rule (deduce (?this :tonk/model-choice {:provider ?provider :model (option ?model)}))
  (?this :model-choice/provider ?provider)
  (?this :model-choice/model (option ?model)))

; A request to create a new space.
;   :name - The space name supplied by the Hub creation dialog. Legacy callers may send "Untitled", which the worker uniquifies against existing space labels ("Untitled", "Untitled 2", …).
;   :open - Whether to navigate into the space once it exists. "false" creates only: the space appears in the Hub and the person stays where they are. An agent or a script that creates a space in the background says so, as it must not yank the page out from under whoever is using it.
;   :description - The optional short description to persist with the space.
;   :copy-from - Duplicate the current main-branch content of this space into a fresh identity. Source metadata, membership, grants and history are omitted. Cannot be combined with seed.
;   :template - A published template catalog URL with the selected slug as its fragment. Required source files are fetched and verified before creation.
;   :seed - The URL of a notation document to evaluate into the new space, on top of the standard library. It is parsed at that URL, so what it `!include`s resolves beside it. The worker fetches and checks it before creating anything, and a seed it cannot use fails the create. A page that submits one shows where the definitions come from and asks first: a seed is somebody else's content, often code.
;   :remote - The server the space syncs with, where it isn't the account's.
(concept :space/create :the xyz.tonk.space/create :as {:name text :open (option text) :description (option text) :copy-from (option entity) :template (option text) :seed (option text) :remote (option text)})

; How `space/create` went: "created" or "failed". A session fact on the command's own entity.
(concept :space-creation/status :the xyz.tonk.space-creation/status :as text)

; The path of the new space, or why there is none, in words a person can be shown.
(concept :space-creation/detail :the xyz.tonk.space-creation/detail :as text)

; Pull a space this device holds no replica of.
;   :space - The space to pull, as its subject DID.
(concept :space/replicate :the xyz.tonk.space/replicate :as {:space entity})

; A request to remove a space from this device (its list entry and local data).
;   :subject - The subject DID of the space to remove.
(concept :space/remove :the xyz.tonk.space/remove :as {:subject entity})

; How `space/remove` went: "removed" or "failed". A session fact on the command's own entity.
(concept :space-removal/status :the xyz.tonk.space-removal/status :as text)

; Why it failed, in words a person can be shown; empty when it did not.
(concept :space-removal/detail :the xyz.tonk.space-removal/detail :as text)

; What the palette does with a member of a command's record, on the command
; itself.
;   :member - The member's name.
;   :role - The part it plays in what is typed: "object", "goal", "source",
;     "location", "instrument", "format", "modifier" or "alias". "now" is not
;     typed: it is the moment the command is run.
(concept :action/role :the tonk.dialog.intent.action/role :as {:member text :role text})

; Rename a space from the profile Hub.
;   :space - The target space DID.
;   :name - The new repository name.
(concept :tonk/rename-repository :the xyz.tonk/rename-repository :as {:space entity :name text})

; How `tonk/rename-repository` went: "renamed" or "failed". A session fact on the command's own entity.
(concept :repository-rename/status :the xyz.tonk.repository-rename/status :as text)

; What to tell the person, whether it worked or not.
(concept :repository-rename/detail :the xyz.tonk.repository-rename/detail :as text)

; Words that say a command, on the command itself: what the palette lists it by.
(concept :action/name :the tonk.dialog.intent.action/name :as text)

(assert (:xyz.tonk/rename-repository :action/name* "rename"))

(assert (:xyz.tonk/rename-repository :action/name* "rename space"))

(assert (:xyz.tonk/rename-repository :action/role* {:member "space" :role "object"}))
(assert (:xyz.tonk/rename-repository :action/role* {:member "name" :role "goal"}))

; Stamp the requesting tab's site for its current path on this branch.
;   :path - The route path the tab is at, matched against the route table.
(concept :tonk/load :the xyz.tonk/load :as {:path text})

; The chosen display name (xyz.tonk.profile/display-name).
(concept :profile/display-name :the xyz.tonk.profile/display-name :as text)

; The member's display-name override on the profile meta branch.
(concept :profile/name :the xyz.tonk.profile/name :as {:name text})
(rule (deduce (?this :profile/name {:name ?name}))
  (?this :profile/display-name ?name))

; Rename the signed-in member (set their display name).
;   :name - The new name, read from the editable's value on commit.
(concept :profile/rename :the xyz.tonk.profile/rename :as {:name text})

; How `profile/rename` went: "renamed" or "failed". A session fact on the command's own entity.
(concept :profile-rename/status :the xyz.tonk.profile-rename/status :as text)

; What to tell the person, whether it worked or not.
(concept :profile-rename/detail :the xyz.tonk.profile-rename/detail :as text)

; Ask the account service to send the pending activation email again.
;   :at - The click timestamp, so every resend is a distinct request.
(concept :account/resend-activation :the xyz.tonk.account/resend-activation :as {:at natural})

; How `account/resend-activation` went: "requested" or "failed". A session fact on the command's own entity.
(concept :resend-activation/status :the xyz.tonk.resend-activation/status :as text)

; What to tell the person, whether it worked or not.
(concept :resend-activation/detail :the xyz.tonk.resend-activation/detail :as text)

; Ask whether a newer seed is waiting for a space.
;   :time - The click's timestamp; makes each ask a distinct transient.
;   :space - The space to check, as its subject DID.
(concept :tonk/check-update :the xyz.tonk/check-update :as {:time float :space entity})

; The dispatched check's transient entity.
(concept :replica/checking :the xyz.tonk.replica/checking :as entity)

; `replica/checking`: the claim `:replica/checking` above is the concept.

; The completing check's timestamp.
(concept :replica/checked :the xyz.tonk.replica/checked :as float)

; `replica/checked`: the claim `:replica/checked` above is the concept.

; What went wrong, as reported to the person.
(concept :replica/check-failure :the xyz.tonk.replica/check-failure :as text)

; `replica/check-failure`: the claim `:replica/check-failure` above is the concept.

; Where these bytes were fetched from. The entity is the content hash alone, so the source rides alongside because a custom seed is a different URL at the same shape.
(concept :seed/source :the xyz.tonk.seed/source :as text)

; The installed seed this one would supersede — the backlink that makes an available seed answerable on its own ("this is an update to what you are running") rather than only by joining it against the space's install record.
(concept :seed/replaces :the xyz.tonk.seed/replaces :as entity)

; A seed that exists, and where its bytes came from.
(concept :seed/available :the xyz.tonk.seed/available :as {:source text :replaces entity})
(rule (deduce (?this :seed/available {:source ?source :replaces ?replaces}))
  (?this :seed/source ?source)
  (?this :seed/replaces ?replaces))

; Toggle auto-sync (pause ⇄ resume) for a space.
;   :time - The click's timestamp; makes each dispatch a distinct transient.
;   :space - The target space DID — the replica whose auto-sync is flipped.
(concept :tonk/pause-sync :the xyz.tonk/pause-sync :as {:time float :space entity})

(assert (:xyz.tonk/pause-sync :action/name* "pause sync"))

(assert (:xyz.tonk/pause-sync :action/name* "resume sync"))

(assert (:xyz.tonk/pause-sync :action/role* {:member "space" :role "object"}))
(assert (:xyz.tonk/pause-sync :action/role* {:member "time" :role "now"}))

; Make a space readable by anyone who opens its address.
;   :space - The space to make readable by anyone.
;   :time - When it was asked, so asking again re-fires.
(concept :space/publish :the xyz.tonk.space/publish :as {:space entity :time float})

(assert (:xyz.tonk.space/publish :action/name* "make space public"))

(assert (:xyz.tonk.space/publish :action/name* "publish space"))

(assert (:xyz.tonk.space/publish :action/role* {:member "space" :role "object"}))
(assert (:xyz.tonk.space/publish :action/role* {:member "time" :role "now"}))

; Make a published space private again, and stop its readers reading.
;   :space - The space to make private again.
;   :time - When it was asked, so asking again re-fires.
(concept :space/unpublish :the xyz.tonk.space/unpublish :as {:space entity :time float})

(assert (:xyz.tonk.space/unpublish :action/name* "make space private"))

(assert (:xyz.tonk.space/unpublish :action/name* "unpublish space"))

(assert (:xyz.tonk.space/unpublish :action/role* {:member "space" :role "object"}))
(assert (:xyz.tonk.space/unpublish :action/role* {:member "time" :role "now"}))

; Let one of your agents read and write a space.
;   :agent - The agent to let in, by its agent space's DID.
;   :space - The space to let it into.
;   :time - When it was asked, so asking again re-fires.
(concept :space/invite-agent :the xyz.tonk.space/invite-agent :as {:agent entity :space entity :time float})

(assert (:xyz.tonk.space/invite-agent :action/name* "invite"))

(assert (:xyz.tonk.space/invite-agent :action/name* "invite agent"))

(assert (:xyz.tonk.space/invite-agent :action/role* {:member "agent" :role "object"}))
(assert (:xyz.tonk.space/invite-agent :action/role* {:member "space" :role "goal"}))
(assert (:xyz.tonk.space/invite-agent :action/role* {:member "time" :role "now"}))

; Give one of your agents a chosen level of access to a space. A command of its
; own, apart from `space/invite-agent`, whose handler always lets the agent write.
;   :agent - The agent, by its agent space's DID.
;   :space - The space.
;   :access - "read", "write" or "share".
(concept :agent/grant-access :the xyz.tonk.agent/grant-access :as {:agent entity :space entity :access text})

; Let the account registered under an email address read and write a space.
;   :email - The address of the account to let in.
;   :space - The space to let it into.
;   :time - When it was asked, so asking again re-fires.
(concept :space/invite-email :the xyz.tonk.space/invite-email :as {:email text :space entity :time float})

(assert (:xyz.tonk.space/invite-email :action/name* "invite"))

(assert (:xyz.tonk.space/invite-email :action/name* "invite by email"))

(assert (:xyz.tonk.space/invite-email :action/role* {:member "email" :role "object"}))
(assert (:xyz.tonk.space/invite-email :action/role* {:member "space" :role "goal"}))
(assert (:xyz.tonk.space/invite-email :action/role* {:member "time" :role "now"}))

; Email someone an invitation to a space, from its people pane.
;   :id - Names the invitation, so that a retry sends the same one. Whoever holds it can claim the invitation.
;   :email - Where to send it.
;   :account - The account that invites.
;   :space - The space it is for.
(concept :tonk/send-email-invitation :the xyz.tonk/send-email-invitation :as {:id text :email text :account entity :space entity})

; How `tonk/send-email-invitation` went: "sent" or "failed". A session fact on
; the command's own entity.
(concept :email-invitation-status/state :the xyz.tonk.email-invitation-status/state :as text)

; Why it failed, in words a person can be shown.
(concept :email-invitation-status/message :the xyz.tonk.email-invitation-status/message :as text)

; Read, make, replace or redeem the personal invite link of a space.
;   :account - The account it is asked for.
;   :request - What is asked, as JSON. It can hold a secret.
(concept :tonk/personal-invite :the xyz.tonk/personal-invite :as {:account entity :request text})

; The answer to `tonk/personal-invite`, as JSON. A session fact on the command's
; own entity.
(concept :personal-invite/answer :the xyz.tonk.personal-invite/answer :as text)

; Turn on sync for a space.
;   :space - The space.
;   :time - When it was asked, so asking again re-fires.
;   :remote - The server to attach, where it isn't the one this account syncs with.
;   :share - Whether to make an invite once it is attached.
(concept :tonk/enable-sync :the xyz.tonk/enable-sync :as {:space entity :time float :remote (option text) :share (option boolean)})

; Make an invite to a space, from the bar.
;   :space - The space.
;   :time - When it was asked, so asking again re-fires.
(concept :tonk/invite :the xyz.tonk/invite :as {:space (option entity) :time float})

; Drop the invite the session holds for a space.
;   :space - The space.
;   :time - When it was asked, so asking again re-fires.
(concept :tonk/forget-invite :the xyz.tonk/forget-invite :as {:space entity :time float})

; Ask for an agent's invitation to a space, from the bar: the session's own where
; it has one.
;   :space - The space.
;   :time - When it was asked, so asking again re-fires.
(concept :tonk/agent-handoff :the xyz.tonk/agent-handoff :as {:space entity :time float})

; Make another agent's invitation to a space, from the hub or the bar.
;   :space - The space.
;   :time - When it was asked, so asking again re-fires.
(concept :tonk/new-agent-invite :the xyz.tonk/new-agent-invite :as {:space entity :time float})

; Make a member of a space its owner.
;   :member - The member's own DID.
;   :space - The space.
;   :chain - The delegation to the member the page signed, base58.
(concept :member/promote :the xyz.tonk.member/promote :as {:member entity :space entity :chain text})

; Take up an invitation mailed to this account.
;   :id - The invitation.
;   :account - The account that takes it up.
(concept :tonk/claim-email-invitation :the xyz.tonk/claim-email-invitation :as {:id text :account entity})

; Look up whether an address has an account, as it is typed.
;   :email - The address.
(concept :tonk/check-email :the xyz.tonk/check-email :as {:email text})

; Create the account of an address, once the lookup said it is free.
;   :email - The address.
(concept :tonk/register-account :the xyz.tonk/register-account :as {:email text})

; Tell the account's service of its address, so that it activates it.
;   :email - The address; empty for the account's own.
(concept :tonk/enroll :the xyz.tonk/enroll :as {:email text})

; Take the page back to the hub.
;   :time - The moment it was asked; makes each dispatch a distinct transient.
(concept :tonk/home :the xyz.tonk/home :as {:time float})

(assert (:xyz.tonk/home :action/name* "home"))

(assert (:xyz.tonk/home :action/name* "go home"))

(assert (:xyz.tonk/home :action/name* "go to tonk home"))

(assert (:xyz.tonk/home :action/role* {:member "time" :role "now"}))

; Start adding an account to this profile, from the bar.
;   :time - When it was asked, so asking again re-fires.
(concept :account/add :the xyz.tonk.account/add :as {:time float})

(assert (:xyz.tonk.account/add :action/name* "add an account"))

(assert (:xyz.tonk.account/add :action/role* {:member "time" :role "now"}))

; Copy a link that invites someone into this space, from the bar.
;   :time - When it was asked, so asking again re-fires.
(concept :space/share-link :the xyz.tonk.space/share-link :as {:time float})

(assert (:xyz.tonk.space/share-link :action/name* "copy share link"))

(assert (:xyz.tonk.space/share-link :action/name* "share"))

(assert (:xyz.tonk.space/share-link :action/role* {:member "time" :role "now"}))

; Show who is in this space, in the bar.
;   :time - When it was asked, so asking again re-fires.
(concept :space/view-members :the xyz.tonk.space/view-members :as {:time float})

(assert (:xyz.tonk.space/view-members :action/name* "view members"))

(assert (:xyz.tonk.space/view-members :action/name* "members"))

(assert (:xyz.tonk.space/view-members :action/role* {:member "time" :role "now"}))

; Invite an agent to work in this space, from the bar.
;   :time - When it was asked, so asking again re-fires.
(concept :agent/connect :the xyz.tonk.agent/connect :as {:time float})

(assert (:xyz.tonk.agent/connect :action/name* "connect agent"))

(assert (:xyz.tonk.agent/connect :action/name* "copy agent link"))

(assert (:xyz.tonk.agent/connect :action/role* {:member "time" :role "now"}))

; Connect this space, or confirm the email that would, from the bar.
;   :time - When it was asked, so asking again re-fires.
(concept :space/connect :the xyz.tonk.space/connect :as {:time float})

(assert (:xyz.tonk.space/connect :action/name* "connect this space"))

(assert (:xyz.tonk.space/connect :action/name* "confirm your email"))

(assert (:xyz.tonk.space/connect :action/role* {:member "time" :role "now"}))

; Pick something on this page and look inside it.
;   :time - When it was asked, so asking again re-fires.
(concept :devtools/inspect :the xyz.tonk.devtools/inspect :as {:time float})

(assert (:xyz.tonk.devtools/inspect :action/name* "inspect"))

(assert (:xyz.tonk.devtools/inspect :action/name* "inspect this page"))

(assert (:xyz.tonk.devtools/inspect :action/name* "devtools"))

(assert (:xyz.tonk.devtools/inspect :action/role* {:member "time" :role "now"}))

; The fallback corner restored on the next page load.
(concept :fab/dock :the xyz.tonk.fab/dock :as entity)

; `fab/dock`: the claim `:fab/dock` above is the concept.

; Redeem an invite URL and join its space.
;   :url - The complete invite URL, including any fragment.
(concept :tonk/join :the xyz.tonk/join :as {:url text})

; The attempt state, either pending or failed.
(concept :join/status :the xyz.tonk.join/status :as entity)

; `join/status`: the claim `:join/status` above is the concept.

; Human-readable failure message.
(concept :join/reason :the xyz.tonk.join/reason :as text)

; The failure class: malformed, audience-mismatch, expired, revoked, unavailable, refused, claim-failed, private, or trial.
(concept :join/kind :the xyz.tonk.join/kind :as text)

; Why a join attempt failed (overlay-only).
(concept :join/failure :the xyz.tonk.join/failure :as {:reason text :kind text})
(rule (deduce (?this :join/failure {:reason ?reason :kind ?kind}))
  (?this :join/reason ?reason :in :session)
  (?this :join/kind ?kind :in :session))

; Currently active path on this site.
(concept :site/path :the xyz.tonk.site/path :as text)

; Currently active anchor (URL hash) on this site.
(concept :site/anchor :the xyz.tonk.site/anchor :as text)

; The space (repository name) on this site.
(concept :site/space :the xyz.tonk.site/space :as text)

; The active branch name on this site (defaults to "main").
(concept :site/branch :the xyz.tonk.site/branch :as text)

; The same branch as an entity, so a view can walk from where the tab is to what that branch follows: `branch-entity` -> `tonk.dialog.branch/upstream` -> that branch's replica -> its subject. The name beside it is a location token; this is the graph node.
(concept :site/branch-entity :the xyz.tonk.site/branch-entity :as entity)

; The branch the profile is on, whichever repository this tab is on: what reaches the profile as `{profile-branch}@profile:tonk`.
(concept :site/profile-branch :the xyz.tonk.site/profile-branch :as text)

; Currently active replica on this site.
(concept :site/replica :the xyz.tonk.site/replica :as entity)

; Matched route of this site.
(concept :site/route :the xyz.tonk.site/route :as entity)

; Matched route's concept (the model the shell mounts).
(concept :site/concept :the xyz.tonk.site/concept :as entity)

; The text selected in the tab's page, as the page reports it through `site/select`. Absent when nothing is selected. A session fact like the rest of the site: it goes with the tab.
(concept :site/selection :the xyz.tonk.site/selection :as text)

; A tab's location and the route concept it renders.
(concept :tonk/site :the xyz.tonk/site :as {:path text :anchor text :space text :branch text :branch-entity entity :profile-branch text :replica entity :route entity :concept entity :selection (option text)})
(rule (deduce (?this :tonk/site {:path ?path :anchor ?anchor :space ?space :branch ?branch :branch-entity ?branch-entity :profile-branch ?profile-branch :replica ?replica :route ?route :concept ?concept :selection (option ?selection)}))
  (?this :site/path ?path :in :session)
  (?this :site/anchor ?anchor :in :session)
  (?this :site/space ?space :in :session)
  (?this :site/branch ?branch :in :session)
  (?this :site/branch-entity ?branch-entity :in :session)
  (?this :site/profile-branch ?profile-branch :in :session)
  (?this :site/replica ?replica :in :session)
  (?this :site/route ?route :in :session)
  (?this :site/concept ?concept :in :session)
  (?this :site/selection (option ?selection) :in :session))

; Report what the page in a tab has selected.
;   :site - The tab's site entity (`window.tonk.context.site`).
;   :text - The selected text; empty when the selection was cleared.
;   :time - When it changed, so reporting the same selection again re-fires.
(concept :tonk/site-select :the xyz.tonk/site-select :as {:site entity :text text :time float})

; The act — `account`, `share`, `members` or `agent`.
(concept :site/request :the xyz.tonk.site/request :as text)

; When it was asked, so the same act asked twice is two requests.
(concept :site/request-time :the xyz.tonk.site/request-time :as float)

; The bar action a tab was last asked to perform, and when.
(concept :site/request-record :the xyz.tonk.site/request-record :as {:request text :time float})
(rule (deduce (?this :site/request-record {:request ?request :time ?time}))
  (?this :site/request ?request :in :session)
  (?this :site/request-time ?time :in :session))

; The axum/matchit path pattern.
(concept :route/path :the xyz.tonk.route/path :as text)

; The route model to render when this path matches.
(concept :route/concept :the xyz.tonk.route/concept :as entity)

; A route — maps a path pattern to the model the SW mounts.
(concept :tonk/route :the xyz.tonk/route :as {:path text :concept entity})
(rule (deduce (?this :tonk/route {:path ?path :concept ?concept}))
  (?this :route/path ?path)
  (?this :route/concept ?concept))

; The seed this one replaced, or `seed:none` on a first install — present on every seed rather than absent on the first, so the chain reads uniformly.
(concept :seed/prior :the xyz.tonk.seed/prior :as entity)

; The version of the commit that installed this seed. A version, not a revision: a revision includes the tree its commit produces, so a fact inside a commit can never name it, while a version is knowable before the batch is written — which is what lets this record ride the same commit as the claims it describes.
; This is the whole upgrade mechanism: nothing tags individual definitions, so an upgrade reads THIS commit's history, inverts its assertions into retractions, and applies them alongside the new library in one atomic commit.
(concept :seed/version :the xyz.tonk.seed/version :as text)

; The seed a space is running — what an upgrade withdraws.
(concept :seed/installed :the xyz.tonk.seed/installed :as {:prior entity :version text})
(rule (deduce (?this :seed/installed {:prior ?prior :version ?version}))
  (?this :seed/prior ?prior)
  (?this :seed/version ?version))

(assert (id:tonk:route/home :route/path "/" :route/concept :xyz.tonk/hub))

(assert (id:tonk:route/account :route/path "/account" :route/concept :xyz.tonk/hub))

; The branch's name — what a switch activates.
(concept :roster/name :the xyz.tonk.roster/name :as text)

; The account name to show, as of this read.
(concept :roster/label :the xyz.tonk.roster/label :as text)

; The access service the account is attached to. Empty for a local workspace.
(concept :roster/provider :the xyz.tonk.roster/provider :as text)

; Whether this is the profile the browser is using now.
(concept :roster/active :the xyz.tonk.roster/active :as boolean)

; A branch of this profile to switch to.
(concept :profile/row :the xyz.tonk.profile/row :as {:name text :label text :provider text :active boolean})
(rule (deduce (?this :profile/row {:name ?name :label ?label :provider ?provider :active ?active}))
  (?this :roster/name ?name :in :session)
  (?this :roster/label ?label :in :session)
  (?this :roster/provider ?provider :in :session)
  (?this :roster/active ?active :in :session))

; Rotate onto a fresh profile and open the account ceremony.
;   :time - The click's timestamp, so a retry after a cancelled ceremony re-fires.
(concept :tonk/add-profile :the xyz.tonk/add-profile :as {:time float})

; Make another branch of this profile the active one.
;   :handle - The name of the branch to switch to.
;   :time - The click's timestamp, so switching back re-fires.
(concept :tonk/switch-profile :the xyz.tonk/switch-profile :as {:handle text :time float})

; Sign this device out of the account on the active branch.
;   :time - The click's timestamp, so signing out again re-fires.
(concept :tonk/sign-out :the xyz.tonk/sign-out :as {:time float})

; Seal the account under another passkey, proving with the current one.
;   :account - The account, read off the control.
(concept :tonk/add-passkey :the xyz.tonk/add-passkey :as {:account entity})

; Seal the account under the recovery phrase the page staged, proving with the passkey.
;   :account - The account, read off the control.
(concept :tonk/add-recovery-phrase :the xyz.tonk/add-recovery-phrase :as {:account entity})

; Delete this account from every service and this device.
;   :email - The verified address the deletion is for.
(concept :tonk/delete-account :the xyz.tonk/delete-account :as {:email text})

; Delegate the account to a waiting terminal.
;   :audience - The terminal's DID.
;   :callback - Where the terminal listens, base58 over the URL: a bare URL carries a `:` and would decode as an entity.
;   :name - What the terminal calls itself.
;   :expected-account - The account the terminal expects, when it named one.
; CHANGED (#2107): `audience` and `expected-account` are text. They come from a
; request's address through the element, and an event of a page is no entity.
(concept :tonk/authorize-device :the xyz.tonk/authorize-device :as {:audience text :callback text :name text :expected-account text})

; Sign this browser in through another deployment that holds the account.
;   :via - The origin of the deployment holding the account.
(concept :tonk/sign-in-via :the xyz.tonk/sign-in-via :as {:via text})

; Install the grant another deployment approved for this browser.
;   :url - The address the answer came back on, fragment included.
(concept :tonk/finish-sign-in-via :the xyz.tonk/finish-sign-in-via :as {:url text})

; Which ceremony this row describes.
(concept :ceremony/ceremony :the xyz.tonk.ceremony/ceremony :as text)

; Where it got to — pending-ceremony, working, done, failed, refused.
(concept :ceremony/state :the xyz.tonk.ceremony/state :as text)

; What refused or failed it, empty otherwise.
(concept :ceremony/detail :the xyz.tonk.ceremony/detail :as text)

; Where a passkey-gated ceremony got to.
(concept :ceremony/status :the xyz.tonk.ceremony/status :as {:ceremony text :state text :detail text})
(rule (deduce (?this :ceremony/status {:ceremony ?ceremony :state ?state :detail ?detail}))
  (?this :ceremony/ceremony ?ceremony :in :session)
  (?this :ceremony/state ?state :in :session)
  (?this :ceremony/detail ?detail :in :session))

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

; The device or browser the passkey was made on.
(concept :recovery/created-on :the xyz.tonk.recovery/created-on :as text)

; When it was made, unix seconds.
(concept :recovery/created-at :the xyz.tonk.recovery/created-at :as natural)

; A passkey that can recover this account.
(concept :account/passkey :the xyz.tonk.account/passkey :as {:created-on text :created-at natural})
(rule (deduce (?this :account/passkey {:created-on ?created-on :created-at ?created-at}))
  (?this :recovery/created-on ?created-on)
  (?this :recovery/created-at ?created-at))

; The Tonk Hub — a picker over the profile's spaces.
(concept :tonk/hub :the xyz.tonk/hub :as {:path text :profile-branch (option text)})
(rule (deduce (?this :tonk/hub {:path ?path :profile-branch (option ?profile-branch)}))
  (?this :site/path ?path :in :session)
  (?this :site/profile-branch (option ?profile-branch) :in :session))

(assert (id:tonk:route/settings :route/path "/settings" :route/concept :xyz.tonk/hub))

(assert (id:tonk:route/settings/link :route/path "/settings/link" :route/concept :xyz.tonk/hub))

(assert (id:tonk:route/settings/agent :route/path "/settings/agent" :route/concept :xyz.tonk/hub))

(assert (id:tonk:route/join :route/path "/join" :route/concept :xyz.tonk.join/route))

(assert (id:tonk:route/join-link :route/path "/join/{*url}" :route/concept :xyz.tonk.join/route))

; The /join page — redeem an invite on the profile meta branch.
(concept :join/route :the xyz.tonk.join/route :as {:path text :profile-branch (option text)})
(rule (deduce (?this :join/route {:path ?path :profile-branch (option ?profile-branch)}))
  (?this :site/path ?path :in :session)
  (?this :site/profile-branch (option ?profile-branch) :in :session))

(assert (id:tonk:route/inspector :route/path "/inspector" :route/concept :xyz.tonk.inspector/route))

; The repository location token, picked off the site entity.
(concept :site/repo :the xyz.tonk.site/repo :as text)

; The /inspector page — a query inspector over the profile DB.
(concept :inspector/route :the xyz.tonk.inspector/route :as {:path text :repo text :branch text :profile-branch (option text)})
(rule (deduce (?this :inspector/route {:path ?path :repo ?repo :branch ?branch :profile-branch (option ?profile-branch)}))
  (?this :site/path ?path :in :session)
  (?this :site/repo ?repo :in :session)
  (?this :site/branch ?branch :in :session)
  (?this :site/profile-branch (option ?profile-branch) :in :session))

(assert (id:tonk:route/seed :route/path "/seed/{*url}" :route/concept :xyz.tonk.seed/route))

; The URL of the definitions, captured from the path.
(concept :site/url :the xyz.tonk.site/url :as text)

; The /seed page — create a space from the definitions at a URL.
(concept :seed/route :the xyz.tonk.seed/route :as {:url text :profile-branch (option text)})
(rule (deduce (?this :seed/route {:url ?url :profile-branch (option ?profile-branch)}))
  (?this :site/url ?url :in :session)
  (?this :site/profile-branch (option ?profile-branch) :in :session))

(assert (id:tonk:route/space-root :route/path "/space/{id}" :route/concept :xyz.tonk.space/chrome))

(assert (id:tonk:route/space-sub :route/path "/space/{id}/{*rest}" :route/concept :xyz.tonk.space/chrome))

; The repository's display name.
(concept :repo/name :the xyz.tonk.repo/name :as text)

; The profile's own repository, addressed as a space.
(concept :tonk/repository :the xyz.tonk/repository :as {:name text})
(rule (deduce (?this :tonk/repository {:name ?name}))
  (?this :repo/name ?name))

; Why the branch cannot be shown; `missing` when it has no head.
(concept :site/space-branch-state :the xyz.tonk.site/space-branch-state :as text)

; The repository the tab's space segment names.
(concept :site/space-repo :the xyz.tonk.site/space-repo :as text)

; The branch the tab's space segment names.
(concept :site/space-branch :the xyz.tonk.site/space-branch :as text)

; A branch the tab asks for that its space does not have yet.
(concept :space/missing-branch :the xyz.tonk.space/missing-branch :as {:state text :space-repo text :space-branch text})
(rule (deduce (?this :space/missing-branch {:state ?state :space-repo ?space-repo :space-branch ?space-branch}))
  (?this :site/space-branch-state ?state :in :session)
  (?this :site/space-repo ?space-repo :in :session)
  (?this :site/space-branch ?space-branch :in :session))

; Give a space a branch it does not have yet.
;   :space - The space (its subject DID) to make the branch in.
;   :name - The new branch's name.
;   :base - What the branch starts from without a remote one: `main` or `empty`.
;   :site - The tab's site that asked, whose missing-branch state is cleared.
; CHANGED: `space` is text, as the site's `space-repo` that fills it is.
(concept :space/create-branch :the xyz.tonk.space/create-branch :as {:space text :name text :base text :site entity})

; The space segment of the path, as written.
(concept :site/id :the xyz.tonk.site/id :as text)

; The sub-path within the space, picked off the site entity.
(concept :site/rest :the xyz.tonk.site/rest :as text)

; The space chrome — repo portal with Tonk's line under it.
(concept :space/chrome :the xyz.tonk.space/chrome :as {:id text :space-repo text :space-branch text :profile-branch text :rest (option text)})
(rule (deduce (?this :space/chrome {:id ?id :space-repo ?space-repo :space-branch ?space-branch :profile-branch ?profile-branch :rest (option ?rest)}))
  (?this :site/id ?id :in :session)
  (?this :site/space-repo ?space-repo :in :session)
  (?this :site/space-branch ?space-branch :in :session)
  (?this :site/profile-branch ?profile-branch :in :session)
  (?this :site/rest (option ?rest) :in :session))

(assert (id:tonk:route/not-found :route/path "/{*rest}" :route/concept :xyz.tonk/not-found))

; The 404 page — a path the profile has no route for.
(concept :tonk/not-found :the xyz.tonk/not-found :as {:path text :profile-branch (option text)})
(rule (deduce (?this :tonk/not-found {:path ?path :profile-branch (option ?profile-branch)}))
  (?this :site/path ?path :in :session)
  (?this :site/profile-branch (option ?profile-branch) :in :session))

; The authoritative account display name (xyz.tonk.account/display-name). Distinct from `tonk:profile/name`, which is one device's own override.
(concept :account/display-name :the xyz.tonk.account/display-name :as text)

; The account's display name.
(concept :account/name :the xyz.tonk.account/name :as {:name text})
(rule (deduce (?this :account/name {:name ?name}))
  (?this :account/display-name ?name))

; When enrollment recorded the address, unix seconds.
(concept :account/registered-at :the xyz.tonk.account/registered-at :as natural)

; The address enrollment named.
(concept :account/customer-email :the xyz.tonk.account/customer-email :as text)

; Where this account syncs: the UCAN endpoint its spaces attach their remotes to. Known at enrollment and unchanged by activation, so it belongs here rather than on the activation fact — a client can attach its remote immediately and let the gate answer.
; That is what makes activation observable without asking: the remote answers 403 while the customer is unconfirmed and 200 once the emailed link is opened, so a device learns it was activated from the sync it was already doing.
(concept :account/provider-address :the xyz.tonk.account/provider-address :as text)

; The account enrolled an address with an access service.
(concept :account/registered :the xyz.tonk.account/registered :as {:registered-at natural :email text :provider text})
(rule (deduce (?this :account/registered {:registered-at ?registered-at :email ?email :provider ?provider}))
  (?this :account/registered-at ?registered-at)
  (?this :account/customer-email ?email)
  (?this :account/provider-address ?provider))

; Always true while the link runs; dropped when it settles.
(concept :account/linking :the xyz.tonk.account/linking :as boolean)

; `account/linking`: the claim `:account/linking` above is the concept.

; The linked account's DID.
(concept :link/account :the xyz.tonk.link/account :as entity)

; This device is linked to an account on the active branch.
(concept :account/link :the xyz.tonk.account/link :as {:account entity})
(rule (deduce (?this :account/link {:account ?account}))
  (?this :link/account ?account :in :session))

; When the emailed link was opened and the service confirmed it, unix seconds.
(concept :account/activated-at :the xyz.tonk.account/activated-at :as natural)

; The account confirmed its address and is served.
(concept :account/active :the xyz.tonk.account/active :as {:activated-at natural})
(rule (deduce (?this :account/active {:activated-at ?activated-at}))
  (?this :account/activated-at ?activated-at))

; When the withdrawal took effect, unix seconds. A support conversation starts with when service stopped.
(concept :account/suspended-at :the xyz.tonk.account/suspended-at :as natural)

; Why the service withdrew, in words a person can act on.
(concept :account/suspension-reason :the xyz.tonk.account/suspension-reason :as text)

; The service withdrew from serving this account.
(concept :account/suspended :the xyz.tonk.account/suspended :as {:suspended-at natural :reason text})
(rule (deduce (?this :account/suspended {:suspended-at ?suspended-at :reason ?reason}))
  (?this :account/suspended-at ?suspended-at)
  (?this :account/suspension-reason ?reason))

; When this device minted the onboarding account, unix seconds.
(concept :account/onboarding-minted-at :the xyz.tonk.account/onboarding-minted-at :as natural)

; The local keypair holding this account: what its secret is sealed under before a passkey exists. A device-local key, so nothing addresses it and no sealed message names it as recipient — this is the only record that it is what currently holds the account.
(concept :account/onboarding-custodian :the xyz.tonk.account/onboarding-custodian :as entity)

; When a real account took over, unix seconds. Its presence is what says this account is no longer the one in use — the row stays so the handover is visible rather than silently gone.
(concept :account/onboarding-retired-at :the xyz.tonk.account/onboarding-retired-at :as natural)

; A locally custodied account, held until a real one replaces it.
(concept :account/onboarding :the xyz.tonk.account/onboarding :as {:minted-at natural :custodian (option entity) :retired-at (option natural)})
(rule (deduce (?this :account/onboarding {:minted-at ?minted-at :custodian (option ?custodian) :retired-at (option ?retired-at)}))
  (?this :account/onboarding-minted-at ?minted-at)
  (?this :account/onboarding-custodian (option ?custodian))
  (?this :account/onboarding-retired-at (option ?retired-at)))

; `case:suspended`, `case:active`, `case:registered`, `case:retired` or `case:onboarding` — an entity label rather than text, so a typo cannot silently read as a different state. The first listed case any rule derives is the status.
(concept :account/status :the xyz.tonk.account/status :as entity)

; `account/status`: the claim `:account/status` above is the concept.

; Profile entity (as did:key) representing persistent identity on this device.
(concept :session/profile :the dialog.session/profile :as entity)

; Database session information
(concept :db/session :the xyz.tonk.db/session :as {:profile entity})
(rule (deduce (?this :db/session {:profile ?profile}))
  (?this :session/profile ?profile :in :session))

; The space this replica is a view of.
(concept :replica/subject :the xyz.tonk.replica/subject :as entity)

; The device profile holding it.
(concept :replica/profile :the xyz.tonk.replica/profile :as entity)

; A device profile's replica of a space.
(concept :space/replica :the xyz.tonk.space/replica :as {:subject entity :profile entity})
(rule (deduce (?this :space/replica {:subject ?subject :profile ?profile}))
  (?this :replica/subject ?subject)
  (?this :replica/profile ?profile))

; `tonk:blank` while seeding, `tonk:initialized` after.
(concept :replica/status :the xyz.tonk.replica/status :as entity)

; A replica's seeding status.
(concept :space/replica-status :the xyz.tonk.space/replica-status :as {:status entity})
(rule (deduce (?this :space/replica-status {:status ?status}))
  (?this :replica/status ?status))

; Always true while a pull runs; retracted when it settles.
(concept :space/replicating :the xyz.tonk.space/replicating :as boolean)

; A replication in flight on this device, keyed on the replica.
(concept :space/replicating-record :the xyz.tonk.space/replicating-record :as {:subject entity :replicating boolean})
(rule (deduce (?this :space/replicating-record {:subject ?subject :replicating ?replicating}))
  (?this :replica/subject ?subject :in :session)
  (?this :space/replicating ?replicating :in :session))

; A space an account provides through the access service.
(concept :space/provided :the xyz.tonk.space/provided :as {:provider entity})
(rule (deduce (?this :space/provided {:provider ?provider}))
  (?this :space/provider ?provider))

; A space the account registered on this branch provides.
(concept :space/owned :the xyz.tonk.space/owned :as {:owner entity})
(rule (deduce (?this :space/owned {:owner ?owner}))
  (?this :space/owner ?owner))

; A space provided by the account registered on this branch is owned.
(rule (deduce (?this :space/owner ?owner))
  (?this :space/provider ?owner)
  (?owner :account/registered _))

; `space/presence`: the claim `:space/presence` above is the concept.

; Where a space stands on this device.
; The YAML lists the cases in the attribute's type and the first a rule derives
; is read. An enum here is of keywords, and tonk's cases are entities, so a rule
; gives each case its rank and the lowest is the value.
(concept :space/presence-case :the xyz.tonk.space/presence-case :as {:rank natural :case entity})
(concept :space/presence-first :the xyz.tonk.space/presence-first :as {:rank natural :case entity})
(rule (deduce (?this :space/presence-first {:rank (min ?rank) :case ?case}))
  (?this :space/presence-case* {:rank ?rank :case ?case}))
(rule (deduce (?this :space/presence ?case))
  (?this :space/presence-first {:case ?case}))

; A space with a session is remote until a better-ranked case says otherwise.
(rule (deduce (?this :space/presence-case* {:rank 3 :case case:remote}))
  (?this :space/subject ?subject)
  (_ :session/profile ?profile :in :session))

; A space being pulled onto this device is replicating.
(rule (deduce (?this :space/presence-case* {:rank 1 :case case:replicating}))
  (?this :space/subject ?subject)
  (_ :session/profile ?profile :in :session)
  (?replica :replica/subject ?subject :in :session)
  (?replica :space/replicating _ :in :session))

; A replica still seeding its content branch.
(rule (deduce (?this :space/presence-case* {:rank 0 :case case:seeding}))
  (?this :space/subject ?subject)
  (_ :session/profile ?profile :in :session)
  (?replica :replica/subject ?subject :replica/profile ?profile)
  (?replica :replica/status tonk:blank))

; A replica held on this device is replicated.
(rule (deduce (?this :space/presence-case* {:rank 2 :case case:replicated}))
  (?this :space/subject ?subject)
  (_ :session/profile ?profile :in :session)
  (?replica :replica/subject ?subject :replica/profile ?profile))

; The account's status, from its registration facts.
; The YAML lists the cases in the attribute's type and the first a rule derives
; is read. An enum here is of keywords, and tonk's cases are entities, so a rule
; gives each case its rank and the lowest is the value.
(concept :account/status-case :the xyz.tonk.account/status-case :as {:rank natural :case entity})
(concept :account/status-first :the xyz.tonk.account/status-first :as {:rank natural :case entity})
(rule (deduce (?this :account/status-first {:rank (min ?rank) :case ?case}))
  (?this :account/status-case* {:rank ?rank :case ?case}))
(rule (deduce (?this :account/status ?case))
  (?this :account/status-first {:case ?case}))

; A locally custodied account is onboarding.
(rule (deduce (?this :account/status-case* {:rank 4 :case case:onboarding}))
  (?this :account/onboarding _))

; An onboarding account a real one replaced is retired.
(rule (deduce (?this :account/status-case* {:rank 3 :case case:retired}))
  (?this :account/onboarding _)
  (?this :account/onboarding-retired-at _))

; An enrolled account is registered.
(rule (deduce (?this :account/status-case* {:rank 2 :case case:registered}))
  (?this :account/registered _))

; An activated account is active.
(rule (deduce (?this :account/status-case* {:rank 1 :case case:active}))
  (?this :account/active _))

; A suspended account is suspended.
(rule (deduce (?this :account/status-case* {:rank 0 :case case:suspended}))
  (?this :account/suspended _))

; The X25519 `did:key:z6LS…` as an entity — the public half of the account secret, derived from it, so rotation publishes a new one. Cardinality-one: sealed rows name their own recipient, so no history is needed here.
(concept :account/sealed-inbox :the xyz.tonk.account/sealed-inbox :as entity)

; `account/sealed-inbox`: the claim `:account/sealed-inbox` above is the concept.

; The credential id the authenticator returns, at creation and on every assertion. What an assertion names to select this credential.
(concept :recovery/credential-id :the xyz.tonk.recovery/credential-id :as text)

; The WebAuthn `user.name` this credential was created with — the address, where one was given. What a passkey manager lists the entry under, so it is what a person recognises their own passkey by. Absent for a credential created without one, which the ceremony names with an opaque random string instead.
(concept :recovery/name :the xyz.tonk.recovery/name :as text)

; The WebAuthn `user.displayName`. Usually the same address as `name`; kept separately because WebAuthn keeps them separately and an authenticator may show either.
(concept :recovery/display-name :the xyz.tonk.recovery/display-name :as text)

; A passkey that can recover this account.
(concept :recovery/passkey :the xyz.tonk.recovery/passkey :as {:credential-id text :created-at natural :created-on text :name (option text) :display-name (option text)})
(rule (deduce (?this :recovery/passkey {:credential-id ?credential-id :created-at ?created-at :created-on ?created-on :name (option ?name) :display-name (option ?display-name)}))
  (?this :recovery/credential-id ?credential-id)
  (?this :recovery/created-at ?created-at)
  (?this :recovery/created-on ?created-on)
  (?this :recovery/name (option ?name))
  (?this :recovery/display-name (option ?display-name)))

; When the phrase was set up, unix seconds.
(concept :phrase/created-at :the xyz.tonk.recovery.phrase/created-at :as natural)

; The account's recovery phrase, which opens the account the way a passkey does.
(concept :recovery/phrase :the xyz.tonk.recovery/phrase :as {:created-at natural})
(rule (deduce (?this :recovery/phrase {:created-at ?created-at}))
  (?this :phrase/created-at ?created-at))

; When the authorization was minted, unix seconds. Distinct from the delegation's `notBefore`, which bounds validity: this records the act, so a re-issued grant with the same window still gets a new time.
(concept :device/created-at :the xyz.tonk.device/created-at :as natural)

; Human label, e.g. "Chrome on macOS". Kept here so a list renders offline rather than requiring a round trip.
(concept :device/title :the xyz.tonk.device/title :as text)

; Why the delegation exists — `case:device-link` for a device. An entity label rather than text, so a typo cannot silently read as a different reason.
; Duplicated from the delegation's signed `meta` because `meta` is NOT decomposed into facts: it rides inside the envelope and cannot be queried. The signed copy stays authoritative; this one lets a list filter without opening envelopes.
(concept :device/reason :the xyz.tonk.device/reason :as entity)

; One device's authorization to act for this account.
(concept :account/device-link :the xyz.tonk.account/device-link :as {:created-at natural :title text :reason entity})
(rule (deduce (?this :account/device-link {:created-at ?created-at :title ?title :reason ?reason}))
  (?this :device/created-at ?created-at)
  (?this :device/title ?title)
  (?this :device/reason ?reason))

; Who can open it — the recipient the bytes were sealed to. For a passkey envelope, the custody DID that passkey derives: only a fresh assertion of that passkey opens it.
(concept :secret/to :the xyz.tonk.secret/to :as entity)

; The sealed bytes.
(concept :secret/message :the xyz.tonk.secret/message :as bytes)

; Who sealed it, when that is known and worth recording. Optional because most sealing has no meaningful sender: a seed sealed to a recipient is just custody, and naming a sender would invent an author the seal does not bind. Set it only where provenance is real — the seal itself binds recipient and subject as associated data, so this is description, never authority.
(concept :secret/sender :the xyz.tonk.secret/sender :as entity)

; Ciphertext only its recipient can open.
(concept :secret/message-record :the xyz.tonk.secret/message-record :as {:to entity :message bytes :from (option entity)})
(rule (deduce (?this :secret/message-record {:to ?to :message ?message :from (option ?from)}))
  (?this :secret/to ?to)
  (?this :secret/message ?message)
  (?this :secret/sender (option ?from)))

; What this principal is: `tonk:space` for a space's signing key, `tonk:invite` for an invite principal's.
(concept :secret/kind :the xyz.tonk.secret/kind :as entity)

; The `secret:message` whose plaintext is this principal's ed25519 seed. Recovery reads it, opens it with the recipient's key, and re-derives the principal this entity names.
(concept :secret/seed :the xyz.tonk.secret/seed :as entity)

; A principal whose ed25519 seed is held sealed.
(concept :secret/principal :the xyz.tonk.secret/principal :as {:kind entity :seed entity})
(rule (deduce (?this :secret/principal {:kind ?kind :seed ?seed}))
  (?this :secret/kind ?kind)
  (?this :secret/seed ?seed))

; Who signed it.
(concept :ucan/issuer :the dialog.ucan/issuer :as text)

; Who receives the authority.
(concept :ucan/audience :the dialog.ucan/audience :as text)

; What the authority is over. A powerline — authority over anything — carries the any-subject DID rather than being absent, which keeps the lookup a plain equality.
(concept :ucan/subject :the dialog.ucan/subject :as text)

; The delegated command path, e.g. `/use/get`.
(concept :ucan/command :the dialog.ucan/command :as text)

; Unix seconds, absent when the delegation never expires.
(concept :ucan/expiration :the dialog.ucan/expiration :as natural)

; A delegation retained on this branch.
(concept :ucan/delegation :the xyz.tonk.ucan/delegation :as {:issuer text :audience text :subject text :command text :expiration (option natural)})
(rule (deduce (?this :ucan/delegation {:issuer ?issuer :audience ?audience :subject ?subject :command ?command :expiration (option ?expiration)}))
  (?this :ucan/issuer ?issuer)
  (?this :ucan/audience ?audience)
  (?this :ucan/subject ?subject)
  (?this :ucan/command ?command)
  (?this :ucan/expiration (option ?expiration)))

; A profile this device can open.
(concept :device/profile :the xyz.tonk.device/profile :as {:name text})
(rule (deduce (?this :device/profile {:name ?name}))
  (?this :roster/name ?name :in :session))

; Words that say a command. Asserted on the command itself.
(concept :intent/action :the xyz.tonk.intent/action :as {:name text})
(rule (deduce (?this :intent/action* {:name ?name}))
  (?this :action/name* ?name))

; The command that was run.
(concept :choice/command :the tonk.dialog.intent.choice/command :as entity)

; The words typed for the verb; empty when it was suggested from a noun.
(concept :choice/input :the tonk.dialog.intent.choice/input :as text)

; When it was run, so two runs are two choices.
(concept :choice/time :the tonk.dialog.intent.choice/time :as float)

; A command run from the palette, and the words typed for its verb.
(concept :intent/choice :the xyz.tonk.intent/choice :as {:command entity :input text :time float})
(rule (deduce (?this :intent/choice {:command ?command :input ?input :time ?time}))
  (?this :choice/command ?command)
  (?this :choice/input ?input)
  (?this :choice/time ?time))

; The command that was run.
(concept :pick/command :the tonk.dialog.intent.pick/command :as entity)

; The entity one of its arguments was filled with.
(concept :pick/value :the tonk.dialog.intent.pick/value :as entity)

; When it was run, so two runs are two picks.
(concept :pick/time :the tonk.dialog.intent.pick/time :as float)

; An entity a command run from the palette was given, for ranking the values the palette lists for that command.
(concept :intent/pick :the xyz.tonk.intent/pick :as {:command entity :value entity :time float})
(rule (deduce (?this :intent/pick {:command ?command :value ?value :time ?time}))
  (?this :pick/command ?command)
  (?this :pick/value ?value)
  (?this :pick/time ?time))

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

; Ask what a line typed in the command palette could mean.
;   :input - What was typed; empty asks what can be done without saying more.
;   :now - The caller's clock in milliseconds, for arguments that take the moment the command runs.
;   :max - How many readings at most.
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

; What a member of a command can be, where the palette was opened: rules derive
; them onto the command's intent. An entity member takes no typed text, so only
; what is derived here can be named.
;   :member - The member's name.
;   :is - The entity.
;   :label - What a person calls it; its entity is shown where it has none.
(concept :intent/value :the tonk.dialog.intent/value :as {:member text :is entity :label (option text)})

; A space on this account is one "pause sync" from the palette can name.
(rule (deduce (?intent :intent/value* {:member "space" :is ?named :label (option ?name)}))
  (?intent :tonk/intent {:command :xyz.tonk/pause-sync})
  (?named :space/subject _)
  (?named :space/name (option ?name)))

; A space on this account is one "make space public" from the palette can name.
(rule (deduce (?intent :intent/value* {:member "space" :is ?named :label (option ?name)}))
  (?intent :tonk/intent {:command :xyz.tonk.space/publish})
  (?named :space/subject _)
  (?named :space/name (option ?name)))

; A space on this account is one "make space private" from the palette can name.
(rule (deduce (?intent :intent/value* {:member "space" :is ?named :label (option ?name)}))
  (?intent :tonk/intent {:command :xyz.tonk.space/unpublish})
  (?named :space/subject _)
  (?named :space/name (option ?name)))

; A space on this account whose main branch syncs through an upstream.
(concept :space/synced :the xyz.tonk.space/synced :as {:home-address text})
(rule (deduce (?this :space/synced {:home-address ?home-address}))
  (?this :space/home-address ?home-address))

; `true` while the replica syncs, `false` while it is paused.
(concept :sync/enabled :the xyz.tonk.sync/enabled :as boolean)

; Whether this device syncs a replica, or has paused it.
(concept :replica/sync-enabled :the xyz.tonk.replica/sync-enabled :as {:enabled boolean})
(rule (deduce (?this :replica/sync-enabled {:enabled ?enabled}))
  (?this :sync/enabled ?enabled))

; `space/sync`: the claim `:space/sync` above is the concept.

; How a space syncs from this device.
; The YAML lists the cases in the attribute's type and the first a rule derives
; is read. An enum here is of keywords, and tonk's cases are entities, so a rule
; gives each case its rank and the lowest is the value.
(concept :space/sync-case :the xyz.tonk.space/sync-case :as {:rank natural :case entity})
(concept :space/sync-first :the xyz.tonk.space/sync-first :as {:rank natural :case entity})
(rule (deduce (?this :space/sync-first {:rank (min ?rank) :case ?case}))
  (?this :space/sync-case* {:rank ?rank :case ?case}))
(rule (deduce (?this :space/sync ?case))
  (?this :space/sync-first {:case ?case}))

; A space with no upstream lives only on this device.
(rule (deduce (?this :space/sync-case* {:rank 2 :case case:local}))
  (?this :space/subject ?subject))

; A space whose main branch syncs through an upstream is synced.
(rule (deduce (?this :space/sync-case* {:rank 1 :case case:synced}))
  (?this :space/home-address _))

; A synced space whose replica is paused on this device is paused.
(rule (deduce (?this :space/sync-case* {:rank 0 :case case:paused}))
  (?this :space/subject ?subject)
  (?this :space/home-address _)
  (_ :session/profile ?profile :in :session)
  (?replica :replica/subject ?subject :replica/profile ?profile)
  (?replica :sync/enabled false))

; A space on this account that syncs is one "invite" from the palette can let an agent into.
(rule (deduce (?intent :intent/value* {:member "space" :is ?named :label (option ?name)}))
  (?intent :tonk/intent {:command :xyz.tonk.space/invite-agent})
  (?named :space/subject _)
  (?named :space/home-address _)
  (?named :space/name (option ?name)))

; A space on this account that syncs is one "invite" from the palette can let an account into.
(rule (deduce (?intent :intent/value* {:member "space" :is ?named :label (option ?name)}))
  (?intent :tonk/intent {:command :xyz.tonk.space/invite-email})
  (?named :space/subject _)
  (?named :space/home-address _)
  (?named :space/name (option ?name)))

; What kind of space this is — `case:agent` for an agent space.
(concept :repo/kind :the xyz.tonk.repo/kind :as entity)

; A space on this account that is an agent's identity.
(concept :tonk/agent-space :the xyz.tonk/agent-space :as {:kind entity})
(rule (deduce (?this :tonk/agent-space {:kind ?kind}))
  (?this :repo/kind ?kind))

; The agent's name, its space's name.
(concept :agent/name :the xyz.tonk.agent/name :as text)

; An agent of this account, by its DID.
(concept :tonk/agent :the xyz.tonk/agent :as {:name text})
(rule (deduce (?this :tonk/agent {:name ?name}))
  (?this :agent/name ?name))

; A marked space on this account is an agent, named by its space.
(rule (deduce (?this :agent/name ?name))
  (?this :repo/kind case:agent)
  (?this :space/subject _)
  (?this :space/name (option ?named))
  ({:source ?named :fallback "Unnamed agent"} coalesce ?name))

; An agent of this account is one "invite" from the palette can name.
(rule (deduce (?intent :intent/value* {:member "agent" :is ?named :label ?name}))
  (?intent :tonk/intent {:command :xyz.tonk.space/invite-agent})
  (?named :agent/name ?name))

; A space on this account is one "rename space" from the palette can name.
(rule (deduce (?intent :intent/value* {:member "space" :is ?named :label (option ?name)}))
  (?intent :tonk/intent {:command :xyz.tonk/rename-repository})
  (?named :space/subject _)
  (?named :space/name (option ?name)))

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
