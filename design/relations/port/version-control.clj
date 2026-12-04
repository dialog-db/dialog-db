; version-control: browse a space's revision history and discuss its
; checkpoints. Ported from tonk's
; rust/tonk-core/assets/library/version-control.yaml (265 lines). Form by
; form, in the source's order. Conventions: FINDINGS.md.
;
; PROPOSED: descriptions are comments, as in issue.clj.
;
; Dialog already keeps the history: every commit writes a signed revision
; record into the branch's own tree, and dialog projects each record's fields
; at query time through built-in rules (`dialog.revision/*`). Nothing here
; stores a revision. The concepts below only NAME those derived relations so a
; view can render them, the same history `tonk log` lists from the CLI.
;
; What this component adds is the conversation around a revision: a comment
; is its own entity pointing at the revision it is about. A revision entity is
; content-derived and the same on every replica, so a comment written on one
; device lands on the same checkpoint everywhere the space syncs to.
;
; The page lives at `/console/history`, and `/console/history/<revision>`
; selects one. `<vc-history>` draws the graph: the view renders every
; revision, edge, head, comment and member as a hidden data row inside it
; (data in), and it reports a new or withdrawn comment as a bubbling event
; bound to a command below (actions out).
;
; A comment is itself a write, so it mints a revision of its own. Git keeps
; notes on a separate ref for exactly this reason; here they share the
; branch, so the graph shows them as ordinary commits.

; The history dialog derives. None of these attributes is ever stored, and
; the `dialog.` namespace is reserved, so nothing can assert them.
;
; A `claim` is "a claim that you can look up or assert". These can be
; looked up and never asserted: dialog derives them and refuses a write
; into `dialog.`. The claim cannot say so. See FINDINGS.md "claims of
; derived attributes".

; The operator (session key) that minted the revision.
(claim (entity :dialog.revision/issuer entity)
  {:the :dialog.revision/issuer :cardinality :one})

; The profile the issuer acted for.
(claim (entity :dialog.revision/authority entity)
  {:the :dialog.revision/authority :cardinality :one})

; Causal depth: one more than the deepest parent. Every revision sorts
; after the revisions it built on.
;
; PROPOSED: a sized type, `natural:64`, kept as the source spells it; the
; sketch names only unsized types.
(claim (entity :dialog.revision/edition natural:64)
  {:the :dialog.revision/edition :cardinality :one})

; A revision of the branch, projected from its signed record. `this` is the
; revision entity, derived from its version and the same on every replica.
; Records that do not verify are not projected, so a forged attribution
; never shows up here.
;
; Pinned to `tonk:version-control/revision` in the source; the relation
; name stands for the pin (PROPOSED, as in prose-editor.clj). YAML 27-48.
(query (?revision :version-control/revision {:issuer ?issuer
                                             :authority ?authority
                                             :edition ?edition})
  (?revision :dialog.revision/issuer ?issuer
             :dialog.revision/authority ?authority
             :dialog.revision/edition ?edition))

; The revisions a revision was built on: one for a commit, two for a merge,
; none for the first.
;
; A revision this one was built on. `pick: :all`.
;
; A one-field concept in the source; the claim is the whole of it, and
; `:version-control/parent` below is only the name the row view hangs off.
; YAML 50-60.
(claim (entity :dialog.revision/parent entity)
  {:the :dialog.revision/parent :cardinality :many})

; Where a branch points now. `this` is the branch.

; The branch's name.
(claim (entity :dialog.branch/name text)
  {:the :dialog.branch/name :cardinality :one})

; The revision the branch points at.
;
; Claimed again: meta.clj claims `:dialog.branch/revision` over the same
; `dialog.branch/revision`, and core.clj does under `db/branch`. A space
; with both libraries installed has two identical claims. See FINDINGS.md
; "one attribute, several claims". YAML 62-73.
(claim (entity :dialog.branch/revision entity)
  {:the :dialog.branch/revision :cardinality :one})

(query (?branch :version-control/head {:name ?name :revision ?revision})
  (?branch :dialog.branch/name ?name
           :dialog.branch/revision ?revision))

; Comments on a checkpoint.

; The revision the comment is about.
(claim (entity :comment/revision entity)
  {:the :xyz.tonk.version-control.comment/revision :cardinality :one})

; What the comment says.
(claim (entity :comment/body text)
  {:the :xyz.tonk.version-control.comment/body :cardinality :one})

; When it was written, in milliseconds since the Unix epoch.
(claim (entity :comment/time float)
  {:the :xyz.tonk.version-control.comment/time :cardinality :one})

; The profile that wrote it, the same identity a revision's `authority`
; names.
(claim (entity :comment/author entity)
  {:the :xyz.tonk.version-control.comment/author :cardinality :one})

; A remark someone left on one revision of the space. YAML 77-96.
(query (?comment :version-control/comment {:revision ?revision
                                           :body ?body
                                           :time ?time
                                           :author ?author})
  (?comment :comment/revision ?revision
            :comment/body ?body
            :comment/time ?time
            :comment/author ?author))

; Who is writing, read off the session the rule runs in. Pinned to the
; session entity dialog stamps before every query.
;
; The profile the current session acts for. The profile, as an entity.
;
; A one-field concept; the claim is the whole of it. core.clj claims
; `dialog.session/profile` too, under `db/session`. YAML 98-107.
(claim (entity :dialog.session/profile entity)
  {:the :dialog.session/profile :cardinality :one})

; Leave a comment on a revision.
;   revision: The revision to comment on.
;   body: What the comment says.
;   time: When it was written, in milliseconds since the Unix epoch.
; YAML 109-123.
(claim ([:action] :version-control/comment-on {:revision entity :body text :time float})
  {:the :xyz.tonk.version-control/comment-on :in :control :cardinality :many})

; The comment takes the command's own entity: it is derived from the
; command's content, and the time in it makes every comment distinct.
;
; A comment-on becomes a comment by whoever asked.
;
; The command here has no entity of its own (its subject is `:action`), so
; the comment's entity is derived from the same three values with
; `entity/from`, as the sketch's create rule does. Same uniqueness, a
; different entity than the source mints. YAML 125-134.
(assert (?comment :comment/revision ?revision
                  :comment/body ?body
                  :comment/time ?time
                  :comment/author ?author)
  (:action :version-control/comment-on {:revision ?revision :body ?body :time ?time})
  (?session :dialog.session/profile ?author)
  ({:revision ?revision :body ?body :time ?time} entity/from ?comment))

; Withdraw a comment you left on a revision.
;   comment: The comment to withdraw.
; YAML 136-142.
(claim ([:action] :version-control/uncomment {:comment entity})
  {:the :xyz.tonk.version-control/uncomment :in :control :cardinality :many})

; The command withdraws only a comment the asking session's profile wrote.
; That keeps the button honest; it is not an access boundary, since anyone
; who can write to the space can retract the comment's facts directly.
;
; An uncomment withdraws the asker's own comment.
;
; The source retracts through the concept (`retract!: version-control/
; comment`), which names every field once. Here the retracted facts are
; listed, and the premise that binds them lists them again. YAML 144-156.
(retract (?comment :comment/revision ?revision
                   :comment/body ?body
                   :comment/time ?time
                   :comment/author ?author)
  (:action :version-control/uncomment {:comment ?comment})
  (?comment :version-control/comment {:revision ?revision
                                      :body ?body
                                      :time ?time
                                      :author ?author})
  (?session :dialog.session/profile ?author))

; `event!: &on/vc-comment` (type "vc-comment"; revision, body and time from
; `.detail.*`) and `event!: &on/vc-uncomment` (type "vc-uncomment"; comment
; from `.detail.comment`) are inline in the console view below. YAML
; 158-168.

; The rows `<vc-history>` reads. Each is an empty element whose attributes
; carry one row; the element never shows them.
;
; Six views of facet `vc-row`, one per model. Each model's `vc-row` is the
; only view it has here, but `:version-control/revision` etc. are also the
; names of the data queries above, so each row view is its own relation
; (`…-row`) rather than a second `:html/render` definition under the
; model's name. PROPOSED: `:html/data-x` for the source's `html:data-x`,
; which forces the binding through setAttribute. YAML 170-211.

(query (?revision :version-control/revision-row ?view)
  (?revision :version-control/revision {:issuer ?issuer
                                        :authority ?authority
                                        :edition ?edition})
  (?view :html/render
    [:i {:class "vc-revision-row"
         :html/data-revision ?revision
         :html/data-edition ?edition
         :html/data-issuer ?issuer
         :html/data-authority ?authority}]))

; One row per parent edge: a revision with two parents renders two rows,
; as the source's view does (one row per claim of a `pick: :all` field).
(query (?revision :version-control/parent-row ?view)
  (?revision :dialog.revision/parent ?parent)
  (?view :html/render
    [:i {:class "vc-parent-row"
         :html/data-revision ?revision
         :html/data-parent ?parent}]))

(query (?branch :version-control/head-row ?view)
  (?branch :version-control/head {:name ?name :revision ?revision})
  (?view :html/render
    [:i {:class "vc-head-row"
         :html/data-branch ?branch
         :html/data-name ?name
         :html/data-revision ?revision}]))

(query (?comment :version-control/comment-row ?view)
  (?comment :version-control/comment {:revision ?revision
                                      :body ?body
                                      :time ?time
                                      :author ?author})
  (?view :html/render
    [:i {:class "vc-comment-row"
         :html/data-comment ?comment
         :html/data-revision ?revision
         :html/data-body ?body
         :html/data-time ?time
         :html/data-author ?author}]))

(query (?session :version-control/session-row ?view)
  (?session :dialog.session/profile ?profile)
  (?view :html/render
    [:i {:class "vc-session-row" :html/data-profile ?profile}]))

; Members name the profiles that wrote revisions and comments, when a
; member's account is the profile itself.
;
; A row view this library adds to core's `member/account` (core.clj). core
; already gives `member/account` a `label` view; this is a second HTML
; view of the same relation, so it is its own relation name.
(query (?member :version-control/member-row ?view)
  (?member :member/account {:name ?name})
  (?view :html/render
    [:i {:class "vc-member-row" :html/data-member ?member :html/data-name ?name}]))

; The console page: `/console/history`, or one revision selected at
; `/console/history/<revision>`. One route model serves both, so the
; revision is optional.
;
; The history console (`/console/history[/<revision>]`).
;   repo: The space repository, picked off the site entity.
;   branch: The space branch, picked off the site entity.
;   entity (maybe): The selected revision from the path, picked off the
;   site entity.
;
; The source's `maybe:` is on the concept; here it is on the read, as the
; sketch puts it. The site claims (`:site/repo` …) are core's (core.clj).
; The source re-declares the three site attributes here; this does not.
; YAML 213-232.
(query (?site :version-control/console {:repo ?repo :branch ?branch :entity ?entity})
  (?site :site/repo ?repo
         :site/branch ?branch
         :site/entity (option ?entity)))

; The console view. The source's template is `./version-control/console.html`,
; 219 lines, of which 204 are a <style> element; the style is kept as text
; and the markup is written in place.
;
; DOES NOT FIT: `with="{branch}@{repo}"` on each nested display: render
; the rows from the space and branch the route names, not the branch the
; query runs on. A query here reads the branch it is run against; there is
; no form for reading another. Six occurrences. Written without it. Source:
;   <tonk-display with="{branch}@{repo}" model=version-control/revision view=vc-row>
;
; PROPOSED: several `...` splices in one template. Each splices every value
; its own variable takes, independently of the others; the sketch shows a
; single splice and does not say what several group by. Written out as
; premises, the six reads join into a cross product of every revision,
; parent, head, comment, session and member before anything is spliced.
;
; `html:selected={entity}` with `entity` absent: the source leaves the
; attribute off. Here `?entity` is optional, and an attribute whose value
; is unbound is left off (PROPOSED, the same reading as `option`).
; YAML 234-237 and version-control/console.html.
(query (?site :version-control/console ?view)
  (?site :version-control/console {:repo ?repo :branch ?branch :entity ?entity})
  (?r :version-control/revision-row {:html/render ?revisions})
  (?p :version-control/parent-row {:html/render ?parents})
  (?h :version-control/head-row {:html/render ?heads})
  (?c :version-control/comment-row {:html/render ?comments})
  (?s :version-control/session-row {:html/render ?sessions})
  (?m :version-control/member-row {:html/render ?members})
  (?view :html/render
    [:div
      [:style "…"] ; version-control/console.html lines 1-204, unchanged text
      [:vc-history {:html/branch ?branch
                    :html/selected ?entity
                    :onvc-comment (:action :version-control/comment-on
                                    {:revision .detail.revision
                                     :body .detail.body
                                     :time .detail.time})
                    :onvc-uncomment (:action :version-control/uncomment
                                      {:comment .detail.comment})}
        [:div {:class "vc-data" :hidden true}
          ... ?revisions
          ... ?parents
          ... ?heads
          ... ?comments
          ... ?sessions
          ... ?members]]]))

; Routes. The source writes two `route!` rows pinned to
; `tonk:version-control/route/history` and `…/revision`, each naming the
; route model by its pinned concept URI.
;
; PROPOSED: a relation name as a value. `:route/concept` held the route
; model's concept entity; there is no concept, so it holds the relation's
; name, `:version-control/console`, and the shell reads that relation on
; the tab's site. Whether a relation name is a value a fact can hold is
; not said by the sketch. PROPOSED: pinned URIs as literal subjects, as in
; prose-editor.clj. YAML 239-247.
(assert (tonk:version-control/route/history
          :route/path "/console/history"
          :route/concept :version-control/console))

(assert (tonk:version-control/route/revision
          :route/path "/console/history/{*entity}"
          :route/concept :version-control/console))

; Draws a branch's revision graph from hidden data rows, with a detail pane
; for the selected revision and its comments.
;
; Element published under `id:vc-history`; PROPOSED forms as in
; prose-editor.clj. `attribute` is the defaults dictionary. YAML 249-265.
(assert
  [(?element :element/description
     "Draws a branch's revision graph from hidden data rows, with a detail pane for the selected revision and its comments."
     :element/attribute {:selected "" :branch "main" :base "/console/history"}
     :element/method
     {:connected (include/text "./version-control/connected.js")
      :disconnected (include/text "./version-control/disconnected.js")
      :attribute-changed (include/text "./version-control/attribute-changed.js")
      :schedule (include/text "./version-control/schedule.js")
      :read (include/text "./version-control/read.js")
      :layout (include/text "./version-control/layout.js")
      :render (include/text "./version-control/render.js")
      :detail (include/text "./version-control/detail.js")
      :rails (include/text "./version-control/rails.js")
      :navigate (include/text "./version-control/navigate.js")})
   (id:vc-history :name/entity ?element)])
