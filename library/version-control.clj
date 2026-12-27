; version-control: a space's revision history, and the talk about its
; checkpoints, from tonk's rust/tonk-core/assets/library/version-control.yaml at
; 1d7b904. Read after core.
;
; Dialog keeps the history: a commit writes a signed revision, and dialog
; derives its fields when they are read, `dialog.revision/*`. Nothing here
; stores a revision. A comment is an entity of its own that points at one.
; A comment is itself a write, so it makes a revision of its own.

; The operator that made the revision.
(claim :revision/issuer :the dialog.revision/issuer :as entity)

; The profile the operator acted for.
(claim :revision/authority :the dialog.revision/authority :as entity)

; One more than the deepest parent's.
(claim :revision/edition :the dialog.revision/edition :as natural64)

; A revision this one was built on: one for a commit, two for a merge.
(claim :revision/parent* :the dialog.revision/parent :as entity)

; A revision of the branch, the same entity on every replica.
(claim :version-control/revision :the xyz.tonk.version-control/revision :as {:issuer entity :authority entity :edition natural64})
(assert (?this :version-control/revision {:issuer ?issuer :authority ?authority :edition ?edition})
  (?this :revision/issuer ?issuer)
  (?this :revision/authority ?authority)
  (?this :revision/edition ?edition))

; Where a branch points now. The branch is dialog's, in the session.
(claim :version-control/head :the xyz.tonk.version-control/head :as {:name text :revision entity})
(assert (?this :version-control/head {:name ?name :revision ?revision})
  (?this :branch/name ?name :in :session)
  (?this :branch/revision ?revision :in :session))

; The revision a comment is about.
(claim :comment/revision :the xyz.tonk.version-control.comment/revision :as entity)

; What the comment says.
(claim :comment/body :the xyz.tonk.version-control.comment/body :as text)

; When it was written, in milliseconds since the Unix epoch.
(claim :comment/time :the xyz.tonk.version-control.comment/time :as float)

; The profile that wrote it, as a revision's authority names one.
(claim :comment/author :the xyz.tonk.version-control.comment/author :as entity)

; A remark someone left on one revision of the space.
(claim :version-control/comment :the xyz.tonk.version-control/comment :as {:revision entity :body text :time float :author entity})
(assert (?this :version-control/comment {:revision ?revision :body ?body :time ?time :author ?author})
  (?this :comment/revision ?revision)
  (?this :comment/body ?body)
  (?this :comment/time ?time)
  (?this :comment/author ?author))

; Leave a comment on a revision.
;   :revision - The revision to comment on.
;   :body - What the comment says.
;   :time - When it was written, in milliseconds since the Unix epoch.
(claim :version-control/comment-on :the xyz.tonk.version-control/comment-on :as {:revision entity :body text :time float})

; The comment is the entity of the command that asked for it, which its content
; names: the time in it tells two comments apart. Its author is the profile the
; session acts for.
(induce {:when   #{(?this :version-control/comment-on! {:revision ?revision :body ?body :time ?time})
                   (_ :session/profile ?author :in :session)}
         :assert #{(?this :comment/revision ?revision)
                   (?this :comment/body ?body)
                   (?this :comment/time ?time)
                   (?this :comment/author ?author)}})

; Withdraw a comment you left.
;   :comment - The comment to withdraw.
(claim :version-control/uncomment :the xyz.tonk.version-control/uncomment :as {:comment entity})

; Only a comment the asking session's profile wrote. This keeps the button
; honest and is no boundary: whoever writes to the space can retract the facts.
(induce {:when    #{(_ :version-control/uncomment! {:comment ?this})
                    (?this :comment/revision ?revision)
                    (?this :comment/body ?body)
                    (?this :comment/time ?time)
                    (?this :comment/author ?author)
                    (_ :session/profile ?author :in :session)}
         :retract #{(?this :comment/revision ?revision)
                    (?this :comment/body ?body)
                    (?this :comment/time ?time)
                    (?this :comment/author ?author)}})

; The rows <vc-history> reads, each an empty element whose attributes are one
; row.
; GAP (#2107): the YAML's handlers stand on <vc-history> and read the revision
; or the comment off the event. An entity comes from a view's premises, so each
; stands on the row of its entity, and `detail.js` has to send its event from
; that row.
(claim :vc-row/revision :the xyz.tonk.vc-row/revision :as {:html any})
(view/html (?this :vc-row/revision ?row)
  (?this :version-control/revision {:issuer ?issuer :authority ?authority :edition ?edition})
  (?row = [:i {:class "vc-revision-row" :data-revision ?this :data-edition ?edition
               :data-issuer ?issuer :data-authority ?authority
               :onvc-comment (:version-control/comment-on! {:revision ?this
                                                            :body .detail.body
                                                            :time .detail.time})}]))

(claim :vc-row/head :the xyz.tonk.vc-row/head :as {:html any})
(view/html (?this :vc-row/head ?row)
  (?this :version-control/head {:name ?name :revision ?revision})
  (?row = [:i {:class "vc-head-row" :data-branch ?this :data-name ?name :data-revision ?revision}]))

(claim :vc-row/comment :the xyz.tonk.vc-row/comment :as {:html any})
(view/html (?this :vc-row/comment ?row)
  (?this :version-control/comment {:revision ?revision :body ?body :time ?time :author ?author})
  (?row = [:i {:class "vc-comment-row" :data-comment ?this :data-revision ?revision
               :data-body ?body :data-time ?time :data-author ?author
               :onvc-uncomment (:version-control/uncomment! {:comment ?this})}]))

(claim :vc-row/session :the xyz.tonk.vc-row/session :as {:html any})
(view/html (?this :vc-row/session ?row)
  (?this :session/profile ?profile :in :session)
  (?row = [:i {:class "vc-session-row" :data-profile ?profile}]))

(claim :vc-row/member :the xyz.tonk.vc-row/member :as {:html any})
(view/html (?this :vc-row/member ?row)
  (?this :member/account {:name ?name})
  (?row = [:i {:class "vc-member-row" :data-member ?this :data-name ?name}]))

; The history console, `/console/history[/<revision>]`. One route model serves
; both, so the revision is optional.
(claim :version-control/console :the xyz.tonk.version-control/console :as {:repo text :branch text :entity (option entity)})
(assert (?site :version-control/console {:repo ?repo :branch ?branch :entity ?entity})
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session)
  (?site :site/entity (option ?entity) :in :session))

; The page. The parents are spread here: a revision has as many rows as it has
; parents, and a view is one a subject.
; GAP: the YAML reads each set on the space's branch, `with="{branch}@{repo}"`.
; These are read on the branch the view is.
; An element that mentions an absent value is not drawn, so `:selected ?entity`
; would leave out the page with no revision selected: it is empty then, as the
; element's own default is.
(claim :vc-console/ui :the xyz.tonk.vc-console/ui :as {:html any})
(view/html (?site :vc-console/ui ?page)
  (?site :version-control/console {:branch ?branch :entity (option ?entity)})
  ({:source ?entity :fallback ""} coalesce ?selected)
  (?r :vc-row/revision {:html ?revisions})
  (?child :revision/parent* ?parent)
  (?h :vc-row/head {:html ?heads})
  (?c :vc-row/comment {:html ?comments})
  (?s :vc-row/session {:html ?sessions})
  (?m :vc-row/member {:html ?members})
  (?page = [:vc-history {:branch ?branch
                         :selected ?selected}
             [:div {:class "vc-data" :hidden true}
               [:div ... #{?revisions}]
               [:div ... #{[:i {:class "vc-parent-row" :data-revision ?child :data-parent ?parent}]}]
               [:div ... #{?heads}]
               [:div ... #{?comments}]
               [:div ... #{?sessions}]
               [:div ... #{?members}]]]))

(assert (tonk:version-control/route/history
          :route/path "/console/history"
          :route/concept :xyz.tonk.version-control/console))
(assert (tonk:version-control/route/revision
          :route/path "/console/history/{*entity}"
          :route/concept :xyz.tonk.version-control/console))

; Draws the revision graph from the hidden rows, with a pane for the revision
; selected and its comments.
(assert (id:vc-history :name/referent tonk:element/vc-history))
(assert (tonk:element/vc-history :element/description
          "Draws a branch's revision graph from hidden data rows, with a detail pane for the selected revision and its comments."))
(assert (tonk:element/vc-history :element/attribute {"selected" ""}))
(assert (tonk:element/vc-history :element/attribute {"branch" "main"}))
(assert (tonk:element/vc-history :element/attribute {"base" "/console/history"}))
(assert (tonk:element/vc-history :element/method {"connected" "@include ./version-control/connected.js"}))
(assert (tonk:element/vc-history :element/method {"disconnected" "@include ./version-control/disconnected.js"}))
(assert (tonk:element/vc-history :element/method {"attribute-changed" "@include ./version-control/attribute-changed.js"}))
(assert (tonk:element/vc-history :element/method {"schedule" "@include ./version-control/schedule.js"}))
(assert (tonk:element/vc-history :element/method {"read" "@include ./version-control/read.js"}))
(assert (tonk:element/vc-history :element/method {"layout" "@include ./version-control/layout.js"}))
(assert (tonk:element/vc-history :element/method {"render" "@include ./version-control/render.js"}))
(assert (tonk:element/vc-history :element/method {"detail" "@include ./version-control/detail.js"}))
(assert (tonk:element/vc-history :element/method {"rails" "@include ./version-control/rails.js"}))
(assert (tonk:element/vc-history :element/method {"navigate" "@include ./version-control/navigate.js"}))
