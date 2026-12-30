; views: those of tonk's core.yaml and tasks.yaml at 1d7b904, read after
; core.clj, issue.clj and tasks.clj. `issue.yaml` has none.
;
; How they are written:
; - A facet of `show:` is a relation of its own: `ui` of `tonk:member` is
;   `:member-view/ui`, `label` is `:member-view/label`. A caller names the one
;   it wants. A `directory` is of no entity, so its subject is a constant.
; - A nested display of this branch whose model is written in the template is a
;   read of that view. One on another branch, `with=`, or whose model is data,
;   stays the page's element `tonk-display`, with its attributes.
; - `on:<name>=<command>` is a handler that says the event's values itself, so
;   the `event!` declarations need no counterpart.
; - `; GAP:` marks what has no spelling or draws otherwise.
;
; GAP: a view holds no `<style>`, `<script>` or `<link>`: refused by the
; renderer. The styles of six views and the three scripts, each defining a
; custom element, ship with tonk's app: the styles are in views.css beside this.

; The hyphenated attributes of tonk's own elements, `copy-label` of
; `wa-copy-button` and `content-type` of `blob-media`, are taken because the
; page lists them: `listed.txt`, given to `Html::listing`.

; What a space with no home shows. YAML 180.
(concept :blank-view/ui :the xyz.tonk.blank.view/ui :as {:html any})

(view/html (?this :blank-view/ui ?view)
  (?this :tonk/blank {:subject ?subject})
  (?view = [:div {:class "blank-canvas"}
             [:blank-space {:data-subject ?subject}
               [:p "This space is empty. Paste this prompt into an agent with write access to create your first page."]
               [:blockquote "Make a reading list with a title, a link and a checkbox for each book."]
               [:footer [:span {:role "status"}] [:button {:type "button"} "Copy prompt"]]]]))

; The share link, with a button that copies it. YAML 379.
(concept :invitation-view/ui :the xyz.tonk.invitation.view/ui :as {:html any})

(view/html (?this :invitation-view/ui ?view)
  (?this :tonk/invitation {:link ?link})
  (?view = [:div {:class "invite-link"}
             [:wa-input {:class "invite-link__url" :label "Share link" :readonly true :value ?link}
               [:wa-copy-button {:slot "end" :class "invite-link__copy" :value ?link}]]]))

; Buttons for another scoped invitation; the element shows those of its
; `mode`. YAML 472.
(concept :connection-invite-controls-view/ui :the xyz.tonk.connection-invite-controls.view/ui :as {:html any})

(view/html (?this :connection-invite-controls-view/ui ?view)
  (?this :tonk/connection-invite-controls {:mode ?mode})
  (?view = [:agent-invite-controls {:mode ?mode
                                         :onmount (:tonk/agent-handoff! {:time .timeStamp})}
             [:button {:class "connection-invite-new" :data-invite-account ""
                       :data-invite-action "account activation" :hidden true}
               "create an account or sign in"]
             [:button {:class "connection-invite-new" :data-invite-action "retry" :hidden true
                       :onclick (:tonk/new-agent-invite! {:time .timeStamp})}
               "try again"]
             [:button {:class "connection-invite-new" :data-invite-action "new" :hidden true
                       :onclick (:tonk/new-agent-invite! {:time .timeStamp})}
               "new invite"]
             [:button {:class "connection-invite-new" :data-invite-action "sync" :hidden true
                       :onclick (:tonk/new-agent-invite! {:time .timeStamp})}
               "turn on sync"]]))

; How far an agent's invitation is, and the controls where there are some.
; YAML 433.
(concept :agent-handoff-state-view/ui :the xyz.tonk.agent-handoff-state.view/ui :as {:html any})

(view/html (?this :agent-handoff-state-view/ui ?view)
  (?this :tonk/agent-handoff-state {:status ?status})
  (?this :connection-invite-controls-view/ui {:html ?controls})
  (?view = [:div [:p {:data-agent-handoff-status ""} ?status] ... (distinct ?controls)]))

; Why this space cannot be shared. YAML 578.
(concept :share-blocked-view/ui :the xyz.tonk.share.blocked.view/ui :as {:html any})

(view/html (?this :share-blocked-view/ui ?view)
  (?this :tonk/share-blocked {:detail ?detail})
  (?view = [:div {:class "local-invite-notice"}
             [:span {:class "local-invite-notice__label"} "sharing unavailable"]
             [:p ?detail]]))

; The prompt to give an agent. YAML 647.
(concept :agent-invite-view/ui :the xyz.tonk.agent-invite.view/ui :as {:html any})

(view/html (?this :agent-invite-view/ui ?view)
  (?this :tonk/agent-invite {:name ?name :link ?link})
  (?view = [:agent-prompt {:link ?link}
             [:div {:class "agent-prompt"}
               [:div {:data-agent-mode "unsupported" :hidden true}
                 [:p {:class "agent-prompt__note"}
                   "this tool link is no longer supported. reload tonk, then create a new link and use "
                   [:code "tonk join"] "."]
                 [:button {:class "agent-prompt__new"
                           :onclick (:tonk/new-agent-invite! {:time .timeStamp})}
                   "new link"]]
               [:div {:data-agent-mode "scoped" :hidden true}
                 [:p "copy the prompt and give it to your tool. then tell it what you want to build."]
                 [:p {:class "agent-prompt__note"}
                   "anyone with this link can read and change this space until it expires or you revoke it. keep it private. you can close tonk after copying."]
                 [:div {:class "agent-prompt__action"}
                   [:wa-copy-button {:class "agent-prompt__copy" :copy-label "copy prompt"
                                     :success-label "prompt copied" :error-label "could not copy"
                                     :value ["You're helping build the \"" ?name "\" Tonk space.

Connect to the exact space this prompt came from:

  npx --yes @tonk/cli join '" ?link "'

This reusable bearer link contains a separate tool identity and the signed grants for this space. It does not sign the CLI into my account or create a human member. Keep it private. Run the command without CLI account login, browser approval, or account-switch flags. The command prints the chosen local name; use --name if you need a different local alias. Only report connected after it prints \"Agent connection confirmed\", which follows a successful pull and acknowledged receipt push. If interrupted, resume without the link using `npx --yes @tonk/cli --space NAME join`. If access expires or is revoked, ask me for a fresh link. Local data and offline edits remain available. Multiple holders of this link share the same invitation authority and receipt; create a new link for an independently revocable identity. The receipt does not establish exclusive use or online presence.

Then run `npx --yes @tonk/cli --space NAME status` and `npx --yes @tonk/cli help tutorial`. The command binds your original working directory to the connected space; elsewhere, pass --space with the printed local name. Ask me what I want to build. Use `npx --yes @tonk/cli` for each CLI command that changes data, schemas, or views; changes sync directly into this space. Finish with `npx --yes @tonk/cli space home <concept>` to put the result on the space home."]}
                     [:span {:slot "copy-icon" :aria-hidden "true"} "copy prompt"]
                     [:span {:slot "success-icon" :aria-hidden "true"} "prompt copied"]
                     [:span {:slot "error-icon" :aria-hidden "true"} "could not copy"]]]]]]))

; An agent's receipt. YAML 801.
(concept :agent-connection-view/ui :the xyz.tonk.agent-connection.view/ui :as {:html any})

(view/html (?this :agent-connection-view/ui ?view)
  (?this :tonk/agent-connection _)
  (?view = [:p {:data-this ?this}
             "agent setup confirmed — this confirms a completed sync, not whether the agent is online."]))

(concept :agent-connection-view/directory :the xyz.tonk.agent-connection.view/directory :as {:html any})

(view/html (tonk:agent-connection :agent-connection-view/directory ?view)
  (?connection :agent-connection-view/ui {:html ?receipt})
  (?view = [:div {:class "agent-connection-receipts" :aria-label "Agent connection receipts"}
             ... (distinct [:div ?receipt])]))

; A member's row in the roster, and the roster. YAML 900, 915.
(concept :member-view/ui :the xyz.tonk.member.view/ui :as {:html any})

(view/html (?this :member-view/ui ?view)
  (?this :tonk/member {:member ?member :role ?role :name ?name})
  (?view = [:div {:class "roster__row" :data-role ?role}
             [:span {:class "roster__identity"}
               [:span {:class "roster__name"} ?name]
               [:span {:class "roster__did" :title ?member} [:bdi ?member]]]
             [:span {:class "roster__role" :data-role ?role} ?role]]))

(concept :member-view/directory :the xyz.tonk.member.view/directory :as {:html any})

(view/html (tonk:member :member-view/directory ?view)
  (?member :member-view/ui {:html ?row})
  (?view = [:div {:class "roster"} ... (distinct ?row)]))

; The space's name: edited in place, as words, and as the tab's title.
; YAML 1255, 1317, 1323.
(concept :repository-view/ui :the xyz.tonk.repository.view/ui :as {:html any})

(view/html (?this :repository-view/ui ?view)
  (?this :tonk/repository {:name ?name})
  (?view = [:inline-editable {:class "workspace__title-input"
                              :value ?name
                              :data-subject ?this
                              :onchange (:tonk/rename-repository! {:space ?this :name .currentTarget.value})
                              :aria-label "Space name"}]))

; GAP: a label is words with no element around them. A view's markup is an
; element, so each label here stands in a `span`.
(concept :repository-view/label :the xyz.tonk.repository.view/label :as {:html any})

(view/html (?this :repository-view/label ?view)
  (?this :tonk/repository {:name ?name})
  (?view = [:span ?name]))

(concept :repository-view/title :the xyz.tonk.repository.view/title :as {:html any})

(view/html (?this :repository-view/title ?view)
  (?this :tonk/repository {:name ?name})
  (?view = [:tab-title {:text [?name " — Tonk"]}]))

; An inspector's tile, and the tile of no source. YAML 1356, 1364.
(concept :inspector-view/ui :the xyz.tonk.inspector.view/ui :as {:html any})

(view/html (?this :inspector-view/ui ?view)
  (?this :tonk/inspector {:source ?source})
  (?view = [:tonk-inspector {:source ?source}]))

(concept :inspector-view/directory :the xyz.tonk.inspector.view/directory :as {:html any})

(view/html (tonk:inspector :inspector-view/directory ?view)
  (?view = [:tonk-inspector]))

; YAML 1375.
(concept :portal-view/ui :the xyz.tonk.portal.view/ui :as {:html any})

(view/html (?this :portal-view/ui ?view)
  (?this :tonk/portal {:content ?content})
  (?view = [:tonk-portal {:content ?content}]))

; A component's loader, and every component's. YAML 1595, 1601.
(concept :component-view/ui :the xyz.tonk.component.view/ui :as {:html any})

(view/html (?this :component-view/ui ?view)
  (?this :tonk/component {:module ?module})
  (?view = [:tonk-component {:module ?module}]))

(concept :component-view/directory :the xyz.tonk.component.view/directory :as {:html any})

(view/html (tonk:component :component-view/directory ?view)
  (?component :tonk/component {:module ?module})
  (?view = [:div {:class "component-loader" :hidden true}
             ... (distinct [:tonk-component {:subject ?component :module ?module}])]))

; The route a tab matched, drawn on the same site. YAML 1842.
(concept :site-view/ui :the xyz.tonk.site.view/ui :as {:html any})

(view/html (?this :site-view/ui ?view)
  (?this :tonk/site {:concept ?concept})
  (?view = [:tonk-display {:entity ?this :model ?concept}]))

; The pages the routes name. YAML 2027, 2074, 2111, 2140, 2174.
; A space's home is what the name `tonk/space` points to: the blank canvas, until
; the space names a concept of its own. YAML 1682.
(concept :space-route-view/ui :the xyz.tonk.space.route.view/ui :as {:html any})

(view/html (?this :space-route-view/ui ?view)
  (?this :space/route {:replica ?replica :repo ?repo :branch ?branch})
  (id:tonk/space :name/referent ?home)
  (?view = [:tonk-display {:with [?branch "@" ?repo] :entity ?replica :model ?home}]))

(concept :workspace-shell-view/ui :the xyz.tonk.workspace.shell.view/ui :as {:html any})

(view/html (?this :workspace-shell-view/ui ?view)
  (?this :workspace/shell {:replica ?replica :repo ?repo :branch ?branch})
  (id:tonk/space :name/referent ?home)
  (tonk:migration :migration/left (option ?left))
  (tonk:migration :migration/reduced (option ?reduced))
  (?view = [:div {:class "workspace-shell"
                  :style "display:flex; flex-direction:column; min-height:100dvh;"}
             (option [:p {:class "migration-left"}
                       "This space was brought to a new version of Tonk, and not everything could be: "
                       [:a {:href "/xyz.tonk.migration/kept"} "what was left as it was (" ?left ")"]
                       "."])
             (option [:p {:class "migration-reduced"}
                       "Some views were brought over without a part of them: "
                       [:a {:href "/xyz.tonk.migration/without"} "what they go without (" ?reduced ")"]
                       "."])
             [:div {:class "display-view-slot"}
               [:tonk-display {:entity ?replica :model ?home :with [?branch "@" ?repo]}]]]))

; Everything the move from 0.5 left as it was, each with its reason.
(concept :migration-kept-view/directory :the xyz.tonk.migration.kept.view/directory :as {:html any})

(view/html (tonk:migration/kept :migration-kept-view/directory ?page)
  (?item :migration/kept* ?why)
  (?item :migration/name (option ?name))
  (?page = [:section {:class "migration-kept"}
             [:h1 "Left as it was"]
             [:p "These could not be brought to the new version. Nothing of them is lost: each is kept as it was, and is not in use."]
             ... (distinct [:p {:data-entity ?item} [:b (option ?name)] " " ?item " " ?why])]))

; Every view that was moved but for a part of it, each with that part.
(concept :migration-without-view/directory :the xyz.tonk.migration.without.view/directory :as {:html any})

(view/html (tonk:migration/without :migration-without-view/directory ?page)
  (?item :migration/without* ?what)
  (?item :migration/name (option ?name))
  (?page = [:section {:class "migration-without"}
             [:h1 "Moved without"]
             [:p "These are in use, without the part of them that is named here."]
             ... (distinct [:p {:data-entity ?item} [:b (option ?name)] " " ?item " " ?what])]))

(concept :directory-route-view/ui :the xyz.tonk.directory.route.view/ui :as {:html any})

(view/html (?this :directory-route-view/ui ?view)
  (?this :directory/route {:model ?model :repo ?repo :branch ?branch})
  (?view = [:tonk-display {:with [?branch "@" ?repo] :model ?model}]))

(concept :artifact-route-view/ui :the xyz.tonk.artifact.route.view/ui :as {:html any})

(view/html (?this :artifact-route-view/ui ?view)
  (?this :artifact/route {:entity ?entity :model ?model :repo ?repo :branch ?branch})
  (?view = [:tonk-display {:with [?branch "@" ?repo] :entity ?entity :model ?model}]))

(concept :adhoc-route-view/ui :the xyz.tonk.adhoc.route.view/ui :as {:html any})

(view/html (?this :adhoc-route-view/ui ?view)
  (?this :adhoc/route {:entity ?entity :model ?model :view ?facet :repo ?repo :branch ?branch})
  (?view = [:tonk-display {:with [?branch "@" ?repo] :entity ?entity :model ?model :view ?facet}]))

; The inspector of a space, and one placed as a tile. core.yaml 1355, 1365.
(concept :inspector-page-view/ui :the xyz.tonk.inspector.page.view/ui :as {:html any})

(view/html (?this :inspector-page-view/ui ?view)
  (?this :inspector/page {:repo ?repo :branch ?branch})
  (?view = [:tonk-inspector {:with [?branch "@" ?repo]}]))

(concept :inspector-view/ui :the xyz.tonk.inspector.view/ui :as {:html any})

(view/html (?this :inspector-view/ui ?view)
  (?this :tonk/inspector {:source ?source})
  (?view = [:tonk-inspector {:source ?source}]))

; An asset's bytes, fetched and shown by the element. YAML 2283, 2306.
; GAP: `with={dom.host/with}`, the branch the display stands on: a view has no
; host to read, so the element finds its branch itself.
(concept :blob-view/ui :the xyz.tonk.blob.view/ui :as {:html any})

(view/html (?this :blob-view/ui ?view)
  (?this :tonk/blob {:content-type ?type :name ?name})
  (?view = [:div {:subject ?this}
             [:blob-media {:entity ?this :content-type ?type :name ?name}]]))

(concept :asset-view/ui :the xyz.tonk.asset.view/ui :as {:html any})

(view/html (?this :asset-view/ui ?view)
  (?this :tonk/asset _)
  (?this :blob-view/ui {:html ?blob})
  (?view = [:div ?blob]))

; Labels. YAML 2933, 2955, 3194.
(concept :account-view/label :the xyz.tonk.account.view/label :as {:html any})

(view/html (?this :account-view/label ?view)
  (?this :member/account {:name ?name})
  (?view = [:span ?name]))

(concept :library-component-view/label :the xyz.tonk.library.component.view/label :as {:html any})

(view/html (?this :library-component-view/label ?view)
  (?this :library/component {:name ?name})
  (?view = [:span ?name]))

(concept :state-view/label :the xyz.tonk.state.view/label :as {:html any})

(view/html (?this :state-view/label ?view)
  (?this :tonk/state {:status ?status})
  (?view = [:span ?status]))

; The tasks console. tasks.yaml 32.
(concept :tasks-console-view/ui :the xyz.tonk.tasks.console.view/ui :as {:html any})

(view/html (?this :tasks-console-view/ui ?view)
  (?this :tasks/console {:repo ?repo :branch ?branch})
  (?view = [:task-console {:with [?branch "@" ?repo]}]))

; GAP: the fallback view of every concept, `tonk:_`, whose directory shows one
; page for each entity of the model its host names, `model={dom.host/model}`. A
; view reads a relation written in it, not one its host names. YAML 42.
