; profile-views: the 28 views of tonk's profile.yaml at 1d7b904, read after
; profile.clj. Written as views.clj is, whose head says how, and:
;
; - Every nested `tonk-display` stays the page's element, those of this branch
;   too. profile's styles and scripts find them by `model`, `view` and
;   `data-state`, and their slots say what stands while there is no row.
; - GAP (#2115): a view makes no SVG. The logotype and the chevron are the
;   element `tonk-icon`, with `data-name` `logo`, `down` or `right`, to ship with
;   tonk's app.
; - A field that may be missing is `(option ?name)` where it is drawn: the
;   attribute is left out, as the YAML leaves it, and a label built around it too.
; - An attribute that only has to be there is `""`: a `data-…` given `true` is
;   drawn `="true"`.
; - GAP: a view is one element. `space/chrome` has six, so they stand in a `div`.
; - The styles are in profile-views.css, by view.

; YAML 359, `directory`.
(concept :space-view/directory :the xyz.tonk.space.view/directory :as {:html any})

(view/html (tonk:space :space-view/directory ?view)
  (?this :tonk/space {:subject ?subject :pinned (option ?pinned) :opened (option ?opened) :owner (option ?owner) :presence (option ?presence) :name (option ?name) :sync (option ?sync) :provider (option ?provider) :founded-at (option ?founded-at)})
  (?view = [:hub-collection {:class "hub-rows"
                             :with "main@profile:tonk"
                             :data-spaces-view ""
                             :aria-label "spaces"}
             ... (distinct [:div {:class "hub-row space-card"
                        :data-pinned (option ?pinned)
                        :data-opened (option ?opened)
                        :data-presence (option ?presence)
                        :data-space-subject ?subject
                        :data-id ?this}
                   [:h3 {:data-space-group "" :hidden true}]
                   [:div {:class "hub-row-line"}
                     [:a {:class "hub-open hub-launch"
                          :href ["/space/" ?subject]
                          :target "_blank"
                          :rel "noopener"}
                       [:span {:class "hub-disc" :role "img" :data-sync-case (option ?sync)}]
                       [:span {:class "hub-name" :title (option ?name)} (option ?name)]
                       [:span {:class "hub-meta" :data-space-opened ""}]
                       [:span {:class "hub-sr"} "opens in a new tab"]]
                     [:button {:type "button"
                               :class "hub-btn hub-toggle"
                               :aria-label (option ["Manage " ?name])
                               :aria-expanded "false"
                               :aria-controls ["body-" ?subject]
                               :disabled true}
                       [:span {:data-manage-label ""} "Manage"]
                       [:tonk-icon {:class "hub-ic" :data-name "down" :aria-hidden "true"}]]]
                   [:div {:class "hub-fold"}
                     [:div {:class "hub-fold-in"}
                       [:div {:class "hub-body" :id ["body-" ?subject] :inert true}
                         [:div {:class "hub-sections" :role "group" :aria-label (option ["Manage " ?name])}
                           [:button {:class "hub-btn"
                                     :type "button"
                                     :data-section "members"
                                     :aria-pressed "true"}
                             "Members"]
                           [:button {:class "hub-btn"
                                     :type "button"
                                     :data-section "sharing"
                                     :aria-pressed "false"}
                             "Sharing"]
                           [:button {:class "hub-btn"
                                     :type "button"
                                     :data-section "settings"
                                     :aria-pressed "false"}
                             "Settings"]]
                         [:space-access {:data-space ?subject :data-name (option ?name)}]
                         [:personal-link {:hidden true}]
                         [:space-links {:data-space ?subject :data-name (option ?name) :hidden true}]
                         [:space-actions {:class "hub-own" :hidden true}
                           [:button {:class "hub-btn" :type "button" :data-space-pin ""}
                             "pin space"]
                           [:button {:class "hub-btn" :type "button" :data-space-rename-open ""}
                             "rename"]
                           [:button {:class "hub-btn" :type "button" :data-space-duplicate-open ""}
                             "duplicate"]
                           [:space-remove {:data-space-subject ?subject
                                           :data-space-name (option ?name)
                                           :data-space-provider (option ?provider)
                                           :data-space-founded (option ?founded-at)
                                           :data-space-owner (option ?owner)}
                             [:button {:class "hub-btn"
                                       :type "button"
                                       :data-space-remove-open ""
                                       :disabled true}
                               "checking"]
                             [:hub-row-task {:hidden true
                                             :role "group"
                                             :class "hub-ask"
                                             :data-space-remove-dialog ""
                                             :aria-label "confirm leaving space"}
                               [:form {:id ["remove-" ?subject]
                                       :class "remove-form"
                                       :data-remove ?subject}
                                 "Leave " (option ?name) "? This removes the space and its local data from this device. You'll need another invite link to join again. Other members keep access."]
                               [:p {:class "space-create-error"
                                    :data-space-remove-error ""
                                    :role "alert"}]
                               [:button {:class "hub-btn" :type "button" :data-row-cancel ""}
                                 "not now"]
                               [:button {:class "hub-btn hub-btn--ring"
                                         :type "submit"
                                         :form ["remove-" ?subject]
                                         :data-space-remove-submit ""
                                         :aria-live "polite"}
                                 "leave space"]]]
                           [:space-create {:data-space-duplicate ""}
                             [:hub-row-task {:hidden true
                                             :role "group"
                                             :class "hub-linkform"
                                             :data-space-create-dialog ""
                                             :aria-label "duplicate space"}
                               [:form {:id ["duplicate-" ?subject]
                                       :class "space-create-form"
                                       :data-space-create-form ""}
                                 [:p {:class "space-create-help"}
                                   "A copy brings the data, views and instructions. People and links stay behind, so only you are in it."]
                                 [:label {:class "space-create-field"}
                                   [:span "space name"]
                                   [:input {:name "name"
                                            :type "text"
                                            :value (option ["Copy of " ?name])
                                            :required true
                                            :maxlength "100"
                                            :autocomplete "off"}]]
                                 [:input {:name "description" :type "hidden" :value ""}]
                                 [:input {:name "open" :type "hidden" :value "false"}]
                                 [:input {:name "copyFrom" :type "hidden" :value ?subject}]
                                 [:p {:class "space-create-error"
                                      :data-space-create-error ""
                                      :role "alert"}]]
                               [:button {:class "hub-btn" :type "button" :data-row-cancel ""}
                                 "not now"]
                               [:button {:class "hub-btn hub-btn--main"
                                         :type "submit"
                                         :form ["duplicate-" ?subject]
                                         :data-space-create-submit ""}
                                 "make copy"]]]
                           [:hub-row-task {:hidden true
                                           :role "group"
                                           :class "hub-linkform"
                                           :data-space-rename-dialog ""
                                           :aria-label "rename space"}
                             [:form {:id ["rename-" ?subject]
                                     :class "space-create-form"
                                     :data-space-rename-form ""
                                     :data-space ?subject}
                               [:label {:class "space-create-field"}
                                 [:span "space name"]
                                 [:input {:name "name"
                                          :type "text"
                                          :value (option ?name)
                                          :required true
                                          :maxlength "100"
                                          :autocomplete "off"
                                          :data-space-rename-input ""}]]
                               [:p {:class "space-create-error"
                                    :data-space-rename-error ""
                                    :role "alert"}]]
                             [:button {:class "hub-btn" :type "button" :data-row-cancel ""}
                               "not now"]
                             [:button {:class "hub-btn hub-btn--main"
                                       :type "submit"
                                       :form ["rename-" ?subject]
                                       :data-space-rename-submit ""}
                               "rename space"]]]]]]])]))

; YAML 359, `downloading`.
(concept :space-view/downloading :the xyz.tonk.space.view/downloading :as {:html any})

(view/html (?this :space-view/downloading ?view)
  (?this :tonk/space {:name (option ?name)})
  (?view = [:div {:class "space-unknown"}
             [:tab-title {:text (option [?name " — Tonk"])}]
             [:a {:class "space-unknown-mast" :href "/" :aria-label "Tonk home"}
               [:img {:src "/images/tonk-wordmark.svg" :alt ""}]]
             [:div {:class "space-unknown-wall"}
               [:h1 {:class "space-unknown-statement"} "downloading " (option ?name)]
               [:p {:class "space-unknown-narrator"}
                 "Syncing this space. It will open automatically."]]]))

; YAML 1688, `directory`.
(concept :join-status-view/directory :the xyz.tonk.join.status.view/directory :as {:html any})

(view/html (tonk:join/status :join-status-view/directory ?view)
  (?this :join/status _ :in :session)
  (?view = [:div {:class "join-card-wrap"} ... (distinct [:div {:class "join-status" :data-id ?this}
                   [:div {:class "join-opening" :aria-live "polite"}
                     [:span {:class "join-opening-status"} "opening this space"]
                     [:span {:class "tonk-pulse" :aria-hidden "true"}]]
                   [:tonk-display {:entity ?this :model :xyz.tonk.join/failure}
                     [:span {:slot "no-entity"}]
                     [:span {:slot "no-model"}]
                     [:span {:slot "loading"}]]])]))

; YAML 1711, `ui`.
(concept :join-failure-view/ui :the xyz.tonk.join.failure.view/ui :as {:html any})

(view/html (?this :join-failure-view/ui ?view)
  (?this :join/failure {:kind ?kind})
  (?view = [:section {:class "fabb-task tonk-task join-closed"
                      :data-id ?this
                      :data-kind ?kind
                      :aria-labelledby "edge-closed-title"}
             [:header {:class "fabb-task-head"}
               [:h1 {:class "fabb-task-title" :id "edge-closed-title" :tabindex "-1"} "join a space"]]
             [:tonk-message {:kind "error" :heading "this passlink expired" :data-link-expired ""}
               "Ask whoever shared it for a new one."]
             [:tonk-message {:kind "error"
                             :heading "this passlink was turned off"
                             :data-link-closed ""
                             :tabindex "-1"}
               "Whoever shared it turned it off, so it can’t be used to join. Ask them for a new one."]
             [:div {:class "fabb-actions"} [:a {:href "/"} "your spaces"]]]))

; YAML 1823, `ui`.
(concept :site-view/ui :the xyz.tonk.site.view/ui :as {:html any})

(view/html (?this :site-view/ui ?view)
  (?this :tonk/site {:concept ?concept})
  (?view = [:tonk-display {:entity ?this :model ?concept}]))

; YAML 2136, `directory`.
(concept :profile-row-view/directory :the xyz.tonk.profile.row.view/directory :as {:html any})

(view/html (tonk:profile/row :profile-row-view/directory ?view)
  (?this :profile/row {:name ?name :label ?label :active ?active})
  (?view = [:div {:class "account-menu__profiles" :aria-label "other accounts on this browser"} ... (distinct [:button {:class "account-menu__row"
                           :type "button"
                           :data-id ?this
                           :data-profile ?name
                           :data-handle ?name
                           :data-active ?active
                           :onclick {:assert (:tonk/switch-profile! {:handle ?name :time .timeStamp}) :prevent-default true}}
                   [:span {:class "account-menu__name"} ?label]])]))

; YAML 2136, `settings`.
(concept :profile-row-view/settings :the xyz.tonk.profile.row.view/settings :as {:html any})

(view/html (?this :profile-row-view/settings ?view)
  (?this :profile/row {:name ?name :label ?label :active ?active})
  (?view = [:button {:class "switch-account"
                     :type "button"
                     :data-id ?this
                     :data-settings-profile ""
                     :data-profile ?name
                     :data-handle ?name
                     :data-active ?active
                     :onclick {:assert (:tonk/switch-profile! {:handle ?name :time .timeStamp}) :prevent-default true}}
             [:span ?label]
             [:span {:class "switch-state" :data-switch-state ""} "switch"]]))

; YAML 2473, `link-email`.
(concept :account-registered-view/link-email :the xyz.tonk.account.registered.view/link-email :as {:html any})

(view/html (?this :account-registered-view/link-email ?view)
  (?this :account/registered {:email ?email})
  (?view = [:span {:data-link-account ""} ?email]))

; YAML 2473, `email`.
(concept :account-registered-view/email :the xyz.tonk.account.registered.view/email :as {:html any})

(view/html (?this :account-registered-view/email ?view)
  (?this :account/registered {:email ?email})
  (?view = [:div {:class "hub-kv"}
             [:span {:class "hub-kv-l"} "email"]
             [:span {:class "hub-kv-text" :data-settings-email ""} ?email]]))

; YAML 2473, `settings`.
(concept :account-registered-view/settings :the xyz.tonk.account.registered.view/settings :as {:html any})

(view/html (?this :account-registered-view/settings ?view)
  (?this :account/registered {:email ?email})
  (?view = [:div {:data-account-registered ""}
             [:section {:class "hub-sec" :aria-labelledby "sec-details"}
               [:div {:class "hub-sec-h"} [:h3 {:id "sec-details"} "your details"]]
               [:tonk-display {:model :xyz.tonk.account/name :view "editable"}]
               [:div {:class "hub-kv"}
                 [:span {:class "hub-kv-l"} "email"]
                 [:span {:class "hub-kv-text" :data-settings-email ""} ?email]]
               [:p {:class "hub-note"}
                 "People and agents in your spaces see this name. Changes save when you leave the field."]]
             [:section {:class "hub-sec" :aria-labelledby "sec-passkeys"}
               [:div {:class "hub-sec-h"}
                 [:h3 {:id "sec-passkeys"} "passkeys"]
                 [:button {:class "hub-btn"
                           :type "button"
                           :data-add-passkey ""
                           :data-account "tonk:add-passkey"
                           :onclick {:assert (:tonk/add-passkey! {:account tonk:add-passkey}) :prevent-default true}}
                   "add a passkey"]]
               [:div {:class "hub-items passkey-list"}
                 [:tonk-display {:model :xyz.tonk.account/passkey}]]
               [:p {:class "hub-note" :data-passkeys-note ""}
                 "Your device, browser or password manager stores your passkey."]]
             [:section {:class "hub-sec recovery-panel"
                        :aria-labelledby "sec-recovery"
                        :data-recovery-panel ""}
               [:div {:class "hub-sec-h"} [:h3 {:id "sec-recovery"} "recovery phrase"]]
               [:div {:class "hub-items passkey-list"}
                 [:tonk-display {:model :xyz.tonk.recovery/phrase}]]
               [:tonk-display {:model :xyz.tonk.account/active :view "recovery-setup"}]
               [:p {:class "hub-note recovery-inactive"}
                 "Confirm your email to set up a recovery phrase."]]]))

; YAML 2473, `deletion`.
(concept :account-registered-view/deletion :the xyz.tonk.account.registered.view/deletion :as {:html any})

(view/html (?this :account-registered-view/deletion ?view)
  (?this :account/registered {:email ?email})
  (?view = [:section {:class "hub-sec hub-apart" :aria-label "delete account"}
             [:p {:class "hub-note" :data-delete-scope ""}
               "Deletes your account and the spaces you own."]
             [:span {:data-delete-owned "" :hidden true}
               [:tonk-display {:model :xyz.tonk.space/owned :view "deletion"}]]
             [:button {:class "hub-btn" :type "button" :data-delete-account-open ""}
               "delete account"]
             [:div {:class "hub-ask"
                    :role "group"
                    :aria-label "Delete your account? This can’t be undone."
                    :data-delete-ask ""
                    :hidden true}
               [:p "Delete your account? This can’t be undone."]
               [:div {:class "hub-ask-acts"}
                 [:button {:class "hub-btn" :type "button" :data-ask-keep ""} "keep account"]
                 [:button {:class "hub-btn hub-btn--ring"
                           :type "button"
                           :data-delete-account-submit ""
                           :data-email ?email
                           :onclick {:assert (:tonk/delete-account! {:email ?email}) :prevent-default true}}
                   [:span {:data-delete-submit-label ""} "delete with passkey"]]]]]))

; YAML 2530, `directory`.
(concept :account-name-view/directory :the xyz.tonk.account.name.view/directory :as {:html any})

(view/html (?this :account-name-view/directory ?view)
  (?this :account/name {:name ?name})
  (?view = [:span {:data-account-name "" :data-of ?this} ?name]))

; YAML 2536, `editable`.
(concept :account-name-view/editable :the xyz.tonk.account.name.view/editable :as {:html any})

(view/html (?this :account-name-view/editable ?view)
  (?this :account/name {:name ?name})
  (?view = [:form {:class "hub-kv" :data-profile-rename-form "" :novalidate true}
             [:label {:class "hub-kv-l" :for "account-display-name"} "name"]
             [:div
               [:input {:id "account-display-name"
                        :name "name"
                        :type "text"
                        :data-settings-name ""
                        :value ?name
                        :maxlength "50"
                        :autocomplete "name"
                        :spellcheck "false"
                        :aria-describedby "account-display-name-error"}]
               [:p {:id "account-display-name-error"
                    :class "hub-err"
                    :data-profile-rename-error ""
                    :role "alert"}]]]))

; YAML 2551, `recovery-setup`.
(concept :account-active-view/recovery-setup :the xyz.tonk.account.active.view/recovery-setup :as {:html any})

(view/html (?this :account-active-view/recovery-setup ?view)
  (?this :account/active _)
  (?view = [:recovery-phrase-gate {:data-recovery-setup ""}
             [:p {:class "hub-note"}
               "Use your recovery phrase to sign in without a passkey. Anyone with the phrase can sign in as you."]
             [:label {:class "recovery-ack"}
               [:input {:type "checkbox" :data-recovery-ack ""}]
               [:span "I understand I can’t revoke or replace this phrase."]]
             [:button {:class "hub-btn"
                       :type "button"
                       :data-add-recovery-phrase ""
                       :data-account "tonk:add-recovery-phrase"
                       :onclick {:assert (:tonk/add-recovery-phrase! {:account tonk:add-recovery-phrase}) :prevent-default true}
                       :disabled true}
               "set up a recovery phrase"]]))

; YAML 2566, `directory`.
(concept :recovery-phrase-view/directory :the xyz.tonk.recovery.phrase.view/directory :as {:html any})

(view/html (?this :recovery-phrase-view/directory ?view)
  (?this :recovery/phrase {:created-at ?created-at})
  (?view = [:div {:class "hub-item" :data-recovery-phrase-row "" :data-id ?this}
             [:span {:class "hub-item-name"} "recovery phrase"]
             [:span {:class "hub-item-meta"}
               "set up "
               [:span {:data-settings-passkey-created ""} ?created-at]
               "; it cannot be revoked"]]))

; YAML 2572, `directory`.
(concept :account-passkey-view/directory :the xyz.tonk.account.passkey.view/directory :as {:html any})

(view/html (?this :account-passkey-view/directory ?view)
  (?this :account/passkey {:created-on ?created-on :created-at ?created-at})
  (?view = [:div {:class "hub-item" :data-id ?this}
             [:span {:class "hub-item-name" :data-settings-passkey-device ""} ?created-on]
             [:span {:class "hub-item-meta"}
               "added "
               [:span {:data-settings-passkey-created ""} ?created-at]]]))

; YAML 3913, `ui`.
(concept :hub-view/ui :the xyz.tonk.hub.view/ui :as {:html any})

(view/html (?this :hub-view/ui ?view)
  (?this :tonk/hub _)
  (?view = [:div {:class "hub-page tonk-hub" :style "visibility:hidden" :data-styling ""}
             [:tab-title {:text "Tonk"}]
             [:hub-bar {:class "hub-top"}
               [:tonk-icon {:class "hub-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]
               [:a {:class "hub-me account-trigger"
                    :href "/settings"
                    :data-account-trigger ""
                    :role "button"
                    :aria-expanded "false"
                    :aria-controls "account-sheet"}
                 [:span {:data-account-label ""}
                   [:tonk-display {:model :xyz.tonk.account/link :view "label" :data-account-link ""}
                     [:span {:slot "empty"} "add an account"]]]
                 [:tonk-icon {:class "hub-ic" :data-name "down" :aria-hidden "true"}]]]
             [:main
               [:h1 {:class "hub-sr"} "your spaces and account"]
               [:tonk-display {:model :xyz.tonk.account/status :view "notice"}]
               [:tonk-display {:model :xyz.tonk.account/linking :view "notice"}
                 [:span {:slot "empty"}]]
               [:hub-discover {:data-spaces-view "" :collection "spaces"}
                 [:section {:class "hub-sheet"}
                   [:button {:type "button"
                             :class "hub-help-toggle"
                             :data-start-toggle ""
                             :aria-expanded "false"
                             :aria-controls "agent-setup"}
                     [:span "Connect an agent"]
                     [:tonk-icon {:class "hub-ic" :data-name "down" :aria-hidden "true"}]]
                   [:div {:id "agent-setup" :data-start-sheet ""}
                     [:div {:class "hub-line"}
                       [:div {:class "hub-line-l" :id "start-line"}
                         [:h1 {:class "hub-line-name" :id "start-title" :tabindex "-1"}
                           "Connect an agent"]]]
                     [:div {:class "hub-start"}
                       [:div {:class "hub-start-read"}
                         [:p "Paste this prompt into Claude, ChatGPT or another harness."]
                         [:p {:class "hub-prompt" :data-start-prompt ""}
                           "Connect this app to the Tonk MCP server at "
                           [:span {:data-setup-endpoint ""} "https://tonk.network/mcp"]
                           ". If I need to add it in settings, show me where. Once connected, tell me what you can do with Tonk."]]
                       [:p {:class "hub-note" :data-start-feedback "" :role "status"}]
                       [:div {:class "hub-start-acts"}
                         [:p {:class "hub-note"}
                           "In your browser, choose an account and the spaces to share."]
                         [:button {:type "button"
                                   :class "hub-btn hub-btn--main hub-copy"
                                   :data-start-copy ""
                                   :aria-describedby "prompt-name"}
                           [:span {:data-idle ""} "copy prompt"]
                           [:span {:data-done "" :aria-hidden "true"} "copied"]]
                         [:span {:class "hub-sr" :id "prompt-name"} "the prompt for your harness"]]]
                     [:div {:class "hub-help" :id "help" :data-fold ""}
                       [:h2 {:class "hub-help-h"}
                         [:button {:type "button"
                                   :class "hub-help-toggle"
                                   :aria-expanded "false"
                                   :aria-controls "help-body"}
                           [:span "troubleshooting"]
                           [:tonk-icon {:class "hub-ic" :data-name "down" :aria-hidden "true"}]]]
                       [:div {:class "hub-fold" :inert true :id "help-body"}
                         [:div {:class "hub-fold-in"}
                           [:div {:class "hub-help-qs"}
                             [:div {:class "hub-help-q" :data-fold ""}
                               [:h3 {:class "hub-help-h"}
                                 [:button {:type "button"
                                           :class "hub-help-toggle"
                                           :aria-expanded "false"
                                           :aria-controls "help-connect"}
                                   [:tonk-icon {:class "hub-ic" :data-name "right" :aria-hidden "true"}]
                                   [:span "my agent can’t connect"]]]
                               [:div {:class "hub-fold" :inert true :id "help-connect"}
                                 [:div {:class "hub-fold-in"}
                                   [:div {:class "hub-help-a"}
                                     [:p
                                       "In your app’s connector settings, search for “Tonk Network” or add "
                                       [:code {:data-setup-endpoint ""} "https://tonk.network/mcp"]
                                       ". Then start a new chat."]
                                     [:p
                                       "If Tonk doesn’t open in your browser, select connect or sign in next to the connector."]]]]]
                             [:div {:class "hub-help-q" :data-fold ""}
                               [:h3 {:class "hub-help-h"}
                                 [:button {:type "button"
                                           :class "hub-help-toggle"
                                           :aria-expanded "false"
                                           :aria-controls "help-find"}
                                   [:tonk-icon {:class "hub-ic" :data-name "right" :aria-hidden "true"}]
                                   [:span "my agent can’t find my space"]]]
                               [:div {:class "hub-fold" :inert true :id "help-find"}
                                 [:div {:class "hub-fold-in"}
                                   [:div {:class "hub-help-a"}
                                     [:p "Ask your agent to list its spaces."]
                                     [:p
                                       "In account settings, open Connected agents. Select the agent, choose Give access, then pick the space and the access level."]
                                     [:p
                                       "Only synced spaces appear here. If the space is only on this device, sync it first."]
                                     [:p
                                       "If your agent joined by link and the link expired, ask for a new one."]]]]]
                             [:div {:class "hub-help-q" :data-fold ""}
                               [:h3 {:class "hub-help-h"}
                                 [:button {:type "button"
                                           :class "hub-help-toggle"
                                           :aria-expanded "false"
                                           :aria-controls "help-write"}
                                   [:tonk-icon {:class "hub-ic" :data-name "right" :aria-hidden "true"}]
                                   [:span "my agent isn’t allowed to write"]]]
                               [:div {:class "hub-fold" :inert true :id "help-write"}
                                 [:div {:class "hub-fold-in"}
                                   [:div {:class "hub-help-a"}
                                     [:p
                                       "Check the space under Connected agents in account settings. To edit, the agent needs at least Read and write."]
                                     [:p
                                       "If the agent joined by link, check that the link allows edits."]]]]]
                             [:div {:class "hub-help-q" :data-fold ""}
                               [:h3 {:class "hub-help-h"}
                                 [:button {:type "button"
                                           :class "hub-help-toggle"
                                           :aria-expanded "false"
                                           :aria-controls "help-remove"}
                                   [:tonk-icon {:class "hub-ic" :data-name "right" :aria-hidden "true"}]
                                   [:span "how do I remove agent access?"]]]
                               [:div {:class "hub-fold" :inert true :id "help-remove"}
                                 [:div {:class "hub-fold-in"}
                                   [:div {:class "hub-help-a"}
                                     [:p
                                       "In account settings, open Connected agents. Select the agent and revoke its access to the space."]
                                     [:p "You can also ask the agent to leave a space."]]]]]
                             [:div {:class "hub-help-q" :data-fold ""}
                               [:h3 {:class "hub-help-h"}
                                 [:button {:type "button"
                                           :class "hub-help-toggle"
                                           :aria-expanded "false"
                                           :aria-controls "help-passkey"}
                                   [:tonk-icon {:class "hub-ic" :data-name "right" :aria-hidden "true"}]
                                   [:span "where is my passkey?"]]]
                               [:div {:class "hub-fold" :inert true :id "help-passkey"}
                                 [:div {:class "hub-fold-in"}
                                   [:div {:class "hub-help-a"}
                                     [:p
                                       "Check the password manager, browser or device where you created the passkey."]]]]]
                             [:div {:class "hub-help-q" :data-fold ""}
                               [:h3 {:class "hub-help-h"}
                                 [:button {:type "button"
                                           :class "hub-help-toggle"
                                           :aria-expanded "false"
                                           :aria-controls "help-without"}
                                   [:tonk-icon {:class "hub-ic" :data-name "right" :aria-hidden "true"}]
                                   [:span "can I use tonk without an agent?"]]]
                               [:div {:class "hub-fold" :inert true :id "help-without"}
                                 [:div {:class "hub-fold-in"}
                                   [:div {:class "hub-help-a"}
                                     [:p
                                       "Yes. Open a passlink in your browser. The link determines whether you can read or edit the space."]
                                     [:p
                                       "You can also "
                                       [:button {:type "button"
                                                 :class "hub-btn"
                                                 :data-start-create ""}
                                         "make a space"]
                                       " in this browser. See the "
                                       [:a {:href "https://github.com/tonk-labs/tonk/blob/stable/README.md"}
                                         "guide to building spaces"]
                                       "."]]]]]]]]]]]
                 [:section {:class "hub-sheet" :data-spaces-sheet "" :aria-label "your spaces"}
                   [:div {:class "hub-sr" :role "status" :aria-live "polite" :data-hub-live ""}]
                   [:space-create {:data-inline ""}
                     [:div {:class "hub-line"}
                       [:h2 {:class "hub-line-name" :tabindex "-1" :data-spaces-line ""}
                         "Spaces "
                         [:span {:class "hub-count" :data-space-count ""}]]
                       [:input {:class "hub-search"
                                :type "search"
                                :placeholder "Find a space"
                                :aria-label "Find a space"
                                :data-space-search ""}]
                       [:hub-preferences
                         [:select {:class "hub-btn"
                                   :aria-label "sort spaces"
                                   :data-space-sort ""
                                   :disabled true}
                           [:option {:value "name"} "alphabetical"]
                           [:option {:value "recent"} "recently opened"]]]
                       [:button {:class "hub-btn hub-btn--main"
                                 :type "button"
                                 :data-new-space ""
                                 :data-space-create-open ""}
                         "new space"]
                       [:div {:class "hub-line-l hub-result"}
                         [:span {:class "hub-receipt"
                                 :tabindex "-1"
                                 :data-hub-receipt ""
                                 :hidden true}]
                         " "
                         [:button {:class "hub-btn"
                                   :type "button"
                                   :data-hub-undo ""
                                   :data-wait "undoing"
                                   :hidden true}
                           "undo"]]]
                     [:form {:class "hub-new"
                             :data-space-create-form ""
                             :novalidate true
                             :hidden true}
                       [:label {:for "new-space-name"} "name"]
                       [:div
                         [:input {:id "new-space-name"
                                  :name "name"
                                  :type "text"
                                  :maxlength "100"
                                  :autocomplete "off"
                                  :spellcheck "false"
                                  :placeholder "space name"
                                  :aria-describedby "new-space-error"}]
                         [:p {:class "hub-err"
                              :id "new-space-error"
                              :data-space-create-error ""
                              :role "alert"}]]
                       [:input {:type "hidden" :name "open" :value "false"}]
                       [:div {:class "hub-new-acts"}
                         [:button {:class "hub-btn" :type "button" :data-space-create-cancel ""}
                           "not now"]
                         [:button {:class "hub-btn hub-btn--main"
                                   :type "submit"
                                   :data-space-create-submit ""
                                   :data-wait "Creating…"}
                           "make space"]]]]
                   [:div {:class "hub-empty" :data-no-spaces "" :role "status" :hidden true}
                     "No spaces match your search."]
                   [:aside {:class "hub-ask" :data-transferred "" :hidden true}
                     [:p {:role "status"}]
                     [:div {:class "hub-ask-acts"}
                       [:button {:type "button" :class "hub-btn"} "done"]]]
                   [:tonk-display {:model :xyz.tonk/space}
                     [:ul {:slot "loading" :class "hub-wait" :aria-hidden "true"}
                       [:li {:class "hub-wait-row"} [:div {:class "hub-skel"} [:i] [:i]]]
                       [:li {:class "hub-wait-row"} [:div {:class "hub-skel"} [:i] [:i]]]
                       [:li {:class "hub-wait-row"} [:div {:class "hub-skel"} [:i] [:i]]]
                       [:li {:class "hub-wait-row"} [:div {:class "hub-skel"} [:i] [:i]]]
                       [:li {:class "hub-wait-row"} [:div {:class "hub-skel"} [:i] [:i]]]]
                     [:div {:slot "empty" :class "hub-empty"} [:p "No spaces yet."]]
                     [:div {:slot "offline" :class "hub-empty hub-failed"}
                       [:p "Your spaces didn’t load. Check your connection and try again."]
                       [:button {:class "hub-btn hub-btn--main" :type "button" :data-spaces-retry ""}
                         "try again"]]]]]
               [:section {:class "settings chrome" :data-settings-view ""}
                 [:a {:class "settings-back" :href "/" :data-return-spaces ""} "‹ back to spaces"]
                 [:h1 {:class "settings-title"} "account settings"]
                 [:account-settings
                   [:div {:class "s-body"}
                     [:div {:class "pane" :data-pane "account"}
                       [:section {:class "hub-sheet"
                                  :id "account-sheet"
                                  :data-account-sheet ""
                                  :aria-label "account settings"}
                         [:div {:class "hub-sr"
                                :role "status"
                                :aria-live "polite"
                                :data-account-live ""}]
                         [:div {:class "hub-line"}
                           [:div {:class "hub-line-l"}
                             [:h2 {:class "hub-line-name" :tabindex "-1" :data-account-line ""}
                               "account settings"]
                             [:span {:class "hub-receipt"
                                     :tabindex "-1"
                                     :data-account-receipt ""
                                     :hidden true}]
                             " "
                             [:button {:class "hub-btn"
                                       :type "button"
                                       :data-account-retry ""
                                       :hidden true}
                               "try again"]]
                           [:a {:class "hub-btn"
                                :href "/"
                                :data-return-spaces ""
                                :data-account-close ""}
                             "close"]]
                         [:div {:class "hub-sections" :role "group" :aria-label "Account settings"}
                           [:button {:type "button"
                                     :class "hub-btn"
                                     :data-account-tab "account"
                                     :aria-pressed "true"}
                             "Account"]
                           [:button {:type "button"
                                     :class "hub-btn"
                                     :data-account-tab "agents"
                                     :aria-pressed "false"}
                             "Connected agents"]]
                         [:section {:data-hosted-agents "" :hidden true}
                           [:p {:class "hub-note" :role "status" :data-contacts-status ""}
                             "Loading agents…"]
                           [:div {:class "agent-browser" :hidden true}
                             [:div
                               [:input {:type "search"
                                        :class "hub-search"
                                        :data-agent-search ""
                                        :placeholder "Find an agent"
                                        :aria-label "Find an agent"}]
                               [:div {:data-agent-index ""}]]
                             [:div {:data-contacts-list ""}]]]
                         [:div {:class "hub-account"}
                           [:tonk-display {:model :xyz.tonk.account/registered :view "settings"}]
                           [:section {:class "hub-sec"
                                      :aria-labelledby "sec-conn"
                                      :data-agent-connections ""
                                      :hidden true}
                             [:div {:class "hub-sec-h"}
                               [:h3 {:id "sec-conn"} "Tools connected by link"]]
                             [:p {:class "hub-note"
                                  :data-connections-status ""
                                  :role "status"
                                  :aria-live "polite"
                                  :hidden true}]
                             [:ul {:class "hub-items" :data-connections-list ""}]
                             [:p {:class "hub-note" :data-connections-note ""}
                               "Each link gives a tool access to one space. Removing it revokes access for every installation using that link."]]
                           [:section {:class "hub-sec" :aria-labelledby "sec-device"}
                             [:div {:class "hub-sec-h"}
                               [:h3 {:id "sec-device"} "this device"]
                               [:button {:class "hub-btn" :type "button" :data-sign-out-open ""}
                                 "sign out on this device"]]
                             [:div {:class "hub-ask"
                                    :role "group"
                                    :aria-label "Sign out on this device? Your spaces stay in your account."
                                    :data-sign-out-ask ""
                                    :hidden true}
                               [:p "Sign out on this device? Your spaces stay in your account."]
                               [:div {:class "hub-ask-acts"}
                                 [:button {:class "hub-btn" :type "button" :data-ask-keep ""}
                                   "stay signed in"]
                                 [:button {:class "hub-btn hub-btn--ring"
                                           :type "button"
                                           :data-sign-out-submit ""
                                           :onclick {:assert (:tonk/sign-out! {:time .timeStamp}) :prevent-default true}}
                                   "sign out"]]]]
                           [:tonk-display {:model :xyz.tonk.account/registered :view "deletion"}]]]]
                     [:div {:class "pane fabb-page"
                            :data-pane "link"
                            :hidden true
                            :data-link-approval ""}
                       [:header {:class "fabb-top"}
                         [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                       [:section {:class "fabb-task"
                                  :data-link-step "ask"
                                  :aria-labelledby "link-title"}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title"
                                 :id "link-title"
                                 :data-link-heading ""
                                 :tabindex "-1"}
                             "connect a device"]]
                         [:div {:class "fabb-request"}
                           [:dl {:class "fabb-ledger"}
                             [:dt "device"]
                             [:dd {:data-link-name ""}]
                             [:dt "your account"]
                             [:dd {:data-link-account-cell ""}
                               [:tonk-display {:model :xyz.tonk.account/link :view "label"}
                                 [:span {:slot "empty"}]]
                               [:tonk-display {:model :xyz.tonk.account/registered
                                               :view "link-email"
                                               :data-link-account-email ""}
                                 [:span {:slot "loading"} "loading account…"]
                                 [:span {:slot "no-entity"} "account email unavailable"]]]]
                           [:p {:class "fabb-note" :data-link-explanation ""}
                             "Approve only if you just requested this connection."]
                           [:tonk-message {:kind "error"
                                           :heading "not connected"
                                           :data-link-error ""
                                           :tabindex "-1"
                                           :hidden true}]]
                         [:div {:class "fabb-actions"}
                           [:button {:type "button" :data-link-decline ""} "don’t allow"]
                           [:button {:type "button"
                                     :data-link-approve ""
                                     :onauthorize-device (:tonk/authorize-device! {:audience .detail.audience :callback .detail.callback :name .detail.name :expected-account .detail.expected-account})
                                     :data-audience ""
                                     :data-callback ""
                                     :data-name ""
                                     :data-expected-account ""
                                     :data-wait "connecting"}
                             "allow whole account"]]]
                       [:section {:class "fabb-task"
                                  :data-link-step "connected"
                                  :aria-labelledby "link-connected-title"
                                  :hidden true}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title" :id "link-connected-title" :tabindex "-1"}
                             "device connected"]]
                         [:tonk-message {:kind "success" :tabindex "-1"}
                           [:span {:data-link-connected-name ""} "The device"]
                           " can now use your account. You can close this page."]]
                       [:section {:class "fabb-task"
                                  :data-link-step "denied"
                                  :aria-labelledby "link-denied-title"
                                  :hidden true}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title" :id "link-denied-title" :tabindex "-1"}
                             "connect a device"]]
                         [:tonk-message {:kind "status" :tabindex "-1"}
                           "Nothing was connected. You can close this page."]]
                       [:section {:class "fabb-task"
                                  :data-link-step "expired"
                                  :aria-labelledby "link-expired-title"
                                  :hidden true}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title" :id "link-expired-title" :tabindex "-1"}
                             "connect a device"]]
                         [:tonk-message {:kind "error" :heading "this request expired" :tabindex "-1"}
                           "Nothing was connected. Start again on the device to get a new one."]
                         [:div {:class "fabb-actions"} [:a {:href "/"} "your spaces"]]]]
                     [:div {:class "pane fabb-page"
                            :data-pane "local-link"
                            :hidden true
                            :data-local-link-approval ""}
                       [:header {:class "fabb-top"}
                         [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                       [:section {:class "fabb-task" :aria-labelledby "local-link-title"}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title" :id "local-link-title" :tabindex "-1"}
                             "attach a local space to this account"]]
                         [:div {:class "fabb-request"}
                           [:dl {:class "fabb-ledger"}
                             [:dt "space"]
                             [:dd {:data-local-link-name ""}]
                             [:dt "space ID"]
                             [:dd [:span {:class "fabb-code" :data-local-link-did ""}]]]
                           [:p {:class "fabb-note"}
                             "approving preserves this exact local space and publishes it to the account selected in this browser. it does not sign the terminal into your account or grant access to any other space."]]
                         [:div {:class "fabb-actions"}
                           [:button {:type "button" :data-local-link-decline ""} "decline"]
                           [:button {:type "button" :data-local-link-approve ""}
                             "approve this space"]]]]
                     [:div {:class "pane fabb-page"
                            :data-pane "via"
                            :hidden true
                            :data-via-approval ""}
                       [:header {:class "fabb-top"}
                         [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                       [:section {:class "fabb-task" :aria-labelledby "via-title"}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title" :id "via-title" :tabindex "-1"}
                             "sign in through another tonk"]]
                         [:div {:class "fabb-request"}
                           [:dl {:class "fabb-ledger"}
                             [:dt "account on"]
                             [:dd {:data-via-origin ""}]]
                           [:p {:class "fabb-note"}
                             "you approve this browser there, with the passkey that holds your account, and come back here signed in to it. this browser then has the access any device you approve has: every space, until you revoke it there."]]
                         [:div {:class "fabb-actions"}
                           [:button {:type "button" :data-via-cancel ""} "cancel"]
                           [:button {:type "button"
                                     :data-via-continue ""
                                     :onsign-in-via (:tonk/sign-in-via! {:via .detail.via})
                                     :data-via ""}
                             "continue"]]
                         [:span {:hidden true
                                 :data-via-return ""
                                 :onsign-in-via-return (:tonk/finish-sign-in-via! {:url .detail.href})}]]]
                     [:div {:class "pane fabb-page"
                            :data-pane "agent"
                            :hidden true
                            :data-agent-approval ""
                            :data-agent-step "agent"}
                       [:header {:class "fabb-top"}
                         [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                       [:section {:class "fabb-task" :aria-labelledby "agent-title"}
                         [:header {:class "fabb-task-head"}
                           [:span {:class "fabb-task-step" :data-agent-counter ""} "1 of 2"]
                           [:h1 {:class "fabb-task-title"
                                 :id "agent-title"
                                 :data-agent-title ""
                                 :tabindex "-1"}
                             "connect an app"]]
                         [:div {:class "fabb-request" :data-agent-panel "agent"}
                           [:p {:data-agent-request-intro ""}
                             "An app wants to use Tonk as you, through an agent of its own."]
                           [:dl {:class "fabb-ledger"}
                             [:dt "app"]
                             [:dd {:data-agent-client ""} "…"]
                             [:dt "returns to"]
                             [:dd {:data-agent-host ""} "…"]
                             [:dt "your account"]
                             [:dd {:data-agent-account-cell ""}
                               [:tonk-display {:model :xyz.tonk.account/link :view "label"}
                                 [:span {:slot "empty"}]]
                               [:tonk-display {:model :xyz.tonk.account/registered
                                               :view "link-email"
                                               :data-link-account-email ""}
                                 [:span {:slot "loading"} "loading account…"]
                                 [:span {:slot "no-entity"} "account email unavailable"]]]]
                           [:p {:class "fabb-note" :data-agent-warning "" :hidden true}]
                           [:fieldset {:class "fabb-group" :data-agent-options "" :hidden true}
                             [:legend "which agent"]]
                           [:label {:class "fabb-field" :data-agent-name-field ""}
                             [:span {:class "k"} "agent name"]
                             [:input {:type "text"
                                      :data-agent-name ""
                                      :maxlength "80"
                                      :autocomplete "off"
                                      :aria-label "Agent name"}]]
                           [:p {:class "fabb-note" :data-agent-intro "" :hidden true}
                             "Connecting again keeps what this agent can already reach."]]
                         [:div {:class "fabb-actions" :data-agent-panel "agent"}
                           [:button {:type "button" :data-agent-deny ""} "don’t allow"]
                           [:button {:type "button" :data-agent-next "" :disabled true}
                             "choose spaces"]]
                         [:div {:class "fabb-request" :data-agent-panel "spaces" :hidden true}
                           [:ul {:class "fabb-reach" :data-agent-spaces "" :aria-label "your spaces"}
                             [:li {:class "fabb-reach-message"} "loading your spaces…"]]
                           [:p {:class "fabb-note" :data-agent-summary "" :aria-live "polite"}]
                           [:p {:class "fabb-note"}
                             [:span {:data-agent-share-help "" :hidden true}
                               "Share also lets the agent manage members and links."]
                             "The agent has its own space. New access lasts 90 days. Edits go live immediately."]
                           [:tonk-message {:kind "error"
                                           :heading "passkey cancelled"
                                           :data-agent-cancelled ""
                                           :hidden true}
                             "You can try again or go back."]]
                         [:div {:class "fabb-request" :data-agent-panel "working" :hidden true}
                           [:ol {:class "fabb-steps" :aria-label "connection progress"}
                             [:li {:data-agent-phase "passkey"} "checking your passkey"]
                             [:li {:data-agent-phase "agent"} "setting up the agent"]
                             [:li {:data-agent-phase "access"} "giving it access"]
                             [:li {:data-agent-phase "saving"} "saving the connection"]
                             [:li {:data-agent-phase "app"} "taking you back to the app"]]
                           [:p {:class "fabb-note" :data-agent-wait "" :role "status"}
                             "Keep this page open. It usually takes 10 to 30 seconds."]]
                         [:div {:class "fabb-actions" :data-agent-actions "" :hidden true}
                           [:button {:type "button" :data-agent-back ""} "back"]
                           [:button {:type "button" :data-agent-approve ""} "connect agent"]]
                         [:tonk-message {:kind "success"
                                         :data-agent-panel "done"
                                         :hidden true
                                         :data-agent-returning ""}
                           "Taking you back to the app."]
                         [:tonk-message {:kind "error"
                                         :data-agent-panel "error"
                                         :hidden true
                                         :data-agent-error ""
                                         :role "alert"}]
                         [:div {:class "fabb-actions" :data-agent-panel "error" :hidden true}
                           [:button {:type "button" :data-agent-close ""} "close"]]]]
                     [:p {:class "expl"
                          :data-ceremony-status ""
                          :role "status"
                          :aria-live "polite"
                          :hidden true}]
                     [:tonk-display {:model :xyz.tonk.ceremony/status
                                     :entity "state:ceremony"
                                     :view "settings"}
                       [:span {:slot "no-entity" :hidden true}]]
                     [:div {:data-custody-seat "" :aria-hidden "true"}]]
                   [:div {:class "fabb-page signed-out-wall" :data-signed-out-wall ""}
                     [:header {:class "fabb-top"}
                       [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                     [:section {:class "fabb-task" :aria-labelledby "signed-out-title"}
                       [:header {:class "fabb-task-head"}
                         [:h1 {:class "fabb-task-title" :id "signed-out-title" :tabindex "-1"}
                           "you’re signed out"]]
                       [:tonk-message {:kind "status"} "Sign in to see your spaces."]
                       [:div {:class "fabb-actions"}
                         [:button {:type "button" :data-signed-out-sign-in ""} "sign in"]]]]]]]
             [:nav {:class "mobile-nav" :aria-label "main navigation"}
               [:a {:href "/" :data-return-spaces ""}
                 [:span {:class "nav-mark nav-square" :aria-hidden "true"}]
                 "spaces"]
               [:space-create
                 [:button {:class "mobile-create"
                           :type "button"
                           :data-new-space ""
                           :data-space-create-open ""}
                   [:span {:class "nav-mark" :aria-hidden "true"} "+"]
                   "new space"]
                 [:tonk-dialog {:appearance "hub" :data-space-create-dialog "" :heading "new space"}
                   [:form {:id "create-space-mobile"
                           :class "space-create-form"
                           :data-space-create-form ""}
                     [:label {:class "space-create-field"}
                       [:span "space name"]
                       [:input {:name "name"
                                :type "text"
                                :required true
                                :maxlength "100"
                                :autocomplete "off"}]]
                     [:label {:class "space-create-field"}
                       [:span "a short description " [:small "/ optional"]]
                       [:textarea {:name "description" :maxlength "240"}]]
                     [:input {:type "hidden" :name "open" :value "true"}]
                     [:p {:class "space-create-error" :data-space-create-error "" :role "alert"}]]
                   [:button {:class "m-cancel" :slot "actions" :type "button" :data-dialog "close"}
                     "cancel"]
                   [:button {:class "m-go"
                             :slot "actions"
                             :type "submit"
                             :form "create-space-mobile"
                             :data-space-create-submit ""}
                     "create space"]]]
               [:a {:href "/settings" :data-account-nav ""}
                 [:span {:class "nav-mark nav-person" :aria-hidden "true"}]
                 "account"]]]))

; YAML 4386, `ui`.
(concept :join-route-view/ui :the xyz.tonk.join.route.view/ui :as {:html any})

(view/html (?this :join-route-view/ui ?view)
  (?this :join/route {:path ?path})
  (?view = [:div {:class "display-view-slot"}
             [:tab-title {:text "Tonk"}]
             [:main {:class "join-view fabb-page" :data-path ?path}
               [:header {:class "fabb-top"}
                 [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
               [:page-mount {:onmount (:tonk/join! {:url .detail.href})}]
               [:tonk-display {:class "join-status-slot" :model :xyz.tonk.join/status}
                 [:span {:slot "empty"}]
                 [:span {:slot "loading"}]
                 [:span {:slot "no-entity"}]]
               [:join-paste {:class "join-paste" :onmount (:tonk/join! {:url .detail.href})}
                 [:section {:class "fabb-task join-paste-task" :aria-labelledby "join-paste-title"}
                   [:header {:class "fabb-task-head"}
                     [:h1 {:class "fabb-task-title" :id "join-paste-title" :tabindex "-1"}
                       "join a space from a link"]]
                   [:form {:class "fabb-request"
                           :id "join-paste-form"
                           :data-join-paste-form ""
                           :novalidate true}
                     [:label {:class "fabb-field"}
                       "share link"
                       [:input {:id "join-paste-link"
                                :name "link"
                                :type "url"
                                :inputmode "url"
                                :required true
                                :autocomplete "off"
                                :spellcheck "false"
                                :placeholder "https://tonk.network/space/…"
                                :aria-describedby "join-paste-hint"}]]
                     [:tonk-message {:kind "error"
                                     :id "join-paste-error"
                                     :data-join-paste-error ""
                                     :hidden true}]
                     [:p {:class "fabb-note" :id "join-paste-hint"}
                       "Paste a Tonk share link to join the space."]]
                   [:div {:class "fabb-actions"}
                     [:a {:href "/"} "your spaces"]
                     [:button {:type "submit" :form "join-paste-form"} "join"]]]]]]))

; YAML 4486, `ui`.
(concept :inspector-route-view/ui :the xyz.tonk.inspector.route.view/ui :as {:html any})

(view/html (?this :inspector-route-view/ui ?view)
  (?this :inspector/route {:repo ?repo :branch ?branch})
  (?view = [:div {:class "display-view-slot"}
             [:tab-title {:text "Tonk"}]
             [:tonk-inspector {:with [?branch "@" ?repo]}]]))

; YAML 4527, `ui`.
(concept :seed-route-view/ui :the xyz.tonk.seed.route.view/ui :as {:html any})

(view/html (?this :seed-route-view/ui ?view)
  (?this :seed/route {:url ?url})
  (?view = [:div {:class "hub-page tonk-hub seed-page"}
             [:tab-title {:text "New space — Tonk"}]
             [:header {:class "hub-top"}
               [:a {:href "/" :aria-label "Tonk home"}
                 [:tonk-icon {:class "hub-logo" :data-name "logo" :aria-hidden "true"}]]]
             [:main
               [:section {:class "hub-sheet" :aria-labelledby "seed-line"}
                 [:div {:class "hub-line"}
                   [:div {:class "hub-line-l"}
                     [:h2 {:class "hub-line-name" :id "seed-line"} "new space from definitions"]]]
                 [:div {:class "seed-body"}
                   [:p
                     "Create a space from the definitions at "
                     [:span {:class "seed-source"} ?url]
                     "."]
                   [:p {:class "hub-note"}
                     "Nothing is created until you confirm. "
                     [:a {:href "/"} "Back to your spaces"]]]]
               [:space-create {:autoopen true}
                 [:tonk-dialog {:appearance "hub"
                                :data-space-create-dialog ""
                                :heading "new space from definitions"}
                   [:form {:id "create-space-seed"
                           :class "space-create-form"
                           :data-space-create-form ""}
                     [:p {:class "space-create-help"}
                       "The definitions at "
                       [:span {:class "seed-source"} ?url]
                       " will be added to this space. They can include code that runs in it, so continue only if you trust where they come from."]
                     [:label {:class "space-create-field"}
                       [:span "space name"]
                       [:input {:name "name"
                                :type "text"
                                :required true
                                :maxlength "100"
                                :autocomplete "off"}]]
                     [:label {:class "space-create-field"}
                       [:span "a short description " [:small "/ optional"]]
                       [:textarea {:name "description" :maxlength "240"}]]
                     [:input {:type "hidden" :name "open" :value "true"}]
                     [:input {:type "hidden" :name "seed" :value ?url}]
                     [:p {:class "space-create-error" :data-space-create-error "" :role "alert"}]]
                   [:button {:class "m-cancel" :slot "actions" :type "button" :data-dialog "close"}
                     "cancel"]
                   [:button {:class "m-go"
                             :slot "actions"
                             :type "submit"
                             :form "create-space-seed"
                             :data-space-create-submit ""}
                     "create space"]]]]]))

; YAML 4617, `title`.
(concept :repository-view/title :the xyz.tonk.repository.view/title :as {:html any})

(view/html (?this :repository-view/title ?view)
  (?this :tonk/repository {:name ?name})
  (?view = [:tab-title {:text [?name " — Tonk"]}]))

; YAML 4687, `ui`.
(concept :space-missing-branch-view/ui :the xyz.tonk.space.missing-branch.view/ui :as {:html any})

(view/html (?this :space-missing-branch-view/ui ?view)
  (?this :space/missing-branch {:space-repo ?space-repo :space-branch ?space-branch})
  (?view = [:div {:class "space-unknown branch-missing"}
             [:tab-title {:text [?space-branch " — Tonk"]}]
             [:a {:class "space-unknown-mast" :href "/" :aria-label "Tonk home"}
               [:img {:src "/images/tonk-wordmark.svg" :alt ""}]]
             [:form {:class "space-unknown-wall"
                     :data-space ?space-repo
                     :data-branch ?space-branch
                     :data-site ?this
                     :onsubmit {:assert (:space/create-branch! {:space ?space-repo :name ?space-branch :base .submitter.value :site ?this}) :prevent-default true}}
               [:h1 {:class "space-unknown-statement"}
                 "there is no branch " ?space-branch " here yet"]
               [:p {:class "branch-missing-narrator"}
                 "Make it from main as it is now, or start it empty with only the standard library. If the space's remote already has a branch of this name, that one is used instead."]
               [:div {:class "space-unknown-run"}
                 [:button {:type "submit" :name "base" :value "main" :class "space-unknown-home"}
                   "branch off main"
                   [:span {:aria-hidden "true"} "▸"]]]
               [:div {:class "space-unknown-run"}
                 [:button {:type "submit" :name "base" :value "empty" :class "space-unknown-home"}
                   "start empty"
                   [:span {:aria-hidden "true"} "▸"]]]
               [:a {:class "space-unknown-back" :href "/"} "go to home"]]]))

; YAML 4744, `ui`.
(concept :space-chrome-view/ui :the xyz.tonk.space.chrome.view/ui :as {:html any})

(view/html (?this :space-chrome-view/ui ?view)
  (?this :space/chrome {:id ?id :space-repo ?space-repo :space-branch ?space-branch :profile-branch ?profile-branch :rest (option ?rest)})
  (?view = [:div {:class "space-chrome-view"}
             [:tonk-site {:data-space-preview ""
                          :with [?space-branch "@" ?space-repo]
                          :allow [?space-branch "@" ?space-repo]
                          :path (option ?rest)}]
             [:tonk-display {:with [?profile-branch "@profile:tonk"]
                             :entity ?this
                             :model :xyz.tonk.space/missing-branch}
               [:span {:slot "no-entity" :hidden true}]
               [:span {:slot "no-model" :hidden true}]
               [:span {:slot "no-view" :hidden true}]
               [:span {:slot "empty" :hidden true}]
               [:span {:slot "loading" :hidden true}]]
             [:space-line {:space ?id :repo ?space-repo :branch ?space-branch :path (option ?rest)}]
             [:div {:class "space-commands tonk-look" :role "region" :aria-label "Space commands"}
               [:command-palette {:space ?space-repo
                                  :branch ?space-branch
                                  :data-profile [?profile-branch "@profile:tonk"]}]]
             [:hub-preferences {:hidden true :data-visit ?space-repo}]
             [:tonk-display {:with [?space-branch "@" ?space-repo]
                             :entity ?space-repo
                             :model :xyz.tonk/repository
                             :view "title"}
               [:tab-title {:slot "no-entity" :hidden true :text "Untitled — Tonk"}]
               [:div {:slot "no-model" :hidden true :class "space-unknown"}
                 [:tonk-display {:with [?profile-branch "@profile:tonk"]
                                 :entity ?space-repo
                                 :model :xyz.tonk/space
                                 :view "downloading"}
                   [:div {:slot "no-model" :hidden true}
                     [:tab-title {:text "Open this space — Tonk"}]
                     [:div {:class "fabb-page space-private"}
                       [:header {:class "fabb-top"}
                         [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                       [:section {:class "fabb-task" :aria-labelledby "space-open-title"}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title" :id "space-open-title" :tabindex "-1"}
                             "open this space"]]
                         [:tonk-display {:with [?profile-branch "@profile:tonk"]
                                         :model :xyz.tonk.account/link
                                         :view "label"
                                         :hidden true}
                           [:span {:slot "empty"}]]
                         [:div {:class "fabb-request"}
                           [:p {:data-signed-out-only ""}
                             "Already use this space? Sign in with your account. If you added Tonk to your Home Screen, you may need to sign in again here."]
                           [:p {:class "fabb-note"}
                             "New to this space? Ask a member to send you a link from "
                             [:strong "share"]
                             "."]]
                         [:div {:class "fabb-actions"}
                           [:a {:href "/"} "your spaces"]
                           [:space-login {:data-signed-out-only ""}
                             [:button {:type "button"} "sign in"]]]]]]
                   [:div {:slot "no-entity" :hidden true}
                     [:page-mount {:onmount (:tonk/join! {:url .detail.href})}]
                     [:div {:class "fabb-page space-join"}
                       [:header {:class "fabb-top"}
                         [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                       [:tonk-display {:class "join-status-slot" :model :xyz.tonk.join/status}
                         [:span {:slot "empty"}]
                         [:span {:slot "loading"}]
                         [:span {:slot "no-entity"}]]]
                     [:tab-title {:text "Open this space — Tonk"}]
                     [:div {:class "fabb-page space-private"}
                       [:header {:class "fabb-top"}
                         [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
                       [:section {:class "fabb-task" :aria-labelledby "space-private-title"}
                         [:header {:class "fabb-task-head"}
                           [:h1 {:class "fabb-task-title" :id "space-private-title" :tabindex "-1"}
                             "this space is private"]]
                         [:tonk-display {:with [?profile-branch "@profile:tonk"]
                                         :model :xyz.tonk.account/link
                                         :view "label"
                                         :hidden true}
                           [:span {:slot "empty"}]]
                         [:div {:class "fabb-request"}
                           [:p {:data-signed-out-only ""}
                             "Already use this space? Sign in with your account. If you added Tonk to your Home Screen, you may need to sign in again here."]
                           [:p {:class "fabb-note"}
                             "New to this space? Ask a member to send you a link from "
                             [:strong "share"]
                             "."]]
                         [:div {:class "fabb-actions"}
                           [:a {:href "/"} "your spaces"]
                           [:space-login {:data-signed-out-only ""}
                             [:button {:type "button"} "sign in"]]]]]]
                   [:span {:slot "no-view" :hidden true}]]]
               [:span {:slot "no-view" :hidden true}]]]))

; YAML 5499, `ui`.
(concept :not-found-view/ui :the xyz.tonk.not-found.view/ui :as {:html any})

(view/html (?this :not-found-view/ui ?view)
  (?this :tonk/not-found {:path ?path})
  (?view = [:div {:class "display-view-slot"}
             [:tab-title {:text "no page here — Tonk"}]
             [:main {:class "fabb-page nf" :aria-labelledby "nf-title"}
               [:header {:class "fabb-top"}
                 [:tonk-icon {:class "fabb-logo" :data-name "logo" :role "img" :aria-label "Tonk"}]]
               [:section {:class "fabb-task" :data-path ?path}
                 [:header {:class "fabb-task-head"}
                   [:h1 {:class "fabb-task-title" :id "nf-title" :tabindex "-1"} "no page here"]]
                 [:tonk-message {:kind "status"}
                   "There’s nothing at this address. Check the link, or ask whoever sent it."]
                 [:div {:class "fabb-actions"} [:a {:href "/"} "your spaces"]]]]]))

; YAML 5628, `notice`.
(concept :account-linking-view/notice :the xyz.tonk.account.linking.view/notice :as {:html any})

(view/html (?this :account-linking-view/notice ?view)
  (?this :account/linking _ :in :session)
  (?view = [:aside {:class "account-linking-notice"
                    :role "status"
                    :aria-label "account sync"
                    :data-account-linking ""}
             [:span {:class "tonk-pulse" :aria-hidden "true"}]
             [:span "Bringing your spaces from your account…"]]))

; YAML 5654, `label`.
(concept :account-link-view/label :the xyz.tonk.account.link.view/label :as {:html any})

(view/html (?this :account-link-view/label ?view)
  (?this :account/link {:account ?account})
  (?view = [:span {:data-account-link-row "" :data-of ?this}
             [:span {:data-account-linked "" :hidden true}]
             [:tonk-display {:model :xyz.tonk.account/name :entity ?account :view "directory"}
               [:span {:slot "no-entity"}]]]))

; YAML 5771, `notice`.
(concept :account-status-view/notice :the xyz.tonk.account.status.view/notice :as {:html any})

(view/html (?this :account-status-view/notice ?view)
  (?this :account/status ?status)
  (?view = [:aside {:class "account-email-notice"
                    :data-account-status ?status
                    :aria-label "account activation"}
             [:span "Check your email to finish setting up this account."]
             [:resend-activation
               [:button {:type "button" :data-resend-activation ""} "resend activation email"]
               [:span {:class "resend-status" :data-resend-status "" :role "status"}]]]))

; YAML 8350, `settings`.
(concept :ceremony-status-view/settings :the xyz.tonk.ceremony.status.view/settings :as {:html any})

(view/html (?this :ceremony-status-view/settings ?view)
  (?this :ceremony/status {:ceremony ?ceremony :state ?state :detail ?detail})
  (?view = [:span {:data-ceremony-row ""
                   :data-of ?this
                   :data-ceremony ?ceremony
                   :data-ceremony-state ?state
                   :data-ceremony-detail ?detail
                   :hidden true}]))

; YAML 8359, `deletion`.
(concept :space-owned-view/deletion :the xyz.tonk.space.owned.view/deletion :as {:html any})

(view/html (?this :space-owned-view/deletion ?view)
  (?this :space/owned _)
  (?view = [:span {:data-owned-space "" :data-of ?this}
             [:tonk-display {:model :xyz.tonk/space :entity ?this :view "name"}]]))

; YAML 8368, `name`.
(concept :space-view/name :the xyz.tonk.space.view/name :as {:html any})

(view/html (?this :space-view/name ?view)
  (?this :tonk/space {:name (option ?name)})
  (?view = [:span {:data-space-name ""} (option ?name)]))

; YAML 10128, `label`.
(concept :space-view/label :the xyz.tonk.space.view/label :as {:html any})

(view/html (?this :space-view/label ?view)
  (?this :tonk/space {:name (option ?name)})
  (?view = [:span (option ?name)]))

; YAML 10323, `label`.
(concept :agent-view/label :the xyz.tonk.agent.view/label :as {:html any})

(view/html (?this :agent-view/label ?view)
  (?this :tonk/agent {:name ?name})
  (?view = [:span ?name]))

; YAML 11204, `label`.
(concept :state-view/label :the xyz.tonk.state.view/label :as {:html any})

(view/html (?this :state-view/label ?view)
  (?this :tonk/state {:status ?status})
  (?view = [:span ?status]))
