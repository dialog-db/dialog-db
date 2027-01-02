; Paged rendering with the window in the query, a spike. Read with
; paged-query-lists.clj.
;
; CHANGED: a list's member was a row of its own, naming the list, its
; order key and the query that draws it, and a repeat ordered by that
; key. A repeat takes no key now: its rows stand in the order of the
; keyed collection they are entries of (`design/views/
; differential-subscriptions.md`, §3.1). So a list is a keyed
; collection, each member under its order key, which a rule of the
; list's own concludes, and the list names the view that draws its
; members. A key is a name, so a list orders by text.
(concept :list/item :the xyz.list.item :as {text entity})
(concept :list/view :the xyz.list/view :as text)

; A window: which list, and the range of its keys shown, `from`
; included, `to` excluded. The renderer keeps it and moves it: it is
; never concluded by a rule. It is the renderer's state, so it lives in
; `session:`: written through a stack, in the stack's session layer;
; written through a branch alone, in the branch's own overlay. Neither
; is committed or synced. Every fact of a window says `:in :session`.
(concept :window/list :the xyz.window/list :as entity)
(concept :window/from :the xyz.window/from :as any)
(concept :window/to :the xyz.window/to :as any)

; The window's page: a place for each member of its list whose key is
; in the window, in key order, which says the member and the view that
; draws it. The renderer fills it.
(concept :list/page :the xyz.list/page :as {:html any})
(view/html (?w :list/page ?page)
  (?w :window/list ?l :in :session)
  (?w :window/from ?lo :in :session)
  (?w :window/to ?hi :in :session)
  (?l :list/view ?v)
  (?l :list/item* {?k ?r})
  (?lo <= ?k)
  (?k < ?hi)
  (?page = [:ol {:data-list ?l}
             ... (list [:list-row {:subject ?r :data-key ?k :data-view ?v}] :by ?k)]))
