; The notebook's views, restated as views whose value is markup, as
; design/macros/design-queries.md has them (stage 2 of 2026-11-18), in the
; agreed spelling (design/views/differential-subscriptions.md, §1). Read
; after core.clj and notebook.clj. Three views make the page; a notebook
; with no block shows its whole page.

; CHANGED: each view was a query whose answer is markup, its head
; `(notebook/ui ?n is: ?ui)`, its body `(view ?ui …)`; a view placed another's
; markup by collecting it, `(notebook/block-row _ notebook: ?n is:
; (distinct ?rows))`. A view is now a `view` of a claim of `{:html any}`, and one
; placing another's markup reads it and repeats it, `... #{?row}`.

; CHANGED: a view reads no concept written in the old spelling,
; `(notebook/named ?n title: ?title)`, so each attribute notebook.clj's
; concepts read is declared here as a claim of its own, over the same
; attribute, and read as one, `(?n :notebook/title ?title)`. What
; notebook.clj writes, a view reads.
(claim (:notebook/title text) :xyz.example.notebook/title)
; The notebook's blocks by position, `xyz.example.notebook/<position>`,
; a positional relation: its rows stand in the order of their positions.
(claim (:notebook/at* {position entity}) :xyz.example.notebook)
(claim (:block/notebook entity) :xyz.example.notebook.block/notebook)
(claim (:block/source text) :xyz.example.notebook.block/source)
(claim (:site/entity entity) :xyz.tonk.site/entity)
(claim (:site/repo text) :xyz.tonk.site/repo)
(claim (:site/branch text) :xyz.tonk.site/branch)

; The notebook's order: an entry for each block at a position. Its rows
; are the notebook's positional entries, so the page's order stands in the
; order of the positions.
; CHANGED: an entry was a view of its own, `notebook/order-item`, of the
; notebook, one for each position. A view is of one value a subject, and
; a block may stand at more than one position, so the entries are a
; repeat of the view of the notebook's order, which holds them.
(claim (:notebook/order {:html any}) :xyz.example.notebook.view/order)

(view/html (?n :notebook/order {:html ?order})
  (?n :notebook/title _)
  (?n :notebook/at* {?k ?b})
  (?order = [:div {:class "notebook-order"}
              ... {?k [:span {:class "notebook-order__item" :data-block ?b :data-key ?k}]}]))

; YAML 359-369.

; One block's row, its source on it.
(claim (:notebook/block-row {:html any}) :xyz.example.notebook.view/block-row)

(view/html (?b :notebook/block-row {:html ?row})
  (?b :block/notebook ?n :block/source ?s)
  (?row = [:div {:class "notebook-block-row"
                 :subject ?b
                 :data-block ?b
                 :data-notebook ?n
                 :data-source ?s}]))

; YAML 308-331.

; One notebook: the element reads two hidden row sets, the order and the
; block rows. Wrapped in <notebook-save> so Cmd/Ctrl+S saves it.
(claim (:notebook/ui {:html any}) :xyz.example.notebook.view/ui)

(view/html (?n :notebook/ui {:html ?ui})
  (?n :notebook/title ?title)
  (?n :notebook/order {:html ?order})
  (?r :block/notebook ?n)
  (?r :notebook/block-row {:html ?row})
  (?ui = [:notebook-save {:style "display: block;"}
           [:tonk-notebook {:data-subject ?n
                            :data-notebook ?n
                            :title ?title
                            :style "display: block;"}
             [:div {:class "notebook-data" :hidden true}
               ?order
               [:div {:class "notebook-block-rows"} ... #{?row}]]]]))

; YAML 343-356.

; One notebook's link in the index.
(claim (:notebook/index-item {:html any}) :xyz.example.notebook.view/index-item)

(view/html (?n :notebook/index-item {:html ?item})
  (?n :notebook/title ?title)
  (?item = [:a {:class "notebook-index__item" :href ["/notebook/" ?n]}
             [:span {:class "notebook-index__title"} ?title]]))

; Every notebook: one index, which stands empty when there is none. It is
; of no notebook, so its subject is the constant `tonk:notebook/directory`.
(claim (:notebook/directory {:html any}) :xyz.example.notebook.view/directory)

(view/html (tonk:notebook/directory :notebook/directory {:html ?directory})
  (?n :notebook/index-item {:html ?item})
  (?directory = [:div {:class "notebook-index"} ... #{?item}]))

; GAP: read from another branch and space, `with="{branch}@{repo}"` on the
; nested display. A view placed reads this branch. YAML 434.

; The index route: the draft notebook and the directory.
(claim (:notebook/index-page {:html any}) :xyz.example.notebook.view/index-page)

(view/html (?site :notebook/index-page {:html ?page})
  (?site :site/repo ?repo :site/branch ?branch)
  (tonk:notebook/directory :notebook/directory {:html ?directory})
  (?page = [:tonk-notebook-index {:class "notebook-index"}
             [:notebook-save {:style "display: block;"}
               [:tonk-notebook {:draft true
                                :with [?branch "@" ?repo]
                                :style "display: block;"}]]
             ?directory]))

; GAP: read from another branch and space, as above. YAML 463.

; One notebook's page, for the entity the route names: the notebook's
; own markup, with the branch and space the element reads, which only the
; route binds. `notebook/ui` stands on its own for a notebook asked by its
; entity.
; GAP: a placed view does not take what its caller's premises bind, so
; the page cannot give `notebook/ui` its route's branch and space: the
; markup is written out here, as the index page writes its own.
(claim (:notebook/page {:html any}) :xyz.example.notebook.view/page)

(view/html (?site :notebook/page {:html ?page})
  (?site :site/entity ?n :site/repo ?repo :site/branch ?branch)
  (?n :notebook/title ?title)
  (?n :notebook/order {:html ?order})
  (?r :block/notebook ?n)
  (?r :notebook/block-row {:html ?row})
  (?page = [:div {:class "notebook-space"}
             [:notebook-save {:style "display: block;"}
               [:tonk-notebook {:data-subject ?n
                                :data-notebook ?n
                                :title ?title
                                :with [?branch "@" ?repo]
                                :style "display: block;"}
                 [:div {:class "notebook-data" :hidden true}
                   ?order
                   [:div {:class "notebook-block-rows"} ... #{?row}]]]]]))
