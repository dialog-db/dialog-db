; The notebook's views, restated as queries whose answer is markup, as
; design/macros/design-queries.md has them (stage 2 of 2026-11-18). Read
; after core.clj and notebook.clj. Three queries make the page; a notebook
; with no block shows its whole page.

; One entry of the order: the block at a position. Its answer is an
; entry, so the page's order stands in the order of the positions.
(query (notebook/order-item ?n is: {?k ?item})
  (notebook/blocks ?n key: ?k block: ?b)
  (view ?item [:span {:class "notebook-order__item" :data-block ?b :data-key ?k}]))

; YAML 359-369.

; One block's row, its source on it.
(query (notebook/block-row ?b notebook: ?n is: ?row)
  (notebook/block ?b notebook: ?n source: ?s)
  (view ?row [:div {:class "notebook-block-row"
                    :subject ?b
                    :data-block ?b
                    :data-notebook ?n
                    :data-source ?s}]))

; YAML 308-331.

; One notebook: the element reads two hidden row sets, the order and the
; block rows. Wrapped in <notebook-save> so Cmd/Ctrl+S saves it.
(query (notebook/ui ?n is: ?ui)
  (notebook/named ?n title: ?title)
  (notebook/order-item ?n is: (distinct ?order))
  (notebook/block-row _ notebook: ?n is: (distinct ?rows))
  (view ?ui
    [:notebook-save {:style "display: block;"}
      [:tonk-notebook {:data-subject ?n
                       :data-notebook ?n
                       :title ?title
                       :style "display: block;"}
        [:div {:class "notebook-data" :hidden true}
          [:div {:class "notebook-order"} ?order]
          [:div {:class "notebook-block-rows"} ?rows]]]]))

; YAML 343-356.

; One notebook's link in the index.
(query (notebook/index-item ?n is: ?item)
  (notebook/named ?n title: ?title)
  (view ?item
    [:a {:class "notebook-index__item" :href ["/notebook/" ?n]}
      [:span {:class "notebook-index__title"} ?title]]))

; Every notebook: one index, which stands empty when there is none.
(query (notebook/directory is: ?directory)
  (notebook/index-item _ is: (distinct ?items))
  (view ?directory [:div {:class "notebook-index"} ?items]))

; GAP: read from another branch and space, `with="{branch}@{repo}"` on the
; nested display. A query collected reads this branch. YAML 434.

; The index route: the draft notebook and the directory.
(query (notebook/index-page ?site is: ?page)
  (notebook/index-route ?site repo: ?repo branch: ?branch)
  (notebook/directory is: (distinct ?directory))
  (view ?page
    [:tonk-notebook-index {:class "notebook-index"}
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
; GAP: a called view does not take what its caller's conditions bind, so
; the page cannot give `notebook/ui` its route's branch and space: the
; markup is written out here, as the index page writes its own.
(query (notebook/page ?site is: ?page)
  (notebook/route ?site entity: ?n repo: ?repo branch: ?branch)
  (notebook/named ?n title: ?title)
  (notebook/order-item ?n is: (distinct ?order))
  (notebook/block-row _ notebook: ?n is: (distinct ?rows))
  (view ?page
    [:div {:class "notebook-space"}
      [:notebook-save {:style "display: block;"}
        [:tonk-notebook {:data-subject ?n
                         :data-notebook ?n
                         :title ?title
                         :with [?branch "@" ?repo]
                         :style "display: block;"}
          [:div {:class "notebook-data" :hidden true}
            [:div {:class "notebook-order"} ?order]
            [:div {:class "notebook-block-rows"} ?rows]]]]]))
