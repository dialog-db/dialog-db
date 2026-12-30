; The table's views, restated as views whose value is markup, as
; design/macros/design-queries.md has them (stage 2 of 2026-11-18), in the
; agreed spelling (design/views/differential-subscriptions.md, §1). Read
; after core.clj and table.clj. Four are a row each; the page places
; them; the directory is of no table, so its subject is a constant, and
; it stands once.

; CHANGED: each view was a query whose answer is markup, and the page
; placed the rows by collecting them. A view is
; now a `view` of a concept of `{:html any}`, and one placing another's
; markup reads it and repeats it, `... (distinct ?sheets)`. A handler is written
; `:on<type>`, `:oncreatesheet`, where it was `:on/createsheet`.

; CHANGED: the nine handlers were all on `tonk-table`, each reading the
; entity it acts on from the event's `.detail` as text. A page reads
; text, numbers and booleans, never an entity, so a handler that takes
; an entity stands on the row of that entity and sends the row's
; subject: `:onrenamesheet` on the sheet's row sends `:sheet ?s`, the
; cell's handlers stand on the cell's row, and so on; the custom element
; dispatches each on the row it acts on. Only creating a sheet stays on
; the table, which it sends as `?t`.

; CHANGED: a view reads no concept written in the old spelling,
; `(?s :sheet/table ?table :sheet/name ?name :sheet/order ?order)`, and a
; handler sends a declared command, `(:table/create-sheet! {…})`, where it
; posted a concept written in the old spelling.
; The concepts the views read, the commands the handlers send and the rules
; over them are table.clj's, which is written in the agreed spelling.

; YAML 480-491.

; One sheet's row.
(concept :table/sheet-row :the xyz.tonk.table.view/sheet-row :as {:html any})

(view/html (?s :table/sheet-row ?row)
  (?s :sheet/table ?table :sheet/name ?name :sheet/order ?order)
  (?row = [:div {:class "table-sheet-row"
                 :subject ?s
                 :data-table ?table
                 :data-name ?name
                 :data-order ?order
                 :onrenamesheet (:table/rename-sheet! {:sheet ?s :name .detail.name})
                 :oncreatecell (:table/create-cell! {:sheet ?s
                                                     :at .detail.at
                                                     :content .detail.content
                                                     :time .detail.time})
                 :oncreatecolumn (:table/create-column! {:sheet ?s
                                                         :at .detail.at
                                                         :width .detail.width
                                                         :time .detail.time})
                 :oncreaterow (:table/create-row! {:sheet ?s
                                                   :at .detail.at
                                                   :height .detail.height
                                                   :time .detail.time})}]))

; GAP: an optional field, `data-style={style}`, as in table.clj. YAML 493.

; One cell's row.
(concept :table/cell-row :the xyz.tonk.table.view/cell-row :as {:html any})

(view/html (?c :table/cell-row ?row)
  (?c :cell/sheet ?sheet :cell/at ?at :cell/content ?content)
  (?row = [:div {:class "table-cell-row"
                 :subject ?c
                 :data-sheet ?sheet
                 :data-at ?at
                 :data-content ?content
                 :oneditcell (:table/edit-cell! {:cell ?c :content .detail.content})
                 :onclearcell (:table/clear-cell! {:cell ?c})}]))

; One sized column's row.
(concept :table/column-row :the xyz.tonk.table.view/column-row :as {:html any})

(view/html (?k :table/column-row ?row)
  (?k :column/sheet ?sheet :column/at ?at :column/width ?width)
  (?row = [:div {:class "table-column-row"
                 :subject ?k
                 :data-sheet ?sheet
                 :data-at ?at
                 :data-width ?width
                 :onresizecolumn (:table/resize-column! {:column ?k :width .detail.width})}]))

; One sized row's row.
(concept :table/rowsize-row :the xyz.tonk.table.view/rowsize-row :as {:html any})

(view/html (?r :table/rowsize-row ?row)
  (?r :row/sheet ?sheet :row/at ?at :row/height ?height)
  (?row = [:div {:class "table-rowsize-row"
                 :subject ?r
                 :data-sheet ?sheet
                 :data-at ?at
                 :data-height ?height
                 :onresizerow (:table/resize-row! {:row ?r :height .detail.height})}]))

; Each set is every row of its kind, read with a subject of its own for
; each, as the YAML's displays are. YAML 512-540.

; The live grid, and under it the four sets of rows it reads.
(concept :table/ui :the xyz.tonk.table.view/ui :as {:html any})

(view/html (?t :table/ui ?ui)
  (?t :table/name ?name)
  (?s :table/sheet-row {:html ?sheets})
  (?c :table/cell-row {:html ?cells})
  (?k :table/column-row {:html ?columns})
  (?r :table/rowsize-row {:html ?sizes})
  (?ui = [:tonk-table {:subject ?t
                       :oncreatesheet (:table/create-sheet! {:table ?t
                                                             :name .detail.name
                                                             :order .detail.order
                                                             :time .detail.time})}
           [:div {:hidden true}
             [:div {:class "table-sheet-rows"} ... (distinct ?sheets)]
             [:div {:class "table-cell-rows"} ... (distinct ?cells)]
             [:div {:class "table-column-rows"} ... (distinct ?columns)]
             [:div {:class "table-rowsize-rows"} ... (distinct ?sizes)]]]))

; It stands once, and empty when there is no table, as tonk's YAML keeps
; the outer div and repeats the display inside it. YAML 543-549.

; Every workbook, each its page, in one directory.
(concept :table/directory :the xyz.tonk.table.view/directory :as {:html any})

(view/html (tonk:table/directory :table/directory ?directory)
  (?t :table/ui {:html ?tables})
  (?directory = [:div {:class "table-directory"} ... (distinct ?tables)]))
