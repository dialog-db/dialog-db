; The table's views, restated as views whose value is markup, as
; design/macros/design-queries.md has them (stage 2 of 2026-11-18), in the
; agreed spelling (design/views/differential-subscriptions.md, §1). Read
; after core.clj and table.clj. Four are a row each; the page places
; them; the directory is of no table, so its subject is a constant, and
; it stands once.

; CHANGED: each view was a query whose answer is markup, its head
; `(table/ui ?t is: ?ui)`, its body `(view ?ui …)`; the page placed the rows by
; collecting them, `(table/sheet-row _ is: (distinct ?sheets))`. A view is
; now a `view` of a claim of `{:html any}`, and one placing another's
; markup reads it and repeats it, `... #{?sheets}`. A handler is written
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
; `(?s :sheet/table ?table :sheet/name ?name :sheet/order ?order)`, so each
; attribute table.clj's concepts read is declared here as a claim of its
; own, over the same attribute, and read as one, `(?s :sheet/table
; ?table)`. What table.clj writes, a view reads.
(claim (:table/name text) :xyz.tonk.table/name)
(claim (:sheet/table entity) :xyz.tonk.table.sheet/table)
(claim (:sheet/name text) :xyz.tonk.table.sheet/name)
(claim (:sheet/order text) :xyz.tonk.table.sheet/order)
(claim (:cell/sheet entity) :xyz.tonk.table.cell/sheet)
(claim (:cell/at text) :xyz.tonk.table.cell/at)
(claim (:cell/content text) :xyz.tonk.table.cell/content)
(claim (:column/sheet entity) :xyz.tonk.table.column/sheet)
(claim (:column/at text) :xyz.tonk.table.column/at)
(claim (:column/width text) :xyz.tonk.table.column/width)
(claim (:row/sheet entity) :xyz.tonk.table.row/sheet)
(claim (:row/at text) :xyz.tonk.table.row/at)
(claim (:row/height text) :xyz.tonk.table.row/height)

; CHANGED: a handler sends a declared command, `(:table/create-sheet!
; {…})`, where it posted the old spelling of a concept, `(table/create-sheet
; table: …)`. So the nine are declared here, with the fields table.clj's
; command concepts have.
; A send is one fact of its record, and table.clj's rules read the old
; command concepts, a fact for each field; so each of table.clj's rules is
; restated after the commands, over them, writing what table.clj writes,
; the attributes the claims above read.
(command (:table/create-sheet! {:table entity :name text :order text :time natural})
  :xyz.tonk.table/create-sheet)
(command (:table/rename-sheet! {:sheet entity :name text})
  :xyz.tonk.table/rename-sheet)
(command (:table/create-cell! {:sheet entity :at text :content text :time natural})
  :xyz.tonk.table/create-cell)
(command (:table/edit-cell! {:cell entity :content text})
  :xyz.tonk.table/edit-cell)
(command (:table/clear-cell! {:cell entity})
  :xyz.tonk.table/clear-cell)
(command (:table/create-column! {:sheet entity :at text :width text :time natural})
  :xyz.tonk.table/create-column)
(command (:table/resize-column! {:column entity :width text})
  :xyz.tonk.table/resize-column)
(command (:table/create-row! {:sheet entity :at text :height text :time natural})
  :xyz.tonk.table/create-row)
(command (:table/resize-row! {:row entity :height text})
  :xyz.tonk.table/resize-row)

; table.clj's rules, restated over the commands the page sends.
(assert (?c :sheet/table ?table :sheet/name ?name :sheet/order ?order)
  (?c :table/create-sheet! {:table ?table :name ?name :order ?order}))
(assert (?s :sheet/name ?name)
  (_ :table/rename-sheet! {:sheet ?s :name ?name}))
(assert (?c :cell/sheet ?sheet :cell/at ?at :cell/content ?content)
  (?c :table/create-cell! {:sheet ?sheet :at ?at :content ?content}))
(assert (?cell :cell/content ?content)
  (_ :table/edit-cell! {:cell ?cell :content ?content}))
(retract (?cell :cell/content ?content)
  (_ :table/clear-cell! {:cell ?cell})
  (?cell :cell/content ?content))
(assert (?c :column/sheet ?sheet :column/at ?at :column/width ?width)
  (?c :table/create-column! {:sheet ?sheet :at ?at :width ?width}))
(assert (?k :column/width ?width)
  (_ :table/resize-column! {:column ?k :width ?width}))
(assert (?c :row/sheet ?sheet :row/at ?at :row/height ?height)
  (?c :table/create-row! {:sheet ?sheet :at ?at :height ?height}))
(assert (?r :row/height ?height)
  (_ :table/resize-row! {:row ?r :height ?height}))

; YAML 480-491.

; One sheet's row.
(claim (:table/sheet-row {:html any}) :xyz.tonk.table.view/sheet-row)

(view/html (?s :table/sheet-row {:html ?row})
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
(claim (:table/cell-row {:html any}) :xyz.tonk.table.view/cell-row)

(view/html (?c :table/cell-row {:html ?row})
  (?c :cell/sheet ?sheet :cell/at ?at :cell/content ?content)
  (?row = [:div {:class "table-cell-row"
                 :subject ?c
                 :data-sheet ?sheet
                 :data-at ?at
                 :data-content ?content
                 :oneditcell (:table/edit-cell! {:cell ?c :content .detail.content})
                 :onclearcell (:table/clear-cell! {:cell ?c})}]))

; One sized column's row.
(claim (:table/column-row {:html any}) :xyz.tonk.table.view/column-row)

(view/html (?k :table/column-row {:html ?row})
  (?k :column/sheet ?sheet :column/at ?at :column/width ?width)
  (?row = [:div {:class "table-column-row"
                 :subject ?k
                 :data-sheet ?sheet
                 :data-at ?at
                 :data-width ?width
                 :onresizecolumn (:table/resize-column! {:column ?k :width .detail.width})}]))

; One sized row's row.
(claim (:table/rowsize-row {:html any}) :xyz.tonk.table.view/rowsize-row)

(view/html (?r :table/rowsize-row {:html ?row})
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
(claim (:table/ui {:html any}) :xyz.tonk.table.view/ui)

(view/html (?t :table/ui {:html ?ui})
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
             [:div {:class "table-sheet-rows"} ... #{?sheets}]
             [:div {:class "table-cell-rows"} ... #{?cells}]
             [:div {:class "table-column-rows"} ... #{?columns}]
             [:div {:class "table-rowsize-rows"} ... #{?sizes}]]]))

; It stands once, and empty when there is no table, as tonk's YAML keeps
; the outer div and repeats the display inside it. YAML 543-549.

; Every workbook, each its page, in one directory.
(claim (:table/directory {:html any}) :xyz.tonk.table.view/directory)

(view/html (tonk:table/directory :table/directory {:html ?directory})
  (?t :table/ui {:html ?tables})
  (?directory = [:div {:class "table-directory"} ... #{?tables}]))
