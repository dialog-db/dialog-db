; table: a <tonk-table> spreadsheet over individuated claims, ported from
; tonk's rust/tonk-core/assets/library/table.yaml at 1d7b904, form by form
; and in its order, in the agreed spelling (design/notation-integration.md),
; with a struct's keys as keywords. YAML 1-19.
;
; The workbook is not a blob: every sheet and every non-empty cell is its
; own claim instance, so cells are addressable, concurrent editors merge at
; cell grain, and rules can react to individual cells. Only the raw input
; is stored (`"=B2*C2"`, `"3.5"`); computed values are derived, and every
; replica's IronCalc engine recomputes them.
;
; Wiring follows the board pattern: directory views materialize each claim
; as a hidden data-row div inside the element's light DOM (claims in, via
; the element's MutationObserver); the element emits one typed CustomEvent
; per user mutation (claims out), each bound to a command whose rule
; asserts or retracts the one claim. A rule writes the one fact it
; changes, and clearing a cell retracts its content, the keystone fact
; whose absence unmatches the cell from `:table/cell`.
;
; The table reads nothing core declares. It is read after core, as tonk
; reads a component, and its views are in table-views.clj, read after it.
;
; A line starting `; GAP:` says what the design has no spelling for, and the
; YAML lines that need it. The form under it is the nearest the design can
; say.

; Attributes: a claim each, its relation and type, and the attribute it is
; kept as. One value an entity: the YAML's fields give no pick, and tonk
; reads such a field's newest claim. YAML 21-91.

; The workbook's display name.
(concept :table/name :the xyz.tonk.table/name :as text)

; A workbook. A cell that asks for this is shown each as its grid, where
; `:table/name` is a plain fact and shown as text.
(concept :tonk/table :the xyz.tonk/table :as {:name text})
(rule (deduce (?table :tonk/table {:name ?name})) (?table :table/name ?name))

; The workbook a sheet belongs to. YAML 25.
(concept :sheet/table :the xyz.tonk.table.sheet/table :as entity)

; The sheet's display name. YAML 30.
(concept :sheet/name :the xyz.tonk.table.sheet/name :as text)

; Lexicographic key ordering sheets in the tab strip. YAML 35.
(concept :sheet/order :the xyz.tonk.table.sheet/order :as text)

; The sheet a cell belongs to. YAML 40.
(concept :cell/sheet :the xyz.tonk.table.cell/sheet :as entity)

; The cell's A1-style address ("B2"). YAML 45.
(concept :cell/at :the xyz.tonk.table.cell/at :as text)

; The cell's raw user input, a formula ("=B2*C2") or a literal ("3.5",
; "Widget"). Never the computed value: values are derived by the engine on
; every replica. YAML 50.
(concept :cell/content :the xyz.tonk.table.cell/content :as text)

; Optional style JSON (font/fill/format), absent when plain. YAML 58.
(concept :cell/style :the xyz.tonk.table.cell/style :as text)

; The sheet a sized column belongs to. YAML 63.
(concept :column/sheet :the xyz.tonk.table.column/sheet :as entity)

; The column's letters ("B"). YAML 68.
(concept :column/at :the xyz.tonk.table.column/at :as text)

; The column's width in px, as decimal text. YAML 73.
(concept :column/width :the xyz.tonk.table.column/width :as text)

; The sheet a sized row belongs to. YAML 78.
(concept :row/sheet :the xyz.tonk.table.row/sheet :as entity)

; The row's 1-based number, as text ("2"). YAML 83.
(concept :row/at :the xyz.tonk.table.row/at :as text)

; The row's height in px, as decimal text. YAML 88.
(concept :row/height :the xyz.tonk.table.row/height :as text)

; Concepts: each of the YAML's concepts read whole, a record of its
; fields. A field's own fact is written and read through its claim, so
; the YAML's facet concepts (a sheet's name, a cell's content, a column's
; width) are the claims above.

; GAP: a concept pinned to an entity, `this: tonk:table/sheet`. The design
; gives a concept the identity of its attributes. YAML 107.

(concept :table/sheet :the xyz.tonk.table/sheet :as {:name text :order text :table entity})
; One sheet of a table workbook.
(rule (deduce (?s :table/sheet {:table ?table :name ?name :order ?order}))
  (?s :sheet/table ?table :sheet/name ?name :sheet/order ?order))

(concept :table/cell :the xyz.tonk.table/cell :as {:at text :content text :sheet entity :style (option text)})
; One non-empty cell of a sheet.
(rule (deduce (?c :table/cell {:sheet ?sheet :at ?at :content ?content :style (option ?style)}))
  (?c :cell/sheet ?sheet :cell/at ?at :cell/content ?content)
  (?c :cell/style (option ?style)))

; Sizing claims: only explicitly sized columns and rows have one. Every
; other line uses the engine default, so a fresh sheet mints zero sizing
; claims.

(concept :table/column :the xyz.tonk.table/column :as {:at text :sheet entity :width text})
; An explicitly-sized column of a sheet.
(rule (deduce (?k :table/column {:sheet ?sheet :at ?at :width ?width}))
  (?k :column/sheet ?sheet :column/at ?at :column/width ?width))

(concept :table/row :the xyz.tonk.table/row :as {:at text :height text :sheet entity})
; An explicitly-sized row of a sheet.
(rule (deduce (?r :table/row {:sheet ?sheet :at ?at :height ?height}))
  (?r :row/sheet ?sheet :row/at ?at :row/height ?height))

; Commands: domain-shaped, each a relation of its own so one can never
; read as another. `time` is a component-minted monotonic nonce that keeps
; otherwise-identical creates distinct. YAML 174-179.

; Events: how <tonk-table>'s CustomEvents fill the commands. Each is inline
; in the view that binds it, in table-views.clj, as `:on<type>` with paths,
; so the nine `event!` forms have no form of their own here. YAML 181-251.

; Create a sheet in workbook `table`, named `name`, at tab-strip order
; `order` (computed by the element).
(concept :table/create-sheet :the xyz.tonk.table/create-sheet
  :as {:table entity :name text :order text :time natural})

; Rename `sheet` to `name`.
(concept :table/rename-sheet :the xyz.tonk.table/rename-sheet
  :as {:sheet entity :name text})

; Set a previously-empty cell (mints its claim): its sheet, its A1-style
; address and its raw input.
(concept :table/create-cell :the xyz.tonk.table/create-cell
  :as {:sheet entity :at text :content text :time natural})

; Replace `cell`'s raw input.
(concept :table/edit-cell :the xyz.tonk.table/edit-cell
  :as {:cell entity :content text})

; Empty `cell` (retracts it from the sheet).
(concept :table/clear-cell :the xyz.tonk.table/clear-cell :as {:cell entity})

; Size a previously-default column (mints its claim): its sheet, its
; letters and its width in px, as decimal text.
(concept :table/create-column :the xyz.tonk.table/create-column
  :as {:sheet entity :at text :width text :time natural})

; Change `column`'s width.
(concept :table/resize-column :the xyz.tonk.table/resize-column
  :as {:column entity :width text})

; Size a previously-default row (mints its claim): its sheet, its number
; and its height in px, as decimal text.
(concept :table/create-row :the xyz.tonk.table/create-row
  :as {:sheet entity :at text :height text :time natural})

; Change `row`'s height.
(concept :table/resize-row :the xyz.tonk.table/resize-row
  :as {:row entity :height text})

; Rules.

; Sheet lifecycle. The created sheet's entity is the command's own: the
; premise names the invocation, as the YAML reads it with `this: ?this`.
; YAML 399-404.

; Creates a sheet.
(induce {:when   #{(?this :table/create-sheet! {:table ?table :name ?name :order ?order})}
         :assert #{(?this :sheet/table ?table :sheet/name ?name :sheet/order ?order)}})

; Renames a sheet.
(induce {:when   #{(_ :table/rename-sheet! {:sheet ?sheet :name ?name})}
         :assert #{(?sheet :sheet/name ?name)}})

; Cell lifecycle. Created cells are the command's own entity; edits write
; the content in place. YAML 415-420.

; Sets a previously-empty cell.
(induce {:when   #{(?this :table/create-cell! {:sheet ?sheet :at ?at :content ?content})}
         :assert #{(?this :cell/sheet ?sheet :cell/at ?at :cell/content ?content)}})

; Replaces an edited cell's input.
(induce {:when   #{(_ :table/edit-cell! {:cell ?cell :content ?content})}
         :assert #{(?cell :cell/content ?content)}})

; Clearing retracts the content fact, the keystone whose absence unmatches
; the cell from `:table/cell` (its style may linger on the entity,
; harmlessly, until the address is written again).

; Empties a cleared cell.
(induce {:when    #{(_ :table/clear-cell! {:cell ?cell})
                    (?cell :cell/content ?content)}
         :retract #{(?cell :cell/content ?content)}})

; Sizing lifecycle, same shape as cells: creates make the command's own
; entity, resizes write the one fact. YAML 443-462.

; Sizes a previously-default column.
(induce {:when   #{(?this :table/create-column! {:sheet ?sheet :at ?at :width ?width})}
         :assert #{(?this :column/sheet ?sheet :column/at ?at :column/width ?width)}})

; Resizes a column.
(induce {:when   #{(_ :table/resize-column! {:column ?column :width ?width})}
         :assert #{(?column :column/width ?width)}})

; Sizes a previously-default row.
(induce {:when   #{(?this :table/create-row! {:sheet ?sheet :at ?at :height ?height})}
         :assert #{(?this :row/sheet ?sheet :row/at ?at :row/height ?height)}})

; Resizes a row.
(induce {:when   #{(_ :table/resize-row! {:row ?row :height ?height})}
         :assert #{(?row :row/height ?height)}})

; Views: the data-row views that feed the element, the live grid and the
; directory, `(view table/sheet :directory …)`, `(view table :ui …)` and
; the rest as they were, are views in table-views.clj. YAML 471-549.

; Starter content: one workbook, one sheet, and the demo cells, each cell
; its own claim (`tonk query table/cell` lists them; agents assert more).
; Stable `id:` URIs keep re-seeding idempotent. Only raw input is seeded;
; D-column values compute on load. YAML 551-556.

(assert (id:table/book :table/name "Demo"))

(assert (id:table/book/sheet1 :sheet/table id:table/book :sheet/name "Sheet1" :sheet/order "m"))

; The YAML's `---` between the cells separates documents of one file; the
; notation's document is a set of forms, so it has no form here.

(assert (id:table/book/s1!A1 :cell/sheet id:table/book/sheet1 :cell/at "A1" :cell/content "Item"))

(assert (id:table/book/s1!B1 :cell/sheet id:table/book/sheet1 :cell/at "B1" :cell/content "Qty"))

(assert (id:table/book/s1!C1 :cell/sheet id:table/book/sheet1 :cell/at "C1" :cell/content "Price"))

(assert (id:table/book/s1!D1 :cell/sheet id:table/book/sheet1 :cell/at "D1" :cell/content "Total"))

(assert (id:table/book/s1!A2 :cell/sheet id:table/book/sheet1 :cell/at "A2" :cell/content "Widget"))

(assert (id:table/book/s1!B2 :cell/sheet id:table/book/sheet1 :cell/at "B2" :cell/content "2"))

(assert (id:table/book/s1!C2 :cell/sheet id:table/book/sheet1 :cell/at "C2" :cell/content "3.5"))

(assert (id:table/book/s1!D2 :cell/sheet id:table/book/sheet1 :cell/at "D2" :cell/content "=B2*C2"))

(assert (id:table/book/s1!A3 :cell/sheet id:table/book/sheet1 :cell/at "A3" :cell/content "Gadget"))

(assert (id:table/book/s1!B3 :cell/sheet id:table/book/sheet1 :cell/at "B3" :cell/content "1"))

(assert (id:table/book/s1!C3 :cell/sheet id:table/book/sheet1 :cell/at "C3" :cell/content "12"))

(assert (id:table/book/s1!D3 :cell/sheet id:table/book/sheet1 :cell/at "D3" :cell/content "=B3*C3"))

(assert (id:table/book/s1!C4 :cell/sheet id:table/book/sheet1 :cell/at "C4" :cell/content "Sum"))

(assert (id:table/book/s1!D4 :cell/sheet id:table/book/sheet1 :cell/at "D4" :cell/content "=SUM(D2:D3)"))

; The table's views, restated as views whose value is markup, as
; design/macros/design-queries.md has them (stage 2 of 2026-11-18), in the
; agreed spelling (design/views/differential-subscriptions.md, §1). Read
; after core.clj and table.clj. Four are a row each; the page places
; them; the directory is of no table, so its subject is a constant, and
; it stands once.

; CHANGED: each view was a query whose answer is markup, and the page
; placed the rows by collecting them. A view is
; now a `view` of a claim of `{:html any}`, and one placing another's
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
; The claims the views read, the commands the handlers send and the rules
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
                 :onrenamesheet (:table/rename-sheet! {:sheet ?s :name .detail.renameName})
                 :oncreatecell (:table/create-cell! {:sheet ?s
                                                     :at .detail.cellAt
                                                     :content .detail.cellContent
                                                     :time .detail.time})
                 :oncreatecolumn (:table/create-column! {:sheet ?s
                                                         :at .detail.columnAt
                                                         :width .detail.columnWidth
                                                         :time .detail.time})
                 :oncreaterow (:table/create-row! {:sheet ?s
                                                   :at .detail.rowAt
                                                   :height .detail.rowHeight
                                                   :time .detail.time})}]))

; One cell's row.
(concept :table/cell-row :the xyz.tonk.table.view/cell-row :as {:html any})

(view/html (?c :table/cell-row ?row)
  (?c :cell/sheet ?sheet :cell/at ?at :cell/content ?content)
  (?c :cell/style (option ?style))
  (?row = [:div {:class "table-cell-row"
                 :subject ?c
                 :data-sheet ?sheet
                 :data-at ?at
                 :data-content ?content
                 :data-style (option ?style)
                 :oneditcell (:table/edit-cell! {:cell ?c :content .detail.editContent})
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
                 :onresizecolumn (:table/resize-column! {:column ?k :width .detail.resizeWidth})}]))

; One sized row's row.
(concept :table/rowsize-row :the xyz.tonk.table.view/rowsize-row :as {:html any})

(view/html (?r :table/rowsize-row ?row)
  (?r :row/sheet ?sheet :row/at ?at :row/height ?height)
  (?row = [:div {:class "table-rowsize-row"
                 :subject ?r
                 :data-sheet ?sheet
                 :data-at ?at
                 :data-height ?height
                 :onresizerow (:table/resize-row! {:row ?r :height .detail.resizeHeight})}]))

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
                                                             :name .detail.sheetName
                                                             :order .detail.sheetOrder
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
