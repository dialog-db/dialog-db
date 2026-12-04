; table: a <tonk-table> spreadsheet over INDIVIDUATED claims. Ported from
; tonk's rust/tonk-core/assets/library/table.yaml (650 lines). Form by form,
; in the source's order. Conventions: FINDINGS.md.
;
; PROPOSED: descriptions are comments, as in issue.clj.
;
; The workbook is not a blob: every sheet and every non-empty cell is its
; own claim instance, so cells are addressable, concurrent editors merge at
; cell grain, and rules can react to individual cells. Only the raw INPUT is
; stored (`"=B2*C2"`, `"3.5"`); computed values are derived — every
; replica's IronCalc engine recomputes them.
;
; Wiring follows the board pattern: directory views materialize each claim
; as a hidden data-row div inside the element's light DOM (claims IN, via
; the element's MutationObserver); the element emits one typed CustomEvent
; per user mutation (claims OUT), each bound below to a command whose rule
; asserts or retracts the one claim. Facet concepts (`table/cell-content`,
; `table/sheet-name`) give rules a partial-upsert head, and clearing a cell
; RETRACTS its content — the keystone fact whose absence unmatches the cell
; from the directory.
;
; In this notation the five "facet concepts" are not needed: a rule writes
; the one relation it changes. They are kept below as comments only.

; Attributes. YAML 21-91.

; The workbook a sheet belongs to.
(claim (entity :sheet/table entity)
  {:the :xyz.tonk.table.sheet/table :cardinality :one})

; The sheet's display name.
(claim (entity :sheet/name text)
  {:the :xyz.tonk.table.sheet/name :cardinality :one})

; Lexicographic key ordering sheets in the tab strip.
(claim (entity :sheet/order text)
  {:the :xyz.tonk.table.sheet/order :cardinality :one})

; The sheet a cell belongs to.
(claim (entity :cell/sheet entity)
  {:the :xyz.tonk.table.cell/sheet :cardinality :one})

; The cell's A1-style address ("B2").
(claim (entity :cell/at text)
  {:the :xyz.tonk.table.cell/at :cardinality :one})

; The cell's raw user input — a formula ("=B2*C2") or a literal ("3.5",
; "Widget"). Never the computed value: values are derived by the engine on
; every replica.
(claim (entity :cell/content text)
  {:the :xyz.tonk.table.cell/content :cardinality :one})

; Optional style JSON (font/fill/format), absent when plain.
(claim (entity :cell/style text)
  {:the :xyz.tonk.table.cell/style :cardinality :one})

; The sheet a sized column belongs to.
(claim (entity :column/sheet entity)
  {:the :xyz.tonk.table.column/sheet :cardinality :one})

; The column's letters ("B").
(claim (entity :column/at text)
  {:the :xyz.tonk.table.column/at :cardinality :one})

; The column's width in px, as decimal text.
(claim (entity :column/width text)
  {:the :xyz.tonk.table.column/width :cardinality :one})

; The sheet a sized row belongs to.
(claim (entity :row/sheet entity)
  {:the :xyz.tonk.table.row/sheet :cardinality :one})

; The row's 1-based number, as text ("2").
(claim (entity :row/at text)
  {:the :xyz.tonk.table.row/at :cardinality :one})

; The row's height in px, as decimal text.
(claim (entity :row/height text)
  {:the :xyz.tonk.table.row/height :cardinality :one})

; Concepts.

; A spreadsheet workbook edited with <tonk-table>.
; The workbook's display name. (Declared inline in the concept in the
; source, the only table attribute without an `attribute!` form.)
; YAML 97-104.
(claim (entity :table/name text)
  {:the :xyz.tonk.table/name :cardinality :one})

(query (?table :table {:name ?name})
  (?table :table/name ?name))

; One sheet of a table workbook. YAML 106-112.
(query (?sheet :table/sheet {:table ?table :name ?name :order ?order})
  (?sheet :sheet/table ?table
          :sheet/name ?name
          :sheet/order ?order))

; A sheet's name as a standalone fact, so a rename upserts one field.
; (`concept!: &table/sheet-name`, a partial concept of one field: not
; needed, the rename rule writes `:sheet/name`.) YAML 114-118.

; One non-empty cell of a sheet. The source's `maybe: style` is on the
; read here. YAML 120-128.
(query (?cell :table/cell {:sheet ?sheet :at ?at :content ?content :style ?style})
  (?cell :cell/sheet ?sheet
         :cell/at ?at
         :cell/content ?content
         :cell/style (option ?style)))

; A cell's content as a standalone fact: the edit rule's upsert head, and
; the keystone the clear rule retracts — a cell without content no longer
; matches `table/cell`, so its row (and the cell) disappear.
; (`concept!: &table/cell-content`, partial: not needed.) YAML 130-136.

; A cell's style as a standalone fact (formatting edits never contend with
; typing). (`concept!: &table/cell-style`, partial, and read and written by
; nothing in the library: not needed.) YAML 138-143.

; Sizing claims: only EXPLICITLY sized columns/rows have one — every other
; line uses the engine default, so a fresh sheet mints zero sizing claims.

; An explicitly-sized column of a sheet. YAML 148-154.
(query (?column :table/column {:sheet ?sheet :at ?at :width ?width})
  (?column :column/sheet ?sheet
           :column/at ?at
           :column/width ?width))

; A column's width, as a standalone fact. (Partial: not needed.)
; YAML 156-159.

; An explicitly-sized row of a sheet. YAML 161-167.
(query (?row :table/row {:sheet ?sheet :at ?at :height ?height})
  (?row :row/sheet ?sheet
        :row/at ?at
        :row/height ?height))

; A row's height, as a standalone fact. (Partial: not needed.) YAML 169-172.

; Commands — domain-shaped, each in its own namespace so one can never read
; as another. `time` is a component-minted monotonic nonce that keeps
; otherwise-identical creates distinct.
;
; Events — how `<tonk-table>`'s CustomEvents fill the commands. Detail keys
; are spelled the way the element spells them. The nine `event!` forms
; (YAML 196-255) are inline in the grid view below, each as
; `:on<type> (:action … {… .detail.x …})`.
;
; The source's note that commands had to be "each in its own namespace so
; one can never read as another" answers structural matching of a
; command's attributes. A command here is ONE attribute named by its claim,
; so two commands with the same fields are still two commands.

; Create a sheet in workbook `table`.
;   table: The workbook gaining the sheet. name: The new sheet's name.
;   order: Tab-strip order key, computed by the element.
;   time: A monotonic integer nonce from the element.
(claim ([:action] :table/create-sheet {:table entity :name text :order text :time natural})
  {:the :xyz.tonk.table/create-sheet :in :control :cardinality :many})

; Rename `sheet` to `name`.
(claim ([:action] :table/rename-sheet {:sheet entity :name text})
  {:the :xyz.tonk.table/rename-sheet :in :control :cardinality :many})

; Set a previously-empty cell (mints its claim).
(claim ([:action] :table/create-cell {:sheet entity :at text :content text :time natural})
  {:the :xyz.tonk.table/create-cell :in :control :cardinality :many})

; Replace `cell`'s raw input.
(claim ([:action] :table/edit-cell {:cell entity :content text})
  {:the :xyz.tonk.table/edit-cell :in :control :cardinality :many})

; Empty `cell` (retracts it from the sheet).
(claim ([:action] :table/clear-cell {:cell entity})
  {:the :xyz.tonk.table/clear-cell :in :control :cardinality :many})

; Size a previously-default column (mints its claim).
(claim ([:action] :table/create-column {:sheet entity :at text :width text :time natural})
  {:the :xyz.tonk.table/create-column :in :control :cardinality :many})

; Change `column`'s width.
(claim ([:action] :table/resize-column {:column entity :width text})
  {:the :xyz.tonk.table/resize-column :in :control :cardinality :many})

; Size a previously-default row (mints its claim).
(claim ([:action] :table/create-row {:sheet entity :at text :height text :time natural})
  {:the :xyz.tonk.table/create-row :in :control :cardinality :many})

; Change `row`'s height.
(claim ([:action] :table/resize-row {:row entity :height text})
  {:the :xyz.tonk.table/resize-row :in :control :cardinality :many})

; Rules.

; Sheet lifecycle. The created sheet's entity is the command entity
; (`?this` flows from the command match into the head). Here: derived from
; the command's record with `entity/from`.

; Creates a sheet. YAML 399-404.
(assert (?sheet :sheet/table ?table :sheet/name ?name :sheet/order ?order)
  (:action :table/create-sheet {:table ?table :name ?name :order ?order :time ?time})
  ({:table ?table :name ?name :order ?order :time ?time} entity/from ?sheet))

; Renames a sheet. Writes the one relation; the source needed the partial
; concept `table/sheet-name` as the head. YAML 406-411.
(assert (?sheet :sheet/name ?name)
  (:action :table/rename-sheet {:sheet ?sheet :name ?name}))

; Cell lifecycle. Created cells are the command entity; edits upsert the
; content in place.

; Sets a previously-empty cell. YAML 415-420.
(assert (?cell :cell/sheet ?sheet :cell/at ?at :cell/content ?content)
  (:action :table/create-cell {:sheet ?sheet :at ?at :content ?content :time ?time})
  ({:sheet ?sheet :at ?at :content ?content :time ?time} entity/from ?cell))

; Replaces an edited cell's input. YAML 422-427.
(assert (?cell :cell/content ?content)
  (:action :table/edit-cell {:cell ?cell :content ?content}))

; Clearing retracts the content fact — the keystone whose absence unmatches
; the cell from `table/cell` (its style may linger on the entity,
; harmlessly, until the address is written again).
;
; Empties a cleared cell. The current content has to be read to be
; retracted, as in the source. YAML 432-439.
(retract (?cell :cell/content ?content)
  (:action :table/clear-cell {:cell ?cell})
  (?cell :cell/content ?content))

; Sizing lifecycle, same shape as cells.

; Sizes a previously-default column. YAML 443-448.
(assert (?column :column/sheet ?sheet :column/at ?at :column/width ?width)
  (:action :table/create-column {:sheet ?sheet :at ?at :width ?width :time ?time})
  ({:sheet ?sheet :at ?at :width ?width :time ?time} entity/from ?column))

; Resizes a column. YAML 450-455.
(assert (?column :column/width ?width)
  (:action :table/resize-column {:column ?column :width ?width}))

; Sizes a previously-default row. YAML 457-462.
(assert (?row :row/sheet ?sheet :row/at ?at :row/height ?height)
  (:action :table/create-row {:sheet ?sheet :at ?at :height ?height :time ?time})
  ({:sheet ?sheet :at ?at :height ?height :time ?time} entity/from ?row))

; Resizes a row. YAML 464-469.
(assert (?row :row/height ?height)
  (:action :table/resize-row {:row ?row :height ?height}))

; Data-row views (invisible; feed the element).
;
; Each directory view renders one bare data div per claim. The element reads
; and observes these rows inside its light DOM; the `hidden` wrapper in the
; main view keeps them unpainted. `subject` carries each claim's entity id.
;
; Each source view is ONE `directory` template: a wrapper div once, and the
; row div once per instance. Here that is two relations: the row, with an
; entity, and the wrapper, with none (subject the constant naming the model,
; PROPOSED as in prose-editor.clj) splicing the rows. The source's four
; views become eight queries. Every sheet, cell, column and row on the
; branch is rendered, whatever table it belongs to, as in the source.
; YAML 480-510.

(query (?sheet :table/sheet-row ?view)
  (?sheet :table/sheet {:table ?table :name ?name :order ?order})
  (?view :html/render
    [:div {:class "table-sheet-row" :subject ?sheet
           :data-table ?table :data-name ?name :data-order ?order}]))

(query (:table/sheet :table/sheet-directory ?view)
  (?sheet :table/sheet-row {:html/render ?row})
  (?view :html/render [:div {:class "table-sheet-rows"} ... ?row]))

; `data-style={style}` with style optional: left off when unbound
; (PROPOSED, as in version-control.clj).
(query (?cell :table/cell-row ?view)
  (?cell :table/cell {:sheet ?sheet :at ?at :content ?content :style ?style})
  (?view :html/render
    [:div {:class "table-cell-row" :subject ?cell
           :data-sheet ?sheet :data-at ?at :data-content ?content
           :data-style ?style}]))

(query (:table/cell :table/cell-directory ?view)
  (?cell :table/cell-row {:html/render ?row})
  (?view :html/render [:div {:class "table-cell-rows"} ... ?row]))

(query (?column :table/column-row ?view)
  (?column :table/column {:sheet ?sheet :at ?at :width ?width})
  (?view :html/render
    [:div {:class "table-column-row" :subject ?column
           :data-sheet ?sheet :data-at ?at :data-width ?width}]))

(query (:table/column :table/column-directory ?view)
  (?column :table/column-row {:html/render ?row})
  (?view :html/render [:div {:class "table-column-rows"} ... ?row]))

(query (?row :table/rowsize-row ?view)
  (?row :table/row {:sheet ?sheet :at ?at :height ?height})
  (?view :html/render
    [:div {:class "table-rowsize-row" :subject ?row
           :data-sheet ?sheet :data-at ?at :data-height ?height}]))

(query (:table/row :table/row-directory ?view)
  (?row :table/rowsize-row {:html/render ?item})
  (?view :html/render [:div {:class "table-rowsize-rows"} ... ?item]))

; Views — the live grid. `subject` selects the element's claims mode; the
; nested hidden displays materialize this branch's sheet and cell claims
; where the element's observer can see them; each `:on<type>` binds one
; element event to its command.
;
; The nine event declarations are inline. PROPOSED, as in
; prose-editor.clj. PROPOSED: four `...` splices in one template, as in
; version-control.clj; the four directory reads have constant subjects, so
; each binds once and there is no cross product here. YAML 512-540.
(query (?table :table ?view)
  (?table :table {:name ?name})
  (:table/sheet :table/sheet-directory {:html/render ?sheets})
  (:table/cell :table/cell-directory {:html/render ?cells})
  (:table/column :table/column-directory {:html/render ?columns})
  (:table/row :table/row-directory {:html/render ?rows})
  (?view :html/render
    [:tonk-table
      {:subject ?table
       :oncreatesheet (:action :table/create-sheet {:table .detail.sheetTable
                                                    :name .detail.sheetName
                                                    :order .detail.sheetOrder
                                                    :time .detail.time})
       :onrenamesheet (:action :table/rename-sheet {:sheet .detail.renameSheet
                                                    :name .detail.renameName})
       :oncreatecell (:action :table/create-cell {:sheet .detail.cellSheet
                                                  :at .detail.cellAt
                                                  :content .detail.cellContent
                                                  :time .detail.time})
       :oneditcell (:action :table/edit-cell {:cell .detail.editCell
                                              :content .detail.editContent})
       :onclearcell (:action :table/clear-cell {:cell .detail.clearCell})
       :oncreatecolumn (:action :table/create-column {:sheet .detail.columnSheet
                                                      :at .detail.columnAt
                                                      :width .detail.columnWidth
                                                      :time .detail.time})
       :onresizecolumn (:action :table/resize-column {:column .detail.resizeColumn
                                                      :width .detail.resizeWidth})
       :oncreaterow (:action :table/create-row {:sheet .detail.rowSheet
                                                :at .detail.rowAt
                                                :height .detail.rowHeight
                                                :time .detail.time})
       :onresizerow (:action :table/resize-row {:row .detail.resizeRow
                                                :height .detail.resizeHeight})}
      [:div {:hidden true} ?sheets ?cells ?columns ?rows]]))

; A directory view so `tonk render table` (list of workbooks) resolves.
;
; DOES NOT FIT: `model={dom.host/model}`, as in prose-editor.clj; written
; out as `:table`. YAML 542-549.
(query (:table :table/directory ?view)
  (?table :table {:html/render ?item})
  (?view :html/render [:div {:class "table-directory"} ... ?item]))

; Starter content: one workbook, one sheet, and the demo cells — each cell
; ITS OWN CLAIM. Stable `id:` URIs keep re-seeding idempotent. Only raw
; input is seeded; D-column values compute on load.
;
; The source's `---` separators (one YAML document per cell) have no
; counterpart: one assert writes all of it. PROPOSED: entity URI literals,
; as in prose-editor.clj (`id:table/book/s1!A1` contains a `!`, which the
; source's URI grammar takes and a Lisp reader may not). YAML 551-650.
(assert
  [(id:table/book :table/name "Demo")
   (id:table/book/sheet1 :sheet/table id:table/book :sheet/name "Sheet1" :sheet/order "m")
   (id:table/book/s1!A1 :cell/sheet id:table/book/sheet1 :cell/at "A1" :cell/content "Item")
   (id:table/book/s1!B1 :cell/sheet id:table/book/sheet1 :cell/at "B1" :cell/content "Qty")
   (id:table/book/s1!C1 :cell/sheet id:table/book/sheet1 :cell/at "C1" :cell/content "Price")
   (id:table/book/s1!D1 :cell/sheet id:table/book/sheet1 :cell/at "D1" :cell/content "Total")
   (id:table/book/s1!A2 :cell/sheet id:table/book/sheet1 :cell/at "A2" :cell/content "Widget")
   (id:table/book/s1!B2 :cell/sheet id:table/book/sheet1 :cell/at "B2" :cell/content "2")
   (id:table/book/s1!C2 :cell/sheet id:table/book/sheet1 :cell/at "C2" :cell/content "3.5")
   (id:table/book/s1!D2 :cell/sheet id:table/book/sheet1 :cell/at "D2" :cell/content "=B2*C2")
   (id:table/book/s1!A3 :cell/sheet id:table/book/sheet1 :cell/at "A3" :cell/content "Gadget")
   (id:table/book/s1!B3 :cell/sheet id:table/book/sheet1 :cell/at "B3" :cell/content "1")
   (id:table/book/s1!C3 :cell/sheet id:table/book/sheet1 :cell/at "C3" :cell/content "12")
   (id:table/book/s1!D3 :cell/sheet id:table/book/sheet1 :cell/at "D3" :cell/content "=B3*C3")
   (id:table/book/s1!C4 :cell/sheet id:table/book/sheet1 :cell/at "C4" :cell/content "Sum")
   (id:table/book/s1!D4 :cell/sheet id:table/book/sheet1 :cell/at "D4" :cell/content "=SUM(D2:D3)")])
