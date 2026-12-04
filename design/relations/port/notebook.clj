; notebook: a <tonk-notebook> document whose ```dialog-yaml fences are live
; cells. Ported from tonk's rust/tonk-core/assets/library/notebook.yaml
; (1009 lines). Form by form, in the source's order. Conventions:
; FINDINGS.md.
;
; PROPOSED: descriptions are comments, as in issue.clj.
;
; A notebook IS a prose document. What makes it a notebook is that its
; fenced `dialog` code blocks are evaluated against the branch and their
; results rendered beneath them, which is the element's business, not the
; model's.
;
; Blocks are the STORED unit: the document the editor shows is the blocks
; projected (joined with a blank line), and an edit writes back only the
; blocks that changed. The notebook's `block` field is a SEQUENCE: one fact
; per block under `xyz.tonk.notebook/<position>`, so document order is the
; order the facts scan in, an insert touches one block, and two replicas
; inserting at once merge rather than fight over a list.

; Attributes. YAML 23-31.

; The notebook's title. (Declared three times in the source: here, in
; `notebook`, and in `notebook/named`.)
(claim (entity :notebook/title text)
  {:the :xyz.tonk.notebook/title :cardinality :one})

; A block's markdown source. (Twice: here and in `notebook/block`.)
(claim (entity :block/source text)
  {:the :xyz.tonk.notebook.block/source :cardinality :one})

; Concepts.

; The notebook's blocks, in document order: a keyed collection, one fact
; per block under `xyz.tonk.notebook/<position>`.
;
; Per ENTRY, and explicit: an omitted cardinality defaults to `one`, which
; marks the field SCALAR for the renderer — the template then substitutes
; `{block}` once instead of iterating the entries, so the order rows never
; render and every block reads as unplaced.
;
; Declared twice in the source with DIFFERENT picks: `pick: :all` in
; `notebook`, none (so `:last`) in `notebook/blocks`. One claim here.
;
; PROPOSED: a keyed collection. The value type `{position entity}` says the
; attribute is a family, `xyz.tonk.notebook/<position>`, one fact per key.
; A read takes an entry with a record whose KEY may be a variable,
; `(?notebook :notebook/block {?key ?block})`; a write gives one,
; `(?notebook :notebook/block {?key ?block})`. Destructuring in the sketch
; takes a named member; a variable key reads the attribute's name as data,
; which the sketch does not have. YAML 37-60, 72-79.
(claim (entity :notebook/block {position entity})
  {:the :xyz.tonk.notebook :cardinality :many})

; A notebook - prose with live dialog query cells. Its content is the
; `block` sequence: every block, keyed by a fractional position, in
; document order.
;
; One row per entry, as the source's concept reads. YAML 37-60.
(query (?notebook :notebook {:title ?title :block {?key ?block}})
  (?notebook :notebook/title ?title
             :notebook/block {?key ?block}))

; The title alone, so a create or a rename writes one field rather than
; re-binding the notebook's every field (the same reason `notebook/blocks`
; exists). Asserting `notebook` itself would require a `block` too, and a
; notebook with no blocks yet has none.
;
; (`concept!: &notebook/named`, partial: not needed. The retitle rule
; writes `:notebook/title`.) YAML 58-69.

; The sequence alone, so a placement writes one entry rather than
; re-binding the notebook's every field (the wiki/board pattern).
;
; (`concept!: &notebook/blocks`, partial: not needed.) YAML 71-79.

; Where a block sits, whatever the source of that position.
;
; ONE relation over three cases: a block already in the sequence, a block
; whose position this commit derives, and the document edge. The derivation
; rule reads its neighbours through this concept, so it does not care which
; kind a neighbour is — which is what lets an inserted block take its place
; from a neighbour that was itself just inserted.
;
; A block's position, derived or stored. The position itself.
; Both stored (the edge seed below) and derived (three deduces below).
; YAML 81-94.
(claim (entity :block/at text)
  {:the :xyz.tonk.notebook.block/at :cardinality :one})

; An entry of a block that is not the block's FIRST: some entry of the same
; block sorts before it.
;
; The placement rules keep one entry per block, but a sequence written before
; they did can hold a block twice. The page shows such a block at its first
; entry, so the position the rules derive from must be that one too. [...]
;
; A separate concept rather than a `min` pick on `block/position`, because
; the position rules recurse through `block/position`, and an aggregate inside
; that recursion is unstratified: inserts derived nothing at all.
;
; With picks as a wrapper at the read (the maintainer's addition), the
; first entry is `(?notebook :notebook/block {(min ?key) ?block})`, a
; read with a `min` pick on a variable KEY of a keyed collection, which is
; two PROPOSED forms at once. It would replace `stray-at` and its deduce,
; but the comment above says why the source could not use a pick: the
; read sits inside the recursion through `block/at`, and an aggregate
; there is unstratified. A pick written at the read does not change that,
; so the port keeps the source's workaround. Not used; noted. PROPOSED.
;
; A position a block holds besides its first. The later position.
; `pick: :all`. YAML 96-115.
(claim (entity :block/stray-at text)
  {:the :xyz.tonk.notebook.block/stray-at :cardinality :many})

; A block's entry is stray when another of its entries sorts first.
; YAML 117-133.
(deduce [(?block :block/stray-at ?at)]
  (?notebook :notebook/block {?first ?block})
  (?notebook :notebook/block {?at ?block})
  (?first < ?at))

; One block of a notebook. Carries a pointer back to its notebook so the
; block rows the element reads can be scoped, and so a block written before
; its placement lands still belongs somewhere.

; The notebook this block belongs to.
(claim (entity :block/notebook entity)
  {:the :xyz.tonk.notebook.block/notebook :cardinality :one})

; One markdown block of a notebook. YAML 135-150.
(query (?block :notebook/block {:notebook ?notebook :source ?source})
  (?block :block/notebook ?notebook
          :block/source ?source))

; A block and the block that FOLLOWS it, or `case:none` at the document tail.
;
; This is what lets a run of blocks inserted in one commit resolve their
; positions in a single pass. A block's position is derived from its
; SUCCESSOR's, and the tail anchors the chain against the document edge, so
; the recursion terminates at a fact rather than needing a second round.
;
; Its own concept, not a field of `notebook/block`: a block whose successor
; is retracted is still a block, and a rule reading the chain must not have
; to bind a source it does not care about.
;
; The following block, or `case:none` at the tail. In this notation a
; one-field concept is just its claim, which is what the comment above
; argues for. YAML 152-165.
(claim (entity :block/next entity)
  {:the :xyz.tonk.notebook.block/next :cardinality :one})

; NOT the space shell.
;
; This library used to re-point `id:tonk/space` at a notebook model, so
; installing the notebook silently REPLACED the space home for the whole
; branch. [...] The notebook is reached through its own `/notebook` routes
; below; the space home stays whatever the space chose. YAML 167-182.

; Saving a notebook as a Markdown file.
;
; Cmd+S on macOS, Ctrl+S elsewhere, saves what the editor shows.
;
; It wraps the `<tonk-notebook>` rather than sitting beside it, so "focus is
; in the notebook" is just "the key reached this element" [...]. The text
; is the `<tonk-prose>` editor's live `value` [...]. The file name is the
; leading heading [...]. Where it is written: `showSaveFilePicker` when the
; realm can use it, and otherwise an `<a download>` over a Blob URL [...].
;
; Saves the notebook it wraps as a Markdown file on Cmd+S / Ctrl+S.
;
; The method bodies are JavaScript, written inline in the source; they are
; text here, unchanged, and shown by their source lines rather than
; repeated (the notation has nothing to say about them). PROPOSED forms as
; in prose-editor.clj. YAML 184-306.
(assert
  [(?element :element/description
     "Saves the notebook it wraps as a Markdown file on Cmd+S / Ctrl+S."
     :element/method
     {:connected "…"       ; JS, YAML 214-218, unchanged
      :disconnected "…"    ; JS, YAML 219-222, unchanged
      :released "…"        ; JS, YAML 223-227, unchanged
      :keydown "…"         ; JS, YAML 228-234, unchanged
      :is-save-chord "…"   ; JS, YAML 235-242, unchanged
      :markdown "…"        ; JS, YAML 243-248, unchanged
      :heading "…"         ; JS, YAML 249-256, unchanged
      :file-name "…"       ; JS, YAML 257-266, unchanged
      :save "…"})          ; JS, YAML 267-306, unchanged
   (id:notebook-save :name/entity ?element)])

; ONE notebook. The element reads two hidden row sets: the notebook's own
; `block` sequence, one `.notebook-order__item` per entry in position order
; carrying the entry's key, and the block rows carrying each block's source.
;
; Wrapped in `<notebook-save>` (above) so Cmd/Ctrl+S saves it.
;
; PROPOSED: an ordered splice, `(... ?item :by ?key)`. The source gets the
; order from the scan order of `xyz.tonk.notebook/<position>`, which the
; renderer iterates. The sketch's `...` says nothing of order.
;
; The block rows: `<tonk-display model=notebook/block>` renders EVERY block
; row on the branch, of every notebook, as the source does (the element
; scopes them by `data-notebook`). Read here as the directory relation
; below. Two collections in one body, the order items (per entry of this
; notebook) and the block rows (every block): their product is spliced
; apart, PROPOSED as in version-control.clj.
;
; Events: four, inline. `.currentTarget.dataset.subject` is read off the
; element when the event fires (the element stamps it per block), so it
; stays an event path rather than a query variable. The source's
; `on:block-move` is never bound: `block/move` has a command and rules but
; no event, here as there. YAML 308-331.
(query (?notebook :notebook ?view)
  (?notebook :notebook/title ?title
             :notebook/block {?key ?block})
  (?item :html/render
    [:span {:class "notebook-order__item" :data-block ?block :data-key ?key}])
  (:notebook/block :notebook/block-directory {:html/render ?rows})
  (?view :html/render
    [:notebook-save {:style "display: block;"}
      [:tonk-notebook
        {:data-subject ?notebook
         :data-notebook ?notebook
         :title ?title
         :onblockedit (:action :block/edit {:subject .currentTarget.dataset.subject
                                            :source .detail.source
                                            :notebook .detail.notebook})
         :onplace (:action :block/place {:subject .currentTarget.dataset.subject
                                         :notebook .detail.notebook
                                         :key .detail.key})
         :onremove (:action :block/remove {:subject .currentTarget.dataset.subject
                                           :notebook .detail.notebook
                                           :key .detail.removed})
         :ontitlechange (:action :notebook/retitle {:subject .detail.notebook
                                                    :title .detail.title})
         :style "display: block;"}
        [:div {:class "notebook-data" :hidden true}
          [:div {:class "notebook-order"} (... ?item :by ?key)]
          ?rows]]]))

; EVERY notebook — the directory view, which is what core's `/{*model}`
; route renders at `/space/{repo}/notebook`. A list of links, one per
; notebook. EVERY notebook — the rows the switcher reads.
;
; There is no search form here any more. The index page mounts an empty
; notebook whose HEADING is the switcher: typing a title suggests the
; notebooks that match, and the list carries an explicit "create this" row
; so Enter always has a visible target.
;
; These rows are the switcher's candidates as well as the plain list, so an
; index whose script never loads is still a working set of links.
;
; ABSOLUTE, like every other link in the library. The guest believes it is
; at a fake origin, so a relative `notebook/{this}` resolves against that
; origin's ROOT rather than the current path.
;
; A second HTML view of `notebook` (facet `directory`): its own relation.
; PROPOSED: text built in markup, `(str "/notebook/" ?notebook)`, for the
; source's `href="/notebook/{this}"`. YAML 333-357.
(query (:notebook :notebook/directory ?view)
  (?notebook :notebook/title ?title)
  (?link :html/render
    [:a {:class "notebook-index__item" :href (str "/notebook/" ?notebook)}
      [:span {:class "notebook-index__title"} ?title]])
  (?view :html/render [:div {:class "notebook-index"} ... ?link]))

; The block rows the element reads: one per block, its source on the row.
; (`directory` facet of `notebook/block`: wrapper once, row per block.)
; YAML 359-369.
(query (:notebook/block :notebook/block-directory ?view)
  (?block :notebook/block {:notebook ?notebook :source ?source})
  (?row :html/render
    [:div {:class "notebook-block-row" :subject ?block :data-block ?block
           :data-notebook ?notebook :data-source ?source}])
  (?view :html/render [:div {:class "notebook-block-rows"} ... ?row]))

; Routes.

; The index — `/space/{repo}/notebook`, with no entity.
;
; Its own route and its own concept, NOT the entity route with an optional
; field. Every route concept reads the same site entity, so a concept that
; merely *tolerates* a missing `entity` still resolves on the index page and
; renders an entity-less notebook; and one that requires it reports
; "Concept mismatch: required attribute missing" beside the working list.
; [...]
;
; Both notebook route models are pinned with `this:`, as every route model
; should be. A concept's identity comes from its fields alone [...] so an
; unpinned one would be the very concept a space's own `{repo, branch}`
; page declares, share its `ui` view, and one page would replace the other.
;
; That hazard is gone here: a relation is told apart by its name, not its
; fields, so two route models reading the same site fields are two
; relations. The route row itself is not pinned in the source (`route!:`
; with no `this:`), so its entity is derived from its two facts (PROPOSED,
; as for elements). PROPOSED: a relation name as a value, as in
; version-control.clj. YAML 371-392.
(assert (?route :route/path "/notebook"
                :route/concept :notebook/index-route))

; The notebook index (`/space/{repo}/notebook`). repo, branch: picked off
; the site entity. YAML 394-406.
(query (?site :notebook/index-route {:repo ?repo :branch ?branch})
  (?site :site/repo ?repo
         :site/branch ?branch))

; The index IS a notebook — a DRAFT one.
;
; Not a search page that happens to contain an editor: the same
; `<tonk-notebook>` you land in, opened on nothing. Its heading is the
; switcher (type a title, get suggestions, Enter opens or creates), and the
; body below it is the notebook's real body. [...]
;
; The nested display renders the notebook rows the switcher matches
; against; they are its data and the no-script fallback both.
;
; DOES NOT FIT: `with="{branch}@{repo}"`, twice here: on the draft
; element (an attribute the element reads to build worker URLs, which is
; only markup and is kept as `:with`) and on the nested display (read the
; notebook directory from that branch of that space, which no form says;
; written as a read of this branch). Source:
;   <tonk-display with="{branch}@{repo}" model=notebook></tonk-display>
; YAML 408-435.
(query (?site :notebook/index-route ?view)
  (?site :notebook/index-route {:repo ?repo :branch ?branch})
  (:notebook :notebook/directory {:html/render ?directory})
  (?view :html/render
    [:tonk-notebook-index {:class "notebook-index"}
      [:notebook-save {:style "display: block;"}
        [:tonk-notebook
          {:draft true
           :with (str ?branch "@" ?repo)
           :onblockedit (:action :block/edit {:subject .currentTarget.dataset.subject
                                              :source .detail.source
                                              :notebook .detail.notebook})
           :onplace (:action :block/place {:subject .currentTarget.dataset.subject
                                           :notebook .detail.notebook
                                           :key .detail.key})
           :onremove (:action :block/remove {:subject .currentTarget.dataset.subject
                                             :notebook .detail.notebook
                                             :key .detail.removed})
           :ontitlechange (:action :notebook/retitle {:subject .detail.notebook
                                                      :title .detail.title})
           :style "display: block;"}]]
      ?directory]))

; YAML 437-439.
(assert (?route :route/path "/notebook/{*entity}"
                :route/concept :notebook/route))

; A single notebook page (`/space/{repo}/notebook/{entity}`).
;   entity: The notebook entity from the path, picked off the site.
;   repo, branch: picked off the site entity. YAML 441-456.
(query (?site :notebook/route {:entity ?entity :repo ?repo :branch ?branch})
  (?site :site/entity ?entity
         :site/repo ?repo
         :site/branch ?branch))

; DOES NOT FIT: `with="{branch}@{repo}"` on the nested display, as above.
; The nested `<tonk-display entity={entity} model=notebook>` is a read of
; the notebook's view on the route's entity, which this notation says
; directly. YAML 458-463.
(query (?site :notebook/route ?view)
  (?site :notebook/route {:entity ?notebook})
  (?notebook :notebook {:html/render ?page})
  (?view :html/render [:div {:class "notebook-space"} ?page]))

; Commands and rules.

; Insert one block. The element names no entity.
;
; A block's identity derives from this command's body the way every
; anchor-less assertion's does. It used to be minted from the document's
; block COUNT — a position wearing an identity's clothes [...].
;
; `next` is the block this one PRECEDES, by entity, or `case:none` at the
; document tail. Forward, not backward: positions derive by recursion down
; the chain from the tail, and the tail is the end that has a fixed anchor.
; A block inserted before another block inserted in the same commit resolves
; against that one's derived position, in the same round.
;
; Insert one block into a notebook, before another.
;   notebook: The notebook the block belongs to.
;   source: The block's markdown source.
;   next: The block this one precedes, or `case:none` at the tail.
;   prev: The existing block this run of inserts follows, or
;     `tonk:notebook/edge` at the document head. Only the chain's last
;     block consults it; the others take their bound from their successor.
;
; The command's own attributes, distinct from `notebook/block`'s: a command
; that wrote the block's attributes directly would BE the block [...]. Here
; the command is one attribute of `:action`, so that cannot happen.
; YAML 465-517.
(claim ([:action] :block/insert {:notebook entity :source text :next entity :prev entity})
  {:the :xyz.tonk.notebook/insert :in :control :cardinality :many})

; Six rules read "the block this insert makes", whose entity in the source
; is the command's own (`this: ?this`). Here a command has no entity, so
; the block's is derived from the command's record, and each rule would
; restate all four fields to derive the same one. This query says it once.
; NOT IN SOURCE: a helper the notation needs, not a form the YAML has.
(query (?block :block/inserted {:notebook ?notebook :source ?source :next ?next :prev ?prev})
  (:action :block/insert {:notebook ?notebook :source ?source :next ?next :prev ?prev})
  ({:notebook ?notebook :source ?source :next ?next :prev ?prev} entity/from ?block))

; Create a notebook from the index's heading switcher. (A comment in the
; source with no form under it.) YAML 519-523.

; Events — how `<tonk-notebook>`'s CustomEvents fill the commands. The four
; `event!` forms (`on/notebook-retitle` on `titlechange`, `on/block-edit`
; on `blockedit`, `on/block-place` on `place`, `on/block-remove` on
; `remove`) are inline in both views that bind them, the notebook and the
; index. Writing them inline means writing them twice: the source declares
; each once and binds it by name in two templates. YAML 524-555.

; Rename a notebook from its document's own heading.
;
; The title is not a separate field the user maintains: it IS the first
; heading of the document. The element watches the projected document and
; emits `titlechange` when that heading changes, so renaming a notebook is
; just editing its `# Heading`.
;
; A named attribute rather than an inline field so the palette's rule
; below can conclude it. The descriptor is the same, so the command's
; identity is unchanged.
;
; Set a notebook's title from its leading heading.
;   subject (role :object): The notebook entity.
;   title (role :goal): The heading text, without its `#` markers.
;
; DOES NOT FIT: the command's palette metadata. `action: ["rename",
; "retitle"]` (the words the palette knows it by) and each field's `role:`
; (`:object`, `:goal`) are facts about the command and about its fields.
; A command here is one claim of `[:action]`; its fields are members of a
; record type, with nowhere to say a role. Source:
;   attribute!: &notebook/retitle-subject
;     description: The notebook entity.
;     the: xyz.tonk.notebook.retitle/subject
;     as: entity
;     role: :object
;   command!: &notebook/retitle
;     action: ["rename", "retitle"]
;     with: { subject: notebook/retitle-subject, title: {…, role: :goal} }
; YAML 557-586.
(claim ([:action] :notebook/retitle {:subject entity :title text})
  {:the :xyz.tonk.notebook/retitle :in :control :cardinality :many})

; Said from the command palette on a notebook's page, "rename to Plans"
; renames that notebook: the notebook the page shows is derived onto the
; retitle's intent as its subject. The title comes from what was typed, or
; from the text selected in the page.
;
; The notebook a page shows is the one a retitle from its palette renames.
;
; DOES NOT FIT: the rule concludes ONE FIELD of a command
; (`xyz.tonk.notebook.retitle/subject`) onto an intent entity, which the
; palette later turns into the command. That works because a command's
; fields are separate attributes. Here a command is one record-valued
; attribute; there is no attribute for its `subject` alone, so there is
; nothing for the rule to conclude. The nearest form, below, invents a
; per-field relation `:notebook.retitle/subject` that the command's claim
; does not declare. Source:
;   rule!:
;     assert: notebook/retitle-subject
;     when:
;       - assert: intent
;         where: { this: ?this, command: notebook/retitle, expression: ?expression }
;       - assert: intent/expression
;         where: { this: ?expression, site: ?site }
;       - assert: site
;         where: { this: ?site, concept: tonk:notebook/route }
;       - assert: notebook/route
;         where: { this: ?site, entity: ?subject }
; YAML 588-608.
(deduce [(?intent :notebook.retitle/subject ?subject)]
  (?intent :intent/command :notebook/retitle
           :intent/expression ?expression)
  (?expression :intent.expression/site ?site)
  (?site :site/concept :notebook/route)
  (?site :notebook/route {:entity ?subject}))

; Write one notebook block's source.
;   subject: The block entity, stamped on the element's data-subject.
;   source: The block's new markdown source.
;   notebook: The notebook the block belongs to. Carried on every edit, not
;     just a creating one: a block written with only its source does not
;     match `tonk:notebook/block`, so it renders no row. Re-asserting it on
;     an existing block is a no-op. YAML 610-632.
(claim ([:action] :block/edit {:subject entity :source text :notebook entity})
  {:the :xyz.tonk.block/edit :in :control :cardinality :many})

; Placement is per block: put this block into its notebook's sequence under
; a position. The element derives the position between the block's
; neighbours, so a move re-keys only what moved.
;
; Place one block in its notebook's sequence.
;   subject: The block entity. notebook: The notebook whose sequence the
;   block joins. key: The block's position in the sequence. YAML 634-656.
(claim ([:action] :block/place {:subject entity :notebook entity :key text})
  {:the :xyz.tonk.block/place :in :control :cardinality :many})

; A move re-keys a block that already has an entry: its entries go and one
; under `key` takes their place, in the same commit. [...]
;
; `from` names the entry the element read. The rules do not rely on it: they
; retract every entry the block holds, so an entry the element never saw goes
; too. It stays on the command because the element writes it.
;
; Move one block to another position in its notebook's sequence.
;   subject, notebook, from: The position the block held. key: The
;   position the block moves to. YAML 658-676.
(claim ([:action] :block/move {:subject entity :notebook entity :from text :key text})
  {:the :xyz.tonk.block/move :in :control :cardinality :many})

; Take one block out of its notebook's sequence.
;   subject, notebook, key: The position the block held. (Its own
;   attribute, not `detail/key`: two transient commands with the same shape
;   would both decode from one event [...]. Not a concern here: a command
;   is one attribute.) YAML 678-696.
(claim ([:action] :block/remove {:subject entity :notebook entity :key text})
  {:the :xyz.tonk.block/remove :in :control :cardinality :many})

; An inserted block exists. Persist an inserted block. YAML 697-706.
(assert (?block :block/notebook ?notebook :block/source ?source)
  (?block :block/inserted {:notebook ?notebook :source ?source}))

; A block already in the sequence is at the position it is stored under, the
; first one when it is stored under several (see `block/stray-entry`). This is
; what gives the derivation rule its neighbours.
;
; A placed block's position. The source binds `?at` to the entry's key
; with a `==` premise; here the head names the key. YAML 708-726.
(deduce [(?block :block/at ?key)]
  (?notebook :notebook/block {?key ?block})
  (unless (?block :block/stray-at ?key)))

; An inserted block's successor, kept as a fact so the position rules can
; recurse over it. `case:none` at the tail is an ordinary sentinel entity —
; it simply matches no block, which is what ends the recursion.
;
; Record an inserted block's successor. YAML 728-738.
(deduce [(?block :block/next ?next)]
  (?block :block/inserted {:next ?next}))

; The document's edge HAS a position: the empty one, which
; `dialog/position` reads as an open bound.
;
; That is what keeps the tail rule to a single rule [...].
;
; A stored fact under an attribute three deduces also derive. The sketch
; does not say whether one attribute may be both. YAML 740-749.
(assert (tonk:notebook/edge :block/at ""))

; The chain's TAIL anchors against the block it FOLLOWS.
;
; A run of new blocks is a chain: each knows its successor, and the last one
; knows the existing block it comes after (`prev`), or nothing when it is
; appended to an empty notebook. That existing block's position is stored,
; so the anchor is a lookup, not an aggregate — which matters, because a
; reducer over the sequence would sit in the same dependency cycle as the
; recursion that concludes into it, and dialog rejects that as unstratified.
;
; Position the last new block after the block it follows.
;
; PROPOSED: a formula with named inputs, `({:member … :after … :before …}
; dialog/position ?at)`: the sketch's formula is input-relation-output with
; one input. PROPOSED: `case:none` as a literal entity. YAML 751-788.
(deduce [(?block :block/at ?at)]
  (?block :block/next case:none)
  (?block :block/inserted {:prev ?prev})
  (?prev :block/at ?prev-at)
  ({:member ?block :after ?prev-at :before ""} dialog/position ?at))

; ...and every other block sits BEFORE its successor.
;
; This is the recursion: the rule reads its own conclusion for the successor
; and derives this block from it. It terminates because the chain ends at
; `case:none`, which the rule above positions without recursing.
;
; `before: ?next-at`, NOT `after: ?next-at`: a block precedes its successor.
; [...] BOTH bounds, though. [...] The lower bound is the run's anchor,
; which every insert in the run carries.
;
; Position a block before its successor.
;
; PROPOSED: recursion. A deduce reading the attribute it concludes; the
; sketch does not say whether that is allowed. YAML 790-827.
(deduce [(?block :block/at ?at)]
  (?block :block/next ?next)
  (?block :block/inserted {:prev ?prev})
  (?prev :block/at ?prev-at)
  (?next :block/at ?next-at)
  ({:member ?block :after ?prev-at :before ?next-at} dialog/position ?at))

; The derived position becomes the block's entry in the sequence.
; Place an inserted block. YAML 829-840.
(assert (?notebook :notebook/block {?key ?block})
  (?block :block/inserted {:notebook ?notebook})
  (?block :block/at ?key))

; Retitle a notebook from its heading. YAML 842-849.
(assert (?notebook :notebook/title ?title)
  (:action :notebook/retitle {:subject ?notebook :title ?title}))

; Persist a block edit onto its block. YAML 851-860.
(assert (?block :block/source ?source :block/notebook ?notebook)
  (:action :block/edit {:subject ?block :source ?source :notebook ?notebook}))

; The head's entry is `block: {?block/key: ?block}`: the body binds the
; block to the field and the position to its key, and the fact lands under
; `xyz.tonk.notebook/<key>`.
;
; Persist a placement into the notebook's sequence. YAML 862-873.
(assert (?notebook :notebook/block {?key ?block})
  (:action :block/place {:subject ?block :notebook ?notebook :key ?key}))

; A placement leaves the block with ONE entry: the placed one.
;
; The element places a block it reads as having no entry. It can read that
; while an entry exists [...]. So the rule does not take the element's word
; for what the block holds: it retracts every other entry the block has,
; read from the sequence itself. The entry under the placed key is left
; alone, so placing a block where it already is changes nothing.
;
; A placed block leaves every other entry it held. YAML 875-900.
(retract (?notebook :notebook/block {?held ?block})
  (:action :block/place {:subject ?block :notebook ?notebook :key ?key})
  (?notebook :notebook/block {?held ?block})
  (unless (?held = ?key)))

; Enter a moved block under its new position. YAML 902-912.
(assert (?notebook :notebook/block {?key ?block})
  (:action :block/move {:subject ?block :notebook ?notebook :key ?key}))

; Every entry the block held goes, not just `from`: a block entered twice is
; repaired by its next move instead of keeping the stray.
;
; A moved block leaves every other entry it held. YAML 914-933.
(retract (?notebook :notebook/block {?held ?block})
  (:action :block/move {:subject ?block :notebook ?notebook :key ?key})
  (?notebook :notebook/block {?held ?block})
  (unless (?held = ?key)))

; Every entry the block holds, read from the sequence rather than the `key`
; the element names: a stray entry would otherwise bring the block back.
;
; Retract a removed block's every entry from the notebook's sequence.
; YAML 935-951.
(retract (?notebook :notebook/block {?held ?block})
  (:action :block/remove {:subject ?block :notebook ?notebook})
  (?notebook :notebook/block {?held ?block}))

; The block's own facts go too. Retracting only the entry leaves the block
; behind with its source [...]. A deleted block would come straight back.
;
; Retract a removed block's own facts. YAML 953-969.
(retract (?block :block/notebook ?notebook :block/source ?source)
  (:action :block/remove {:subject ?block :notebook ?notebook})
  (?block :notebook/block {:notebook ?notebook :source ?source}))

; Seed.
;
; Three `notebook!` forms on one entity in the source (the first with the
; title); one assert here. The keys `N1`, `N5`, `N9` are positions.
; YAML 971-983.
(assert (id:notebook/scratch
          :notebook/title "Scratch"
          :notebook/block {"N1" id:notebook/scratch/1
                           "N5" id:notebook/scratch/2
                           "N9" id:notebook/scratch/3}))

; The seeded blocks must be exactly what `split` produces from the projected
; document, or the first edit re-partitions the whole notebook: a heading is
; grouped with the paragraph it introduces. YAML 985-1009.
(assert
  [(id:notebook/scratch/1
     :block/notebook id:notebook/scratch
     :block/source "# Scratch

A `dialog-yaml` fence is a live cell: it evaluates against this branch and renders its results underneath.")
   (id:notebook/scratch/2
     :block/notebook id:notebook/scratch
     :block/source "```dialog-yaml
concept:
```")
   (id:notebook/scratch/3
     :block/notebook id:notebook/scratch
     :block/source "Query cells run on their own, because a query has no effect. Cells that assert are recognized and held: they need a checkpoint to land in, which is not built yet.")])
