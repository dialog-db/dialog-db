; notebook: a <tonk-notebook> document whose ```dialog-yaml fences are live
; cells, ported from tonk's rust/tonk-core/assets/library/notebook.yaml at
; 1d7b904, form by form and in its order, in the agreed spelling
; (design/notation-integration.md), with a struct's keys as keywords.
;
; A notebook is a prose document. Its fenced `dialog` blocks are evaluated
; against the branch and their results rendered beneath them, which is the
; element's business, not the model's. Blocks are the stored unit: the
; document the editor shows is the blocks joined with a blank line, and an
; edit writes back only the blocks that changed. The notebook's blocks are a
; sequence, one fact per block under `xyz.tonk.notebook/<position>`.
;
; What this document reads and does not declare comes from core.yaml, which
; is installed before it: a site's fields, a route's, an intent's and an
; expression's, and a followed command's.
;
; A line starting `; GAP:` says what the design has no spelling for, and the
; YAML lines that need it. The form under it is the nearest the design can
; say.

; A notebook: prose with live dialog query cells. Its content is the block
; sequence, every block keyed by a fractional position, in document order.

; The notebook's title.
(claim :notebook/title :the xyz.tonk.notebook/title :as text)

; The notebook's blocks, in document order: a positional relation, each
; block under its position, `xyz.tonk.notebook/<position>`. `pick: :all`
; per entry in the YAML (line 55), so the renderer iterates the entries.
(claim :notebook/at* :the xyz.tonk.notebook :as {position entity})

; Where a block sits, as the sequence and the document edge say.
;
; Two cases: a block already in the sequence (at its first entry, see
; `:block/stray-at*`) and the document edge, whose position is stored. A
; block an insert in this commit positions is `:block/inserted-at*`
; instead, and the rules that need either read both.
;
; The two are separate relations so that the recursion over a run of new
; blocks recurses through the new blocks alone. When one relation was the
; recursion too, every rule over it was one strongly connected component,
; and dialog evaluates a component whole: each add, move or remove
; re-derived the position of every block in the notebook to place the one
; block it touched. Kept apart, the recursion reads a placed neighbour's
; position by lookup, and its own relation holds only the blocks this
; commit inserts.
;
; The three are starred: a block holds one position, its first entry's,
; which the stray rule below leaves alone, but a check reads that off no
; premise, so a single-valued relation is refused where it is deduced
; from the sequence, from an insert or from a neighbour's position. A
; deduction folds by `count` alone, so the first entry is not a `min`.

; A block's position, derived or stored.
(claim :block/at* :the xyz.tonk.notebook.block/at :as text)

; Where a block inserted in this commit sits: derived, never stored. Derived
; from the block's neighbours, which may be blocks inserted in the same
; commit (this relation) or blocks already placed, and the edge
; (`:block/at*`). It holds rows only while the inserts that derive it are
; in the commit, so outside one it is empty.

; The position an insert in this commit derives for its block.
(claim :block/inserted-at* :the xyz.tonk.notebook.block/inserted-at :as text)

; An entry of a block that is not the block's first: some entry of the same
; block sorts before it. A sequence written before the placement rules can
; hold a block twice, and the page shows it at its first entry, so the
; position rules must derive from that one. A relation of its own rather
; than a `min` on `:block/at*`, because the position rules recurse
; through `:block/at*` and a fold inside that recursion is
; unstratified.

; A position a block holds besides its first.
(claim :block/stray-at* :the xyz.tonk.notebook.block/stray-at :as text)

; Both entries are read through the block, never through the notebook: the
; second read names its notebook `?other` and the two are compared after,
; rather than sharing one variable. Shared, the first read binds the
; notebook and the second then scans that notebook's whole sequence for the
; block's entries, since a scan with the entity bound reads every fact of
; the entity. Dialog evaluates this body once per block, so a structural
; commit read the notebook once per block, quadratic in its size: over a
; second to add a block at 512 blocks. Read with only the block bound, each
; scan is the block's own entries.
;
; The comparison is `<=` and `>=` rather than `=`, because `=` also binds:
; the planner would run it as soon as one side is known, bind `?other` to
; the notebook, and scan the notebook again. Two entities are `<=` and `>=`
; each other exactly when they are the same entity (both order by their
; encoding), and neither can bind. YAML 129-132.

; A block's entry is stray when another of its entries sorts first.
(assert (?b :block/stray-at* ?at)
  (?n :notebook/at* {?at ?b})
  (?other :notebook/at* {?first ?b})
  (?other <= ?n)
  (?other >= ?n)
  (?first < ?at))

; One block of a notebook. It points back at its notebook so the block rows
; the element reads can be scoped, and so a block written before its
; placement lands still belongs somewhere.

; The notebook this block belongs to.
(claim :block/notebook :the xyz.tonk.notebook.block/notebook :as entity)

; The block's markdown source.
(claim :block/source :the xyz.tonk.notebook.block/source :as text)

(claim :notebook/block :the xyz.tonk.notebook/block :as {:notebook entity :source text})
; One markdown block of a notebook, read whole.
(assert (?b :notebook/block {:notebook ?n :source ?s})
  (?b :block/notebook ?n :block/source ?s))

; A block and the block that follows it, or `case:none` at the document
; tail. A block's position derives from its successor's and the tail anchors
; the chain at the document edge, so a run inserted in one commit resolves
; in one pass. Its own relation: a block whose successor is retracted is
; still a block.

; The following block, or `case:none` at the tail.
(claim :block/next* :the xyz.tonk.notebook.block/next :as entity)

; Not the space shell. This library once re-pointed `id:tonk/space` at a
; notebook model, so installing it replaced the space home. A library that
; adds a feature reaches it through its own routes, below.

; Saving a notebook as a Markdown file. Cmd+S on macOS, Ctrl+S elsewhere,
; saves what the editor shows. The element wraps <tonk-notebook>, so a press
; elsewhere never reaches it. It listens in the bubble phase and steps aside
; for a press something inside already handled. The text is the
; <tonk-prose> editor's live `value`, read at the press. The file name is the
; leading heading, made safe for common file systems. It writes through
; `showSaveFilePicker` where the realm has it, and through an
; `<a download>` over a Blob URL otherwise; a cancelled picker downloads
; nothing.

; Saves the notebook it wraps as a Markdown file on Cmd+S / Ctrl+S.
(assert (id:notebook-save :name/referent tonk:element/notebook-save))
(assert (tonk:element/notebook-save :element/description
          "Saves the notebook it wraps as a Markdown file on Cmd+S / Ctrl+S."))
(assert (tonk:element/notebook-save :element/method {"connected" "(self) => {
  self.__keydown ??= (event) => self.keydown(event);
  self.addEventListener('keydown', self.__keydown);
}
"}))
(assert (tonk:element/notebook-save :element/method {"disconnected" "(self) => {
  if (self.__keydown) self.removeEventListener('keydown', self.__keydown);
}
"}))
(assert (tonk:element/notebook-save :element/method {"released" "(self) => {
  if (self.__keydown) self.removeEventListener('keydown', self.__keydown);
  self.__keydown = null;
}
"}))
(assert (tonk:element/notebook-save :element/method {"keydown" "(self, event) => {
  if (event.defaultPrevented || event.isComposing) return;
  if (!self.isSaveChord(event)) return;
  event.preventDefault();
  self.save();
}
"}))
(assert (tonk:element/notebook-save :element/method {"is-save-chord" "(self, event) => {
  if ((event.key || '').toLowerCase() !== 's') return false;
  if (event.altKey || event.shiftKey) return false;
  const platform = navigator.userAgentData?.platform || navigator.platform || '';
  const mac = /mac|iphone|ipad|ipod/i.test(platform);
  return mac ? event.metaKey && !event.ctrlKey : event.ctrlKey && !event.metaKey;
}
"}))
(assert (tonk:element/notebook-save :element/method {"markdown" "(self) => {
  const prose = self.querySelector('tonk-notebook tonk-prose');
  const value = prose?.value;
  return typeof value === 'string' ? value : '';
}
"}))
(assert (tonk:element/notebook-save :element/method {"heading" "(self, markdown) => {
  const first = String(markdown ?? '').trimStart().split('\\n')[0] ?? '';
  const line = first.replace(/^ +/, '');
  const hashes = line.match(/^#*/)[0].length;
  if (hashes < 1 || hashes > 6) return '';
  return line.slice(hashes).trim().replace(/#+$/, '').trim();
}
"}))
(assert (tonk:element/notebook-save :element/method {"file-name" "(self, markdown) => {
  let name = self.heading(markdown)
    .replace(/[\\u0000-\\u001f\\u007f<>:\"/\\\\|?*]/g, ' ')
    .replace(/\\s+/g, ' ')
    .replace(/^[\\s.]+|[\\s.]+$/g, '');
  if (name.length > 120) name = name.slice(0, 120).replace(/[\\s.]+$/, '');
  if (/^(con|prn|aux|nul|com[0-9]|lpt[0-9])$/i.test(name)) name = `${name}_`;
  return `${name || 'notebook'}.md`;
}
"}))
(assert (tonk:element/notebook-save :element/method {"save" "async (self) => {
  const markdown = self.markdown();
  const name = self.fileName(markdown);
  const type = 'text/markdown';
  if (typeof window.showSaveFilePicker === 'function') {
    try {
      const handle = await window.showSaveFilePicker({
        suggestedName: name,
        types: [{ description: 'Markdown', accept: { [type]: ['.md'] } }],
      });
      const writable = await handle.createWritable();
      await writable.write(new Blob([markdown], { type }));
      await writable.close();
      self.dispatchEvent(new CustomEvent('notebook-saved',
        { bubbles: true, detail: { name: handle.name, via: 'picker' } }));
      return;
    } catch (error) {
      if (error?.name === 'AbortError') return;
    }
  }
  // The link is never attached. A guest catches every click on an
  // `<a href>` at its document to relay navigation to the host, and a
  // `blob:` URL reads to it as an external link to open, so a link in
  // the document would never download. Clicked detached, the click
  // reaches no document and the browser downloads it.
  const url = URL.createObjectURL(new Blob([markdown], { type: `${type};charset=utf-8` }));
  const link = document.createElement('a');
  link.href = url;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
  self.dispatchEvent(new CustomEvent('notebook-saved',
    { bubbles: true, detail: { name, via: 'download' } }));
}
"}))

; One notebook. The element reads two hidden row sets: the notebook's own
; sequence, one `.notebook-order__item` per entry in position order carrying
; the entry's key, and the block rows carrying each block's source. Wrapped
; in <notebook-save> so Cmd/Ctrl+S saves it.

; Every notebook: the directory view, what core's `/{*model}` route renders
; at `/space/{repo}/notebook`, one link per notebook. These rows are also the
; heading switcher's candidates, so an index whose script never loads is
; still a working set of links.
; GAP: a view with no entity. A `directory` view renders every instance,
; its markup outside the per-entity element once; the design binds the
; view's entity when it renders. YAML 343-356.

; The block rows the element reads: one per block, its source on the row.
; GAP: a view with no entity, as above. YAML 359-369.

; The index, `/space/{repo}/notebook`, with no entity: its own route and its
; own concept, not the entity route with an optional field. A literal path
; wins over `/{*model}` under the router's specificity rules.
(assert (tonk:notebook/route/index :route/path "/notebook" :route/concept :xyz.tonk.notebook/index-route))

; Both notebook route models are pinned, as every route model should be. A
; concept's identity comes from its fields alone, and a route model's fields
; are the few site fields every page reads, so an unpinned one would be the
; very concept a space's own `{repo, branch}` page declares, share its `ui`
; view, and one page would replace the other.


(claim :notebook/index-route :the xyz.tonk.notebook/index-route :as {:repo text :branch text})
; The notebook index (`/space/{repo}/notebook`): the space repository and
; branch, picked off the site entity.
(assert (?site :notebook/index-route {:repo ?repo :branch ?branch})
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session))

; The index is a notebook, a draft one: the same <tonk-notebook> opened on
; nothing. Its heading is the switcher, and the body below it is the
; notebook's real body, so nothing changes shape when the draft becomes a
; notebook. The nested display renders the notebook rows the switcher
; matches against.

; One notebook, `/space/{repo}/notebook/{entity}`.
(assert (tonk:notebook/route/notebook :route/path "/notebook/{*entity}" :route/concept :xyz.tonk.notebook/route))

(claim :notebook/route :the xyz.tonk.notebook/route :as {:entity entity :repo text :branch text})
; A single notebook page (`/space/{repo}/notebook/{entity}`): the notebook
; entity, the space repository and branch, picked off the site entity.
(assert (?site :notebook/route {:entity ?entity :repo ?repo :branch ?branch})
  (?site :site/entity ?entity :in :session)
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session))


; Insert one block. The element names no entity: a block's identity derives
; from this command's body. It used to be minted from the document's block
; count, a position wearing an identity's clothes. `next` is the block this
; one precedes, by entity, or `case:none` at the tail: positions derive by
; recursion down the chain from the tail, the end with a fixed anchor. The
; command's own fields, apart from a block's: a command that wrote the
; block's attributes would be the block.

; Insert one block into a notebook, before another: the notebook the block
; belongs to, its markdown source, the block this one precedes or
; `case:none` at the tail, and the existing block this run of inserts
; follows, or `tonk:notebook/edge` at the document head. Only the chain's
; last block consults `prev`; the others take their bound from their
; successor.
(claim :block/insert :the xyz.tonk.notebook/insert
  :as {:notebook entity :source text :next entity :prev entity})

; Create a notebook from the index's heading switcher: the switcher's create
; row fires it, with only a title. (No form follows in the YAML: the
; command it describes is not in this file.)

; Events: how <tonk-notebook>'s CustomEvents fill the commands. Each is
; inline in the views that bind it, as `:on<type>` with paths, so the four
; `event!` forms have no form of their own here. Detail keys are spelled
; the way the element spells them.

; on/notebook-retitle: `titlechange`, subject from `.detail.notebook`, title
; from `.detail.title`.

; on/block-edit: `blockedit`, subject from `.currentTarget.dataset.subject`,
; source from `.detail.source`, notebook from `.detail.notebook`.

; on/block-place: `place`, subject from `.currentTarget.dataset.subject`,
; notebook from `.detail.notebook`, key from `.detail.key`.

; on/block-remove: `remove`, subject from `.currentTarget.dataset.subject`,
; notebook from `.detail.notebook`, key from `.detail.removed`.

; Rename a notebook from its document's own heading. The title is the first
; heading of the document: the element watches it and emits `titlechange`
; when it changes.

; Set a notebook's title from its leading heading: the notebook entity,
; and the heading text, without its `#` markers.
(claim :notebook/retitle :the xyz.tonk.notebook/retitle
  :as {:subject entity :title text})

; Said from the command palette on a notebook's page, "rename to Plans"
; renames that notebook: the notebook the page shows is derived onto the
; retitle's intent as its subject, a named attribute the palette reads to
; fill the command.

; The notebook entity a retitle's intent renames.
(claim :retitle/subject :the xyz.tonk.notebook.retitle/subject :as entity)

; The notebook a page shows is the one a retitle from its palette renames.
(assert (:xyz.tonk.notebook/retitle :action/name* "rename"))
(assert (:xyz.tonk.notebook/retitle :action/name* "retitle"))
(assert (:xyz.tonk.notebook.retitle/subject :attribute/role "object"))
(deduce {:when #{(?i :intent/command :xyz.tonk.notebook/retitle :in :session)
  (?i :intent/expression ?e :in :session)
  (?e :expression/site ?site :in :session)
  (?site :site/concept :xyz.tonk.notebook/route :in :session)
  (?site :site/entity ?n :in :session)}
         :assert #{(?i :retitle/subject ?n)}})

; A retitle someone follows (the command palette) gets the notebook it
; renamed as its output, so they are told it took. Its claim is in
; `session:`, where it stays for the session, never committed and never
; synced. YAML 851.

; GAP: a concept pinned to an entity, `this: tonk:notebook/retitled`, as
; `command/invoked` in core. YAML 862.

; The notebook a followed retitle renamed, as its invocation's output, kept
; in `session:`.
(claim :notebook/retitled :the xyz.tonk.invocation/output :as entity)

; A followed retitle produces the notebook it renamed: the premise names
; the invocation, which core's stamp is on. YAML 870.
(induce {:when   #{(?r :notebook/retitle! {:subject ?output})
                   (?r :command/invoked-at ?at :command/concept ?concept)}
         :assert #{(?r :notebook/retitled ?output :in :session)}})

; Write one notebook block's source: the block entity, stamped on the
; element's data-subject; the block's new markdown source; and the
; notebook the block belongs to. The notebook is carried on every edit: a
; block written with only its source has no `:block/notebook`, so it
; renders no row. Re-asserting it on an existing block changes nothing.
(claim :block/edit :the xyz.tonk.block/edit
  :as {:subject entity :source text :notebook entity})

; Placement is per block: put this block into its notebook's sequence under a
; position. The element derives the position between the block's neighbours,
; so a move re-keys only what moved.

; Place one block in its notebook's sequence: the block entity, the
; notebook whose sequence the block joins, and the block's position in it.
(claim :block/place :the xyz.tonk.block/place
  :as {:subject entity :notebook entity :key text})

; A move re-keys a block that already has an entry: its entries go and one
; under `key` takes their place, in the same commit. `from` names the entry
; the element read; the rules retract every entry the block holds, so it
; stays only because the element writes it.

; Move one block to another position in its notebook's sequence: the block
; entity, the notebook whose sequence it moves in, the position it held
; and the position it moves to.
(claim :block/move :the xyz.tonk.block/move
  :as {:subject entity :notebook entity :from text :key text})

; Take one block out of its notebook's sequence: the block entity, the
; notebook whose sequence it leaves, and the position it held. Its own
; relation: two commands of one shape would both decode from one event.
(claim :block/remove :the xyz.tonk.block/remove
  :as {:subject entity :notebook entity :key text})

; An inserted block exists. Its entity is the insert's own: the premise
; names the invocation, as the YAML reads the insert's entity, `this:
; ?this`, and makes it the block's. YAML 704.

; Persist an inserted block.
(induce {:when   #{(?b :block/insert! {:notebook ?n :source ?s :next ?x :prev ?p})}
         :assert #{(?b :block/notebook ?n :block/source ?s)}})

; A block already in the sequence is at the position it is stored under, the
; first when it is stored under several (see `:block/stray-at*`). This gives
; the derivation its neighbours. The YAML binds the position with `==`; a
; constraint binds nothing, so the key is the position here.

; A placed block's position.
(assert (?b :block/at* ?k)
  (?n :notebook/at* {?k ?b})
  (unless (?b :block/stray-at* ?k)))

; An inserted block's successor, so the position rules can recurse over it.
; `case:none` at the tail matches no block, which ends the recursion.
; YAML 738.

; Record an inserted block's successor.
(deduce {:when #{(?b :block/insert! {:notebook ?n :source ?s :next ?x :prev ?p})}
         :assert #{(?b :block/next* ?x)}})

; The document's edge has a position: the empty one, which `position`
; reads as an open bound. That keeps the tail rule to one rule.
(assert (tonk:notebook/edge :block/at* ""))

; The chain's tail anchors against the block it follows. That block's
; position is stored, so the anchor is a lookup, not a fold, which would sit
; in the recursion's cycle. An absent `prev` gives the start of the range,
; correct only when there is nothing to come after.
;
; Every rule that reads a neighbour's position comes twice per neighbour:
; once reading `:block/at*` (a placed block, or the edge) and once
; reading `:block/inserted-at*` (a block inserted in this commit).
; Together they read exactly what one read of the union would, and keeping
; the two relations apart is what keeps the recursion to the new blocks.
; YAML 773.

; Position the last new block after the placed block it follows.
(deduce {:when #{(?b :block/next* case:none)
  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})
  (?p :block/at* ?lo)
  ({:member ?b :after ?lo :before ""} position ?at)}
         :assert #{(?b :block/inserted-at* ?at)}})

; Position the last new block after the inserted block it follows.
(deduce {:when #{(?b :block/next* case:none)
  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})
  (?p :block/inserted-at* ?lo)
  ({:member ?b :after ?lo :before ""} position ?at)}
         :assert #{(?b :block/inserted-at* ?at)}})

; ...and every other block sits before its successor. The rule reads its own
; conclusion for the successor; it ends at `case:none`, which the rules above
; position without recursing, or at a placed block, whose position is a
; lookup. `:before` the successor, since a block precedes it, and both
; bounds, so a run appended after a block lands after it. Four rules: the
; block it follows and its successor are each placed or inserted.
; YAML 811.

; Position a block before its placed successor, after a placed block.
(deduce {:when #{(?b :block/next* ?x)
  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})
  (?p :block/at* ?lo)
  (?x :block/at* ?hi)
  ({:member ?b :after ?lo :before ?hi} position ?at)}
         :assert #{(?b :block/inserted-at* ?at)}})

; Position a block before its inserted successor, after a placed block.
(deduce {:when #{(?b :block/next* ?x)
  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})
  (?p :block/at* ?lo)
  (?x :block/inserted-at* ?hi)
  ({:member ?b :after ?lo :before ?hi} position ?at)}
         :assert #{(?b :block/inserted-at* ?at)}})

; Position a block before its placed successor, after an inserted block.
(deduce {:when #{(?b :block/next* ?x)
  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})
  (?p :block/inserted-at* ?lo)
  (?x :block/at* ?hi)
  ({:member ?b :after ?lo :before ?hi} position ?at)}
         :assert #{(?b :block/inserted-at* ?at)}})

; Position a block before its inserted successor, after an inserted block.
(deduce {:when #{(?b :block/next* ?x)
  (?b :block/insert! {:notebook ?n :source ?s :next _ :prev ?p})
  (?p :block/inserted-at* ?lo)
  (?x :block/inserted-at* ?hi)
  ({:member ?b :after ?lo :before ?hi} position ?at)}
         :assert #{(?b :block/inserted-at* ?at)}})

; The derived position becomes the block's entry in the sequence. YAML 835.

; Place an inserted block.
(induce {:when   #{(?b :block/insert! {:notebook ?n :source ?s :next ?x :prev ?p})
                   (?b :block/inserted-at* ?k)}
         :assert #{(?n :notebook/at* {?k ?b})}})

; An inserted block that already holds a position is entered under it too,
; as it was when one relation held both kinds of position. Its identity
; derives from the insert's body, so the same insert written twice names the
; same block: written again, the insert enters the block under the position
; it already holds, which is the entry the first insert wrote.

; Place an inserted block at a position it already holds.
(induce {:when   #{(?b :block/insert! {:notebook ?n :source ?s :next ?x :prev ?p})
                   (?b :block/at* ?k)}
         :assert #{(?n :notebook/at* {?k ?b})}})

; Retitle a notebook from its heading.
(induce {:when   #{(_ :notebook/retitle! {:subject ?n :title ?title})}
         :assert #{(?n :notebook/title ?title)}})

; Persist a block edit onto its block.
(induce {:when   #{(_ :block/edit! {:subject ?b :source ?s :notebook ?n})}
         :assert #{(?b :block/notebook ?n :block/source ?s)}})

; The entry lands under `xyz.tonk.notebook/<key>`.

; Persist a placement into the notebook's sequence.
(induce {:when   #{(_ :block/place! {:subject ?b :notebook ?n :key ?k})}
         :assert #{(?n :notebook/at* {?k ?b})}})

; A placement leaves the block with one entry, the placed one. The element can
; read a block as unplaced while an entry exists, so the rule retracts every
; other entry the block has, read from the sequence. The entry under the
; placed key is left alone. YAML 885.

; A placed block leaves every other entry it held.
(induce {:when    #{(_ :block/place! {:subject ?b :notebook ?n :key ?k})
                    (?n :notebook/at* {?old ?b})
                    (unless (?old = ?k))}
         :retract #{(?n :notebook/at* {?old ?b})}})

; Enter a moved block under its new position.
(induce {:when   #{(_ :block/move! {:subject ?b :notebook ?n :key ?k})}
         :assert #{(?n :notebook/at* {?k ?b})}})

; Every entry the block held goes, not just `from`: a block entered twice is
; repaired by its next move. YAML 916.

; A moved block leaves every other entry it held.
(induce {:when    #{(_ :block/move! {:subject ?b :notebook ?n :key ?k})
                    (?n :notebook/at* {?old ?b})
                    (unless (?old = ?k))}
         :retract #{(?n :notebook/at* {?old ?b})}})

; Every entry the block holds, read from the sequence rather than the key the
; element names: a stray entry would bring the block back. YAML 937.

; Retract a removed block's every entry from the notebook's sequence.
(induce {:when    #{(_ :block/remove! {:subject ?b :notebook ?n})
                    (?n :notebook/at* {?k ?b})}
         :retract #{(?n :notebook/at* {?k ?b})}})

; The block's own facts go too. A block with a source and no entry is what
; the element treats as a placement that never landed, so a deleted block
; would come back.

; Retract a removed block's own facts.
(induce {:when    #{(_ :block/remove! {:subject ?b :notebook ?n})
                    (?b :block/notebook ?n :block/source ?s)}
         :retract #{(?b :block/notebook ?n :block/source ?s)}})

; Seed.

(assert (id:notebook/scratch :notebook/title "Scratch"
                             :notebook/at* {"N1" id:notebook/scratch/1}))

(assert (id:notebook/scratch :notebook/at* {"N5" id:notebook/scratch/2}))

(assert (id:notebook/scratch :notebook/at* {"N9" id:notebook/scratch/3}))

; The seeded blocks are exactly what `split` produces from the projected
; document, or the first edit re-partitions the whole notebook: a heading is
; grouped with the paragraph it introduces.
(assert (id:notebook/scratch/1 :block/notebook id:notebook/scratch
                          :block/source "# Scratch

A `dialog-yaml` fence is a live cell: it evaluates against this branch and renders its results underneath."))

(assert (id:notebook/scratch/2 :block/notebook id:notebook/scratch
                          :block/source "```dialog-yaml
concept:
```"))

(assert (id:notebook/scratch/3 :block/notebook id:notebook/scratch
                          :block/source "Query cells run on their own, because a query has no effect. Cells that assert are recognized and held: they need a checkpoint to land in, which is not built yet."))

; The notebook's views, restated as views whose value is markup, as
; design/macros/design-queries.md has them (stage 2 of 2026-11-18), in the
; agreed spelling (design/views/differential-subscriptions.md, §1). Read
; after core.clj and notebook.clj. Three views make the page; a notebook
; with no block shows its whole page.

; CHANGED: each view was a query whose answer is markup, and a view
; placed another's markup by collecting it. A view is now a `view` of a claim of `{:html any}`, and one
; placing another's markup reads it and repeats it, `... #{?row}`.

; The notebook's order: an entry for each block at a position. Its rows
; are the notebook's positional entries, so the page's order stands in the
; order of the positions.
; CHANGED: an entry was a view of its own, `notebook/order-item`, of the
; notebook, one for each position. A view is of one value a subject, and
; a block may stand at more than one position, so the entries are a
; repeat of the view of the notebook's order, which holds them.
(claim :notebook/order :the xyz.tonk.notebook.view/order :as {:html any})

(view/html (?n :notebook/order ?order)
  (?n :notebook/title _)
  (?n :notebook/at* {?k ?b})
  (?order = [:div {:class "notebook-order"}
              ... {?k [:span {:class "notebook-order__item" :data-block ?b :data-key ?k}]}]))

; YAML 359-369.

; One block's row, its source on it.
(claim :notebook/block-row :the xyz.tonk.notebook.view/block-row :as {:html any})

(view/html (?b :notebook/block-row ?row)
  (?b :block/notebook ?n :block/source ?s)
  (?row = [:div {:class "notebook-block-row"
                 :subject ?b
                 :data-block ?b
                 :data-notebook ?n
                 :data-source ?s}]))

; YAML 308-331.

; One notebook: the element reads two hidden row sets, the order and the
; block rows. Wrapped in <notebook-save> so Cmd/Ctrl+S saves it.
(claim :notebook/ui :the xyz.tonk.notebook.view/ui :as {:html any})

(view/html (?n :notebook/ui ?ui)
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
(claim :notebook/index-item :the xyz.tonk.notebook.view/index-item :as {:html any})

(view/html (?n :notebook/index-item ?item)
  (?n :notebook/title ?title)
  (?item = [:a {:class "notebook-index__item" :href ["/notebook/" ?n]}
             [:span {:class "notebook-index__title"} ?title]]))

; Every notebook: one index, which stands empty when there is none. It is
; of no notebook, so its subject is the constant `tonk:notebook/directory`.
(claim :notebook/directory :the xyz.tonk.notebook.view/directory :as {:html any})

(view/html (tonk:notebook/directory :notebook/directory ?directory)
  (?n :notebook/index-item {:html ?item})
  (?directory = [:div {:class "notebook-index"} ... #{?item}]))

; GAP: read from another branch and space, `with="{branch}@{repo}"` on the
; nested display. A view placed reads this branch. YAML 434.

; The index route: the draft notebook and the directory.
(claim :notebook/index-page :the xyz.tonk.notebook.view/index-page :as {:html any})

(view/html (?site :notebook/index-page ?page)
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session)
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
(claim :notebook/page :the xyz.tonk.notebook.view/page :as {:html any})

(view/html (?site :notebook/page ?page)
  (?site :site/entity ?n :in :session)
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session)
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
