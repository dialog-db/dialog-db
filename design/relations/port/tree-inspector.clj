; tree-inspector: a branch's search tree, <tree-inspector>, as branch data.
; Ported from tonk's rust/tonk-core/assets/library/tree-inspector.yaml (724
; lines). Form by form, in the source's order. Conventions: FINDINGS.md.
;
; PROPOSED: descriptions are comments, as in issue.clj.
;
; <tree-inspector> is defined below as an element, so installing this
; component gives a space a view of the tree its facts are stored in with
; nothing from the host: no bundle, no host element, no stylesheet.
;
; What is being looked at is state in the session: an exploration of a
; tree, named by its root node, and the nodes open in it (below). The
; element sends commands that change it; rules here keep it in the stack's
; `session:` layer, and derive what the page shows from dialog's tree
; resolvers (`tree/node`, `tree/span`, `tree/entry`) and key formulas
; (`dialog/key-part`, `dialog/separator-part`) for the open nodes only.
; A node is named by its `node:` entity, and a branch names its root by
; one (`dialog.branch/tree`). Opening a node this replica lacks fetches it.
;
; Names. The source's field labels were scoped by their concept (`kind`
; of `tree-inspector/node`); a claim's short name is global, so each
; claim here is named after its stored attribute without `xyz.tonk.`
; (`:tree-inspector.node/kind`). Shorter names (`:node/kind`, `:value/size`)
; would collide across libraries.
;
; The element reads the concepts below itself, from JavaScript
; (`tree-inspector/concepts.js` restates every concept "field for field"
; and queries them). With no concepts, it would query the claims by
; attribute, which is what concepts.js already spells out; the concept
; names it uses are its own labels. Nothing in the notation changes that,
; but see FINDINGS.md "elements that query by concept".

; The methods in `tree-inspector/` are its custom-element class.
;
; Attributes: `selected`, the exploration shown (its root node), `branch`,
; the branch's name, and `base`, the console's path. It reads the concepts
; below with concept queries, again whenever the session's explorations or
; the branch's root change, and sends `tree-explore`, `tree-open` and
; `tree-close` events, which the console view binds to the commands below.
;
; An outline of the search tree a branch stores its facts in, as explored
; this session; a node is read when it is opened.
;
; PROPOSED forms as in prose-editor.clj. YAML 23-51.
(assert
  [(?element :element/description
     "An outline of the search tree a branch stores its facts in, as explored this session; a node is read when it is opened."
     :element/attribute {:selected "" :branch "main" :base "/console/tree"}
     :element/method
     {:connected (include/text "./tree-inspector/connected.js")
      :disconnected (include/text "./tree-inspector/disconnected.js")
      :attribute-changed (include/text "./tree-inspector/attribute-changed.js")
      :schedule (include/text "./tree-inspector/schedule.js")
      :send (include/text "./tree-inspector/send.js")
      :query (include/text "./tree-inspector/query.js")
      :concepts (include/text "./tree-inspector/concepts.js")
      :watch (include/text "./tree-inspector/watch.js")
      :refresh (include/text "./tree-inspector/refresh.js")
      :bytes (include/text "./tree-inspector/bytes.js")
      :read (include/text "./tree-inspector/read.js")
      :render (include/text "./tree-inspector/render.js")
      :overview (include/text "./tree-inspector/overview.js")
      :detail (include/text "./tree-inspector/detail.js")
      :act (include/text "./tree-inspector/act.js")
      :keys (include/text "./tree-inspector/keys.js")
      :key (include/text "./tree-inspector/key.js")
      :chips (include/text "./tree-inspector/chips.js")
      :columns (include/text "./tree-inspector/columns.js")
      :entries (include/text "./tree-inspector/entries.js")
      :size (include/text "./tree-inspector/size.js")
      :sheet (include/text "./tree-inspector/sheet.js")})
   (id:tree-inspector :name/entity ?element)])

; Explorations: what the page has open, kept in the session.
;
; An exploration is a look at one tree, named by its root node: the root
; `dialog.branch/tree` named when it started. Opening a node adds it to the
; exploration; closing one removes it. Both are written into the stack's
; `session:` layer, so they are never committed, never synced, and go when
; the session does. The branch moving does not touch an exploration: its
; root still names the tree it was started on, and exploring the branch's
; new root starts another one beside it.
;
; PROPOSED: `:in :session`. The sketch names one layer, `:control`; the
; source has `session:` as well. YAML 53-66.

; A look at a search tree, named by its root node, kept for the session.
; When it was started, in milliseconds since the Unix epoch.
; (One-field concept `tree-inspector/exploration`: the claim is all of it.)
; YAML 65-72.
(claim (entity :tree-inspector.exploration/started float)
  {:the :xyz.tonk.tree-inspector.exploration/started :in :session :cardinality :one})

; The nodes open in an exploration. A node open in the exploration.
; (One-field concept `tree-inspector/opened`.) YAML 74-82.
(claim (entity :tree-inspector.exploration/open entity)
  {:the :xyz.tonk.tree-inspector.exploration/open :in :session :cardinality :many})

; Start exploring the tree rooted at a node.
;   root: The tree's root node.
;   time: When it was asked, in milliseconds since the Unix epoch.
(claim ([:action] :tree-inspector/explore {:root entity :time float})
  {:the :xyz.tonk.tree-inspector/explore :in :control :cardinality :many})

; Open a node in an exploration.
;   exploration: The exploration, named by its root. node: The node to open.
;   time: When it was asked.
(claim ([:action] :tree-inspector/open {:exploration entity :node entity :time float})
  {:the :xyz.tonk.tree-inspector/open :in :control :cardinality :many})

; Close a node in an exploration.
;   exploration: The exploration, named by its root. node: The node to close.
;   time: When it was asked.
(claim ([:action] :tree-inspector/close {:exploration entity :node entity :time float})
  {:the :xyz.tonk.tree-inspector/close :in :control :cardinality :many})

; Exploring a root starts an exploration of it. YAML 128-133.
(assert (?root :tree-inspector.exploration/started ?started)
  (:action :tree-inspector/explore {:root ?root :time ?started}))

; An exploration starts with its root open.
;
; The source needs a `==` premise to bind `open` to the same entity as
; `this`, because a concept head takes its fields from same-named
; variables. Here the head says it directly. YAML 135-142.
(assert (?root :tree-inspector.exploration/open ?root)
  (:action :tree-inspector/explore {:root ?root :time ?time}))

; Opening a node adds it to the exploration. YAML 144-149.
(assert (?exploration :tree-inspector.exploration/open ?node)
  (:action :tree-inspector/open {:exploration ?exploration :node ?node :time ?time}))

; Closing a node takes it out of the exploration. YAML 151-158.
(retract (?exploration :tree-inspector.exploration/open ?node)
  (:action :tree-inspector/close {:exploration ?exploration :node ?node :time ?time})
  (?exploration :tree-inspector.exploration/open ?node))

; What the page shows: the open nodes, read through dialog's resolvers.
;
; Each rule reads only nodes an exploration names, so nothing here can
; list a tree; a node this replica lacks is fetched when it is opened.
;
; PROPOSED: a resolver as a relation. `tree/node` takes a `node:` entity
; and yields a record of what it is; it is written as a relation of that
; node and the record, `(?node :tree/node {:kind ?kind …})`, read with
; destructuring like any record-valued relation. The same for `tree/span`,
; `tree/entry`, `tree/value`. The key formulas, which take bytes rather
; than an entity, are written as formulas, `(?bytes dialog/key-part {…})`.
;
; The derived attributes below are never stored: the source's rules are
; derive-on-query (`assert:`), so each is a `deduce`. Each attribute is
; claimed so the deduce has something to name, and because the element
; reads them by attribute (concepts.js). Were it not for the element, one
; `query` with a record value would say all of `tree-inspector/node` and
; its two rules, with no claims at all; see FINDINGS.md "derived concepts".

; What an explored node is.
; YAML 167-232.

; `index` (a table of spans) or `segment` (a run of entries).
(claim (entity :tree-inspector.node/kind text)
  {:the :xyz.tonk.tree-inspector.node/kind :cardinality :one})
; Size of the node's block in bytes.
(claim (entity :tree-inspector.node/size natural)
  {:the :xyz.tonk.tree-inspector.node/size :cardinality :one})
; Its spans (an index) or entries (a segment).
(claim (entity :tree-inspector.node/count natural)
  {:the :xyz.tonk.tree-inspector.node/count :cardinality :one})
; An advisory log-scale size of the node's subtree.
(claim (entity :tree-inspector.node/scale natural)
  {:the :xyz.tonk.tree-inspector.node/scale :cardinality :one})
; Buffered operations riding the node.
(claim (entity :tree-inspector.node/novelty natural)
  {:the :xyz.tonk.tree-inspector.node/novelty :cardinality :one})
; The layout version, which pins how the rest of the node is read.
(claim (entity :tree-inspector.node/version natural)
  {:the :xyz.tonk.tree-inspector.node/version :cardinality :one})
; How many bits of a key's hash decide a boundary; the expected fanout is
; 2 to this.
(claim (entity :tree-inspector.node/fanout-exponent natural)
  {:the :xyz.tonk.tree-inspector.node/fanout-exponent :cardinality :one})
; Keys longer than this never become boundaries.
(claim (entity :tree-inspector.node/max-separator natural)
  {:the :xyz.tonk.tree-inspector.node/max-separator :cardinality :one})
; Values longer than this spill out of the key.
(claim (entity :tree-inspector.node/inline-n natural)
  {:the :xyz.tonk.tree-inspector.node/inline-n :cardinality :one})
; Leading value bytes a spilled value's key keeps.
(claim (entity :tree-inspector.node/spill-prefix natural)
  {:the :xyz.tonk.tree-inspector.node/spill-prefix :cardinality :one})
; The leaf-run weight cap; 0 disables it.
(claim (entity :tree-inspector.node/max-segment natural)
  {:the :xyz.tonk.tree-inspector.node/max-segment :cardinality :one})
; The hard frame-weight ceiling, as a multiple of `max-segment`.
(claim (entity :tree-inspector.node/frame-ceiling-factor natural)
  {:the :xyz.tonk.tree-inspector.node/frame-ceiling-factor :cardinality :one})
; Which candidate seam a forced cut anchors at.
(claim (entity :tree-inspector.node/anchor-selector natural)
  {:the :xyz.tonk.tree-inspector.node/anchor-selector :cardinality :one})
; Weight charged per leaf entry beyond its key and value bytes.
(claim (entity :tree-inspector.node/entry-overhead natural)
  {:the :xyz.tonk.tree-inspector.node/entry-overhead :cardinality :one})
; Weight the per-key cut floor charges beyond a key's bytes.
(claim (entity :tree-inspector.node/key-overhead natural)
  {:the :xyz.tonk.tree-inspector.node/key-overhead :cardinality :one})
; Weight charged per index link beyond its separator and child hash.
(claim (entity :tree-inspector.node/link-overhead natural)
  {:the :xyz.tonk.tree-inspector.node/link-overhead :cardinality :one})

; The sixteen fields, named three times each in a deduce: in the head (as
; relations), in the resolver's record, and as variables. The source names
; them twice (concept, and the resolver's `where:`, with the head taking
; same-named variables). Two rules, two deduces, so 64 field mentions where
; the source has 48. A deduce whose head could be a record,
; `(?node :tree-inspector/node {:kind ?kind …})`, would remove one of the
; three; the sketch's deduce head is a list of facts.

; An open node is read through `tree/node`. YAML 235-259.
(deduce [(?node :tree-inspector.node/kind ?kind
                :tree-inspector.node/size ?size
                :tree-inspector.node/count ?count
                :tree-inspector.node/scale ?scale
                :tree-inspector.node/novelty ?novelty
                :tree-inspector.node/version ?version
                :tree-inspector.node/fanout-exponent ?fanout-exponent
                :tree-inspector.node/max-separator ?max-separator
                :tree-inspector.node/inline-n ?inline-n
                :tree-inspector.node/spill-prefix ?spill-prefix
                :tree-inspector.node/max-segment ?max-segment
                :tree-inspector.node/frame-ceiling-factor ?frame-ceiling-factor
                :tree-inspector.node/anchor-selector ?anchor-selector
                :tree-inspector.node/entry-overhead ?entry-overhead
                :tree-inspector.node/key-overhead ?key-overhead
                :tree-inspector.node/link-overhead ?link-overhead)]
  (?exploration :tree-inspector.exploration/open ?node)
  (?node :tree/node {:kind ?kind :size ?size :count ?count :scale ?scale
                     :novelty ?novelty :version ?version
                     :fanout-exponent ?fanout-exponent
                     :max-separator ?max-separator :inline-n ?inline-n
                     :spill-prefix ?spill-prefix :max-segment ?max-segment
                     :frame-ceiling-factor ?frame-ceiling-factor
                     :anchor-selector ?anchor-selector
                     :entry-overhead ?entry-overhead
                     :key-overhead ?key-overhead
                     :link-overhead ?link-overhead}))

; A child of an open index node that this replica holds is read through
; `tree/node` too, so its row shows its size and count; one it lacks is not
; read, so nothing is fetched. YAML 261-289.
(deduce [(?node :tree-inspector.node/kind ?kind
                :tree-inspector.node/size ?size
                :tree-inspector.node/count ?count
                :tree-inspector.node/scale ?scale
                :tree-inspector.node/novelty ?novelty
                :tree-inspector.node/version ?version
                :tree-inspector.node/fanout-exponent ?fanout-exponent
                :tree-inspector.node/max-separator ?max-separator
                :tree-inspector.node/inline-n ?inline-n
                :tree-inspector.node/spill-prefix ?spill-prefix
                :tree-inspector.node/max-segment ?max-segment
                :tree-inspector.node/frame-ceiling-factor ?frame-ceiling-factor
                :tree-inspector.node/anchor-selector ?anchor-selector
                :tree-inspector.node/entry-overhead ?entry-overhead
                :tree-inspector.node/key-overhead ?key-overhead
                :tree-inspector.node/link-overhead ?link-overhead)]
  (?exploration :tree-inspector.exploration/open ?parent)
  (?parent :tree/span {:node ?node})
  (?node :tree-inspector.node/held true)
  (?node :tree/node {:kind ?kind :size ?size :count ?count :scale ?scale
                     :novelty ?novelty :version ?version
                     :fanout-exponent ?fanout-exponent
                     :max-separator ?max-separator :inline-n ?inline-n
                     :spill-prefix ?spill-prefix :max-segment ?max-segment
                     :frame-ceiling-factor ?frame-ceiling-factor
                     :anchor-selector ?anchor-selector
                     :entry-overhead ?entry-overhead
                     :key-overhead ?key-overhead
                     :link-overhead ?link-overhead}))

; A span of an open index node, naming a child node. YAML 291-321.

; The index node the span is in.
(claim (entity :tree-inspector.span/parent entity)
  {:the :xyz.tonk.tree-inspector.span/parent :cardinality :one})
; Its position among the node's spans.
(claim (entity :tree-inspector.span/at natural)
  {:the :xyz.tonk.tree-inspector.span/at :cardinality :one})
; The node rooting the span's subtree.
(claim (entity :tree-inspector.span/child entity)
  {:the :xyz.tonk.tree-inspector.span/child :cardinality :one})
; A component of the span's lower bound; its other components share its
; prefix.
(claim (entity :tree-inspector.span/separator entity)
  {:the :xyz.tonk.tree-inspector.span/separator :cardinality :one})
; The subtree's advisory scale.
(claim (entity :tree-inspector.span/scale natural)
  {:the :xyz.tonk.tree-inspector.span/scale :cardinality :one})
; Buffered operations the node holds against the span.
(claim (entity :tree-inspector.span/novelty natural)
  {:the :xyz.tonk.tree-inspector.span/novelty :cardinality :one})
; The seam rank of the span's separator, the level coin that made the
; boundary.
(claim (entity :tree-inspector.span/rank natural)
  {:the :xyz.tonk.tree-inspector.span/rank :cardinality :one})

; An open index node's spans are read through `tree/span`.
;
; `separator` is one row per separator part, as in the source: the formula
; yields every part of the separator's bytes. YAML 323-332.
(deduce [(?span :tree-inspector.span/parent ?parent
                :tree-inspector.span/at ?at
                :tree-inspector.span/child ?child
                :tree-inspector.span/separator ?separator
                :tree-inspector.span/scale ?scale
                :tree-inspector.span/novelty ?novelty
                :tree-inspector.span/rank ?rank)]
  (?exploration :tree-inspector.exploration/open ?parent)
  (?parent :tree/span {:span ?span :at ?at :node ?child :separator ?bytes
                       :scale ?scale :novelty ?novelty :rank ?rank})
  (?bytes dialog/separator-part {:part ?separator :at ?position :kind ?kind
                                 :text ?text :bytes ?component}))

; An entry of an open segment, or an operation an open index node buffers.
; YAML 334-353.

; The node the entry is in.
(claim (entity :tree-inspector.entry/segment entity)
  {:the :xyz.tonk.tree-inspector.entry/segment :cardinality :one})
; Its position in the segment.
(claim (entity :tree-inspector.entry/at natural)
  {:the :xyz.tonk.tree-inspector.entry/at :cardinality :one})
; A component of the entry's key; its other components share its prefix.
(claim (entity :tree-inspector.entry/key entity)
  {:the :xyz.tonk.tree-inspector.entry/key :cardinality :one})
; `asserted` for a stored datum, `removed` for a tombstone.
;
; Two words, but `as: text` in the source; kept text rather than
; `[:asserted :removed]`, since the resolver yields text.
(claim (entity :tree-inspector.entry/state text)
  {:the :xyz.tonk.tree-inspector.entry/state :cardinality :one})

; An open node's entries, or an index's buffered operations, are read
; through `tree/entry`. YAML 354-362.
(deduce [(?entry :tree-inspector.entry/segment ?segment
                 :tree-inspector.entry/at ?at
                 :tree-inspector.entry/key ?key
                 :tree-inspector.entry/state ?state)]
  (?exploration :tree-inspector.exploration/open ?segment)
  (?segment :tree/entry {:entry ?entry :at ?at :key ?bytes :state ?state})
  (?bytes dialog/key-part {:part ?key :at ?position :kind ?kind
                           :text ?text :bytes ?component}))

; What an entry holds beyond its key, each part read only where it
; applies: a claim (not on a blob record), a version (not on an
; unversioned write), the span a buffered operation rides (not in a
; segment), and the blob a blob record is about.
;
; Seven one-or-few-field concepts in the source (claim, rank, version,
; buffer, blob, spill, value), each with one rule, each existing so that a
; part read only where it applies does not drop the entry from the others.
; That is optional-ness done with concepts; here it is the same, a claim
; per field and a deduce per concept, because the deduced attributes are
; what the element reads. An `option` on the resolver's record would let
; one deduce say all of it if deduce could write a fact only when its value
; is bound (PROPOSED, not used: a `maybe` write).

; The claim an entry of an open node carries. YAML 369-387.

; Whether the datum marks a retraction.
(claim (entity :tree-inspector.claim/retraction boolean)
  {:the :xyz.tonk.tree-inspector.claim/retraction :cardinality :one})
; Prior claim versions in the entry's cause.
(claim (entity :tree-inspector.claim/cause natural)
  {:the :xyz.tonk.tree-inspector.claim/cause :cardinality :one})
; Claim versions collapsed into the entry.
(claim (entity :tree-inspector.claim/collapsed natural)
  {:the :xyz.tonk.tree-inspector.claim/collapsed :cardinality :one})
; Versions a covering record supersedes.
(claim (entity :tree-inspector.claim/supersedes natural)
  {:the :xyz.tonk.tree-inspector.claim/supersedes :cardinality :one})

; An open node's entries carry their claims. YAML 389-396.
(deduce [(?entry :tree-inspector.claim/retraction ?retraction
                 :tree-inspector.claim/cause ?cause
                 :tree-inspector.claim/collapsed ?collapsed
                 :tree-inspector.claim/supersedes ?supersedes)]
  (?exploration :tree-inspector.exploration/open ?node)
  (?node :tree/entry {:entry ?entry :retraction ?retraction :cause ?cause
                      :collapsed ?collapsed :supersedes ?supersedes}))

; The leaf-coin rank of an entry's key in an open segment; a buffered
; operation has none. The rank, which decides whether a boundary forms
; after the key. YAML 398-404.
(claim (entity :tree-inspector.entry/rank natural)
  {:the :xyz.tonk.tree-inspector.entry/rank :cardinality :one})

; An open segment's entries carry their key's rank. YAML 406-413.
(deduce [(?entry :tree-inspector.entry/rank ?rank)]
  (?exploration :tree-inspector.exploration/open ?node)
  (?node :tree/entry {:entry ?entry :rank ?rank}))

; The version that wrote an entry of an open node. YAML 415-425.

; The replica that wrote it.
(claim (entity :tree-inspector.version/origin bytes)
  {:the :xyz.tonk.tree-inspector.version/origin :cardinality :one})
; Its causal depth on that replica.
(claim (entity :tree-inspector.version/edition natural)
  {:the :xyz.tonk.tree-inspector.version/edition :cardinality :one})

; An open node's versioned entries name their version. YAML 427-434.
(deduce [(?entry :tree-inspector.version/origin ?origin
                 :tree-inspector.version/edition ?edition)]
  (?exploration :tree-inspector.exploration/open ?node)
  (?node :tree/entry {:entry ?entry :origin ?origin :edition ?edition}))

; The span an operation an open index node buffers rides. The span, as
; `tree/span` names it. YAML 436-442.
(claim (entity :tree-inspector.buffer/span entity)
  {:the :xyz.tonk.tree-inspector.buffer/span :cardinality :one})

; An open index node's buffered operations name their span. YAML 444-451.
(deduce [(?entry :tree-inspector.buffer/span ?span)]
  (?exploration :tree-inspector.exploration/open ?node)
  (?node :tree/entry {:entry ?entry :span ?span}))

; The blob an entry of an open segment records. YAML 453-463.

; The blob, as its `asset:` entity.
(claim (entity :tree-inspector.blob/blob entity)
  {:the :xyz.tonk.tree-inspector.blob/blob :cardinality :one})
; Its size in bytes.
(claim (entity :tree-inspector.blob/size natural)
  {:the :xyz.tonk.tree-inspector.blob/size :cardinality :one})

; An open segment's blob records name their blob. YAML 465-472.
(deduce [(?entry :tree-inspector.blob/blob ?blob
                 :tree-inspector.blob/size ?size)]
  (?exploration :tree-inspector.exploration/open ?node)
  (?node :tree/entry {:entry ?entry :blob ?blob :blob-size ?size}))

; A component of a key or a separator in an open node. YAML 474-488.

; Its position in the key.
(claim (entity :tree-inspector.part/at natural)
  {:the :xyz.tonk.tree-inspector.part/at :cardinality :one})
; What it is, such as `entity`, `attribute`, `value` or `index`.
(claim (entity :tree-inspector.part/kind text)
  {:the :xyz.tonk.tree-inspector.part/kind :cardinality :one})
; How it reads.
(claim (entity :tree-inspector.part/text text)
  {:the :xyz.tonk.tree-inspector.part/text :cardinality :one})

; The keys of an open node's entries are decoded by `dialog/key-part`.
; YAML 490-499.
(deduce [(?part :tree-inspector.part/at ?at
                :tree-inspector.part/kind ?kind
                :tree-inspector.part/text ?text)]
  (?exploration :tree-inspector.exploration/open ?segment)
  (?segment :tree/entry {:key ?bytes})
  (?bytes dialog/key-part {:part ?part :at ?at :kind ?kind :text ?text
                           :bytes ?component}))

; The separators of an open index node's spans are decoded by
; `dialog/separator-part`. A second definition of the same facts: a
; disjunction, as the source's two rules with one head. YAML 501-510.
(deduce [(?part :tree-inspector.part/at ?at
                :tree-inspector.part/kind ?kind
                :tree-inspector.part/text ?text)]
  (?exploration :tree-inspector.exploration/open ?parent)
  (?parent :tree/span {:separator ?bytes})
  (?bytes dialog/separator-part {:part ?part :at ?at :kind ?kind :text ?text
                                 :bytes ?component}))

; An entry whose value spilled out of its key names the value by its
; `asset:` entity. Opening that entity in an exploration reads the value,
; as opening a node reads the node: only when it is asked for.
;
; The spilled value of an entry of an open segment. The value, as its
; `asset:` entity. YAML 511-521.
(claim (entity :tree-inspector.spill/value entity)
  {:the :xyz.tonk.tree-inspector.spill/value :cardinality :one})

; An open segment's entries name their spilled values. YAML 523-530.
(deduce [(?entry :tree-inspector.spill/value ?value)]
  (?exploration :tree-inspector.exploration/open ?segment)
  (?segment :tree/entry {:entry ?entry :spill ?value}))

; A spilled value opened in an exploration. YAML 532-542.

; Its size in bytes.
(claim (entity :tree-inspector.value/size natural)
  {:the :xyz.tonk.tree-inspector.value/size :cardinality :one})
; Its bytes.
(claim (entity :tree-inspector.value/bytes bytes)
  {:the :xyz.tonk.tree-inspector.value/bytes :cardinality :one})

; An open value is read through `tree/value`. YAML 544-551.
(deduce [(?value :tree-inspector.value/size ?size
                 :tree-inspector.value/bytes ?bytes)]
  (?exploration :tree-inspector.exploration/open ?value)
  (?value :tree/value {:size ?size :bytes ?bytes}))

; What this replica holds, asked of dialog by command.
;
; Reading a node fetches it, so whether it was held cannot be read from a
; query. dialog answers two commands instead, written into `control:` on
; the node's own entity: a probe says whether a node is held without
; fetching it, a fetch brings it local and says whether that worked. A
; node opened is fetched; the children an open index names are probed.
; Each answer is kept in the session as `held`.
;
; PROPOSED: a control-layer claim on an ordinary subject. dialog's probe
; and fetch are control facts ON THE NODE (`(?node :dialog.node.fetch/node
; ?node)`), not facts about `:action`. The sketch makes every command a
; claim of `[:action]`; dialog's commands are not shaped that way, and
; this library cannot change them. Written as an entity claim `:in
; :control`. YAML 553-613.

; dialog's command asking whether a node is held, without fetching it.
; The node asked about. YAML 564-571.
(claim (entity :dialog.node/probe entity)
  {:the :dialog.node.probe/node :in :control :cardinality :one})

; dialog's command asking for a node to be brought local. The node to
; bring local. YAML 573-580.
(claim (entity :dialog.node/fetch entity)
  {:the :dialog.node.fetch/node :in :control :cardinality :one})

; dialog's answer to a probe. YAML 582-592.
; The node asked about.
(claim (entity :dialog.node.probed/node entity)
  {:the :dialog.node.probed/node :cardinality :one})
; Whether the replica held it.
(claim (entity :dialog.node.probed/local boolean)
  {:the :dialog.node.probed/local :cardinality :one})

; dialog's answer to a fetch. YAML 594-604.
; The node asked for.
(claim (entity :dialog.node.fetched/node entity)
  {:the :dialog.node.fetched/node :cardinality :one})
; Whether the replica holds it, having tried.
(claim (entity :dialog.node.fetched/local boolean)
  {:the :dialog.node.fetched/local :cardinality :one})

; Whether this replica holds a node, as dialog last answered. Whether the
; node is held. (One-field concept.) YAML 606-613.
(claim (entity :tree-inspector.node/held boolean)
  {:the :xyz.tonk.tree-inspector.node/held :in :session :cardinality :one})

; Exploring a root fetches it. (`==` in the source, as above.) YAML 615-622.
(assert (?root :dialog.node/fetch ?root)
  (:action :tree-inspector/explore {:root ?root :time ?time}))

; Opening a node a span names fetches it; a spilled value opened beside it
; is no node, and is read by `tree/value` alone. YAML 624-633.
(assert (?node :dialog.node/fetch ?node)
  (:action :tree-inspector/open {:exploration ?exploration :node ?node :time ?time})
  (?span :tree-inspector.span/child ?node))

; Opening an index node probes each child it names. YAML 635-644.
(assert (?child :dialog.node/probe ?child)
  (:action :tree-inspector/open {:exploration ?exploration :node ?parent :time ?time})
  (?parent :tree/span {:node ?child}))

; Exploring a root probes each child it names. YAML 646-655.
(assert (?child :dialog.node/probe ?child)
  (:action :tree-inspector/explore {:root ?root :time ?time})
  (?root :tree/span {:node ?child}))

; A probe's answer is kept in the session. YAML 657-662.
(assert (?node :tree-inspector.node/held ?local)
  (?answer :dialog.node.probed/node ?node
           :dialog.node.probed/local ?local))

; A fetch's answer is kept in the session. YAML 664-669.
;
; Both rules are triggered by dialog's answer, which is not a command of
; `[:action]`: the source requires a rule to read a command (`this:
; ?command` on a control concept); here nothing marks these as
; command-triggered. Whether an `assert` with no `:action` premise is
; allowed, or fires every time its premises hold, is not said.
(assert (?node :tree-inspector.node/held ?local)
  (?answer :dialog.node.fetched/node ?node
           :dialog.node.fetched/local ?local))

; `event!:` declarations `on/tree-explore`, `on/tree-open` and
; `on/tree-close` (root/exploration, node and time from `.detail.*`) are
; inline in the console view below. YAML 671-689.

; The console page: `/console/tree` lists the explorations and the
; branch's current root, and `/console/tree/<root>` shows one.
;
; The search-tree console (`/console/tree[/<root>]`).
;   repo, branch: picked off the site entity. entity (maybe): The
;   exploration from the path, named by its root. YAML 691-709.
(query (?site :tree-inspector/console {:repo ?repo :branch ?branch :entity ?entity})
  (?site :site/repo ?repo
         :site/branch ?branch
         :site/entity (option ?entity)))

; The console view, from `./tree-inspector/console.html` (7 lines), written
; in place. YAML 711-714.
(query (?site :tree-inspector/console ?view)
  (?site :tree-inspector/console {:branch ?branch :entity ?entity})
  (?view :html/render
    [:tree-inspector
      {:html/branch ?branch
       :html/selected ?entity
       :ontree-explore (:action :tree-inspector/explore {:root .detail.root
                                                          :time .detail.time})
       :ontree-open (:action :tree-inspector/open {:exploration .detail.exploration
                                                    :node .detail.node
                                                    :time .detail.time})
       :ontree-close (:action :tree-inspector/close {:exploration .detail.exploration
                                                      :node .detail.node
                                                      :time .detail.time})}]))

; Routes. PROPOSED forms as in version-control.clj. YAML 716-724.
(assert (tonk:tree-inspector/route
          :route/path "/console/tree"
          :route/concept :tree-inspector/console))

(assert (tonk:tree-inspector/route/exploration
          :route/path "/console/tree/{*entity}"
          :route/concept :tree-inspector/console))
