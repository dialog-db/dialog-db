; tree-inspector: the search-tree console, `/console/tree`, from tonk's
; rust/tonk-core/assets/library/tree-inspector.yaml at 1d7b904. Read after core.
;
; Compared with the YAML's rules on
; one tree of two levels, live and asked afresh, through exploring, opening, a spilled
; value and closing: the same rows but for `span/separator` and `entry/key`, which
; name one component of a key. The YAML names any of them; here it is the first. The
; element uses the prefix they share. No blob record was in that tree: only a tree an
; older release wrote holds one.

; A look at a search tree, named by its root node, kept for the session: when it
; was started, in milliseconds since the Unix epoch.
(concept :tree-inspector/started :the xyz.tonk.tree-inspector.exploration/started :as float)

; A node open in an exploration.
(concept :tree-inspector/open-node :the xyz.tonk.tree-inspector.exploration/open :as entity)

; Start exploring the tree rooted at a node.
(concept :tree-inspector/explore :the xyz.tonk.tree-inspector/explore :as {:root entity :time float})

; Open a node in an exploration.
(concept :tree-inspector/open :the xyz.tonk.tree-inspector/open :as {:exploration entity :node entity :time float})

; Close a node in an exploration.
(concept :tree-inspector/close :the xyz.tonk.tree-inspector/close :as {:exploration entity :node entity :time float})

; Exploring a root starts an exploration of it, with its root open.
(induce {:when #{(_ :tree-inspector/explore! {:root ?root :time ?time})}
         :assert #{(?root :tree-inspector/started ?time :in :session)
                   (?root :tree-inspector/open-node* ?root :in :session)}})

(induce {:when #{(_ :tree-inspector/open! {:exploration ?exploration :node ?node})}
         :assert #{(?exploration :tree-inspector/open-node* ?node :in :session)}})

(induce {:when #{(_ :tree-inspector/close! {:exploration ?exploration :node ?node})
                 (?exploration :tree-inspector/open-node* ?node :in :session)}
         :retract #{(?exploration :tree-inspector/open-node* ?node :in :session)}})

; dialog's answers to a probe and to a fetch.
(concept :tree-inspector/probed :the dialog.node.probed/node :as entity)
(concept :tree-inspector/probed-local :the dialog.node.probed/local :as boolean)
(concept :tree-inspector/fetched :the dialog.node.fetched/node :as entity)
(concept :tree-inspector/fetched-local :the dialog.node.fetched/local :as boolean)

; Whether this replica holds a node, as dialog last answered.
(concept :tree-inspector/held :the xyz.tonk.tree-inspector.node/held :as boolean)
(induce {:when #{(?answer :tree-inspector/probed! ?node) (?answer :tree-inspector/probed-local! ?local)}
         :assert #{(?node :tree-inspector/held ?local :in :session)}})
(induce {:when #{(?answer :tree-inspector/fetched! ?node) (?answer :tree-inspector/fetched-local! ?local)}
         :assert #{(?node :tree-inspector/held ?local :in :session)}})

; What the page shows: the open nodes, read from the tree. Each rule reads only
; nodes an exploration names, so nothing here can list a tree; a node this replica
; lacks is fetched when it is opened, and none is by being named. The element reads
; each part by its attribute, so each is a fact of its own.

; What an explored node is: `kind`, `index` (a table of spans) or `segment` (a run
; of entries); `size`, the bytes of its block; `count`, its spans or entries;
; `scale`, an advisory log-scale size of its subtree; `novelty`, the operations it
; buffers; `version`, the layout, which pins how the rest is read, the format the
; tree was cut by.
(concept :tree-node/kind :the xyz.tonk.tree-inspector.node/kind :as text)
(concept :tree-node/size :the xyz.tonk.tree-inspector.node/size :as natural)
(concept :tree-node/count :the xyz.tonk.tree-inspector.node/count :as natural)
(concept :tree-node/scale :the xyz.tonk.tree-inspector.node/scale :as natural)
(concept :tree-node/novelty :the xyz.tonk.tree-inspector.node/novelty :as natural)
(concept :tree-node/version :the xyz.tonk.tree-inspector.node/version :as natural)
(concept :tree-node/fanout-exponent :the xyz.tonk.tree-inspector.node/fanout-exponent :as natural)
(concept :tree-node/max-separator :the xyz.tonk.tree-inspector.node/max-separator :as natural)
(concept :tree-node/inline-n :the xyz.tonk.tree-inspector.node/inline-n :as natural)
(concept :tree-node/spill-prefix :the xyz.tonk.tree-inspector.node/spill-prefix :as natural)
(concept :tree-node/max-segment :the xyz.tonk.tree-inspector.node/max-segment :as natural)
(concept :tree-node/frame-ceiling-factor :the xyz.tonk.tree-inspector.node/frame-ceiling-factor :as natural)
(concept :tree-node/anchor-selector :the xyz.tonk.tree-inspector.node/anchor-selector :as natural)
(concept :tree-node/entry-overhead :the xyz.tonk.tree-inspector.node/entry-overhead :as natural)
(concept :tree-node/key-overhead :the xyz.tonk.tree-inspector.node/key-overhead :as natural)
(concept :tree-node/link-overhead :the xyz.tonk.tree-inspector.node/link-overhead :as natural)

; An open node.
(deduce {:when #{(_ :tree-inspector/open-node* ?this :in :session)
                 (?this tree-node {:kind ?kind :size ?size :count ?count :scale ?scale
                                   :novelty ?novelty :version ?version
                                   :fanout-exponent ?fanout-exponent
                                   :max-separator ?max-separator :inline-n ?inline-n
                                   :spill-prefix ?spill-prefix :max-segment ?max-segment
                                   :frame-ceiling-factor ?frame-ceiling-factor
                                   :anchor-selector ?anchor-selector
                                   :entry-overhead ?entry-overhead :key-overhead ?key-overhead
                                   :link-overhead ?link-overhead})}
         :assert #{(?this :tree-node/kind ?kind)
                   (?this :tree-node/size ?size)
                   (?this :tree-node/count ?count)
                   (?this :tree-node/scale ?scale)
                   (?this :tree-node/novelty ?novelty)
                   (?this :tree-node/version ?version)
                   (?this :tree-node/fanout-exponent ?fanout-exponent)
                   (?this :tree-node/max-separator ?max-separator)
                   (?this :tree-node/inline-n ?inline-n)
                   (?this :tree-node/spill-prefix ?spill-prefix)
                   (?this :tree-node/max-segment ?max-segment)
                   (?this :tree-node/frame-ceiling-factor ?frame-ceiling-factor)
                   (?this :tree-node/anchor-selector ?anchor-selector)
                   (?this :tree-node/entry-overhead ?entry-overhead)
                   (?this :tree-node/key-overhead ?key-overhead)
                   (?this :tree-node/link-overhead ?link-overhead)}})

; A node an open one names and this replica holds, so its row shows its size and
; count. One it lacks is not read, so nothing is fetched.
(deduce {:when #{(_ :tree-inspector/open-node* ?parent :in :session)
                 (?parent tree-span {:node ?this})
                 (?this :tree-inspector/held true :in :session)
                 (?this tree-node {:kind ?kind :size ?size :count ?count :scale ?scale
                                   :novelty ?novelty :version ?version
                                   :fanout-exponent ?fanout-exponent
                                   :max-separator ?max-separator :inline-n ?inline-n
                                   :spill-prefix ?spill-prefix :max-segment ?max-segment
                                   :frame-ceiling-factor ?frame-ceiling-factor
                                   :anchor-selector ?anchor-selector
                                   :entry-overhead ?entry-overhead :key-overhead ?key-overhead
                                   :link-overhead ?link-overhead})}
         :assert #{(?this :tree-node/kind ?kind)
                   (?this :tree-node/size ?size)
                   (?this :tree-node/count ?count)
                   (?this :tree-node/scale ?scale)
                   (?this :tree-node/novelty ?novelty)
                   (?this :tree-node/version ?version)
                   (?this :tree-node/fanout-exponent ?fanout-exponent)
                   (?this :tree-node/max-separator ?max-separator)
                   (?this :tree-node/inline-n ?inline-n)
                   (?this :tree-node/spill-prefix ?spill-prefix)
                   (?this :tree-node/max-segment ?max-segment)
                   (?this :tree-node/frame-ceiling-factor ?frame-ceiling-factor)
                   (?this :tree-node/anchor-selector ?anchor-selector)
                   (?this :tree-node/entry-overhead ?entry-overhead)
                   (?this :tree-node/key-overhead ?key-overhead)
                   (?this :tree-node/link-overhead ?link-overhead)}})

; A span of an open index node: the node it is in, its position there, the node
; rooting its subtree, a component of its lower bound (the others share its
; prefix), the subtree's scale, the operations held against it, and the rank of
; the seam.
(concept :tree-span/parent :the xyz.tonk.tree-inspector.span/parent :as entity)
(concept :tree-span/at :the xyz.tonk.tree-inspector.span/at :as natural)
(concept :tree-span/child :the xyz.tonk.tree-inspector.span/child :as entity)
(concept :tree-span/separator :the xyz.tonk.tree-inspector.span/separator :as entity)
(concept :tree-span/scale :the xyz.tonk.tree-inspector.span/scale :as natural)
(concept :tree-span/novelty :the xyz.tonk.tree-inspector.span/novelty :as natural)
(concept :tree-span/rank :the xyz.tonk.tree-inspector.span/rank :as natural)
(deduce {:when #{(_ :tree-inspector/open-node* ?parent :in :session)
                 (?parent tree-span {:span ?this :at ?at :node ?child :separator ?bytes
                                     :scale ?scale :novelty ?novelty :rank ?rank})
                 (?bytes separator-part {:part ?separator :at 0})}
         :assert #{(?this :tree-span/parent ?parent)
                   (?this :tree-span/at ?at)
                   (?this :tree-span/child ?child)
                   (?this :tree-span/separator ?separator)
                   (?this :tree-span/scale ?scale)
                   (?this :tree-span/novelty ?novelty)
                   (?this :tree-span/rank ?rank)}})

; An entry of an open segment, or an operation an open index node buffers: the node
; it is in, its position there, a component of its key (the others share its
; prefix), and `asserted` for a stored datum or `removed` for a tombstone.
(concept :tree-entry/segment :the xyz.tonk.tree-inspector.entry/segment :as entity)
(concept :tree-entry/at :the xyz.tonk.tree-inspector.entry/at :as natural)
(concept :tree-entry/key :the xyz.tonk.tree-inspector.entry/key :as entity)
(concept :tree-entry/state :the xyz.tonk.tree-inspector.entry/state :as text)
(deduce {:when #{(_ :tree-inspector/open-node* ?segment :in :session)
                 (?segment tree-entry {:entry ?this :at ?at :key ?bytes :state ?state})
                 (?bytes key-part {:part ?key :at 0})}
         :assert #{(?this :tree-entry/segment ?segment)
                   (?this :tree-entry/at ?at)
                   (?this :tree-entry/key ?key)
                   (?this :tree-entry/state ?state)}})

; What an entry holds beyond its key, each part read only where it applies: a claim
; (not on a blob record), a version (not on an unversioned write), the span a
; buffered operation rides (not in a segment), and the blob a blob record is about.

; Whether the datum marks a retraction, the prior versions in its cause, those
; collapsed into it, and those a covering record supersedes.
(concept :tree-claim/retraction :the xyz.tonk.tree-inspector.claim/retraction :as boolean)
(concept :tree-claim/cause :the xyz.tonk.tree-inspector.claim/cause :as natural)
(concept :tree-claim/collapsed :the xyz.tonk.tree-inspector.claim/collapsed :as natural)
(concept :tree-claim/supersedes :the xyz.tonk.tree-inspector.claim/supersedes :as natural)
(deduce {:when #{(_ :tree-inspector/open-node* ?node :in :session)
                 (?node tree-entry {:entry ?this :retraction ?retraction :cause ?cause
                                    :collapsed ?collapsed :supersedes ?supersedes})}
         :assert #{(?this :tree-claim/retraction ?retraction)
                   (?this :tree-claim/cause ?cause)
                   (?this :tree-claim/collapsed ?collapsed)
                   (?this :tree-claim/supersedes ?supersedes)}})

; The leaf-coin rank of an entry's key in an open segment, which decides whether a
; boundary forms after it; a buffered operation has none.
(concept :tree-entry/rank :the xyz.tonk.tree-inspector.entry/rank :as natural)
(deduce {:when #{(_ :tree-inspector/open-node* ?node :in :session)
                 (?node tree-entry {:entry ?this :rank ?rank})}
         :assert #{(?this :tree-entry/rank ?rank)}})

; The version that wrote an entry: the replica, and its causal depth there.
(concept :tree-version/origin :the xyz.tonk.tree-inspector.version/origin :as bytes)
(concept :tree-version/edition :the xyz.tonk.tree-inspector.version/edition :as natural)
(deduce {:when #{(_ :tree-inspector/open-node* ?node :in :session)
                 (?node tree-entry {:entry ?this :origin ?origin :edition ?edition})}
         :assert #{(?this :tree-version/origin ?origin)
                   (?this :tree-version/edition ?edition)}})

; The span an operation an open index node buffers rides.
(concept :tree-buffer/span :the xyz.tonk.tree-inspector.buffer/span :as entity)
(deduce {:when #{(_ :tree-inspector/open-node* ?node :in :session)
                 (?node tree-entry {:entry ?this :span ?span})}
         :assert #{(?this :tree-buffer/span ?span)}})

; The blob an entry of an open segment records, and its size in bytes.
(concept :tree-blob/blob :the xyz.tonk.tree-inspector.blob/blob :as entity)
(concept :tree-blob/size :the xyz.tonk.tree-inspector.blob/size :as natural)
(deduce {:when #{(_ :tree-inspector/open-node* ?node :in :session)
                 (?node tree-entry {:entry ?this :blob ?blob :blob-size ?size})}
         :assert #{(?this :tree-blob/blob ?blob)
                   (?this :tree-blob/size ?size)}})

; A component of a key or a separator in an open node: its position, what it is
; (`entity`, `attribute`, `value`, `index`), and how it reads.
(concept :tree-part/at :the xyz.tonk.tree-inspector.part/at :as natural)
(concept :tree-part/kind :the xyz.tonk.tree-inspector.part/kind :as text)
(concept :tree-part/text :the xyz.tonk.tree-inspector.part/text :as text)
(deduce {:when #{(_ :tree-inspector/open-node* ?segment :in :session)
                 (?segment tree-entry {:key ?bytes})
                 (?bytes key-part {:part ?this :at ?at :kind ?kind :text ?text})}
         :assert #{(?this :tree-part/at ?at)
                   (?this :tree-part/kind ?kind)
                   (?this :tree-part/text ?text)}})
(deduce {:when #{(_ :tree-inspector/open-node* ?parent :in :session)
                 (?parent tree-span {:separator ?bytes})
                 (?bytes separator-part {:part ?this :at ?at :kind ?kind :text ?text})}
         :assert #{(?this :tree-part/at ?at)
                   (?this :tree-part/kind ?kind)
                   (?this :tree-part/text ?text)}})

; The spilled value of an entry of an open segment, by its `asset:` entity. Opening
; that entity in an exploration reads the value, as opening a node reads the node.
(concept :tree-spill/value :the xyz.tonk.tree-inspector.spill/value :as entity)
(deduce {:when #{(_ :tree-inspector/open-node* ?node :in :session)
                 (?node tree-entry {:entry ?this :spill ?value})}
         :assert #{(?this :tree-spill/value ?value)}})

; A spilled value opened in an exploration: its size in bytes, and its bytes.
(concept :tree-value/size :the xyz.tonk.tree-inspector.value/size :as natural)
(concept :tree-value/bytes :the xyz.tonk.tree-inspector.value/bytes :as bytes)
(deduce {:when #{(_ :tree-inspector/open-node* ?this :in :session)
                 (?this tree-value {:size ?size :bytes ?bytes})}
         :assert #{(?this :tree-value/size ?size)
                   (?this :tree-value/bytes ?bytes)}})

; What this replica holds, asked of dialog by command. Reading a node fetches it, so
; whether it was held cannot be read from a query. dialog answers two commands: a
; probe says whether a node is held without fetching it, a fetch brings it local and
; says whether that worked. A node opened is fetched; the nodes it names are probed.
(concept :tree-inspector/probe :the dialog.node.probe/node :as entity)
(concept :tree-inspector/fetch :the dialog.node.fetch/node :as entity)

; Exploring a root fetches it.
(induce {:when #{(_ :tree-inspector/explore! {:root ?root})}
         :assert #{(?root :tree-inspector/fetch! ?root)}})

; Opening a node a span names fetches it. A spilled value opened beside it is no
; node, and is read as a value alone.
(induce {:when #{(_ :tree-inspector/open! {:node ?node})
                 (_ :tree-span/child ?node)}
         :assert #{(?node :tree-inspector/fetch! ?node)}})

; Opening a node, or exploring a root, probes each node it names.
(induce {:when #{(_ :tree-inspector/open! {:node ?parent}) (?parent tree-span {:node ?child})}
         :assert #{(?child :tree-inspector/probe! ?child)}})
(induce {:when #{(_ :tree-inspector/explore! {:root ?root}) (?root tree-span {:node ?child})}
         :assert #{(?child :tree-inspector/probe! ?child)}})

; The console. The exploration comes from the path, named by its root.
(concept :tree-inspector/console :the xyz.tonk.tree-inspector/console :as {:repo text :branch text :entity (option entity)})
(rule (deduce (?site :tree-inspector/console {:repo ?repo :branch ?branch :entity (option ?entity)}))
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session)
  (?site :site/entity (option ?entity) :in :session))

; What the page may act on, a row each. The element draws in its shadow root, which
; no handler of the page can stand on, so it sends its event from the hidden row of
; the entity it means, and the entity is the row's and never the event's (#2107).
; `tree-inspector/send.js` finds the row.

; A root the page can explore: that of a branch, of an exploration, and the one the
; path names.
(concept :tree-row/root :the xyz.tonk.tree-row/root :as {:html any})
(view/html (?root :tree-row/root [:i {:class "tree-root-row" :data-root ?root
                                      :ontree-explore (:tree-inspector/explore! {:root ?root :time .detail.time})}])
  (?root :tree-inspector/root true))
(concept :tree-inspector/root :the xyz.tonk.tree-inspector/root :as boolean)
(rule (deduce (?root :tree-inspector/root true)) (_ :branch/tree ?root :in :session))
(rule (deduce (?root :tree-inspector/root true)) (?root :tree-inspector/started _ :in :session))
(rule (deduce (?root :tree-inspector/root true)) (_ :site/entity ?root :in :session))

; A node an exploration can open or close: its root, each node open in it, and what
; those name, the children of an index and the spilled values of entries. A child is
; named by the node that is open, so none is read for this.
(concept :tree-inspector/names :the xyz.tonk.tree-inspector.exploration/names :as entity)
(rule (deduce (?exploration :tree-inspector/names* ?exploration))
  (?exploration :tree-inspector/started _ :in :session))
(rule (deduce (?exploration :tree-inspector/names* ?node))
  (?exploration :tree-inspector/open-node* ?node :in :session))
(rule (deduce (?exploration :tree-inspector/names* ?node))
  (?exploration :tree-inspector/open-node* ?parent :in :session)
  (?parent tree-span {:node ?node}))
(rule (deduce (?exploration :tree-inspector/names* ?node))
  (?exploration :tree-inspector/open-node* ?parent :in :session)
  (?parent tree-entry {:spill ?node}))

; The page. The rows of nodes are of the exploration the path names, and there are
; none where it names none. Ask it afresh, as today's page does, and do not keep it
; live, until #2217 is in: a kept read of the tree costs the square of its rows
; (#2172).
(concept :tree-inspector-console-view/ui :the xyz.tonk.tree-inspector.console.view/ui :as {:html any})
(view/html (?site :tree-inspector-console-view/ui ?page)
  (?site :tree-inspector/console {:branch ?branch :entity (option ?selected)})
  (?root :tree-row/root {:html ?roots})
  (?site :tree-console/node* {:exploration ?exploration :node ?node})
  (?page = [:tree-inspector {:branch ?branch :selected (option ?selected)}
             [:div {:hidden true} ... (distinct ?roots)]
             [:div {:hidden true}
               ... (distinct [:i {:class "tree-node-row" :data-exploration ?exploration :data-node ?node
                                  :ontree-open (:tree-inspector/open! {:exploration ?exploration :node ?node :time .detail.time})
                                  :ontree-close (:tree-inspector/close! {:exploration ?exploration :node ?node :time .detail.time})}])]]))
(concept :tree-console/node :the xyz.tonk.tree-console/node :as {:exploration entity :node entity})
(rule (deduce (?site :tree-console/node* {:exploration ?exploration :node ?node}))
  (?site :site/entity ?exploration :in :session)
  (?exploration :tree-inspector/names* ?node))

(assert (tonk:tree-inspector/route :route/path "/console/tree" :route/concept :xyz.tonk.tree-inspector/console))
(assert (tonk:tree-inspector/route/exploration
          :route/path "/console/tree/{*entity}"
          :route/concept :xyz.tonk.tree-inspector/console))

(assert (id:tree-inspector :name/referent tonk:element/tree-inspector))
(assert (tonk:element/tree-inspector :element/description
          "An outline of the search tree a branch stores its facts in, as explored this session; a node is read when it is opened."))
(assert (tonk:element/tree-inspector :element/attribute {"selected" ""}))
(assert (tonk:element/tree-inspector :element/attribute {"branch" "main"}))
(assert (tonk:element/tree-inspector :element/attribute {"base" "/console/tree"}))
(assert (tonk:element/tree-inspector :element/method {"connected" "@include ./tree-inspector/connected.js"}))
(assert (tonk:element/tree-inspector :element/method {"disconnected" "@include ./tree-inspector/disconnected.js"}))
(assert (tonk:element/tree-inspector :element/method {"attribute-changed" "@include ./tree-inspector/attribute-changed.js"}))
(assert (tonk:element/tree-inspector :element/method {"schedule" "@include ./tree-inspector/schedule.js"}))
(assert (tonk:element/tree-inspector :element/method {"send" "@include ./tree-inspector/send.js"}))
(assert (tonk:element/tree-inspector :element/method {"query" "@include ./tree-inspector/query.js"}))
(assert (tonk:element/tree-inspector :element/method {"concepts" "@include ./tree-inspector/concepts.js"}))
(assert (tonk:element/tree-inspector :element/method {"watch" "@include ./tree-inspector/watch.js"}))
(assert (tonk:element/tree-inspector :element/method {"refresh" "@include ./tree-inspector/refresh.js"}))
(assert (tonk:element/tree-inspector :element/method {"bytes" "@include ./tree-inspector/bytes.js"}))
(assert (tonk:element/tree-inspector :element/method {"read" "@include ./tree-inspector/read.js"}))
(assert (tonk:element/tree-inspector :element/method {"render" "@include ./tree-inspector/render.js"}))
(assert (tonk:element/tree-inspector :element/method {"overview" "@include ./tree-inspector/overview.js"}))
(assert (tonk:element/tree-inspector :element/method {"detail" "@include ./tree-inspector/detail.js"}))
(assert (tonk:element/tree-inspector :element/method {"act" "@include ./tree-inspector/act.js"}))
(assert (tonk:element/tree-inspector :element/method {"keys" "@include ./tree-inspector/keys.js"}))
(assert (tonk:element/tree-inspector :element/method {"key" "@include ./tree-inspector/key.js"}))
(assert (tonk:element/tree-inspector :element/method {"chips" "@include ./tree-inspector/chips.js"}))
(assert (tonk:element/tree-inspector :element/method {"columns" "@include ./tree-inspector/columns.js"}))
(assert (tonk:element/tree-inspector :element/method {"entries" "@include ./tree-inspector/entries.js"}))
(assert (tonk:element/tree-inspector :element/method {"size" "@include ./tree-inspector/size.js"}))
(assert (tonk:element/tree-inspector :element/method {"sheet" "@include ./tree-inspector/sheet.js"}))
