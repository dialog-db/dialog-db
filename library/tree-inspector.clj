; tree-inspector: the search-tree console, `/console/tree`, from tonk's
; rust/tonk-core/assets/library/tree-inspector.yaml at 1d7b904. Read after core.
;
; GAP (#2106): what reads a tree is not here. The YAML's rules read an open node
; through `tree/node`, `tree/span`, `tree/entry`, `tree/value`, `dialog/key-part`
; and `dialog/separator-part`, which no rule of the notation reads yet, and send
; `dialog.node.fetch` and `dialog.node.probe`, which none may send: the twelve
; rules over `node`, `span`, `entry`, `claim`, `rank`, `version`, `buffer`,
; `blob`, `part`, `spill` and `value`, and the four that fetch and probe. Below is
; the rest: the exploration, the answers to a probe and a fetch, and the element.

; A look at a search tree, named by its root node, kept for the session: when it
; was started, in milliseconds since the Unix epoch.
(claim :tree-inspector/started :the xyz.tonk.tree-inspector.exploration/started :as float)

; A node open in an exploration.
(claim :tree-inspector/open-node* :the xyz.tonk.tree-inspector.exploration/open :as entity)

; Start exploring the tree rooted at a node.
(claim :tree-inspector/explore :the xyz.tonk.tree-inspector/explore :as {:root entity :time float})

; Open a node in an exploration.
(claim :tree-inspector/open :the xyz.tonk.tree-inspector/open :as {:exploration entity :node entity :time float})

; Close a node in an exploration.
(claim :tree-inspector/close :the xyz.tonk.tree-inspector/close :as {:exploration entity :node entity :time float})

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
(claim :tree-inspector/probed :the dialog.node.probed/node :as entity)
(claim :tree-inspector/probed-local :the dialog.node.probed/local :as boolean)
(claim :tree-inspector/fetched :the dialog.node.fetched/node :as entity)
(claim :tree-inspector/fetched-local :the dialog.node.fetched/local :as boolean)

; Whether this replica holds a node, as dialog last answered.
(claim :tree-inspector/held :the xyz.tonk.tree-inspector.node/held :as boolean)
(induce {:when #{(?answer :tree-inspector/probed! ?node) (?answer :tree-inspector/probed-local! ?local)}
         :assert #{(?node :tree-inspector/held ?local :in :session)}})
(induce {:when #{(?answer :tree-inspector/fetched! ?node) (?answer :tree-inspector/fetched-local! ?local)}
         :assert #{(?node :tree-inspector/held ?local :in :session)}})

; The console. The exploration comes from the path, named by its root.
(claim :tree-inspector/console :the xyz.tonk.tree-inspector/console :as {:repo text :branch text :entity (option entity)})
(assert (?site :tree-inspector/console {:repo ?repo :branch ?branch :entity ?entity})
  (?site :site/repo ?repo :in :session)
  (?site :site/branch ?branch :in :session)
  (?site :site/entity (option ?entity) :in :session))

; GAP (#2107): `tree-explore`, `tree-open` and `tree-close` name their entities in
; the event, and the page has no row for any of them, so no handler is here.
(claim :tree-console/ui :the xyz.tonk.tree-console/ui :as {:html any})
(view/html (?site :tree-console/ui ?page)
  (?site :tree-inspector/console {:branch ?branch :entity (option ?entity)})
  ({:source ?entity :fallback ""} coalesce ?selected)
  (?page = [:tree-inspector {:branch ?branch :selected ?selected}]))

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
