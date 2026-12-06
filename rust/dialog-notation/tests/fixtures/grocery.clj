; Bob's grocery list, as `guide/src/definitions.md` ("What Bob wrote")
; writes it. The view is left out: markup holding a fact to assert, its
; handler, is a construct the primitive forms have no counterpart for
; yet (the chapter's warts). Where a concept's attribute comes from is
; not decided: `item` derives into a claim declared for it, which the
; chapter's listing leaves out.

; A grocery item's name.
(claim (entity :grocery/name text)
  {:the :demo.grocery/name :cardinality :one})

; Whether it has been picked up.
(claim (entity :grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})

; Labels. An item can have several.
(claim (entity :grocery/tag text)
  {:the :demo.grocery/tag :cardinality :many})

; Toggling an item. A command: its subject is derived from what it
; says, and it wakes rules and is not kept.
(claim (:grocery/toggle {:item entity})
  {:the :demo.grocery/toggle :cardinality :many :in :control})

; An item of the list, as one record.
(claim (entity :grocery/item {:name text :done boolean})
  {:the :demo.grocery/item :cardinality :many})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (:grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))
