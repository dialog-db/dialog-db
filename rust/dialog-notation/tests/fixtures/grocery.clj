; Bob's grocery list, as `guide/src/definitions.md` ("What Bob wrote")
; writes it. The view is left out: markup holding a fact to assert, its
; handler, is a construct the primitive forms have no counterpart for
; yet (the chapter's warts).

; A grocery item's name.
(claim (entity :grocery/name text)
  {:the :demo.grocery/name :cardinality :one})

; Whether it has been picked up.
(claim (entity :grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})

; Labels. An item can have several.
(claim (entity :grocery/tag text)
  {:the :demo.grocery/tag :cardinality :many})

; Toggling an item. A command: it wakes rules and is not kept.
(claim (:invoke! :grocery/toggle {:item entity})
  {:the :demo.grocery/toggle :cardinality :many :in :control})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(assert (?item :grocery/done ?flipped)
  :name :grocery/flip

  (:invoke! :grocery/toggle {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean/not ?flipped))
