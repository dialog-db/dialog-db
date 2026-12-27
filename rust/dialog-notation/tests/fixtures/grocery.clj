; Bob's grocery list, as `guide/src/definitions.md` ("What Bob wrote")
; writes it, a command's entity derived from what it says. A concept's
; or a view's attribute is a claim declared for it, or its relation
; spelled in full in its head: `item` and `row` each derive into a claim
; declared for it, which the chapter's listing leaves out.

; A grocery item's name.
(claim (:grocery/name text)
  {:the :demo.grocery/name :cardinality :one})

; Whether it has been picked up.
(claim (:grocery/done boolean)
  {:the :demo.grocery/done :cardinality :one})

; Labels. An item can have several.
(claim (:grocery/tag* text)
  {:the :demo.grocery/tag :cardinality :many})

; Toggling an item. A command: sent, its entity is derived from what
; it says, and it wakes rules and is not kept.
(claim (:grocery/toggle {:item entity})
  {:the :demo.grocery/toggle})

; An item of the list, as one record.
(claim (:grocery/item {:name text :done boolean})
  {:the :demo.grocery/item})

; An item as a line of the list: its markup.
(claim (:grocery/row {:html any})
  {:the :demo.grocery/row})

; Something on the list.
(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(effect (_ :grocery/toggle! {:item ?item})
  @name :grocery/flip

  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

; An item as a line of the list.
(view/html (?item :grocery/row ?view)
  (?item :grocery/item {:name ?name :done ?done})
  (?view = [:li
             [:input {:type "checkbox" :checked ?done
                      :onchange (:grocery/toggle! {:item ?item})}]
             ?name]))
