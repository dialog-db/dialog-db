; Bob's grocery list, as `guide/src/definitions.md` ("What Bob wrote")
; writes it, a command's entity derived from what it says. A concept's
; or a view's attribute is a concept declared for it, or its relation
; spelled in full in its head: `item` and `row` each derive into a concept
; declared for it, which the chapter's listing leaves out.

; A grocery item's name.
(concept :grocery/name :the demo.grocery/name :as text)

; Whether it has been picked up.
(concept :grocery/done :the demo.grocery/done :as boolean)

; Labels. An item can have several.
(concept :grocery/tag :the demo.grocery/tag :as text)

; Toggling an item. A command: sent, its entity is derived from what
; it says, and it wakes rules and is not kept.
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})

; An item of the list, as one record.
(concept :grocery/item :the demo.grocery/item :as {:name text :done boolean})

; An item as a line of the list: its markup.
(concept :grocery/row :the demo.grocery/row :as {:html any})

; Something on the list.
(rule (deduce (?item :grocery/item {:name ?name :done ?done}))
  (?item :grocery/name ?name :grocery/done ?done))

; Toggling an item flips whether it is done.
(rule (_ :grocery/toggle! {:item ?item})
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
