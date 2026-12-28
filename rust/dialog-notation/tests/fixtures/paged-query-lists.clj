; Two lists that join paged-query.clj: each brings the rule that joins
; its members, the view its list names for its rows, and that view.

(concept :todo/title :the xyz.todo/title :as text)

; A to-do joins the list list:todos under its title, drawn by todo/row.
(rule (deduce (list:todos :list/item* {?title ?t}))
  (?t :todo/title ?title))
(assert (list:todos :list/view "todo/row"))

(concept :todo/row :the xyz.todo/row :as {:html any})
(view/html (?t :todo/row ?row)
  (?t :todo/title ?title)
  (?row = [:li ?title]))

; CHANGED: a message's time was an integer, and the list ordered by it.
; A keyed collection's key is an attribute's name, so it is text: the
; time is written as text that sorts as the time does, zero-padded,
; `"0020"`, as a chat's log keys its messages by a position that sorts
; as they were posted.
(concept :message/at :the xyz.message/at :as text)
(concept :message/body :the xyz.message/body :as text)

; A message joins list:messages under its time, drawn by message/row.
(rule (deduce (list:messages :list/item* {?at ?m}))
  (?m :message/at ?at))
(assert (list:messages :list/view "message/row"))

(concept :message/row :the xyz.message/row :as {:html any})
(view/html (?m :message/row ?row)
  (?m :message/at ?at :message/body ?body)
  (?row = [:p [:time ?at] " " ?body]))
