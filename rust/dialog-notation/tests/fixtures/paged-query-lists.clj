; Two lists that join paged-query.clj: each brings the rule that joins
; its members and the view of its rows.

(claim (:todo/title text) :xyz.todo/title)

; A to-do joins the list list:todos under its title, drawn by todo/row.
(deduce (list:todos :list/item* {?title ?t})
  (?t :todo/title ?title))
(assert (list:todos :list/view "todo/row"))

(claim (:todo/row {:html any}) :xyz.todo/row)
(view (?t :todo/row {:html ?row})
  (?t :todo/title ?title)
  (?row = [:li ?title]))

(claim (:message/at integer) :xyz.message/at)
(claim (:message/body text) :xyz.message/body)

; A message joins list:messages, ordered by time, drawn by message/row.
; WAITS: a keyed collection's key is text, a keyword or a position:
; `{integer entity}` is refused, not supported yet, so a message cannot
; stand under its time, `(list:messages :list/item* {?at ?m})`, and no
; rule joins a message to the list until a key may be an integer.
(assert (list:messages :list/view "message/row"))

(claim (:message/row {:html any}) :xyz.message/row)
(view (?m :message/row {:html ?row})
  (?m :message/at ?at :message/body ?body)
  (?row = [:p [:time ?at] " " ?body]))
