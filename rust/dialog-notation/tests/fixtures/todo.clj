; A to-do list: claims, the commands that change it, and a question.

; A comment right above a form says what the form is for. One with a
; blank line under it, like this one, is about what follows.

; Something to do, on a list. A claim is one attribute: its relation and
; type, and the attribute it is kept as; one claim a to-do.
(claim :todo/list :the xyz.todo/list :as entity)
(claim :todo/text :the xyz.todo/text :as text)
(claim :todo/state :the xyz.todo/state :as [:open :done])

; A command is a claim of facts kept in the channel. Sent, it holds for
; the next tick and that tick only; its entity is derived from what it
; says.

; Adding a to-do, to a list.
(claim :todo/add :the xyz.todo/add :as {:list entity :text text})

; Completing one, found by its list and its text.
(claim :todo/complete :the xyz.todo/complete :as {:list entity :text text})

; Archiving a list.
(claim :list/archive :the xyz.list/archive :as {:list entity})

; Adding a to-do opens it. Its entity is the one its list and its text
; identify, so the same list and text make one to-do on every device.
(induce {:when   #{(_ :todo/add! {:list ?l :text ?x})
                   ({:list ?l :text ?x} entity-from ?t)}
         :assert #{(?t :todo/list ?l :todo/text ?x :todo/state :open)}})

; Completing one changes its state alone.
(induce {:when   #{(_ :todo/complete! {:list ?l :text ?x})
                   (?t :todo/list ?l :todo/text ?x)}
         :assert #{(?t :todo/state :done)}})

; A rule may send a command, which is read in the tick after.

; Archiving a list completes what is on it.
(induce {:when   #{(_ :list/archive! {:list ?l})
                   (?t :todo/list ?l :todo/text ?x)}
         :assert #{(:todo/complete! {:list ?l :text ?x})}})

(claim :todo/pending :the xyz.todo/pending :as {:text text})

; What is left to do, derived and never stored.
(concept (?t :todo/pending {:text ?x})
  (?t :todo/text ?x :todo/state :open))

(:todo/add! {:list list:home :text "Buy milk"})
(:todo/add! {:list list:home :text "Call mum"})
(:todo/add! {:list list:work :text "Ship it"})