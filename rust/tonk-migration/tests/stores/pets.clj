; Its age
(concept :pet/age :the xyz.pets.pet/age :as natural)
; Its name
(concept :pet/name :the xyz.pets.pet/name :as text)
; A pet
(concept :pets/pet :the xyz.pets/pet :as {:age (option natural) :name text})
(rule (deduce (?this :pets/pet {:age (option ?age) :name ?name}))
  (?this :pet/age (option ?age) :in _)
  (?this :pet/name ?name :in _))
; Its tags
(concept :pet/tag :the xyz.pets.pet/tag :as text)
; D
(concept :bowl/food :the xyz.pets.bowl/food :as text)
; D
(concept :bowl/meals :the xyz.pets.bowl/meals :as natural)
; D
(concept :bowl/owner :the xyz.pets.bowl/owner :as entity)
(concept :pets/bowl :the xyz.pets/bowl :as {:food text :meals natural :owner entity})
(rule (deduce (?this :pets/bowl {:food ?food :meals ?meals :owner ?owner}))
  (?this :bowl/food ?food :in _)
  (?this :bowl/meals ?meals :in _)
  (?this :bowl/owner ?owner :in _))
; D
(concept :bowl/note :the xyz.pets.bowl/note :as text)
(concept :bowl/note-record :the xyz.pets.bowl/note-record :as {:text text})
(rule (deduce (?this :bowl/note-record {:text ?text}))
  (?this :bowl/note ?text :in _))
; D
(concept :ban/food :the xyz.pets.ban/food :as text)
; D
(concept :ban/who :the xyz.pets.ban/who :as entity)
(concept :pets/ban :the xyz.pets/ban :as {:food text :who entity})
(rule (deduce (?this :pets/ban {:food ?food :who ?who}))
  (?this :ban/food ?food :in _)
  (?this :ban/who ?who :in _))
; Fill a bowl
(concept :pets/feed :the xyz.pets/feed :as {:bowl entity :food text :note (option text)})
(induce {:when #{({:fallback "nothing said" :source ?source} coalesce ?note)
    (_ :pets/feed! {:bowl ?this :note (option ?source)})}
  :assert #{(?this :bowl/note ?note)}})
(concept :rule-6iepkpn9/met-1 :the xyz.tonk.rule-6iepkpn9/met-1 :as {:food text :owner entity})
(rule (deduce (?held :rule-6iepkpn9/met-1 {:food ?food :owner ?owner}))
  (?held :ban/food ?food :in _)
  (?held :ban/who ?owner :in _))
(induce {:when #{(_ :pets/feed! {:food ?food :bowl ?this})
    (?this :bowl/food _ :in _)
    (?this :bowl/owner ?owner :in _)
    (?this :bowl/meals ?meals-2 :in _)
    ({:of ?meals-2 :with 1} math-sum ?meals)
    (?met = {:food ?food :owner ?owner})
    (unless (_ :rule-6iepkpn9/met-1 ?met))}
  :assert #{(?this :bowl/food ?food)
    (?this :bowl/meals ?meals)}})
(concept :pets/label :the xyz.pets/label :as {:pet entity :tag text})
(induce {:when #{(_ :pets/label! {:tag ?tag :pet ?this})}
  :assert #{(?this :pet/tag* ?tag)}})
(induce {:when #{(?this :pet/tag* ?tag :in _)
    (_ :pets/label! {:tag "none" :pet ?this})}
  :retract #{(?this :pet/tag* ?tag)}})
