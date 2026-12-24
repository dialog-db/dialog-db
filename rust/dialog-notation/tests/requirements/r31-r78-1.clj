
== R39 nothing written names dialog.
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "x"))
--
(claim (:t/d text) :dialog.t/d)
--
(claim (:t/e any) :dialog.rule/source)
--
(assert (t:1 :dialog.rule/source "x"))
--
(assert (:one {:of t:1 :the :dialog.rule/source :is "x"}))
--
(concept (?t :dialog.t/k {:x ?a}) (?t :t/a ?a))

== R40 keywords on forms
(claim (:t/go {:a text}) :app.t/go) (claim (:t/a text) :app.t/a)
--
(effect (_ :t/go! {:a ?a}) :name :app.t/one :app.t/why "because" (assert (t:1 :t/a ?a)))
--
(effect (_ :t/go! {:a ?a}) :name :app.t/one :why "because" (assert (t:1 :t/a ?a)))
--
(select (?e :dialog.rule/name ?n))

== R42 order of premises
(claim (:t/n natural) :app.t/n) (claim (:t/i integer) :app.t/i) (claim (:t/a text) :app.t/a) (assert (t:1 :t/n 1)) (assert (t:2 :t/i 1)) (assert (t:1 :t/a "x"))
--
(select (?t :t/n ?x) (?u :t/i ?x))
--
(select (?u :t/i ?x) (?t :t/n ?x))
--
(select (unless (?t :t/i _)) (?t :t/n ?x) (?t :t/a ?a) (?x > 0))
--
(select (?x > 0) (?t :t/a ?a) (?t :t/n ?x) (unless (?t :t/i _)))

== R45 R46 layers
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "memory"))
--
(assert (t:1 :t/a "session" :in :session))
--
(select (t:1 :t/a ?a))
--
(select (t:1 :t/a ?a :in :memory))
--
(select (t:1 :t/a ?a :in :session))
--
(select (t:1 :t/a ?a :in _))
--
(select (t:1 :t/a ?a :in ?l))
--
(assert (t:1 :t/a "x") :in :session)
--
(assert (t:1 :t/a! "x" :in :session))
--
(select (t:1 :t/a! ?x))

== R46 R47 R50 channels
(claim (:t/go {:a text}) :app.t/go) (claim (:t/a text) :app.t/a) (claim (:t/log* text) :app.t/log) (effect (_ :t/go! {:a ?a}) :name :app.t/one (assert (t:1 :t/log* ?a)))
--
(assert (:t/go! {:a "bang"})) 
--
(assert (:t/go {:a "in"} :in :channel))
--
(select (?t :t/log* ?a))
--
(claim (:t/z text :in :session) :app.t/z)
--
(effect (_ :t/go! {:a ?a}) :name :app.t/out (assert (:t/go {:a ?a} :in channel:outbox)))
--
(deduce (?t :t/go! {:a ?a}) (?t :t/a ?a))
--
(concept (?t :t/k! {:a ?a}) (?t :t/a ?a))
--
(deduce (?t :t/a ?a :in :channel) (?t :t/log* ?a))
--
(view/html (?t :t/v [:p {:onclick (:t/go {:a "x"} :in channel:outbox)} ?a]) (?t :t/a ?a))

== R49 a send with no subject, twice; and in one text
(claim (:t/go {:a text}) :app.t/go) (claim (:t/seen* entity) :app.t/seen) (effect (?e :t/go! {:a ?a}) :name :app.t/one (assert (t:1 :t/seen* ?e)))
--
(:t/go! {:a "x"})
--
(:t/go! {:a "x"})
--
(:t/go! {:a "y"})
--
(select (?t :t/seen* ?e))
--
(claim (:t/b text) :app.t/b) (effect (:t/go! {:a ?a}) :name :app.t/two (assert (t:2 :t/b ?a))) (:t/go! {:a "z"})
--
(select (?t :t/b ?e))

== R51 a layer bound from data
(claim (:t/a text) :app.t/a) (claim (:t/l* entity) :app.t/l) (assert (t:1 :t/l* session:x)) (assert (t:1 :t/l* channel:y)) (assert (t:1 :t/a "x" :in session:x))
--
(select (t:1 :t/l* ?l) (?t :t/a ?a :in ?l))
--
(claim (:t/go {:a text}) :app.t/go) (effect (_ :t/go! {:a ?a}) :name :app.t/one (t:1 :t/l* ?l) (assert (t:9 :t/a ?a :in ?l)))
--
(:t/go! {:a "sent"})
--
(select (?t :t/a ?a :in session:x))

== R54 two types of one identifier
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "x"))
--
(claim (:t/b natural) :app.t/a) (assert (t:1 :t/b 7))
--
(select (t:1 :t/a ?a))
--
(select (t:1 :t/b ?a))
--
(claim (:t/a natural) :app.t/a2)
--
(select (t:1 :t/a ?a))
--
(select (t:1 :t/a (text ?a)))

== R57 R59 R60 R61 effects
(claim (:t/go {:a text}) :app.t/go) (claim (:t/log* text) :app.t/log) (claim (:t/a text) :app.t/a)
--
(effect (_ :t/go! {:a ?a}) :name :app.t/one (assert (t:1 :t/log* ?a))) (effect (_ :t/go! {:a ?a}) :name :app.t/two (assert (t:2 :t/log* ?a)))
--
(:t/go! {:a "x"})
--
(select (?t :t/log* ?a))
--
(retract (effect :t/go! :name :app.t/one)) 
--
(:t/go! {:a "y"})
--
(select (?t :t/log* ?a))
--
(effect [(_ :t/go! {:a ?a}) (?t :t/a ?a)] :name :app.t/three (assert (t:3 :t/log* ?a)))
--
(retract (claim (:t/go {:a text}) :app.t/go))
--
(select (?r :dialog.rule/name ?n))
--
(select (?r :dialog.rule/trigger ?n))

== R63 a loop of effects
(claim (:t/n* natural) :app.t/n) (effect (?t :t/n* ?n) :name :app.t/up ({:of ?n :with 1} math/sum ?m) (assert (?t :t/n* ?m)))
--
(assert (t:1 :t/n* 1))
--
(select (?t :t/n* (count ?n)))

== R65 spreads
(claim (:t/a text) :app.t/a) (claim (:t/tag* text) :app.t/tag) (claim (:l/items* {position text}) :app.l.items) (assert (t:1 :t/a "x")) (assert (t:1 :t/tag* "r")) (assert (t:1 :t/tag* "s"))
--
(view/html (?t :t/v1 [:ul ... (distinct [:li ?g])]) (?t :t/a _) (?t :t/tag* ?g)) (select (?t :t/v1 ?h))
--
(view/html (?t :t/v2 [:ul ... {?g [:li ?g]}]) (?t :t/a _) (?t :t/tag* ?g)) (select (?t :t/v2 ?h))
--
(view/html (?t :t/v3 [:ul ... #{[:li ?g]}]) (?t :t/a _) (?t :t/tag* ?g)) (select (?t :t/v3 ?h))

== R69 R78 numbers
(claim (:t/d2 decimal:2) :app.t/d2) (claim (:t/d decimal) :app.t/d) (claim (:t/n number) :app.t/n) (claim (:t/f float) :app.t/f) (claim (:t/i integer) :app.t/i)
--
(claim (:t/f32 float:32) :app.t/f32)
--
(assert (t:1 :t/d2 1.25)) (assert (t:1 :t/d 0.1)) (assert (t:1 :t/n 4.369)) (assert (t:1 :t/i 3))
--
(assert (t:2 :t/d2 1.255))
--
(claim (:t/r decimal:2) :app.t/n) (select (t:1 :t/r ?x))
--
(select (t:1 :t/d ?x) ({:of ?x :with 0.2} math/sum ?y))
--
(select (t:1 :t/i ?x) ({:of ?x :by 7} math/quotient ?y))
--
(claim (:t/q decimal) :app.t/q) (deduce (?t :t/q ?y) (?t :t/i ?x) ({:of ?x :by 7} math/quotient ?y))
--
(select (?t :t/q ?y))
--
(claim (:t/s decimal:3) :app.t/s) (deduce (?t :t/s ?y) (?t :t/d2 ?x) ({:of ?x :with ?x} math/sum ?y)) (select (?t :t/s ?y))
--
(claim (:t/p decimal:2) :app.t/p) (deduce (?t :t/p ?y) (?t :t/d2 ?x) ({:of ?x :by ?x} math/product ?y))

== R71 absent, comment, optional payload
(claim (:t/a text) :app.t/a) (claim (:t/b text) :app.t/b) (assert (t:1 :t/a "x")) (assert (t:2 :t/a "y")) (assert (t:2 :t/b "B"))
--
(view/html (?t :t/v [:div [:h1 ?a] [:p [:b ?b]]]) (?t :t/a ?a) (?t :t/b (option ?b))) (select (?t :t/v ?h))
--
; said of it
(claim (:t/c text) :app.t/c)
--
(claim (:t/e text) :app.t/e :description "said")
--
(claim (:t/go {:a text :b (option text)}) :app.t/go) (:t/go! {:a "x"}) (:t/go! {:a "x" :b "y"})

== R67 by hash
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "x")) (concept (?t :t/k {:x ?a}) (?t :t/a ?a)) (deduce (?t :t/a2 ?a) (?t :t/k {:x ?a}))
--
(select (?r :dialog.rule/name ?n))
--
(retract (concept (?t :t/k {:x ?a}) (?t :t/a ?a)))
