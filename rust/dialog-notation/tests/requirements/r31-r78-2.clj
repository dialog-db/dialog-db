
== R46 the long form of a send
(claim (:t/go {:a text}) :app.t/go) (claim (:t/log* text) :app.t/log) (effect (_ :t/go! {:a ?a}) :name :app.t/one (assert (t:1 :t/log* ?a)))
--
(assert (:t/go {:a "in"} :in :channel))
--
(assert (_ :t/go {:a "blank"} :in :channel))
--
(assert (:t/go {:a "outbox"} :in channel:outbox))
--
(assert (c:1 :t/go {:a "subject"} :in :channel))
--
(assert (:t/go {:a "memory"}))
--
(select (?t :t/log* ?a))
--
(effect (_ :t/go! {:a ?a}) :name :app.t/two (assert (c:2 :t/go {:a ?a} :in channel:outbox)))
--
(effect (:t/go {:a ?a} :in channel:outbox) :name :app.t/three (assert (t:3 :t/log* ?a)))
--
(:t/go! {:a "chain"})
--
(select (?t :t/log* ?a))

== R50 a concept named with !
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "x")) (concept (?t :t/k! {:a ?a}) (?t :t/a ?a))
--
(select (?t :t/k! ?r))
--
(select (?t :t/k ?r))
--
(select (?t :t/k! {:a ?r}))
--
(claim (:t/b* text) :app.t/b) (deduce (?t :t/b* ?r) (?t :t/k! {:a ?r}))
--
(select (?t :t/b* ?r))

== R50 a view and a claim named with !
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "x"))
--
(view/html (?t :t/v! [:p ?a]) (?t :t/a ?a))
--
(concept (?t :t/k*! {:a ?a}) (?t :t/a ?a))

== R63 a loop of effects
(claim (:t/n* natural) :app.t/n) (effect (?t :t/n* ?n) :name :app.t/up ({:of ?n :with 1} math/sum ?m) (assert (?t :t/n* ?m)))
--
(assert (t:1 :t/n* 1))
--
(select (?t :t/n* ?n))
--
(assert (t:1 :t/n* 5))
--
(select (?t :t/n* ?n))

== R63 the same, sent
(claim (:t/go {:n natural}) :app.t/go) (claim (:t/n* natural) :app.t/n) (effect (_ :t/go! {:n ?n}) :name :app.t/up ({:of ?n :with 1} math/sum ?m) (assert (t:1 :t/n* ?n)) (assert (:t/go! {:n ?m})))
--
(:t/go! {:n 1})
--
(select (?t :t/n* ?n))

== R39 a write through a claim of a dialog. name
(claim (:t/d any) :dialog.rule/source)
--
(assert (t:1 :t/d "x"))
--
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "x")) (deduce (?t :t/d ?a) (?t :t/a ?a))
--
(retract (_ :t/d _))

== R62 an effect on a pulled fact
@main
(claim (:t/a* text) :app.t/a) (claim (:t/b* text) :app.t/b) (claim (:t/go {:a text}) :app.t/go) (assert (t:1 :t/a* "from main"))
--
(:t/go! {:a "sent on main"})
--
@other
(claim (:t/a* text) :app.t/a) (claim (:t/b* text) :app.t/b) (claim (:t/go {:a text}) :app.t/go) (effect (?t :t/a* ?a) :name :app.t/one (assert (?t :t/b* ?a))) (effect (_ :t/go! {:a ?a}) :name :app.t/two (assert (t:2 :t/b* ?a)))
--
@pull
--
(assert (t:9 :t/a* "own"))
--
(select (?t :t/b* ?b))

== R42 unless and comparison, both orders
(claim (:t/n natural) :app.t/n) (claim (:t/i integer) :app.t/i) (claim (:t/o* natural) :app.t/o) (claim (:t/p* natural) :app.t/p) (assert (t:1 :t/n 1)) (assert (t:2 :t/n 2)) (assert (t:2 :t/i 2))
--
(deduce (?t :t/o* ?x) (unless (?t :t/i _)) (?x > 0) (?t :t/n ?x)) (deduce (?t :t/p* ?x) (?t :t/n ?x) (?x > 0) (unless (?t :t/i _)))
--
(select (?t :t/o* ?x))
--
(select (?t :t/p* ?x))

== R51 a channel bound from data
(claim (:t/go {:a text}) :app.t/go) (claim (:t/l* entity) :app.t/l) (claim (:t/a* text) :app.t/a) (assert (t:1 :t/l* :channel)) 
--
(assert (t:1 :t/l* channel:y)) (assert (t:1 :t/l* memory:))
--
(effect (_ :t/go! {:a ?a}) :name :app.t/one (t:1 :t/l* ?l) (assert (t:9 :t/a* ?a :in ?l)))
--
(:t/go! {:a "sent"})
--
(select (?t :t/a* ?a :in ?l))
