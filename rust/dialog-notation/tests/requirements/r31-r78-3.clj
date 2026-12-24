
== R78 exact arithmetic, what the notation can write
(claim (:t/f float) :app.t/f) (assert (t:1 :t/f 0.1)) (claim (:t/g float) :app.t/g) (deduce (?t :t/g ?y) (?t :t/f ?x) ({:of ?x :with 0.2} math/sum ?y))
--
(select (?t :t/g ?y))
--
(select (?t :t/g 0.3))

== R50 the facts a concept named with ! is read beside
(claim (:t/a text) :app.t/a) (claim (:t/log* text) :app.t/log) (assert (t:1 :t/a "x")) (concept (?t :t/k! {:a ?a}) (?t :t/a ?a))
--
(effect (?t :t/k! {:a ?a}) :name :app.t/one (assert (?t :t/log* ?a)))
--
(assert (t:2 :t/a "y"))
--
(select (?t :t/log* ?a))
--
(select (?t :t/k! {:a ?a} :in :memory))
--
(assert (t:3 :t/k! {:a "z"}))
