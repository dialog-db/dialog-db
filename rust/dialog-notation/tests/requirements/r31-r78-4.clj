
== R50 a concept named with ! over a command that an effect hears
(claim (:t/go {:a text}) :app.t/go) (claim (:t/a text) :app.t/a) (claim (:t/log* text) :app.t/log) (effect (_ :t/go! {:a ?a}) :name :app.t/one (assert (t:1 :t/log* ?a)))
--
(:t/go! {:a "before"})
--
(select (?t :t/log* ?a))
--
(concept (?t :t/go! {:a ?a}) (?t :t/a ?a))
--
(:t/go! {:a "after"})
--
(assert (:t/go! {:a "after2"}))
--
(effect (_ :t/go! {:a ?a}) :name :app.t/two (assert (t:2 :t/log* ?a)))
--
(:t/go! {:a "after3"})
--
(assert (t:9 :t/a "a fact"))
--
(select (?t :t/log* ?a))

== R78 a chain of sums
(claim (:t/f float) :app.t/f) (assert (t:1 :t/f 10000000000000000.0)) (claim (:t/g float) :app.t/g) (claim (:t/i integer) :app.t/i) (assert (t:1 :t/i 10000000000000000))
--
(deduce (?t :t/g ?z) (?t :t/f ?x) ({:of ?x :with 1.0} math/sum ?y) ({:of ?y :subtract ?x} math/difference ?z))
--
(select (?t :t/g ?z))
--
(claim (:t/h integer) :app.t/h) (deduce (?t :t/h ?z) (?t :t/i ?x) ({:of ?x :with 1} math/sum ?y) ({:of ?y :subtract ?x} math/difference ?z))
--
(select (?t :t/h ?z))
