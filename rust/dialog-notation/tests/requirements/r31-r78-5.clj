
== R9 nothing to count
(claim (:t/a text) :app.t/a) (claim (:t/s* natural) :app.t/s) (claim (:t/n natural) :app.t/n) (claim (:t/m natural) :app.t/m) (assert (t:1 :t/a "x")) (assert (t:2 :t/a "y")) (assert (t:1 :t/s* 1)) (assert (t:1 :t/s* 2)) (assert (t:3 :t/s* 7))
--
(deduce (?t :t/n (count ?s)) (?t :t/s* ?s))
--
(select (?t :t/n ?x))
--
(deduce (?t :t/m (count ?s)) (?t :t/a _) (?t :t/s* ?s))
--
(select (?t :t/m ?x))
--
(concept (?t :t/j {:x (count ?s)}) (?t :t/a _) (?t :t/s* ?s))
--
(select (?t :t/j {:x ?x}))
--
(concept (?t :t/k {:x (count ?s)}) (?t :t/s* _) (?t :t/s* ?s))
--
(select (?t :t/k {:x ?x}))

== R1 syntax/read
(claim (:t/a text) :app.t/a) (assert (t:1 :t/a "(f 1)"))
--
(select (?t :t/a ?s) ({:text ?s} syntax/read {:at ?i :tree ?f}))
--
(claim (:t/at natural) :app.t/at)
--
(deduce (?t :t/at ?i) (?t :t/a ?s) ({:text ?s} syntax/read {:at ?i :tree ?f}))
--
(select (?t :t/at ?i))
