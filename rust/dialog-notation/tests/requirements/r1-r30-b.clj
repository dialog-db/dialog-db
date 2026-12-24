
== R7 the forms that stand
(claim (:t/a text) :app.t/a)
(claim (:t/b text) :app.t/b)
(claim (:t/c* text) :app.t/c)
(claim (:t/n natural) :app.t/n)
(claim (:t/go {:a text}) :app.t/go)
(assert (t:1 :t/a "x"))
(deduce (?t :t/b ?a) (?t :t/a ?a))
(deduce* [(?t :t/c* ?a) (?t :t/c* "other")] (?t :t/a ?a))
(concept (?t :t/rec {:a ?a}) (?t :t/a ?a))
(view/html (?t :t/page [:h1 ?a]) (?t :t/a ?a))
(deduce {:when #{(?t :t/a ?a)} :assert #{(?t :t/n 1)}})
(effect (_ :t/go! {:a ?a}) :name :app.t/went (assert (t:9 :t/a ?a)))
(select (?t :t/b ?b))
(select (?t :t/c* ?b))
(select (?t :t/rec {:a ?b}))
(select (?t :t/page ?b))
(select (?t :t/n ?b))
--
(:t/go! {:a "sent"})
--
(select (?t :t/a ?b))
--
(retract (t:1 :t/a "x"))
--
(select (?t :t/a ?b))
--
(induce {:on :app.t/go :name :app.t/two :when #{(_ :t/go! {:a ?a})} :assert #{(t:8 :t/a ?a)}})
--
(:t/go! {:a "again"})
--
(select (?t :t/a ?b))
== R9 count and distinct in a concept's head, as in a deduce's
(claim (:t/s* natural) :app.t/s)
(claim (:t/a text) :app.t/a)
(assert (t:1 :t/a "x"))
(assert (t:1 :t/s* 1)) (assert (t:1 :t/s* 2)) (assert (t:2 :t/s* 5))
--
(concept (?t :t/j {:x (count ?s)}) (?t :t/s* _) (?t :t/s* ?s))
(select (?t :t/j {:x ?x}))
--
(concept (?t :t/k {:x (distinct ?s)}) (?t :t/a _) (?t :t/s* ?s))
(select (?t :t/k {:x ?x}))
--
(claim (:t/m2* natural) :app.t/m2)
(deduce (?t :t/m2* (distinct ?s)) (?t :t/s* ?s))
--
(claim (:t/m natural) :app.t/m)
(deduce (?t :t/m ?s) (?t :t/s* (max ?s)))
(select (?t :t/m ?x))
--
(concept (?t :t/p (max ?s)) (?t :t/s* ?s))
--
(select (?t :t/p ?x))
--
(claim (:t/q natural) :app.t/q)
(deduce (?t :t/q (min ?s)) (?t :t/s* ?s))
--
(concept (?t :t/w {:x ?n}) (?t :t/s* (count ?n)))
(select (?t :t/w {:x ?x}))
--
(claim (:t/u natural) :app.t/u)
(deduce (?t :t/u ?n) (?t :t/s* (count ?n)))
(select (?t :t/u ?x))
== R9 an elector and an aggregator in an effect
(claim (:t/s* natural) :app.t/s)
(claim (:t/m natural) :app.t/m)
(claim (:t/go {:a entity}) :app.t/go)
(assert (t:1 :t/s* 1)) (assert (t:1 :t/s* 2))
(effect (_ :t/go! {:a ?t}) :name :app.t/one (?t :t/s* (max ?s)) (assert (?t :t/m ?s)))
(:t/go! {:a t:1})
--
(select (?t :t/m ?x))
--
(effect (_ :t/go! {:a ?t}) :name :app.t/one (?t :t/s* (count ?s)) (assert (t:7 :t/m ?s)))
(:t/go! {:a t:1})
--
(select (?t :t/m ?x))
== R11 remedies
(claim (:t/s* natural) :app.t/s)
(assert (t:1 :t/s* 1)) (assert (t:1 :t/s* 2))
(concept (?t :t/r {:x ?s}) (?t :t/s* (max ?s)))
(concept (?t :t/q {:x (max ?s)}) (?t :t/s* ?s))
(concept (?t :t/z* {:x ?s}) (?t :t/s* ?s))
(select (?t :t/r {:x ?s}))
(select (?t :t/q {:x ?s}))
(select (?t :t/z* {:x ?s}))
== R16 R17 views
(claim (:t/a text) :app.t/a)
(claim (:t/go {:a natural}) :app.t/go)
(assert (t:1 :t/a "x"))
--
(view/html (?t :t/v [:script ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/go! {:a "x"})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/go! {:a ?a})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/go! {:b 1})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/go! {:a .target.value})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/w [:h1 {:onclick (:t/go! {:a 1})} ?a]) (?t :t/a ?a))
(select (?t :t/w ?h))
== R21 a view in a view, six deep, and a tree that holds itself
(claim (:t/a text) :app.t/a)
(claim (:t/c* entity) :app.t/c)
(assert (t:1 :t/a "1")) (assert (t:2 :t/a "2")) (assert (t:3 :t/a "3")) (assert (t:4 :t/a "4")) (assert (t:5 :t/a "5")) (assert (t:6 :t/a "6"))
(assert (t:1 :t/c* t:2)) (assert (t:2 :t/c* t:3)) (assert (t:3 :t/c* t:4)) (assert (t:4 :t/c* t:5)) (assert (t:5 :t/c* t:6))
(view/html (?t :t/v0 [:li ?a]) (?t :t/a ?a))
(view/html (?t :t/v1 [:ul ?a ... #{?v}]) (?t :t/a ?a) (?t :t/c* ?c) (?c :t/v0 {:html ?v}))
(view/html (?t :t/v2 [:ul ?a ... #{?v}]) (?t :t/a ?a) (?t :t/c* ?c) (?c :t/v1 {:html ?v}))
(view/html (?t :t/v3 [:ul ?a ... #{?v}]) (?t :t/a ?a) (?t :t/c* ?c) (?c :t/v2 {:html ?v}))
(view/html (?t :t/v4 [:ul ?a ... #{?v}]) (?t :t/a ?a) (?t :t/c* ?c) (?c :t/v3 {:html ?v}))
(view/html (?t :t/v5 [:ul ?a ... #{?v}]) (?t :t/a ?a) (?t :t/c* ?c) (?c :t/v4 {:html ?v}))
(select (t:1 :t/v5 ?h))
--
(view/html (?t :t/tree [:ul ?a ... #{?v}]) (?t :t/a ?a) (?t :t/c* ?c) (?c :t/tree {:html ?v}))
--
(select (t:1 :t/tree ?h))
== R22 positional, written by an effect
(claim (:list/items* {position entity}) :app.list.items)
(claim (:t/put {:item entity}) :app.t/put)
(effect (_ :t/put! {:item ?i}) :name :app.t/put ({:member ?i :after "" :before ""} dialog/position ?p) (assert (l:1 :list/items* {?p ?i})))
(:t/put! {:item i:1})
--
(select (?l :list/items* {?p ?i}))
== R24 a set of rows, and `key` on a row
(claim (:t/a text) :app.t/a)
(claim (:t/c* entity) :app.t/c)
(assert (t:1 :t/a "x")) (assert (t:0 :t/a "l")) (assert (t:0 :t/c* t:1))
(view/html (?t :t/list [:ul ... #{[:li ?a]}]) (?t :t/a _) (?t :t/c* ?c) (?c :t/a ?a))
(select (t:0 :t/list ?h))
--
(view/html (?t :t/list3 [:ul ... #{[:li {:key ?c} ?a]}]) (?t :t/a _) (?t :t/c* ?c) (?c :t/a ?a))
(select (t:0 :t/list3 ?h))
== R2 what a peer wrote does not fit: a text under a natural claim, a rule of another type
(claim (:t/n natural) :app.t/n)
(assert (t:1 :t/n 1))
@other
(claim (:t/n text) :app.t/n)
(assert (t:1 :t/n "one")) (assert (t:2 :t/n "two"))
@main
@pull
(select (?t :t/n ?n))
--
(claim (:t/raw* any) :app.t/n)
(select (?t :t/raw* ?n))
== R26 both replicas agree in either order
(claim (:t/a text) :app.t/a)
(assert (t:1 :t/a "main"))
@other
(claim (:t/a text) :app.t/a)
(assert (t:1 :t/a "other"))
@pull
(select (?t :t/a ?a))
@main
@pull
(select (?t :t/a ?a))
