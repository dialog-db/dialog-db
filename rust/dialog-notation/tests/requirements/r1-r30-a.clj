
== R5/R7 a bare fact, query, all, rule, command, assert*, premised assert
(claim (:t/a text) :app.t/a)
(claim (:t/n natural) :app.t/n)
--
(t:1 :t/a "x")
--
(query (?t :t/q {:a ?a}) (?t :t/a ?a))
--
(assert (all (t:1 :t/a "x") (t:2 :t/a "y")))
--
(all (assert (t:1 :t/a "x")) (assert (t:2 :t/a "y")))
--
(rule (?t :t/n 1) (?t :t/a _))
--
(command (:t/go! {:a text}) :app.t/go)
--
(assert* [(t:1 :t/a "x")])
--
(assert (?t :t/n 1) (?t :t/a _))
== R7 the forms that stand
(claim (:t/a text) :app.t/a)
(claim (:t/b text) :app.t/b)
(claim (:t/c* text) :app.t/c)
(claim (:t/n natural) :app.t/n)
(claim (:t/go! {:a text}) :app.t/go :in :channel)
--
(claim (:t/go! {:a text}) :app.t/go)
--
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
(retract (t:1 :t/a "x"))
--
(select (?t :t/a ?b))
== R7 a primitive fact written by hand, a resolver
(claim (:t/a text) :app.t/a)
(assert (t:1 :t/a "x"))
--
(select (_ claim/one {:the :app.t/a :of ?t :is ?a}))
--
(concept (?t :t/rec {:a ?a}) (_ claim/one {:the :app.t/a :of ?t :is (text ?a)}))
(select (?t :t/rec {:a ?a}))
== R9 electors and aggregators in head and body and select
(claim (:t/s* natural) :app.t/s)
(assert (t:1 :t/s* 1)) (assert (t:1 :t/s* 2)) (assert (t:2 :t/s* 5))
--
(select (?t :t/s* (max ?s)))
(select (?t :t/s* (min ?s)))
--
(select (?t :t/s* (count ?s)))
--
(select (?t :t/s* (distinct ?s)))
--
(concept (?t :t/h {:x (max ?s)}) (?t :t/s* ?s))
(select (?t :t/h {:x ?x}))
--
(concept (?t :t/i {:x (min ?s)}) (?t :t/s* ?s))
(select (?t :t/i {:x ?x}))
--
(concept (?t :t/j {:x (count ?s)}) (?t :t/s* ?s))
(select (?t :t/j {:x ?x}))
--
(concept (?t :t/k {:x (distinct ?s)}) (?t :t/s* ?s))
(select (?t :t/k {:x ?x}))
--
(concept (?t :t/l {:x ?s}) (?t :t/s* (max ?s)))
(select (?t :t/l {:x ?x}))
--
(claim (:t/m natural) :app.t/m)
(deduce (?t :t/m (max ?s)) (?t :t/s* ?s))
(select (?t :t/m ?x))
--
(claim (:t/m2 natural) :app.t/m2)
(deduce (?t :t/m2 (count ?s)) (?t :t/s* ?s))
(select (?t :t/m2 ?x))
--
(concept (?t :t/o {:hi (max ?s) :lo (min ?s)}) (?t :t/s* ?s))
(select (?t :t/o {:hi ?x :lo ?y}))
== R10 several forms of one rule about syntax, in the order written
(claim (:t/s* natural) :app.t/s)
(deduce {:when #{(expand (app/two ?t))}
         :assert #{(syntax (assert (?t :t/s* 1))) (syntax (assert (?t :t/s* 2)))}
         :name :app/two})
(app/two t:1)
--
(select (?t :t/s* ?s))
== R11 no implicit winner, and its remedies
(claim (:t/s* natural) :app.t/s)
(assert (t:1 :t/s* 1)) (assert (t:1 :t/s* 2))
--
(concept (?t :t/r {:x ?s}) (?t :t/s* ?s))
--
(claim (:t/one natural) :app.t/one)
(deduce (?t :t/one ?s) (?t :t/s* ?s))
--
(select (?t :t/r {:x ?s}))
== R12 some fields given and others asked, a head term nothing binds
(claim (:t/a text) :app.t/a)
(claim (:t/st keyword) :app.t/st)
(assert (t:1 :t/a "x")) (assert (t:1 :t/st :todo))
(assert (t:2 :t/a "y")) (assert (t:2 :t/st :done))
(concept (?t :t/item {:status ?s :title ?a}) (?t :t/a ?a) (?t :t/st ?s))
(select (?t :t/item {:status :todo :title ?x}))
--
(concept (?t :t/bad {:status ?s :title ?a}) (?t :t/a ?a))
== R13 the spelling of formulas
(claim (:t/n natural) :app.t/n)
(claim (:t/a text) :app.t/a)
(claim (:t/b boolean) :app.t/b)
(assert (t:1 :t/n 3)) (assert (t:1 :t/a "(f 1)")) (assert (t:1 :t/b true))
--
(select (?t :t/n ?n) ({:of ?n :with 1} math/sum ?m))
--
(select (?t :t/n ?n) (?m = (+ ?n 1)))
--
(select (?t :t/n ?n) ((?n + 1) = ?m))
--
(select (?t :t/n ?n) ([?n 1] math/sum ?m))
--
(select (?t :t/n ?n) (?n + 1 ?m))
--
(select (?t :t/n ?n) (?n != 1))
--
(select (?t :t/n ?n) (?n <= 4) (?n = 3))
--
(select (?t :t/a ?s) ({:source ?s} syntax/read {:at ?i :syntax ?f}))
--
(select (?t :t/a ?s) ({:text ?s} syntax/read {:at ?i :tree ?f}))
--
(select (?t :t/b ?s) ({:value ?s} boolean/not ?f))
--
(select (?t :t/a ?s) ({:t ?s} entity/from ?e))
--
(select (?t :t/a ?s) ({:t ?s} entity/derive ?e))
--
(select (?t :t/a ?s) ({:member ?t :after "" :before ""} dialog/position ?e))
--
(select (?t :t/a ?s) ({:member ?t :after "" :before ""} position/derive ?e))
== R14 elect then narrow, across documents
(claim (:t/a text) :app.t/a)
(claim (:t/b text) :app.t/b)
(assert (t:1 :t/a "x")) (assert (t:1 :t/b "y"))
(concept (?t :t/r {:v ?a :from :a}) (?t :t/a ?a))
--
(concept (?t :t/r {:v ?a :from :b}) (?t :t/b ?a))
--
(select (?t :t/r {:v ?v :from ?f}))
--
(select (?t :t/r {:v ?v :from :a}))
--
(select (?t :t/r {:v ?v :from :b}))
--
(concept (?t :t/s* {:v ?a :from :a}) (?t :t/a ?a))
(concept (?t :t/s* {:v ?a :from :b}) (?t :t/b ?a))
(select (?t :t/s* {:v ?v :from ?f}))
== R15 R16 R17 views refused and accepted
(claim (:t/a text) :app.t/a)
(claim (:t/go! {:a natural}) :app.t/go)
(assert (t:1 :t/a "x"))
--
(view/html (?t :t/v* [:h1 ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v {:html [:h1 ?a]}) (?t :t/a ?a))
--
(view/html (?t :t/v [:script ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:on-click (:t/go! {:a 1})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/go! {:a "x"})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/gone! {:a 1})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/go! {:a .nope.nope})} ?a]) (?t :t/a ?a))
--
(view/html (?t :t/v [:h1 {:onclick (:t/go! {:a 1})} ?a]) (?t :t/a ?a))
(select (?t :t/v ?h))
== R18 two displays by two names
(claim (:t/a text) :app.t/a)
(assert (t:1 :t/a "x"))
(view/html (?t :todo.html/card [:h1 ?a]) (?t :t/a ?a))
(select (?t :todo.html/card ?h))
--
(view/tui (?t :todo.tui/card [:line ?a]) (?t :t/a ?a))
--
(concept (?t :todo.tui/card {:tui ?a}) (?t :t/a ?a))
(select (?t :todo.tui/card ?h))
== R22 a positional list as he wrote it
(claim (:list/items* {position entity}) :app.list.items)
--
({:member i:1 :after "" :before ""} dialog/position ?p)
--
(claim (:t/a text) :app.t/a)
(assert (i:1 :t/a "x")) (assert (l:1 :t/a "list"))
(claim (:t/put! {:item entity}) :app.t/put)
(effect (_ :t/put! {:item ?i}) :name :app.t/put ({:member ?i :after "" :before ""} dialog/position ?p) (assert (l:1 :list/items* {?p ?i})))
(:t/put! {:item i:1})
--
(select (?l :list/items* {?p ?i}))
--
(assert (l:1 :list/items* {"zz9" i:1}))
== R23 a collection shares a domain
(claim (:t/a text) :app.t/a)
(claim (:t/n natural) :app.t/n)
(claim (:t/d* {text text}) :app.t)
(assert (t:1 :t/a "x")) (assert (t:1 :t/n 3)) (assert (t:1 :t/d* {"k" "v"}))
--
(select (?t :t/d* {?k ?v}))
== R24 key and by on a repeat
(claim (:t/a text) :app.t/a)
(claim (:t/c* entity) :app.t/c)
(assert (t:1 :t/a "x")) (assert (t:0 :t/c* t:1))
(view/html (?t :t/item [:li ?a]) (?t :t/a ?a))
(view/html (?t :t/list [:ul ... ?v]) (?t :t/c* ?c) (?c :t/item ?v))
(select (?t :t/list ?h))
--
(view/html (?t :t/list2 [:ul ... {:key ?c} ?v]) (?t :t/c* ?c) (?c :t/item ?v))
--
(view/html (?t :t/list3 [:ul [:li {:key ?c} "x"]]) (?t :t/c* ?c))
== R25 R27 R28 layers
(claim (:t/a text) :app.t/a)
(claim (:t/b text) :app.t/b)
(select (?t :t/a ?a :in :session:draft))
--
(assert (t:1 :t/a "session" :in :session:draft))
--
(select (?t :t/a ?a :in :session:draft))
--
(select (?t :t/a ?a :in :active:draft))
--
(assert (t:1 :t/a "m" :in :memory:none))
--
(assert (t:1 :t/a "primary"))
--
(select (?t :t/a ?a))
--
(select (?t :t/a ?a :in _))
--
(select (?t :t/a ?a :in ?l))
--
(select (?t :t/a ?a :in (max ?l)))
--
(deduce (?t :t/b ?a :in ?l) (?t :t/a ?a :in ?l))
--
(deduce (?t :t/b ?a) (?t :t/a ?a :in ?l) (?l = :session:draft))
(select (?t :t/b ?a))
