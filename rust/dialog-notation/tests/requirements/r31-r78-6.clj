
== R51 a layer from data that this branch does not hold
(claim (:t/go {:a text}) :app.t/go) (claim (:t/l* entity) :app.t/l) (claim (:t/a* text) :app.t/a) (claim (:t/ok* text) :app.t/ok) (assert (t:1 :t/l* session:x))
--
(effect (_ :t/go! {:a ?a}) :name :app.t/one (t:1 :t/l* ?l) (assert (t:9 :t/a* ?a :in ?l))) (effect (_ :t/go! {:a ?a}) :name :app.t/two (assert (t:9 :t/ok* ?a)))
--
(:t/go! {:a "sent"})
--
(select (?t :t/ok* ?a))
--
(select (?t :t/a* ?a :in ?l))
--
(assert (t:1 :t/l* t:77)) (:t/go! {:a "no layer at all"})
--
(select (?t :t/ok* ?a))
