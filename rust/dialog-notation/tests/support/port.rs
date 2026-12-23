//! The port of `fixtures/core-form.clj` to rules about syntax: its
//! claims, its fifteen rules and the forms they are tried on. Shared by
//! the tests of the driver and of rules about syntax kept in a branch.

/// The claims of the relations the port of `fixtures/core-form.clj`
/// keeps the facts of a form under.
pub const PORT_CLAIMS: &str = r#"
(claim (:app.do/assert* any) :app.do.form/assert)
(claim (:app.do/retract* any) :app.do.form/retract)
(claim (:app.do/derive* any) :app.do.form/derive)
(claim (:app.do/writes* boolean) :app.do.form/writes)
(claim (:app.do/derives* boolean) :app.do.form/derives)
"#;

/// `app/do` of `fixtures/core-form.clj` in the new style: the facts of the form (each fact an effect asserts,
/// retracts and derives, written as an effect or under a key of its
/// kind), whether it writes and whether it derives, and one rule for
/// each core form that gathers them.
pub const PORT_DO: [(&str, &str); 11] = [
    (
        "app.do/assert",
        r#"(deduce (?f :app.do/assert* ?fact) :name :app.do/assert
  (?f :syntax/form `(app/do {:effect #{(assert ?fact) ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/retract",
        r#"(deduce (?f :app.do/retract* ?fact) :name :app.do/retract
  (?f :syntax/form `(app/do {:effect #{(retract ?fact) ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/derive",
        r#"(deduce (?f :app.do/derive* ?fact) :name :app.do/derive
  (?f :syntax/form `(app/do {:effect #{(derive ?fact) ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/assert-key",
        r#"(deduce (?f :app.do/assert* ?fact) :name :app.do/assert-key
  (?f :syntax/form `(app/do {:assert #{?fact ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/retract-key",
        r#"(deduce (?f :app.do/retract* ?fact) :name :app.do/retract-key
  (?f :syntax/form `(app/do {:retract #{?fact ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/deduce-key",
        r#"(deduce (?f :app.do/derive* ?fact) :name :app.do/deduce-key
  (?f :syntax/form `(app/do {:deduce #{?fact ... ?others} ... ?keys})))"#,
    ),
    (
        "app.do/writes-assert",
        r#"(deduce (?f :app.do/writes* true) :name :app.do/writes-assert
  (?f :app.do/assert* ?fact))"#,
    ),
    (
        "app.do/writes-retract",
        r#"(deduce (?f :app.do/writes* true) :name :app.do/writes-retract
  (?f :app.do/retract* ?fact))"#,
    ),
    (
        "app.do/derives",
        r#"(deduce (?f :app.do/derives* true) :name :app.do/derives
  (?f :app.do/derive* ?fact))"#,
    ),
    (
        "app.do/induce",
        r#"(deduce (?f :syntax/induction* `(induce {:when #{... ?premises} :assert ?asserts :retract ?retracts}))
  :name :app.do/induce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/writes* true)
  (?f :app.do/assert* (distinct ?asserts))
  (?f :app.do/retract* (distinct ?retracts)))"#,
    ),
    (
        "app.do/deduce",
        r#"(deduce (?f :syntax/deduction* `(deduce {:when #{... ?premises} :assert ?derives}))
  :name :app.do/deduce
  (?f :syntax/form `(app/do {:when #{... ?premises} ... ?keys}))
  (?f :app.do/derives* true)
  (?f :app.do/derive* (distinct ?derives)))"#,
    ),
];

/// The forms over `app/do` of `fixtures/core-form.clj` in the new
/// style: each is sugar for an `app/do`, so each concludes the one form
/// compiled in its place, by the fixture's own pattern and template.
/// `app/derive` leaves out the fixture's `(fact ?fact)`, a test of
/// today's expander that is no relation a rule reads.
pub const PORT_OVER: [(&str, &str); 4] = [
    (
        "app/assert-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/assert-each
  (?f :syntax/form `(app/assert-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/retract-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (retract ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/retract-each
  (?f :syntax/form `(app/retract-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/derive-each",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{... (derive ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/derive-each
  (?f :syntax/form `(app/derive-each #{... ?fact} ... {?key ?value} ... ?premise)))"#,
    ),
    (
        "app/derive",
        r#"(deduce (?f :syntax/expansion `(app/do {:effect #{(derive ?fact)} :when #{... ?premise} ... {?key ?value}}))
  :name :app/derive
  (?f :syntax/form `(app/derive ?fact ... {?key ?value} ... ?premise)))"#,
    ),
];

/// The fifteen rules of the port with their claims, the rules in the
/// order written or the opposite one.
pub fn port(reversed: bool) -> String {
    let mut rules: Vec<&str> = PORT_DO
        .iter()
        .chain(PORT_OVER.iter())
        .map(|(_, rule)| *rule)
        .collect();
    if reversed {
        rules.reverse();
    }
    format!("{PORT_CLAIMS}\n{}", rules.join("\n"))
}

/// Every form `tests/core_form.rs` writes, and more of each kind.
pub const PORT_FORMS: [(&str, &str); 14] = [
    (
        "assert-each with keyword pairs",
        r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")} :name :add :doc "an item, tagged new"
  (_ :item/add! {:name ?n})
  ({:name ?n} entity/from ?i))"#,
    ),
    (
        "assert-each",
        r#"(app/assert-each #{(?i :item/name ?n) (?i :item/tag* "new")}
  (_ :item/add! {:name ?n})
  ({:name ?n} entity/from ?i))"#,
    ),
    (
        "retract-each",
        r#"(app/retract-each #{(?i :item/tag* "new")} (_ :item/add! {:name ?n}) (?i :item/name ?n))"#,
    ),
    (
        "derive",
        r#"(app/derive (?i :item/fresh ?n)
  (?i :item/name ?n)
  (?i :item/tag* "new"))"#,
    ),
    (
        "derive-each",
        r#"(app/derive-each #{(?i :item/named ?n) (?i :item/known ?n)}
  (?i :item/name ?n))"#,
    ),
    (
        "do of effects",
        r#"(app/do {:effect #{(assert (?i :item/tag* ?b)) (retract (?i :item/tag* ?a))}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#,
    ),
    (
        "do of keys",
        r#"(app/do {:assert #{(?i :item/tag* ?b)} :retract #{(?i :item/tag* ?a)}
     :when #{(_ :item/retag! {:item ?i :from ?a :to ?b})}})"#,
    ),
    (
        "do that writes and derives",
        "(app/do {:effect #{(assert (?i :item/tag* ?n)) (derive (?i :item/named ?n))} :when #{(?i :item/name ?n)}})",
    ),
    (
        "do that derives alone",
        "(app/do {:effect #{(derive (?i :item/named ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/name ?n)}})",
    ),
    (
        "do with no when",
        r#"(app/do {:effect #{(assert (item:1 :item/name "milk"))}})"#,
    ),
    (
        "do of effects that retracts and derives",
        "(app/do {:effect #{(retract (?i :item/tag* ?n)) (derive (?i :item/known ?n))} :when #{(?i :item/fresh ?n)}})",
    ),
    (
        "do of keys that asserts and derives",
        "(app/do {:assert #{(?i :item/tag* ?n)} :deduce #{(?i :item/named ?n)} :when #{(?i :item/name ?n)}})",
    ),
    (
        "do of keys that retracts and derives",
        "(app/do {:retract #{(?i :item/tag* ?n)} :deduce #{(?i :item/known ?n)} :when #{(?i :item/fresh ?n)}})",
    ),
    (
        "assert-each of one fact with keyword pairs",
        r#"(app/assert-each #{(?i :item/name ?n)} :name :add :doc "an item" (_ :item/add! {:name ?n}) ({:name ?n} entity/from ?i))"#,
    ),
];
