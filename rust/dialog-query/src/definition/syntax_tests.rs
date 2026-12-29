//! Definitions about syntax: patterns that hold a set or `...` anywhere, the
//! entity a definition is stored under, and what a branch stores of one.

use super::named::{spelled, version};
use super::syntax::{SyntaxRule, SyntaxRuleError, operator_entity};
use super::tests::value;
use super::*;
use crate::corpus::Composite;

/// A rule whose premise reads a form by `pattern` and that concludes
/// `expansion`.
fn rule(pattern: &str, expansion: &str) -> Value {
    value(&format!(
        "(deduce {{:when #{{(_ dialog/claim-one {{:the :dialog.syntax/form :of ?f :is {pattern}}})}}
                  :assert #{{(_ dialog/claim-many {{:the :dialog.syntax/expansion :of ?f
                                             :is {expansion}}})}}}})"
    ))
}

fn read(value: &Value) -> Definition {
    Definition::read(value).unwrap_or_else(|error| panic!("{error}: {value:?}"))
}

fn stored(value: &Value) -> SyntaxRule {
    SyntaxRule::new(&read(value)).expect("a rule about syntax")
}

fn refused(value: &Value) -> SyntaxRuleError {
    SyntaxRule::new(&read(value)).expect_err("no rule a branch stores")
}

/// Every shape a rule about syntax writes is read and written back.
#[dialog_common::test]
fn it_reads_and_writes_what_stands_in_a_form() {
    for (pattern, expansion) in [
        (
            "`(app/greet ?who ?text)",
            "`(assert (?who :app/greeting ?text))",
        ),
        ("`(app/greet ... ?all)", "`(deduce {:when #{(... ?all)}})"),
        (
            "`(app/do {:effect #{(assert ?a) (... (retract ?b)) (... ?rest)}})",
            "`(induce {:assert #{?a} :retract #{(... ?b)} :when #{(... ?rest)}})",
        ),
        (
            "`(app/all ?head ... [?id ?n] ?last)",
            "`(x/y ... (z/w ?id ?n) ?head ?last)",
        ),
        ("`(app/e #{})", "`(x/y ?new ?new)"),
        ("`(app/e #{(... _) (x ?a)} [?a ... ?b ?c])", "`(x ... 1 ?a)"),
    ] {
        let written = rule(pattern, expansion);
        assert_eq!(read(&written).write().as_ref(), Ok(&written), "{pattern}");
    }
}

/// A rule that reads by `when` and concludes what a premise can read.
fn reads(when: &str) -> Value {
    value(&format!(
        "(deduce {{:when #{{{when}}}
                  :assert #{{(_ dialog/claim-many {{:the :a/b :of _ :is `(y ?0 ?1)}})}}}})"
    ))
}

/// A map whose key is not named: an entry of a form for each, and the entries
/// that are left, a map of its own under `...`.
#[dialog_common::test]
fn it_reads_and_writes_an_entry_whose_key_is_a_variable() {
    for form in [
        "`(app/each {?0 ?1})",
        "`(app/each {:when ?2 ?0 ?1})",
        "`(app/each {:when ?2 ... {?0 ?1}})",
        "`(app/each {?0 (x ?1)})",
    ] {
        let written = rule(form, "`(y ?0 ?1)");
        assert_eq!(read(&written).write().as_ref(), Ok(&written), "{form}");
        let canonical = read(&written).canonical().expect("a canonical value");
        assert_eq!(read(&canonical).canonical().as_ref(), Ok(&canonical));
        for (first, second) in [("b", "a"), ("key", "value"), ("1", "0")] {
            let named = |text: &str| {
                text.replace("?0", "?_0")
                    .replace("?1", &format!("?{second}"))
                    .replace("?_0", &format!("?{first}"))
            };
            assert_eq!(
                read(&rule(&named(form), &named("`(y ?0 ?1)")))
                    .canonical()
                    .as_ref(),
                Ok(&canonical),
                "{form} with {first} and {second}"
            );
        }
        // Which of the two is the key is part of what the rule says.
        assert_ne!(
            read(&rule(form, "`(y ?1 ?0)")).canonical().as_ref(),
            Ok(&canonical),
            "{form}"
        );
    }
}

/// Outside a quasiquote a record's keys are its inputs, which are named, and
/// one map has one key that is not.
#[dialog_common::test]
fn it_refuses_a_key_that_is_a_variable_where_none_can_stand() {
    let found = Definition::read(&rule("{?0 ?1}", "`(y ?0 ?1)"));
    assert!(
        matches!(
            found,
            Err(ReadError::Expected {
                expected: Part::Key,
                ..
            })
        ),
        "{found:?}"
    );
    let found = Definition::read(&rule("`(app/x {?0 ?1 ?2 ?3})", "`(y ?0 ?1)"));
    assert!(matches!(found, Err(ReadError::Twice { .. })), "{found:?}");
}

/// What a form is, asked of a variable, and values gathered in a premise.
#[dialog_common::test]
fn it_reads_and_writes_premises_that_ask_a_kind_and_that_gather() {
    let from = "(?0 dialog/claim-one {:the :a/of :of _ :is ?1})";
    for when in [
        "(keyword ?0) (list ?1)",
        "(map ?0) (unless (set ?1))",
        "(?0 dialog/claim-many {:the :a/tag :of ?1 :is (distinct ?2)})",
        "(?0 dialog/claim-many {:the :a/tag :of ?1 :is (count ?2)})",
    ] {
        let written = reads(&format!("{from} {when}"));
        let found = read(&written);
        assert_eq!(found.write().as_ref(), Ok(&written), "{when}");
        let canonical = found.canonical().expect("a canonical value");
        assert_eq!(read(&canonical).canonical().as_ref(), Ok(&canonical));
        let other = format!("{from} {when}").replace("?2", "?z");
        assert_eq!(read(&reads(&other)).canonical().as_ref(), Ok(&canonical));
    }
}

/// A premise that asks what no kind is, asks a kind of a constant, or gathers
/// by what is no fold of a premise is refused where it stands.
#[dialog_common::test]
fn it_refuses_a_premise_that_asks_or_gathers_what_nothing_does() {
    for (premise, part) in [
        ("(tensor ?0)", Part::Premise),
        ("(keyword 1)", Part::Premise),
        (
            "(?0 dialog/claim-many {:the :a/tag :of ?1 :is (median ?2)})",
            Part::Shape,
        ),
        (
            "(?0 dialog/claim-many {:the :a/tag :of ?1 :is (count 1)})",
            Part::Fold,
        ),
        (
            "(?0 dialog/claim-many {:the :a/tag :of ?1 :is (list ?2 by ?0)})",
            Part::Premise,
        ),
    ] {
        let found = Definition::read(&reads(premise));
        assert!(
            matches!(&found, Err(ReadError::Expected { expected, .. }) if *expected == part),
            "{premise}: {found:?}"
        );
    }
}

/// The set that a fact of several relations is, concluded as it stands.
#[dialog_common::test]
fn it_reads_and_writes_an_expansion_that_is_a_set_of_facts() {
    for facts in [
        "`#{(?t :todo/done true) (?t :todo/rank 1)}",
        "`#{(todo:1 :todo/done true) (todo:1 :todo/rank 1)}",
    ] {
        let written = rule("`(app/one ?t)", facts);
        assert_eq!(read(&written).write().as_ref(), Ok(&written), "{facts}");
        let canonical = read(&written).canonical().expect("a canonical value");
        assert_eq!(read(&canonical).canonical().as_ref(), Ok(&canonical));
        let other = rule("`(app/one ?who)", &facts.replace("?t", "?who"));
        assert_eq!(read(&other).canonical().as_ref(), Ok(&canonical));
        assert_eq!(stored(&written).entity(), stored(&other).entity());
    }
}

/// `...` with nothing after it, or another `...`, is nothing. A set stands
/// under a quasiquote alone.
#[dialog_common::test]
fn it_refuses_a_spread_of_nothing_and_a_set_outside_a_quote() {
    for pattern in ["`(app/x ?a ...)", "`(app/x ... ... ?a)", "`(app/x (b ...))"] {
        assert!(
            matches!(
                Definition::read(&rule(pattern, "true")),
                Err(ReadError::Expected {
                    expected: Part::Rest,
                    ..
                })
            ),
            "{pattern}"
        );
    }
    assert!(matches!(
        Definition::read(&rule("#{?a}", "true")),
        Err(ReadError::Unsaid {
            what: "a pattern of a set",
            ..
        })
    ));
}

/// A list in a set that is a spread alone would read back as the spread.
#[dialog_common::test]
fn it_writes_no_list_a_set_would_read_as_a_spread() {
    let all = Term::Variable {
        name: "all".into(),
        kind: None,
    };
    let list = Shape::List(Items {
        first: Vec::new(),
        rest: Some(all),
    });
    let form = Shape::List(Items {
        first: vec![
            Shape::Term(Term::Constant(value("app/x"))),
            Shape::Set(vec![list]),
        ],
        rest: None,
    });
    let mut definition = read(&rule("`(app/x ?all)", "true"));
    if let Definition::Deduce(rule) = &mut definition
        && let Member::Holds(Premise::Fact(fact)) = &mut rule.when[0]
    {
        fact.is = form;
    }
    assert!(matches!(
        definition.write(),
        Err(WriteError::Unwritable {
            expected: Part::Shape,
            ..
        })
    ));
}

/// One rule under every naming of its variables is one value, where they
/// stand in a set and only the members they share tell them apart.
#[dialog_common::test]
fn it_numbers_variables_in_a_set_whatever_they_are_called() {
    let names = ["a", "b", "c", "d"];
    let orders: Vec<[&str; 4]> = permutations(names);
    for (pattern, expansion) in [
        // Members alike but for their variables, in a chain and in two pairs.
        (
            "`(app/x #{(p ?0 ?1) (p ?1 ?2) (p ?2 ?3)})",
            "`(y ?0 ?1 ?2 ?3)",
        ),
        (
            "`(app/x #{(p ?0 ?1) (p ?1 ?0) (p ?2 ?3) (p ?3 ?2)})",
            "`(y #{?0 ?1 ?2 ?3})",
        ),
        // The same places in all, and other members: a ring of four.
        (
            "`(app/x #{(p ?0 ?1) (p ?1 ?2) (p ?2 ?3) (p ?3 ?0)})",
            "`(y #{?0 ?1 ?2 ?3})",
        ),
        (
            "`(app/x #{(p ?0 ?0) (p ?1 ?1)} ?2 ?3)",
            "`(y ?0 ?1 #{?2 ?3})",
        ),
    ] {
        let mut found = Vec::new();
        for order in &orders {
            let name = |text: &str| {
                (0..4).fold(text.to_string(), |text, at| {
                    text.replace(&format!("?{at}"), &format!("?{}", order[at]))
                })
            };
            let canonical = read(&rule(&name(pattern), &name(expansion))).canonical();
            found.push(canonical.expect("a canonical value"));
        }
        assert!(found.windows(2).all(|pair| pair[0] == pair[1]), "{pattern}");
        assert_eq!(read(&found[0]).canonical().as_ref(), Ok(&found[0]));
    }
}

/// Two rules whose variables stand in the same places, paired otherwise, are
/// two.
#[dialog_common::test]
fn it_tells_apart_sets_that_pair_their_variables_otherwise() {
    let of = |pattern| read(&rule(pattern, "`(y #{?0 ?1 ?2 ?3})")).canonical();
    assert_ne!(
        of("`(app/x #{(p ?0 ?1) (p ?1 ?0) (p ?2 ?3) (p ?3 ?2)})"),
        of("`(app/x #{(p ?0 ?1) (p ?1 ?2) (p ?2 ?3) (p ?3 ?0)})"),
    );
}

/// Members of sets inside sets, and of the two sides of an `=`.
#[dialog_common::test]
fn it_numbers_what_stands_in_sets_inside_sets() {
    let with = |when: &str| {
        read(&value(&format!(
            "(deduce {{:when #{{{when}}}
                      :assert #{{(_ dialog/claim-many {{:the :a/b :of _ :is `(y #{{?0 ?1 ?2 ?3}})}})}}}})"
        )))
    };
    for when in [
        "(_ dialog/claim-one {:the :a/c :of _ :is `(x #{#{?0 (q ?1)} #{?2 (q ?3)}} #{(r ?0) (r ?3)})})",
        "(`(x #{?0 ?1} ?2) dialog/= `(x #{?2 ?3} ?0))",
        "(unless (`(x #{?0 (p ?1)}) dialog/= `(x #{?2 (p ?3)})))",
    ] {
        let mut found = Vec::new();
        for order in permutations(["a", "b", "c", "d"]) {
            let named = (0..4).fold(when.to_string(), |text, at| {
                text.replace(&format!("?{at}"), &format!("?{}", order[at]))
            });
            let mut rule = with(&named);
            if let (Definition::Deduce(rule), Definition::Deduce(all)) =
                (&mut rule, read(&rule_of_all(order)))
            {
                rule.assert = all.assert;
            }
            found.push(rule.canonical().expect("a canonical value"));
        }
        assert!(found.windows(2).all(|pair| pair[0] == pair[1]), "{when}");
        assert_eq!(
            read(&found[0]).canonical().as_ref(),
            Ok(&found[0]),
            "{when}"
        );
    }
}

/// A variable that is named once is `_`, but in a set it is what tells its
/// member from another: a set of any two is not a set of any one.
#[dialog_common::test]
fn it_keeps_the_names_of_a_set_where_they_stand_once() {
    let of = |pattern| read(&rule(pattern, "`(y)")).canonical().expect("a value");
    let two = of("`(app/x #{?a (p ?b)} #{?c ?d})");
    assert_eq!(two, of("`(app/x #{(p ?1) ?0} #{?3 ?2})"));
    assert_ne!(two, of("`(app/x #{?a (p ?b)} #{?c})"));
    assert_eq!(read(&two).canonical().as_ref(), Ok(&two));
}

/// A premise that reads a set, or that gathers, is said once, whatever order
/// its members are written in and whatever becomes `_` beside them.
#[dialog_common::test]
fn it_says_once_a_premise_with_a_set_and_one_that_gathers() {
    let form = "(_ dialog/claim-one {:the :a/c :of ?e :is `(x #{?0 (p ?1)})})";
    let turned = "(_ dialog/claim-one {:the :a/c :of ?e :is `(x #{(p ?1) ?0})})";
    let gathers = "(_ dialog/claim-many {:the :a/d :of ?f :is (distinct ?all)})";
    let all = "(_ dialog/claim-one {:the :a/e :of ?all :is ?g})";
    let of = |premises: &[&str]| {
        read(&reads(&premises.join(" ")))
            .canonical()
            .expect("a canonical value")
    };
    let once = of(&[form, gathers, all]);
    assert_eq!(once, of(&[turned, gathers, all]));
    let again = "(_ dialog/claim-one {:the :a/e :of ?all :is ?h})";
    assert_eq!(once, of(&[form, gathers, all, again]));
    let other = "(_ dialog/claim-many {:the :a/d :of ?f :is (count ?all)})";
    assert_ne!(once, of(&[form, other, all]));
    assert_eq!(read(&once).canonical().as_ref(), Ok(&once));
}

/// A rule that concludes the set of the variables `names`.
fn rule_of_all(names: [&str; 4]) -> Value {
    let [a, b, c, d] = names;
    value(&format!(
        "(deduce {{:when #{{}}
                  :assert #{{(_ dialog/claim-many {{:the :a/b :of _ :is `(y #{{?{a} ?{b} ?{c} ?{d}}})}})}}}})"
    ))
}

fn permutations(names: [&str; 4]) -> Vec<[&str; 4]> {
    let mut found = Vec::new();
    for a in 0..4 {
        for b in 0..4 {
            for c in 0..4 {
                for d in 0..4 {
                    let order = [a, b, c, d];
                    if (0..4).all(|at| order.contains(&at)) {
                        found.push(order.map(|at| names[at]));
                    }
                }
            }
        }
    }
    found
}

/// Versions sort as bytes, each spelling is read back, and nothing else is
/// one.
#[dialog_common::test]
fn it_spells_versions_in_their_order() {
    assert_eq!(
        [1, 9, 10, 34, 35, 69, 70].map(spelled),
        ["1", "9", "a", "y", "z0", "zy", "zz0"]
    );
    for at in 0..300 {
        assert_eq!(version(&spelled(at)), Some(at));
        assert!(spelled(at) < spelled(at + 1));
        assert!(!spelled(at + 1).starts_with(&spelled(at)));
    }
    for unread in ["", "z", "10", "A", "zz", "1z", "é"] {
        assert_eq!(version(unread), None, "{unread}");
    }
}

/// The entity says the kind and the version, and names the value with the
/// version in it. What stands under another entity, says another version, or
/// is written another way is refused.
#[dialog_common::test]
fn it_names_a_definition_and_reads_only_what_its_entity_names() {
    let greet = read(&rule(
        "`(app/greet ?who)",
        "`(assert (?who :app/greeted true))",
    ));
    let named = greet.named().expect("a name");
    let entity = named.entity();
    assert!(entity.as_str().starts_with("deduce:1:"), "{entity}");
    assert!(names_definition(entity));
    assert_eq!(
        NamedDefinition::read(entity, named.value()).as_ref(),
        Ok(&named)
    );

    let other = read(&rule(
        "`(app/greet ?who ?x)",
        "`(assert (?who :app/greeted ?x))",
    ));
    let other = other.named().expect("a name");
    assert!(matches!(
        NamedDefinition::read(entity, other.value()),
        Err(NamedError::Forged { .. })
    ));
    assert_eq!(
        NamedDefinition::read(entity, &greet.canonical().expect("a value")),
        Err(NamedError::Unversioned)
    );

    // The same rule with its author's names, under the entity of that value.
    let under = |value: &Value, spelled: &str| {
        let reference = value.reference();
        let reference = base58::ToBase58::to_base58(reference.as_bytes().as_slice());
        format!("deduce:{spelled}:{reference}")
            .parse()
            .expect("an entity")
    };
    let versioned = |spelled: &str, rule: &Value| {
        let Value::Composite(form) = rule else {
            panic!("a form")
        };
        let parts: Vec<Value> = form.items().collect();
        let Value::Composite(body) = &parts[1] else {
            panic!("a struct")
        };
        let stamp = (
            Value::String("version".into()),
            Value::String(spelled.into()),
        );
        let body = Composite::map(body.entries().chain([stamp])).expect("a map");
        let form = [parts[0].clone(), Value::Composite(body)];
        Value::Composite(Composite::list(form).expect("a list"))
    };
    let written = versioned(
        "1",
        &rule("`(app/greet ?who)", "`(assert (?who :app/greeted true))"),
    );
    // As a rule about syntax it is refused, and as any other it is a rule of
    // its own, under its own entity.
    let own = under(&written, "1");
    assert_eq!(
        NamedDefinition::read_canonical(&own, &written),
        Err(NamedError::Uncanonical)
    );
    let second = NamedDefinition::read(&own, &written).expect("a rule");
    assert_eq!(second.entity(), &own);
    assert_ne!(second.entity(), entity);
    assert_eq!(second.definition().named().as_ref(), Ok(&named));
    // One of a newer version is told as that, and only where it is what its
    // entity names.
    let newer = versioned(
        "2",
        &value("(deduce {:when #{(some new thing)} :assert #{}})"),
    );
    assert_eq!(
        NamedDefinition::read(&under(&newer, "2"), &newer),
        Err(NamedError::Newer { version: 2 })
    );
    assert!(matches!(
        NamedDefinition::read(&under(&newer, "1"), &newer),
        Err(NamedError::Forged { .. })
    ));
}

/// What a rule is found by is worked out of its value.
#[dialog_common::test]
fn it_indexes_a_rule_by_its_operators_and_its_relations() {
    let written = value(
        "(deduce
           {:when   #{(_ dialog/claim-one {:the :dialog.syntax/form :of ?f :is `(app/do ?x ?y)})
                      (unless (_ dialog/claim-one {:the :dialog.syntax/form :of ?f :is `(app/not ?y)}))
                      (_ dialog/claim-many {:the :app.do/effect :of ?f :is ?x})}
            :assert #{(_ dialog/claim-many {:the :app.do/assert :of ?f :is ?x})
                      (_ dialog/claim-many {:the :dialog.syntax/warning :of ?f :is \"why\"})}})",
    );
    let rule = stored(&written);
    let on = |name: &str| Value::Entity(name.parse().expect("an entity"));
    let facts: Vec<(String, Value)> = rule
        .facts()
        .into_iter()
        .map(|(the, is)| (the.to_string(), is))
        .collect();
    assert_eq!(
        facts,
        [
            ("dialog.rule/source".to_string(), rule.value().clone()),
            ("dialog.rule/operator".to_string(), on("operator:app/do")),
            ("dialog.rule/derives".to_string(), on("on:app.do/assert")),
            ("dialog.rule/reads".to_string(), on("on:app.do/effect")),
        ]
    );
    assert_eq!(
        operator_entity("app/é x").map(|entity| entity.to_string()),
        Some("operator:app/%c3%a9%20x".to_string())
    );
    assert_eq!(SyntaxRule::read(rule.entity(), rule.value()), Ok(rule));
}

/// What a branch would not find, or may not run, is refused with its reason.
#[dialog_common::test]
fn it_refuses_a_rule_that_is_no_rule_about_syntax() {
    let about = "(_ dialog/claim-one {:the :dialog.syntax/form :of ?f :is `(app/x ?x)})";
    let with = |when: &str, the: &str| {
        value(&format!(
            "(deduce {{:when #{{{when}}} :assert #{{(_ dialog/claim-many {{:the {the} :of ?f :is ?x}})}}}})"
        ))
    };
    let data = "(:memory dialog/claim-one {:the :a/b :of ?f :is ?x})";
    assert_eq!(
        refused(&with(data, ":c/d")),
        SyntaxRuleError::NotAboutSyntax
    );
    for the in [
        ":dialog.syntax/form",
        ":dialog.syntax/origin",
        ":dialog.syntax/approved-with",
        ":dialog.rule/invalid",
    ] {
        assert!(
            matches!(refused(&with(about, the)), SyntaxRuleError::Reserved { relation } if the[1..] == relation),
            "{the}"
        );
    }
    let expansion = "`(y/z ?x)";
    for pattern in ["`(?op ?x)", "?x", "[app/x ?x]", "`(... ?x)"] {
        assert_eq!(
            refused(&rule(pattern, expansion)),
            SyntaxRuleError::NoOperator,
            "{pattern}"
        );
    }
    for operator in [
        "concept",
        "view/html",
        "dialog/claim-many",
        "dialog/collection-member",
        "dialog/math-sum",
        "dialog/text-length",
        "dialog/syntax-form",
        "dialog/position",
        "dialog.rule/invalid",
    ] {
        assert_eq!(
            refused(&rule(&format!("`({operator} ?x)"), expansion)),
            SyntaxRuleError::DialogOperator {
                operator: operator.into()
            }
        );
    }
    let unless = value(&format!(
        "(deduce {{:when #{{(unless {about})}}
                  :assert #{{(_ dialog/claim-many {{:the :dialog.syntax/error :of ?f :is \"no\"}})}}}})"
    ));
    assert_eq!(refused(&unless), SyntaxRuleError::Unfound);
    let reads = |the: &str| {
        value(&format!(
            "(deduce {{:when #{{(_ dialog/claim-many {{:the {the} :of ?f :is _}})}}
                      :assert #{{(_ dialog/claim-many {{:the :dialog.syntax/warning :of ?f
                                                 :is \"seen\"}})}}}})"
        ))
    };
    assert_eq!(
        refused(&reads(":dialog.syntax/other")),
        SyntaxRuleError::Unknown {
            relation: "dialog.syntax/other".into()
        }
    );
    // One that reads what others conclude names no operator, and is found by
    // what it reads.
    let watches = stored(&reads(":dialog.syntax/expansion"));
    assert!(watches.operators().is_empty());
    assert!(watches.facts().iter().any(|(the, is)| {
        the.as_str() == "dialog.rule/reads"
            && matches!(is, Value::Entity(on) if on.as_str() == "on:dialog.syntax/expansion")
    }));
}

/// Many variables that nothing tells apart are numbered alike under every
/// naming. What takes too much is refused, which the tests of
/// [`Definition::canonical`] hold.
#[dialog_common::test]
fn it_numbers_many_variables_that_nothing_tells_apart() {
    let alike = |count: usize, name: &dyn Fn(usize) -> String| {
        let member = |at: usize| {
            let name = name(at);
            format!(
                "(_ dialog/claim-many {{:the :a/b :of ?f :is ?{name}}})
                 (_ dialog/claim-many {{:the :c/d :of ?f :is ?{name}}})"
            )
        };
        let members: String = (0..count).map(member).collect();
        read(&value(&format!(
            "(deduce {{:when #{{{members}}}
                      :assert #{{(_ dialog/claim-many {{:the :dialog.syntax/warning :of ?f
                                                 :is \"seen\"}})}}}})"
        )))
        .canonical()
    };
    let forward = |at: usize| format!("v{at}");
    let backward = |at: usize| format!("w{}", 999 - at);
    for count in [24, 256] {
        let numbered = alike(count, &forward);
        assert!(numbered.is_ok(), "{count}");
        assert_eq!(alike(count, &backward), numbered, "{count}");
    }
}

/// A rule about syntax has a size it is stored in at most, for its writer and
/// for whoever reads it. Any other rule has none.
#[dialog_common::test]
fn it_refuses_a_rule_about_syntax_that_is_too_large() {
    let long = "x".repeat(SIZE);
    let large = read(&rule("`(app/x ?x)", &format!("\"{long}\"")));
    assert!(matches!(
        SyntaxRule::new(&large),
        Err(SyntaxRuleError::Canonical(why)) if why.contains("a rule about syntax is at most")
    ));
    let named = large.named().expect("a name");
    assert!(matches!(
        SyntaxRule::read(named.entity(), named.value()),
        Err(SyntaxRuleError::Named(NamedError::Large { size })) if size > SIZE
    ));
    assert_eq!(
        NamedDefinition::read(named.entity(), named.value()),
        Ok(named)
    );
}

const GREET: &str = "`(app/greet ?who ?text)";
const TOLD: &str = "`(assert (?who :app/greeting ?text))";

/// The rule that comes to `expansion`, with `names` under `:names`.
fn naming(expansion: &str, names: &str) -> Value {
    let Value::Composite(form) = rule(GREET, expansion) else {
        panic!("a rule");
    };
    let mut parts: Vec<Value> = form.items().collect();
    let Some(Value::Composite(body)) = parts.pop() else {
        panic!("a rule");
    };
    let names = (Value::String("names".into()), value(names));
    let body = Composite::map(body.entries().chain([names])).expect("a map");
    parts.push(Value::Composite(body));
    Value::Composite(Composite::list(parts).expect("a list"))
}

/// A claim of `the`, of text.
fn claim(the: &str, many: bool) -> String {
    format!("{{:the {the} :many {many} :type \"text\"}}")
}

/// What the names of a template mean is in the value, and so in the entity.
#[dialog_common::test]
fn it_names_a_rule_by_what_its_names_mean() {
    let names = |the: &str| format!("{{:app/greeting #{{{}}}}}", claim(the, false));
    let one = naming(TOLD, &names("demo.app/greeting"));
    assert_eq!(read(&one).write().as_ref(), Ok(&one));
    let other = naming(TOLD, &names("other.app/salute"));
    let entities: BTreeSet<_> = [&one, &other, &rule(GREET, TOLD)]
        .map(|rule| stored(rule).entity().clone())
        .into();
    assert_eq!(entities.len(), 3);
    let rule = stored(&one);
    let back = SyntaxRule::read(rule.entity(), rule.value()).expect("as it is stored");
    let Definition::Deduce(back) = back.definition() else {
        panic!("a deduction");
    };
    let [greeting] = back.names["app/greeting"].as_slice() else {
        panic!("one claim");
    };
    assert_eq!(greeting.the.as_str(), "demo.app/greeting");
}

/// A claim of a name that no template writes, with the star it is claimed
/// with, is no part of the rule.
#[dialog_common::test]
fn it_leaves_out_the_claim_of_a_name_no_template_writes() {
    let bare = stored(&rule(GREET, TOLD));
    for names in [
        format!("{{:app/other #{{{}}}}}", claim("demo.app/other", false)),
        format!("{{:app/greeting #{{{}}}}}", claim("demo.app/all", true)),
    ] {
        let named = naming(TOLD, &names);
        assert_eq!(stored(&named).entity(), bare.entity(), "{names}");
        // Stored so, it would be a second rule that says the same.
        assert_eq!(
            Definition::read_canonical(&named),
            Err(CanonicalError::Other)
        );
    }
    // However deep it stands, and sent or starred.
    for (told, name, many) in [
        ("`(app/set ?who :app/greeting ?text)", "app/greeting", false),
        ("`(x #{{:app/key ?text}})", "app/key", false),
        ("'(x [:app/tag* {:k (:app/go!)}])", "app/tag", true),
        ("'(x [:app/tag* {:k (:app/go!)}])", "app/go", false),
    ] {
        let told = told.replace("?text", "(y ?text ?who)");
        let named = naming(
            &told,
            &format!("{{:{name} #{{{}}}}}", claim("demo.app/x", many)),
        );
        let Definition::Deduce(settled) = stored(&named).definition().clone() else {
            panic!("a deduction");
        };
        assert!(settled.names.contains_key(name), "{told}");
    }
}

#[dialog_common::test]
fn it_refuses_names_that_are_none() {
    let of = |claim: &str| format!("{{:app/greeting {claim}}}");
    for names in [
        "{}".to_string(),
        "#{1}".into(),
        "1".into(),
        "{1 #{1}}".into(),
        of("#{}"),
        of("1"),
        of(&claim("demo.app/greeting", false)),
        of("#{{:the \"demo.app/greeting\" :many false :type \"text\"}}"),
        of("#{{:the demo.app/greeting :many 1 :type \"text\"}}"),
        of("#{1}"),
        format!("{{:app/greeting* #{{{}}}}}", claim("demo.app/x", true)),
        format!("{{\"a b\" #{{{}}}}}", claim("demo.app/x", true)),
    ] {
        let refused = Definition::read(&naming(TOLD, &names)).expect_err(&names);
        let expected = matches!(
            refused,
            ReadError::Expected {
                expected: Part::Names,
                ..
            }
        );
        assert!(expected, "{names}: {refused}");
    }
    for (claim, missing) in [
        ("{:many false :type \"text\"}", "the"),
        ("{:the demo.app/x :type \"text\"}", "many"),
        ("{:the demo.app/x :many false}", "type"),
    ] {
        let refused = Definition::read(&naming(TOLD, &of(&format!("#{{{claim}}}"))));
        assert!(
            matches!(&refused, Err(ReadError::Missing { key, .. }) if *key == missing),
            "{refused:?}"
        );
    }
}
