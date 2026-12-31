use super::*;
use crate::corpus::{Composite, Type as ValueType};
use dialog_corpus::helpers::{composite_bytes_encoded, composite_decodes};
use std::collections::BTreeSet;
use std::mem::take;

mod names;
mod numbers;
mod pinned;

pub(super) use super::text::value;
use super::text::{list, symbol};

/// A rule that reads `is`.
fn reading(is: &str) -> Value {
    value(&format!(
        "(deduce {{:when #{{(:memory dialog/claim-one {{:the :a/b :of ?0 :is {is}}})}}
                  :assert #{{(_ dialog/claim-one {{:the :c/d :of ?0 :is true}})}}}})"
    ))
}

/// A rule of the premise `held`.
fn holding(held: &str) -> Value {
    value(&format!(
        "(deduce {{:when #{{{held}}}
                  :assert #{{(_ dialog/claim-one {{:the :c/d :of ?0 :is true}})}}}})"
    ))
}

/// A rule that concludes `is`.
fn concluding(is: &str) -> Value {
    value(&format!(
        "(deduce {{:when #{{}} :assert #{{(_ dialog/claim-one {{:the :c/d :of ?0 :is {is}}})}}}})"
    ))
}

/// The shape a rule reads where it reads one fact.
fn shape_of(definition: &Definition) -> &Shape {
    match definition {
        Definition::Deduce(Deduce { when, .. }) => match when.as_slice() {
            [Member::Holds(Premise::Fact(fact))] => &fact.is,
            other => panic!("one fact: {other:?}"),
        },
        other => panic!("a deduction: {other:?}"),
    }
}

/// The effect of the guide, after its names are resolved and its variables
/// numbered.
#[dialog_common::test]
fn it_reads_the_effect_of_the_guide() {
    let form = value(
        "(induce
           {:when   #{(:channel dialog/claim-one
                        {:the :demo.grocery/toggle :of _ :is {:item (entity ?0)}})
                      (:memory dialog/claim-one
                        {:the :demo.grocery/done :of ?0 :is (boolean ?1)})
                      (?1 dialog/boolean-not ?2)}
            :assert #{(:memory dialog/claim-one {:the :demo.grocery/done :of ?0 :is ?2})}
            :on     :demo.grocery/toggle})",
    );
    let definition = Definition::read(&form).expect("a definition");
    let Definition::Induce(rule) = &definition else {
        panic!("an induction: {definition:?}");
    };
    let variable = |name: &str, kind| Term::Variable {
        name: name.into(),
        kind,
    };
    let done = || The::Relation("demo.grocery/done".parse().expect("a relation"));
    let memory = || Layer::Named("memory:".parse().expect("a layer"));
    assert_eq!(rule.when.len(), 3);
    assert!(rule.when.contains(&Member::Holds(Premise::Fact(Fact {
        layer: memory(),
        pick: Pick::One,
        the: done(),
        of: variable("0", None),
        is: Shape::Term(variable(
            "1",
            TypeWord::new(ValueType::Boolean).map(Kind::Type)
        )),
        deduced: None,
        among: Vec::new(),
    }))));
    assert!(rule.when.contains(&Member::Holds(Premise::Formula(Formula {
        input: Shape::Term(variable("1", None)),
        name: "dialog/boolean-not".into(),
        output: Shape::Term(variable("2", None)),
    }))));
    assert_eq!(
        rule.assert,
        vec![Write {
            layer: memory(),
            pick: Pick::One,
            the: done(),
            of: variable("0", None),
            is: Written::Each(Shape::Term(variable("2", None))),
            among: Vec::new(),
        }]
    );
    assert_eq!(
        rule.on,
        ["demo.grocery/toggle"
            .parse::<dialog_corpus::Relation>()
            .expect("a relation")]
    );
    assert_eq!(definition.write().expect("a value"), form);
}

/// Every production of the grammar is read, and written as it was.
#[dialog_common::test]
fn it_writes_each_production_as_it_read_it() {
    let premises = [
        "(_ dialog/claim-one {:the :a/b :of _ :is _})",
        "(?0 dialog/claim-many {:the :a/b :of ?0 :is ?1})",
        "(session:draft dialog/claim-max {:the :a/b :of ?0 :is ?1})",
        "(_ dialog/claim-min {:the :a/b :of a:1 :is ?1})",
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :deduced true})",
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :deduced ?2})",
        "(_ dialog/claim-one {:the {:domain :a.list :name ?1} :of ?0 :is ?2})",
        "(_ dialog/claim-one {:the {:domain :a.list :name \"b\"} :of ?0 :is ?2})",
        "(_ dialog/claim-one {:the {:domain :a.list :name _ :by :position} :of ?0 :is ?2})",
        "(unless (_ dialog/claim-one {:the :a/b :of ?0 :is (text _)}))",
        "(unless (?0 dialog/= 3))",
        "({:of ?0 :with 1} dialog/math-sum ?1)",
        "({:source ?0 :fallback :none} dialog/coalesce ?1)",
        "(?0 dialog/text-upper-case \"A\")",
        "(?0 dialog/= [:li ?1])",
        "(?0 dialog/< 10)",
        "(?0 dialog/<= ?1)",
        "(?0 dialog/> ?1)",
        "(?0 dialog/>= ?1)",
        "(?0 dialog/starts-with \"a\")",
        "(entity ?0)",
        "([:done :todo] ?0)",
    ];
    let shapes = [
        "?0",
        "_",
        "(natural8 ?0)",
        "(decimal ?0)",
        "(integer 4)",
        "(decimal2 4)",
        "[(natural8 4) ?0]",
        "{:a (float 4)}",
        "`((integer 4) ?0)",
        "(decimal0 _)",
        "(decimal2 ?0)",
        "(decimal271291 ?0)",
        "([:done :todo] ?0)",
        "{:a ([:done] _)}",
        "\"text\"",
        ":done",
        "true",
        "12",
        "math/add",
        "option",
        "{}",
        "{:a ?0 :b {:c _}}",
        "{:a 1 ... _}",
        "{... ?1}",
        "[]",
        "[?0 (text ?1) _]",
        "[1 ... ?1]",
        "[... (entity _)]",
        "(option (text ?0))",
        "(option [?0])",
        "`(app/greet ?0 (text ?1) ~?1)",
        "`(1 ... ?1)",
        "`(1 (... ?1) ... _)",
        "`()",
        "`((1 ?0) [2 ?1] {:a (3 _) ... _} (option ?2) '(4) #{5} unquote)",
        "'[1 2]",
        "'#{1 2}",
        "'{:a 1}",
    ];
    let writes = [
        "(count ?0)",
        "(distinct (text ?0))",
        "(list ?0 by ?1)",
        "(max ?0)",
        "(min ?0)",
        "(max ?0 by ?1)",
        "(min ?0 by ?1)",
        "(max ?0 as (natural8 _))",
        "(max ?0 by ?1 as ([:done :todo] _))",
        "(min ?0 by ?1 as {:a (text _) :b (option (entity _))})",
        "{:a ?0}",
    ];
    let whole = [
        "(induce {:when #{} :retract #{(:memory dialog/claim-many {:the :a/b :of a:1 :is _})}})",
        "(induce {:when #{} :assert #{(?0 dialog/claim-one {:the :a/b :of a:1 :is 1})}
                  :retract #{(:memory dialog/claim-one {:the :a/b :of a:1 :is 2})} :on :a/go})",
    ];
    let forms = premises
        .iter()
        .map(|text| holding(text))
        .chain(shapes.iter().map(|text| reading(text)))
        .chain(shapes.iter().chain(&writes).map(|text| concluding(text)))
        .chain(whole.iter().map(|text| value(text)));
    for form in forms {
        let definition =
            Definition::read(&form).unwrap_or_else(|error| panic!("{form:?}: {error}"));
        assert_eq!(definition.write().as_ref(), Ok(&form), "{definition:?}");
    }
}

/// Any value is a constant under a quote, one that opens as a form of the
/// grammar does or reads as a variable too, and is held in a form that has
/// variables beside it.
#[dialog_common::test]
fn it_holds_every_value_as_a_constant() {
    for text in [
        "()",
        "(f 1)",
        "([1 2] 3)",
        "(text ?0)",
        "(count ?0)",
        "(option _)",
        "(quote a)",
        "(quasiquote (unquote a))",
        "(unquote a)",
        "(unless (deduce {}))",
        "[?0 ... _]",
        "{:a ?0 ... _}",
        "#{?0 _}",
        "?0",
        "?",
        "_",
        "...",
        "unquote",
        "quote",
    ] {
        let held = value(text);
        let constant = || Shape::Term(Term::Constant(held.clone()));
        let written = shape_written(constant());
        assert_eq!(read_back(&written), constant(), "{text}");
        for beside in [
            Shape::Tuple(items(vec![constant(), variable("1")])),
            Shape::Record {
                entries: vec![(Value::String("a".into()), constant())],
                each: None,
                rest: None,
            },
            Shape::Optional(Box::new(constant())),
        ] {
            let written = shape_written(beside.clone());
            assert_eq!(read_back(&written), beside, "{text} in {written:?}");
        }
    }
}

/// Under a backtick all is data but a variable, a blank and `...`. What would
/// be read as another thing there has no spelling beside a variable, and is
/// refused by its own error.
#[dialog_common::test]
fn it_holds_data_under_a_backtick_bare() {
    let constant = |text: &str| Shape::Term(Term::Constant(value(text)));
    let beside = |part: Shape| Shape::List(items(vec![part, variable("1")]));
    for text in [
        "1",
        "a",
        ":a",
        "()",
        "(f 1)",
        "([1 2] 3)",
        "[]",
        "{:a 1}",
        "{:a 1 :a 2}",
        "#{1 (2)}",
        "quote",
        "(quote a)",
        "(unquote a)",
        "(quasiquote (unquote a))",
        "option",
        "(text a)",
    ] {
        let written = shape_written(beside(constant(text)));
        assert_eq!(written, reading(&format!("`({text} ?1)")), "{text}");
        assert_eq!(read_back(&written), beside(constant(text)), "{text}");
    }
    for (part, found) in [
        (constant("?0"), "(quote ?0)"),
        (constant("_"), "(quote _)"),
        (constant("..."), "(quote ...)"),
        (constant("(text ?0)"), "(quote (text ?0))"),
        (constant("[{:a #{_}}]"), "(quote [{\"a\" #{_}}])"),
        (Shape::Optional(Box::new(variable("1"))), "(option ?1)"),
    ] {
        for held in [part.clone(), Shape::Tuple(items(vec![part.clone()]))] {
            let refused = with_shape(beside(held)).write();
            assert_eq!(refused, Err(WriteError::Quoted(found.into())));
        }
    }
}

/// A type is no part of a list under a backtick. How to say it is not the same
/// under `unless`, where a premise beside it has no room.
#[dialog_common::test]
fn it_says_where_the_type_of_a_part_goes() {
    let kind = || TypeWord::new(ValueType::String).map(Kind::Type);
    let named = Term::Variable {
        name: "1".into(),
        kind: kind(),
    };
    for (part, found) in [
        (named, "(text ?1)"),
        (Term::Blank { kind: kind() }, "(text _)"),
    ] {
        let part = Shape::Term(part);
        for part in [part.clone(), Shape::Tuple(items(vec![part]))] {
            let definition = with_shape(Shape::List(items(vec![part, variable("2")])));
            let refused = definition.write();
            assert_eq!(refused, Err(WriteError::QuotedType(found.into())));

            let Definition::Deduce(mut rule) = definition else {
                panic!("a deduction");
            };
            let Some(Member::Holds(held)) = rule.when.pop() else {
                panic!("a premise");
            };
            rule.when.push(Member::Unless(vec![held]));
            let refused = Definition::Deduce(rule).write();
            assert_eq!(refused, Err(WriteError::AbsentQuotedType(found.into())));
        }
    }
}

/// What a pattern may be written with and a stored rule cannot say is refused
/// as that, and not as malformed.
#[dialog_common::test]
fn it_says_that_a_part_cannot_be_said() {
    let refused = Definition::read(&reading("#{... ?1}"));
    assert!(
        matches!(&refused, Err(ReadError::Unsaid { what, .. }) if *what == "a pattern of a set"),
        "{refused:?}"
    );
    // What no release is to write is malformed there too.
    for (is, part) in [
        ("[... ?1 ...]", Part::Rest),
        ("`#{:a ... (f ?1)}", Part::Term),
        ("[?1 ... ... ?2]", Part::Rest),
        ("`(?1 ... ?2 ...)", Part::Rest),
        ("[?1 ... ?2 ?]", Part::Term),
        ("[? ... ?1 ?2]", Part::Term),
        ("[?1 ... [?]]", Part::Term),
        ("#{... ?}", Part::Term),
    ] {
        let refused = Definition::read(&reading(is));
        assert!(
            matches!(&refused, Err(ReadError::Expected { expected, .. }) if *expected == part),
            "{is}: {refused:?}"
        );
    }
    // What no release is to write is malformed there too.
    for (is, part) in [
        ("[... ?1 ...]", Part::Rest),
        ("[?1 ... ... ?2]", Part::Rest),
        ("`(?1 ... ?2 ...)", Part::Rest),
        ("[?1 ... ?2 ?]", Part::Term),
        ("[? ... ?1 ?2]", Part::Term),
        ("[?1 ... [?]]", Part::Term),
        ("#{... ?}", Part::Term),
    ] {
        let refused = Definition::read(&reading(is));
        assert!(
            matches!(&refused, Err(ReadError::Expected { expected, .. }) if *expected == part),
            "{is}: {refused:?}"
        );
    }
}

fn items(first: Vec<Shape>) -> Items {
    Items { first, rest: None }
}

fn variable(name: &str) -> Shape {
    Shape::Term(Term::Variable {
        name: name.into(),
        kind: None,
    })
}

/// The value of a definition that reads `is`.
fn shape_written(is: Shape) -> Value {
    with_shape(is).write().expect("a value")
}

/// A definition that reads `is`.
fn with_shape(is: Shape) -> Definition {
    let Ok(Definition::Deduce(mut rule)) = Definition::read(&reading("_")) else {
        panic!("a deduction");
    };
    let Some(Member::Holds(Premise::Fact(fact))) = rule.when.first_mut() else {
        panic!("a fact");
    };
    fact.is = is;
    Definition::Deduce(rule)
}

fn read_back(value: &Value) -> Shape {
    shape_of(&Definition::read(value).expect("a definition")).clone()
}

/// What the grammar does not have is refused where it stands.
#[dialog_common::test]
fn it_refuses_what_the_grammar_does_not_have() {
    let expected = |form: Value, part: Part| {
        let refused = Definition::read(&form);
        assert!(
            matches!(&refused, Err(ReadError::Expected { expected, .. }) if *expected == part),
            "{form:?}: {refused:?}"
        );
    };
    for text in [
        "1",
        "()",
        "(deduce)",
        "(rule {:when #{} :assert #{}})",
        "[deduce {:when #{} :assert #{}}]",
        "(deduce #{})",
    ] {
        expected(value(text), Part::Definition);
    }
    for (held, part) in [
        ("1", Part::Premise),
        ("(?0)", Part::Premise),
        ("(?0 ?1)", Part::Premise),
        ("(?0 ?1 ?2)", Part::Premise),
        ("(?0 dialog/= ?1 ?2)", Part::Premise),
        ("(unless (unless (?0 dialog/= 1)))", Part::Premise),
        (
            "(1 dialog/claim-one {:the :a/b :of ?0 :is ?1})",
            Part::Layer,
        ),
        (
            "(? dialog/claim-one {:the :a/b :of ?0 :is ?1})",
            Part::Layer,
        ),
        ("(_ dialog/claim-one [])", Part::Premise),
        (
            "(_ dialog/claim-one {:the :a :of ?0 :is ?1})",
            Part::Attribute,
        ),
        (
            "(_ dialog/claim-one {:the ?2 :of ?0 :is ?1})",
            Part::Relation,
        ),
        (
            "(_ dialog/claim-one {:the :a/b :of [1] :is ?1})",
            Part::Term,
        ),
        (
            "(_ dialog/claim-one {:the {:domain :a :name ?0 :by :name} :of ?0 :is ?1})",
            Part::Relation,
        ),
    ] {
        expected(holding(held), part);
    }
    for (is, part) in [
        ("(f 1)", Part::Shape),
        ("()", Part::Shape),
        ("(count 1)", Part::Fold),
        ("#{1}", Part::Shape),
        ("(quote)", Part::Shape),
        ("(unquote ?1)", Part::Shape),
        ("(text 1)", Part::Term),
        ("(decimal02 ?1)", Part::Shape),
        ("(decimal271292 ?1)", Part::Shape),
        ("(decimal-1 ?1)", Part::Shape),
        ("(decimal+1 ?1)", Part::Shape),
        ("(float32 ?1)", Part::Shape),
        ("([:done] 1)", Part::Term),
        ("([] ?1)", Part::Shape),
        ("([1] ?1)", Part::Shape),
        ("(#{:done} ?1)", Part::Shape),
        ("(text ?1 ?2)", Part::Term),
        ("...", Part::Term),
        ("?", Part::Term),
        ("[... ... ?1]", Part::Rest),
        ("[1 ...]", Part::Rest),
        ("`(1 ... )", Part::Rest),
        ("{... [?1]}", Part::Rest),
        ("{?1 2}", Part::Key),
        ("`(1 ?)", Part::Term),
    ] {
        expected(reading(is), part);
    }
    for (is, part) in [
        ("(count 1)", Part::Fold),
        ("(count _)", Part::Fold),
        ("(count ?0 ?1)", Part::Fold),
        ("(count ?0 by ?1)", Part::Fold),
        ("(list ?0 by 1)", Part::Fold),
        ("(list ?0)", Part::Fold),
        ("(max 1)", Part::Fold),
        ("(max _)", Part::Fold),
        ("(max ?0 ?1)", Part::Fold),
        ("(max ?0 by 1)", Part::Fold),
        ("(min ?0 by _)", Part::Fold),
        ("(min ?0 as (text ?1))", Part::Fold),
        ("(max ?0 as)", Part::Fold),
        ("(max ?0 as _ by ?1)", Part::Fold),
        ("(count ?0 as (natural _))", Part::Fold),
        ("(list ?0 by ?1 as _)", Part::Fold),
        ("(sum ?0)", Part::Shape),
    ] {
        expected(concluding(is), part);
    }
    let write =
        |layer: &str, pick: &str| format!("#{{({layer} {pick} {{:the :a/b :of ?0 :is ?1}})}}");
    for (opens, layer, pick, part) in [
        ("deduce", ":memory", "dialog/claim-one", Part::Layer),
        ("induce", "_", "dialog/claim-one", Part::Layer),
        ("deduce", "_", "dialog/claim-max", Part::WritePick),
        ("induce", ":memory", "dialog/claim-min", Part::WritePick),
    ] {
        let set = write(layer, pick);
        expected(
            value(&format!("({opens} {{:when #{{}} :assert {set}}})")),
            part,
        );
    }
    expected(
        value(&format!(
            "(deduce {{:when [] :assert {}}})",
            write("_", "dialog/claim-one")
        )),
        Part::Set,
    );
}

/// A struct of the grammar holds its keys, each once, and no other.
#[dialog_common::test]
fn it_refuses_a_key_that_is_unknown_missing_or_said_twice() {
    let head = "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})";
    for unknown in [
        format!("(deduce {{:when #{{}} :assert #{{{head}}} :unless #{{}}}})"),
        format!("(deduce {{:when #{{}} :assert #{{{head}}} :retract #{{}}}})"),
        "(deduce {:when #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :by ?2})} :assert #{}})".into(),
        "(deduce {:when #{} :assert #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :deduced true})}})"
            .into(),
    ] {
        let refused = Definition::read(&value(&unknown));
        // An empty `:assert` is met after what stands in `:when`.
        assert!(
            matches!(refused, Err(ReadError::UnknownKey { .. })),
            "{unknown}: {refused:?}"
        );
    }
    for (missing, lacks) in [
        (format!("(deduce {{:assert #{{{head}}}}})"), "when"),
        ("(deduce {:when #{}})".into(), "assert"),
        ("(induce {:when #{}})".into(), "assert"),
        (
            "(deduce {:when #{(_ dialog/claim-one {:the :a/b :of ?0})} :assert #{}})".into(),
            "is",
        ),
    ] {
        let refused = Definition::read(&value(&missing));
        assert!(
            matches!(refused, Err(ReadError::Missing { key, .. }) if key == lacks),
            "{missing}: {refused:?}"
        );
    }
    let twice =
        "(deduce {:when #{(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :is ?2})} :assert #{}})";
    let refused = Definition::read(&value(twice));
    assert!(
        matches!(&refused, Err(ReadError::Twice { key, .. }) if key == "\"is\""),
        "{refused:?}"
    );
    for (empty, key) in [
        ("(deduce {:when #{} :assert #{}})", "assert"),
        (
            "(induce {:when #{} :assert #{(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1})}
                      :retract #{}})",
            "retract",
        ),
    ] {
        let refused = Definition::read(&value(empty));
        assert!(
            matches!(refused, Err(ReadError::Empty { key: held, .. }) if held == key),
            "{empty}: {refused:?}"
        );
    }
}

/// What a definition can hold and the grammar cannot say has no value.
#[dialog_common::test]
fn it_writes_nothing_the_grammar_cannot_say() {
    let Ok(Definition::Deduce(rule)) = Definition::read(&reading("?1")) else {
        panic!("a deduction");
    };
    let with = |change: &dyn Fn(&mut Fact, &mut Vec<Write>)| {
        let mut rule = rule.clone();
        let Some(Member::Holds(Premise::Fact(fact))) = rule.when.first_mut() else {
            panic!("a fact");
        };
        change(fact, &mut rule.assert);
        Definition::Deduce(rule).write()
    };
    let unwritable = |refused: Result<Value, WriteError>, part: Part| {
        assert!(
            matches!(&refused, Err(WriteError::Unwritable { expected, .. }) if *expected == part),
            "{refused:?}"
        );
    };
    let cases = Kind::Cases(BTreeSet::new());
    unwritable(
        with(&|fact, _| {
            fact.of = Term::Blank {
                kind: Some(cases.clone()),
            }
        }),
        Part::Term,
    );
    unwritable(
        with(&|_, writes| writes[0].layer = Layer::Named("memory:".parse().expect("a layer"))),
        Part::Layer,
    );
    unwritable(
        with(&|_, writes| writes[0].pick = Pick::Max),
        Part::WritePick,
    );
    unwritable(
        with(&|_, writes| writes[0].is = Written::Fold(Fold::Count(Term::Blank { kind: None }))),
        Part::Fold,
    );
    let twice = with(&|fact, _| {
        let entry = |name: &str| (Value::String("a".into()), variable(name));
        fact.is = Shape::Record {
            entries: vec![entry("1"), entry("2")],
            each: None,
            rest: None,
        }
    });
    assert!(matches!(twice, Err(WriteError::Twice(_))), "{twice:?}");
    unwritable(
        with(&|fact, _| {
            fact.is = Shape::Record {
                entries: vec![(symbol("..."), variable("1"))],
                each: None,
                rest: None,
            }
        }),
        Part::Key,
    );
    unwritable(
        with(&|fact, _| {
            fact.is = Shape::Tuple(Items {
                first: Vec::new(),
                rest: Some(Term::Constant(Value::Boolean(true))),
            })
        }),
        Part::Rest,
    );
    assert_eq!(with(&|_, writes| writes.clear()), Err(WriteError::Empty));
    for name in [String::new(), "v".repeat(100), "a\0b".into()] {
        let refused = with(&|fact, _| fact.is = variable(&name));
        assert!(matches!(refused, Err(WriteError::Name(_))), "{refused:?}");
    }
}

/// A value a peer wrote is read or refused, whatever part of a definition it
/// puts in the place of another, and what is read is written as it was.
#[dialog_common::test]
fn it_reads_or_refuses_any_value_put_in_any_place() {
    let whole = value(
        "(induce {:when #{(:memory dialog/claim-one {:the {:domain :a.b :name ?0 :by :position} :of ?1
                                              :is {:a [(text ?2) ... _] ... ?3}})
                          (unless (?2 dialog/= `(f _ [1])))
                          ({:of ?2} dialog/text-length ?4)}
                  :assert #{(:memory dialog/claim-many {:the :c/d :of ?1 :is (list ?2 by ?0)})}
                  :retract #{(?5 dialog/claim-one {:the :c/d :of ?1 :is (option '(1))})}
                  :on :c/go})",
    );
    let mut parts = Vec::new();
    collect(&whole, &mut parts);
    let (mut read, mut refused) = (0, 0);
    for at in 0..parts.len() {
        for part in &parts {
            let mut left = at;
            let Some(changed) = replaced(&whole, part, &mut left) else {
                continue;
            };
            match Definition::read(&changed) {
                Ok(definition) => {
                    assert_eq!(definition.write().as_ref(), Ok(&changed));
                    read += 1;
                }
                Err(_) => refused += 1,
            }
        }
    }
    assert!(
        read > 100 && refused > 1_000,
        "{read} read, {refused} refused"
    );
}

/// Every value in `value`, itself first.
pub(super) fn collect(value: &Value, into: &mut Vec<Value>) {
    into.push(value.clone());
    if let Value::Composite(composite) = value {
        if composite.is_map() {
            for (key, value) in composite.entries() {
                collect(&key, into);
                collect(&value, into);
            }
        } else {
            composite.items().for_each(|item| collect(&item, into));
        }
    }
}

/// `value` with `part` in the place [`collect`] gives as the `at`th. `None`
/// where no composite holds it there.
pub(super) fn replaced(value: &Value, part: &Value, at: &mut usize) -> Option<Value> {
    if *at == 0 {
        *at = usize::MAX;
        return Some(part.clone());
    }
    *at -= 1;
    let Value::Composite(composite) = value else {
        return Some(value.clone());
    };
    let made = if composite.is_map() {
        let entries = composite
            .entries()
            .map(|(key, value)| Some((replaced(&key, part, at)?, replaced(&value, part, at)?)))
            .collect::<Option<Vec<_>>>()?;
        Composite::map(entries)
    } else {
        let items = composite
            .items()
            .map(|item| replaced(&item, part, at))
            .collect::<Option<Vec<_>>>()?;
        if composite.is_set() {
            Composite::set(items)
        } else if composite.is_tuple() {
            Composite::tuple(items)
        } else {
            Composite::list(items)
        }
    };
    made.ok().map(Value::Composite)
}

/// A refusal shows what it met in the notation's marks, cut short.
#[dialog_common::test]
fn it_shows_what_it_refused_and_no_more_than_a_line_of_it() {
    let refused = Definition::read(&reading("(f 1 [\"a\" :b] #{?1})"))
        .expect_err("a list with no quote")
        .to_string();
    assert!(
        refused.starts_with("(f 1 [\"a\" :b] #{?1}) is not "),
        "{refused}"
    );
    let long = list(vec![Value::String("é".repeat(5_000)); 50]);
    let refused = Definition::read(&long)
        .expect_err("no definition")
        .to_string();
    assert!(refused.len() < 1_000, "{} bytes", refused.len());
}

/// The type of a record says its members, each of a type or of any, one that
/// may be missing in an `option`, and reads back as it is written.
#[dialog_common::test]
fn it_reads_and_writes_the_type_of_a_record() {
    let text = || TypeWord::new(ValueType::String).map(Kind::Type);
    let member = |key: &str, kind, optional| RecordMember {
        key: Value::String(key.into()),
        kind,
        optional,
    };
    let inner = Kind::Record(vec![member("a", None, false)]);
    let members = vec![
        member("x", text(), false),
        member("y", text(), true),
        member("z", Some(inner), false),
    ];
    let types = "{:z {:a any} :y (option text) :x text}";
    for (is, term) in [
        (
            format!("({types} ?1)"),
            Term::Variable {
                name: "1".into(),
                kind: Some(Kind::Record(members.clone())),
            },
        ),
        (
            format!("({types} _)"),
            Term::Blank {
                kind: Some(Kind::Record(members.clone())),
            },
        ),
    ] {
        let written = reading(&is);
        assert_eq!(read_back(&written), Shape::Term(term), "{is}");
        let definition = Definition::read(&written).expect("a definition");
        assert_eq!(definition.write(), Ok(written), "{is}");
    }
    for is in [
        "({} ?1)",
        "({:x 1} ?1)",
        "({:x ?2} ?1)",
        "({:x text ... _} ?1)",
    ] {
        let refused = Definition::read(&reading(is));
        assert!(
            matches!(&refused, Err(ReadError::Expected { .. })),
            "{is}: {refused:?}"
        );
    }
}

/// One definition has one value: what says it in another way is refused where
/// it stands.
#[dialog_common::test]
fn it_refuses_another_way_to_write_a_definition() {
    for (is, at) in [
        ("'1", "(quote 1)"),
        ("[?1 '1]", "(quote 1)"),
        ("`1", "(quasiquote 1)"),
        ("`?1", "(quasiquote ?1)"),
        ("`[?1]", "(quasiquote [?1])"),
        ("`{:a ?1}", "(quasiquote {\"a\" ?1})"),
        ("([:todo :done] ?1)", "[:todo :done]"),
        ("([:done :done] ?1)", "[:done :done]"),
    ] {
        let refused = Definition::read(&reading(is));
        assert!(
            matches!(&refused, Err(ReadError::Spelling { found, .. }) if found == at),
            "{is}: {refused:?}"
        );
    }
    let name = "/dialog/f".parse().map(Value::Symbol);
    if let Ok(name) = name {
        let premise = list(vec![value("?0"), name, value("?1")]);
        let head = "#{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}";
        let set = Value::Composite(Composite::set([premise]).expect("a set"));
        let body = Composite::map([
            (Value::String("when".into()), set),
            (Value::String("assert".into()), value(head)),
        ]);
        let rule = list(vec![
            symbol("deduce"),
            Value::Composite(body.expect("a map")),
        ]);
        let refused = Definition::read(&rule);
        assert!(
            matches!(refused, Err(ReadError::Spelling { .. })),
            "{refused:?}"
        );
    }
}

/// A large value under many levels is read and written as one under a few is:
/// no level encodes or decodes again what it holds.
#[dialog_common::test]
fn it_reads_and_writes_a_deep_value_once() {
    const HELD: usize = 5_000;
    let items = |first: Vec<Shape>| Items { first, rest: None };
    let text = |at: usize| Shape::Term(Term::Constant(Value::String(format!("item {at}"))));
    let under = |levels: usize| {
        let mut deep = Shape::Tuple(items((0..HELD).map(text).collect()));
        for _ in 0..levels {
            deep = Shape::Tuple(items(vec![deep, variable("1")]));
        }
        let encoded = composite_bytes_encoded();
        let written = shape_written(deep.clone());
        let encoded = composite_bytes_encoded() - encoded;
        let decoded = composite_decodes();
        assert_eq!(read_back(&written), deep);
        (encoded, composite_decodes() - decoded)
    };
    let (few, many) = (under(2), under(100));
    // What is held is far more than the hundred levels have of their own.
    assert!(many.0 < 2 * few.0, "encoded: {few:?} and {many:?}");
    assert!(many.1 < 2 * few.1, "decoded: {few:?} and {many:?}");
}

/// Definitions are equal where they are one rule's value, whatever order the
/// parts are held in and however a number is.
#[dialog_common::test]
fn it_compares_definitions_by_their_value() {
    let form = holding(
        "(_ dialog/claim-one {:the :a/b :of ?0 :is {:a 1 :b ?1}}) (unless (?0 dialog/= 3))",
    );
    let definition = Definition::read(&form).expect("a definition");
    let Definition::Deduce(rule) = &definition else {
        panic!("a deduction");
    };
    let mut other = rule.clone();
    for member in &mut other.when {
        if let Member::Holds(Premise::Fact(Fact {
            is: Shape::Record { entries, .. },
            ..
        })) = member
        {
            entries.reverse();
            for (_, held) in entries {
                if let Shape::Term(Term::Constant(one)) = held {
                    *one = Value::SignedInt(1);
                }
            }
        }
    }
    other.when.reverse();
    other.when.push(other.when[0].clone());
    assert_ne!(rule, &other);
    assert_eq!(definition, Definition::Deduce(other.clone()));
    other.when.clear();
    assert_ne!(definition, Definition::Deduce(other));
}

/// A key of a record is named once, whatever it holds.
#[dialog_common::test]
fn it_refuses_a_key_of_a_record_said_twice() {
    let refused = Definition::read(&reading("{:a ?0 :a ?1}"));
    assert!(
        matches!(&refused, Err(ReadError::Twice { form: "a record", key }) if key == "\"a\""),
        "{refused:?}"
    );
}

/// A retraction takes each value and folds none.
#[dialog_common::test]
fn it_refuses_a_fold_in_a_retraction() {
    let rule = |key: &str| {
        value(&format!(
            "(induce {{:when #{{}} {key} #{{(:memory dialog/claim-one {{:the :a/b :of ?0 :is (count ?1)}})}}}})"
        ))
    };
    let refused = Definition::read(&rule(":retract"));
    assert!(
        matches!(
            &refused,
            Err(ReadError::Expected {
                expected: Part::Fold,
                ..
            })
        ),
        "{refused:?}"
    );
    let Ok(Definition::Induce(mut held)) = Definition::read(&rule(":assert")) else {
        panic!("an effect");
    };
    held.retract = take(&mut held.assert);
    let refused = Definition::Induce(held).write();
    assert!(
        matches!(
            &refused,
            Err(WriteError::Unwritable {
                expected: Part::Fold,
                ..
            })
        ),
        "{refused:?}"
    );
}

/// A type the grammar has no word for cannot be said of a term.
#[dialog_common::test]
fn it_holds_a_type_that_has_a_word() {
    for (kind, word) in [
        (ValueType::String, "text"),
        (ValueType::Decimal, "decimal"),
        (ValueType::DecimalPlaces(2), "decimal2"),
        (ValueType::DecimalPlaces(271_291), "decimal271291"),
        (ValueType::Number, "number"),
        (ValueType::Record, "record"),
    ] {
        let held = TypeWord::new(kind).expect("a word");
        assert_eq!((held.to_string().as_str(), held.value_type()), (word, kind));
    }
    for kind in [ValueType::DecimalPlaces(271_292), ValueType::List] {
        assert_eq!(TypeWord::new(kind), None, "{kind}");
    }
}

/// What a rule's identity tells apart since #1621, its form does too: whether
/// a read of an entry asks for written or concluded facts, and the layer of
/// each fact the target of a read is checked by. The form has no concept and
/// so no name of a field: it holds what a concept reads as facts, and a layer
/// two of them share is one variable.
#[dialog_common::test]
fn it_tells_apart_what_a_rules_identity_does() {
    let entry = |deduced: &str| {
        format!(
            "(_ dialog/claim-one {{:the {{:domain :a.list :name ?1}} :of ?0 :is ?2 {deduced}}})"
        )
    };
    let pattern = |deduced: &str| {
        format!("(_ dialog/claim-one {{:the :a/b :of ?0 :is {{:c ?1 ... _}} {deduced}}})")
    };
    let asked = ["", ":deduced true", ":deduced false", ":deduced ?3"];
    let read = |layer: &str, the: &str, of: &str, is: &str| {
        format!("({layer} dialog/claim-one {{:the {the} :of {of} :is {is}}}) ")
    };
    let checked = |title: &str, body: &str| {
        read("_", ":cmd/target", "?0", "?1")
            + &read(title, ":doc/title", "?1", "(text _)")
            + &read(body, ":doc/body", "?1", "(text _)")
    };
    let nested = |title: &str| {
        read("_", ":cmd/target", "?0", "?1")
            + &read("_", ":doc/owner", "?1", "?2")
            + &read(title, ":doc/title", "?2", "(text _)")
    };
    let mut premises: Vec<String> = asked.iter().map(|asked| entry(asked)).collect();
    premises.extend(asked.iter().map(|asked| pattern(asked)));
    premises.extend([
        checked("_", "_"),
        checked(":memory", "_"),
        checked("session:tab", "_"),
        checked("channel:mail", "_"),
        checked("_", ":memory"),
        checked("?2", "?2"),
        checked("?2", "?3"),
        nested("_"),
        nested(":memory"),
        nested("session:tab"),
    ]);
    let read: Vec<Definition> = premises
        .iter()
        .map(|premises| Definition::read(&holding(premises)).expect("a definition"))
        .collect();
    for (at, one) in read.iter().enumerate() {
        for (other, premises) in read[..at].iter().zip(&premises) {
            assert_ne!(one, other, "{premises}");
        }
    }
}

/// The canonical value of a rule of `premises`, which name the variables
/// `{0}`, `{1}`, … by the `names` given.
fn canonical_of(premises: &str, names: &[String]) -> Value {
    let mut said = premises.to_string();
    for (at, name) in names.iter().enumerate() {
        said = said.replace(&format!("{{{at}}}"), &format!("?{name}"));
    }
    let head = format!(
        "(_ dialog/claim-one {{:the :c/d :of ?{} :is true}})",
        names[0]
    );
    let rule = value(&format!(
        "(deduce {{:when #{{{said}}} :assert #{{{head}}}}})"
    ));
    let definition = Definition::read(&rule).expect("a definition");
    let canonical = definition.canonical().expect("a canonical value");
    let again = Definition::read(&canonical).expect("a canonical value is a definition");
    assert_eq!(again.canonical().as_ref(), Ok(&canonical), "{said}");
    canonical
}

/// A deduction's write keeps the type it says, also where a fact gives its
/// variable the same one: that is the type the rule concludes, which reads find
/// it by and which two rules of one cycle must agree on.
#[dialog_common::test]
fn it_keeps_the_type_a_conclusion_says() {
    let canonical = |read: &str, written: &str| {
        let rule = value(&format!(
            "(deduce {{:when #{{(memory: dialog/claim-one {{:the :a/b :of ?0 :is {read}}})}} \
             :assert #{{(_ dialog/claim-one {{:the :c/d :of ?0 :is {written}}})}}}})"
        ));
        let definition = Definition::read(&rule).expect("a definition");
        definition.canonical().expect("a canonical value")
    };
    let typed = "(natural8 ?1)";
    let rules = [
        canonical(typed, typed),
        canonical(typed, "?1"),
        canonical("?1", typed),
        canonical("?1", "?1"),
        canonical("(natural ?1)", typed),
        canonical("(natural ?1)", "?1"),
    ];
    for (at, one) in rules.iter().enumerate() {
        for other in &rules[..at] {
            assert_ne!(one, other);
        }
    }
}

/// An effect's write keeps the type it says too: a command is found by it, and a
/// retraction of an `integer` finds a stored `4.3` through it.
#[dialog_common::test]
fn it_keeps_the_type_an_effect_writes() {
    let canonical = |kind: &str, writes: &str, written: &str| {
        let rule = value(&format!(
            "(induce {{:when #{{(memory: dialog/claim-one {{:the :a/b :of ?0 :is ({kind} ?1)}})}} \
             :{writes} #{{(memory: dialog/claim-one {{:the :c/d :of ?0 :is {written}}})}}}})"
        ));
        let definition = Definition::read(&rule).expect("a definition");
        definition.canonical().expect("a canonical value")
    };
    for writes in ["assert", "retract"] {
        for kind in ["integer", "float", "text"] {
            assert_ne!(
                canonical(kind, writes, &format!("({kind} ?1)")),
                canonical(kind, writes, "?1"),
                "{writes} {kind}"
            );
        }
    }
}

/// A `distinct` writes one set whichever way the write says to pick, so it is one
/// definition, and says `claim-one`, as a relation with no star does. A value
/// picked by itself is one definition too.
#[dialog_common::test]
fn it_says_a_fold_in_one_way() {
    let canonical = |pick: &str, fold: &str| {
        let rule = value(&format!(
            "(deduce {{:when #{{(memory: dialog/claim-many {{:the :a/b :of ?0 :is ?1}})}} \
             :assert #{{(_ dialog/{pick} {{:the :c/d :of ?0 :is ({fold} ?1)}})}}}})"
        ));
        let definition = Definition::read(&rule).expect("a definition");
        definition.canonical().expect("a canonical value")
    };
    let both = |fold: &str| (canonical("claim-one", fold), canonical("claim-many", fold));
    let (one, many) = both("distinct");
    assert_eq!(one, many);
    let said = Definition::read(&one).expect("a definition");
    let Definition::Deduce(said) = &said else {
        panic!("a deduction");
    };
    assert_eq!(said.assert[0].pick, Pick::One);
    let (one, many) = both("count");
    assert_ne!(one, many);
    for pick in ["max", "min"] {
        let itself = canonical("claim-one", &format!("{pick} ?1 by"));
        assert_eq!(itself, canonical("claim-one", pick));
    }
}

/// A cell of the tree's own nodes that is asked for and named nowhere else says
/// nothing, as one that is not asked for. So such a premise is one definition
/// however it is said, and is said once.
#[dialog_common::test]
fn it_says_a_cell_that_is_not_read_as_one_not_asked_for() {
    let names = ["0", "1", "2", "3"].map(String::from);
    let read = "({0} dialog/tree-node {:kind {1}}) (unless ({1} dialog/= \"index\"))";
    let asked = |premises: &str| canonical_of(&format!("{read} {premises}"), &names);
    let one = asked("({0} dialog/tree-value {})");
    for same in [
        "({0} dialog/tree-value {:bytes _})",
        "({0} dialog/tree-value {:bytes {2}})",
        "({0} dialog/tree-value {:bytes {2}}) ({0} dialog/tree-value {})",
        "({0} dialog/tree-value {:bytes {2}}) ({0} dialog/tree-value {:bytes {3}})",
    ] {
        assert_eq!(asked(same), one, "{same}");
    }
    // One that parts a key is a formula to the engine, and says no more either.
    let parted = asked("({0} dialog/key-part {:text {1}})");
    for same in [
        "({0} dialog/key-part {:text {1} :at _})",
        "({0} dialog/key-part {:kind {2} :text {1} :at {3}})",
    ] {
        assert_eq!(asked(same), parted, "{same}");
    }
    let kinds = "({0} dialog/tree-node {:kind {1}})";
    assert_eq!(
        asked(&format!("{kinds} ({{0}} dialog/tree-value {{}})")),
        one
    );
    // Another cell is another question.
    let two = |cell: &str| {
        let premises = "({0} dialog/tree-node {:CELL {1}}) (unless ({1} dialog/= \"a\"))";
        canonical_of(&premises.replace("CELL", cell), &names)
    };
    assert_ne!(two("kind"), two("version"));
}

/// A read of `is` of `of`, in the layer `layer`.
fn fact(layer: &str, the: &str, of: &str, is: &str) -> String {
    format!("({layer} dialog/claim-one {{:the {the} :of {of} :is {is}}}) ")
}

/// `count` names, in an order that `turn` decides.
fn names(count: usize, turn: usize) -> Vec<String> {
    let mut left: Vec<usize> = (0..count).collect();
    let mut seed = turn as u64;
    let mut names = Vec::new();
    while !left.is_empty() {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963);
        let at = (seed >> 33) % left.len() as u64;
        names.push(format!("v{}", left.remove(at as usize)));
    }
    names
}

/// Rings of these many variables each, over one relation.
fn rings(sizes: &[usize]) -> (String, usize) {
    let (mut said, mut from) = (fact("_", ":a/b", "{0}", "_"), 1);
    for size in sizes {
        for at in 0..*size {
            let next = from + (at + 1) % size;
            let (of, is) = (format!("{{{}}}", from + at), format!("{{{next}}}"));
            said.push_str(&fact("_", ":ring/next", &of, &is));
        }
        from += size;
    }
    (said, from)
}

/// Branches of `width` variables each that do the same.
fn branches(count: usize, width: usize) -> (String, usize) {
    let mut said = String::new();
    for branch in 0..count {
        let mut of = "{0}".to_string();
        for at in 0..width {
            let is = format!("{{{}}}", 1 + branch * width + at);
            said.push_str(&fact("_", &format!(":a/b{at}"), &of, &is));
            of = is;
        }
    }
    (said, 1 + count * width)
}

/// What an author calls the variables is no part of the canonical value, also
/// where nothing but the least whole decides between them, and what differs
/// in anything else has another.
#[dialog_common::test]
fn it_numbers_variables_alike_whatever_they_are_called() {
    let on = |layers: &[&str]| -> String {
        let read =
            |(at, layer): (usize, &&str)| fact(layer, &format!(":x/f{}", at / 2), "{1}", "_");
        fact("_", ":cmd/target", "{0}", "{1}")
            + &layers.iter().enumerate().map(read).collect::<String>()
    };
    let rules = [
        (fact("_", ":a/b", "{0}", "[{1} (text {2}) ... {3}]"), 4),
        (fact("_", ":a/b", "{0}", "`({1} (text {2}) (quote {3}))"), 4),
        (
            fact(
                "{1}",
                "{:domain :a.list :name {2}}",
                "{0}",
                "{:a {3} ... {4}}",
            ),
            5,
        ),
        (
            fact("_", ":a/b", "{0}", "{1}") + "({1} dialog/< {2}) ({:of {1}} dialog/math-sum {2})",
            3,
        ),
        (
            fact("_", ":a/b", "{0}", "{1}") + "({1} dialog/< {2}) ({:of {2}} dialog/math-sum {1})",
            3,
        ),
        // Layers of a checked target: one, two, and which reads share them.
        (on(&["{2}", "{2}"]), 3),
        (on(&["{2}", "{3}", "{2}", "{2}"]), 4),
        (on(&["{2}", "{3}", "{2}", "{3}"]), 4),
        (on(&["session:one", "session:two", "{2}"]), 3),
        rings(&[2, 3]),
        rings(&[5]),
        rings(&[3, 4]),
        rings(&[3, 3, 3, 3]),
        // An `=` between two that do the same, and a ring of them.
        (branches(2, 1).0 + "({1} dialog/= {2})", 3),
        (
            branches(3, 1).0 + "({1} dialog/= {2}) ({2} dialog/= {3}) ({3} dialog/= {1})",
            4,
        ),
        (
            branches(4, 1).0 + "({1} dialog/= {2}) ({3} dialog/= {4})",
            5,
        ),
        (branches(4, 1).0 + "([{1} {2}] dialog/= [{3} {4}])", 5),
        (
            branches(4, 1).0 + "([{1} {2}] dialog/= [{2} {1}]) ({3} dialog/< {4})",
            5,
        ),
        branches(3, 1),
        branches(16, 3),
        branches(7, 2),
    ];
    let mut seen: Vec<Value> = Vec::new();
    for (premises, count) in rules {
        let canonical = canonical_of(&premises, &names(count, 0));
        for turn in 1..12 {
            let other = canonical_of(&premises, &names(count, turn));
            assert_eq!(other, canonical, "{premises}");
        }
        assert!(!seen.contains(&canonical), "{premises}");
        seen.push(canonical);
    }
    // One read twice, each in a layer nothing else names, is that read.
    let [once, twice] = [&["{2}"][..], &["{2}", "{3}"]].map(on);
    assert_eq!(
        canonical_of(&once, &names(3, 0)),
        canonical_of(&twice, &names(4, 0))
    );
}

/// A composite with no variable in it is one constant however it is written.
/// The record of a formula is no such composite: it names several inputs.
#[dialog_common::test]
fn it_writes_a_composite_of_constants_as_a_constant() {
    let one = |is: &str| canonical_of(&fact("_", ":a/b", "{0}", is), &names(1, 0));
    for (parts, constant) in [
        ("[1 :b]", "'[1 :b]"),
        ("[]", "'[]"),
        ("{:a [1] :b '{:c 2}}", "'{:a [1] :b {:c 2}}"),
        ("`(f [1])", "'(f [1])"),
        ("(option [1])", "(option '[1])"),
    ] {
        assert_eq!(one(parts), one(constant), "{parts}");
        assert_eq!(
            read_back(&one(parts)),
            read_back(&reading(constant)),
            "{parts}"
        );
    }
    assert_ne!(one("[1 _]"), one("[1 '_]"));
    assert_ne!(one("[1 ... _]"), one("[1]"));
    let input = |input: &str| {
        let said = fact("_", ":a/b", "{0}", "{1}") + &format!("({input} dialog/f {{1}})");
        canonical_of(&said, &names(2, 0))
    };
    assert_ne!(input("{:a 1}"), input("'{:a 1}"));
    assert_eq!(input("{:a [1]}"), input("{:a '[1]}"));
    assert_eq!(input("[1]"), input("'[1]"));
}

/// A record is all there is wherever it stands, at any depth, unless it says
/// `... _`. So one of constants is the constant.
#[dialog_common::test]
fn it_reads_a_record_as_all_there_is() {
    let read = |is: &str| canonical_of(&fact("_", ":a/b", "{0}", is), &names(3, 0));
    let equal = |is: &str| {
        let said = fact("_", ":a/b", "{0}", "{1}") + &format!("({{1}} dialog/= {is})");
        canonical_of(&said, &names(3, 0))
    };
    for (one, other) in [
        ("{:k 1}", "'{:k 1}"),
        ("{}", "'{}"),
        ("{:k {:m 1}}", "'{:k {:m 1}}"),
        ("[{:k 1} 2]", "'[{:k 1} 2]"),
        ("{:k _ ... _}", "{:k _ ... {2}}"),
    ] {
        assert_eq!(read(one), read(other), "{one}");
        assert_eq!(equal(one), equal(other), "{one}");
    }
    for (one, other) in [
        ("{:k 1}", "{:k 1 ... _}"),
        ("{:k _}", "{:k _ ... _}"),
        ("{}", "{... _}"),
        ("{:k {:m _}}", "{:k {:m _ ... _}}"),
        ("[{:k 1} 2]", "[{:k 1 ... _} 2]"),
        ("`(a {:k _})", "`(a {:k _ ... _})"),
    ] {
        assert_ne!(read(one), read(other), "{one}");
        assert_ne!(equal(one), equal(other), "{one}");
    }
    // A number is put in its place in a record as in any other.
    let tied = |is: &str| {
        canonical_of(
            &(fact("_", ":a/b", "{0}", is) + "({1} dialog/= 1)"),
            &names(2, 0),
        )
    };
    assert_eq!(tied("{:k {1}}"), read("{:k 1}"));
    assert_eq!(tied("{:k {1} ... _}"), read("{:k 1 ... _}"));
    // After a backtick `(option ?0)` is what a form may leave out, which the
    // number says nothing of where the form does.
    assert_ne!(tied("`(a {:k (option {1})})"), read("`(a {:k (option 1)})"));
}

/// `5.0`, `5` and a signed `5` are one number, which a fact stores in one way.
/// So a rule that says one has the bytes of a rule that says another, and is
/// read back as one that says neither by its spelling.
#[dialog_common::test]
fn it_writes_one_number_in_one_way() {
    let of = |number: Value| {
        let canonical = with_shape(Shape::Term(Term::Constant(number))).canonical();
        let Ok(Value::Composite(canonical)) = canonical else {
            panic!("a composite");
        };
        canonical
    };
    let one = of(Value::UnsignedInt(5));
    for number in [Value::Float(5.0), Value::SignedInt(5)] {
        let other = of(number.clone());
        assert_eq!(other.to_bytes(), one.to_bytes(), "{number:?}");
        let read = read_back(&Value::Composite(other));
        assert_eq!(read, Shape::Term(Term::Constant(Value::UnsignedInt(5))));
    }
    assert_ne!(of(Value::Float(5.5)).to_bytes(), one.to_bytes());
}

/// A premise that says no layer is written with the one it reads, `:memory`,
/// or `:channel` where its relation ends with `!`. So there is one way to
/// write it, and `_`, which reads every layer, is another rule.
#[dialog_common::test]
fn it_tells_the_layers_apart() {
    let read = |layer| canonical_of(&fact(layer, ":a/b", "{0}", "_"), &names(1, 0));
    let layers = [":memory", ":channel", "_"].map(read);
    let distinct: BTreeSet<String> = layers
        .iter()
        .map(|rule| rule.reference().to_string())
        .collect();
    assert_eq!(distinct.len(), layers.len());

    let unsaid = "(deduce {:when #{(dialog/claim-one {:the :a/b :of ?0 :is _})} \
                  :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})";
    let refused = Definition::read(&value(unsaid));
    assert!(
        matches!(
            &refused,
            Err(ReadError::Expected {
                expected: Part::Premise,
                ..
            })
        ),
        "{refused:?}"
    );
}

/// What says one thing in two ways has one value, and what only looks so has
/// two.
#[dialog_common::test]
fn it_says_each_part_in_one_way() {
    let base = fact("_", ":a/b", "{0}", "{1}") + &fact("_", ":a/c", "{0}", "{2}");
    let with = |more: &str| canonical_of(&format!("{base} {more}"), &names(6, 0));
    for (one, other) in [
        ("({1} dialog/= 1)", "(1 dialog/= {1})"),
        // The one input of a formula, bare or by the name of its cell.
        (
            "({1} dialog/text-from {3})",
            "({:value {1}} dialog/text-from {3})",
        ),
        ("({1} dialog/< 1)", "(1 dialog/> {1})"),
        ("({1} dialog/>= 1)", "(1 dialog/<= {1})"),
        ("({1} dialog/< {2})", "({2} dialog/> {1})"),
        ("({1} dialog/>= {2})", "({2} dialog/<= {1})"),
        ("({1} dialog/= {2})", "({2} dialog/= {1})"),
        ("(unless ({1} dialog/= {2}))", "(unless ({2} dialog/= {1}))"),
        ("({1} dialog/= [{0} {2}])", "([{0} {2}] dialog/= {1})"),
        (
            "([{1} {0}] dialog/= [{2} {1}])",
            "([{2} {1}] dialog/= [{1} {0}])",
        ),
        ("((text {1}) dialog/= {2})", "({2} dialog/= (text {1}))"),
        (
            "(_ dialog/claim-one {:the :x/y :of {1} :is {3}})",
            "(_ dialog/claim-one {:the :x/y :of {1} :is _})",
        ),
        (
            "(_ dialog/claim-one {:the :x/y :of {1} :is (text {3})})",
            "(_ dialog/claim-one {:the :x/y :of {1} :is (text _)})",
        ),
        (
            "(_ dialog/claim-one {:the :x/y :of {1} :is _ :deduced {3}})",
            "(_ dialog/claim-one {:the :x/y :of {1} :is _})",
        ),
        (
            "({1} dialog/= {2}) ({2} dialog/= {1})",
            "({1} dialog/= {2})",
        ),
        (
            "(unless ({1} dialog/= {2})) (unless ({2} dialog/= {1}))",
            "(unless ({1} dialog/= {2}))",
        ),
        // One premise, once the variables that each names once are blanks.
        (
            "(_ dialog/claim-one {:the :x/y :of {1} :is {3}}) (_ dialog/claim-one {:the :x/y :of {1} :is {4}})",
            "(_ dialog/claim-one {:the :x/y :of {1} :is _})",
        ),
        // And then the entity both read is named once as well.
        (
            "(_ dialog/claim-one {:the :x/y :of {5} :is {3}}) (_ dialog/claim-one {:the :x/y :of {5} :is {4}})",
            "(_ dialog/claim-one {:the :x/y :of _ :is _})",
        ),
    ] {
        assert_eq!(with(one), with(other), "{one}");
    }
    for (one, other) in [
        ("({1} dialog/< {2})", "({2} dialog/< {1})"),
        (
            "({1} dialog/starts-with {2})",
            "({2} dialog/starts-with {1})",
        ),
        (
            "({3} dialog/claim-many {:the :x/y :of {1} :is _})",
            "(_ dialog/claim-many {:the :x/y :of {1} :is _})",
        ),
        (
            "(unless ({3} dialog/claim-one {:the :x/y :of {1} :is _}))",
            "(unless (_ dialog/claim-one {:the :x/y :of {1} :is _}))",
        ),
        (
            "({1} dialog/starts-with \"a\")",
            "(\"a\" dialog/starts-with {1})",
        ),
        (
            "([{1} {0}] dialog/= [{2} {1}])",
            "([{1} {0}] dialog/= [{1} {2}])",
        ),
        (
            "({3} dialog/claim-one {:the :x/y :of {1} :is _})",
            "(_ dialog/claim-one {:the :x/y :of {1} :is _})",
        ),
        (
            "(_ dialog/claim-one {:the :x/y :of {1} :is _ :deduced true})",
            "(_ dialog/claim-one {:the :x/y :of {1} :is _})",
        ),
        (
            "(_ dialog/claim-one {:the :x/y :of {1} :is (option {3})})",
            "(_ dialog/claim-one {:the :x/y :of {1} :is {3}})",
        ),
    ] {
        assert_ne!(with(one), with(other), "{one}");
    }
}

/// A number says the type it is seen through, and one with it is another rule
/// than one without: over a stored `4.3`, `(integer 4)` is found and `4` is
/// not. What is no number has no type, and a number with one is no premise.
#[dialog_common::test]
fn it_holds_the_type_of_a_number() {
    let kind = TypeWord::new(ValueType::SignedInt).expect("a word");
    let number = Term::Number {
        kind,
        value: Value::UnsignedInt(4),
    };
    assert_eq!(
        read_back(&reading("(integer 4)")),
        Shape::Term(number.clone())
    );
    let of = |is: &str| {
        let canonical = Definition::read(&reading(is)).map(|rule| rule.canonical());
        canonical.expect("a definition").expect("a value")
    };
    assert_ne!(of("(integer 4)"), of("4"));
    assert_ne!(of("(integer 4)"), of("(natural 4)"));
    assert_ne!(of("[(integer 4)]"), of("[4]"));

    for (form, part) in [
        (reading("(text \"a\")"), Part::Term),
        (reading("(text 4)"), Part::Term),
        (reading("(integer \"a\")"), Part::Term),
        (reading("(integer '4)"), Part::Term),
        (reading("([:done] 4)"), Part::Term),
        (concluding("(count (integer 4))"), Part::Fold),
        (holding("(integer 4)"), Part::Premise),
        (holding("(unless (integer 4))"), Part::Premise),
    ] {
        let refused = Definition::read(&form);
        assert!(
            matches!(&refused, Err(ReadError::Expected { expected, .. }) if *expected == part),
            "{form:?}: {refused:?}"
        );
    }

    let text = TypeWord::new(ValueType::String).expect("a word");
    for (kind, value) in [
        (text, Value::UnsignedInt(4)),
        (kind, Value::String("a".into())),
    ] {
        let refused = with_shape(Shape::Term(Term::Number { kind, value })).write();
        assert!(
            matches!(
                refused,
                Err(WriteError::Unwritable {
                    expected: Part::Term,
                    ..
                })
            ),
            "{refused:?}"
        );
    }
    let listed = Shape::List(items(vec![variable("1"), Shape::Term(number)]));
    let refused = with_shape(listed).write();
    assert!(matches!(refused, Err(WriteError::Quoted(_))), "{refused:?}");
}

/// Two rules that read alike have one name: a number seen through `float` is
/// the float nearest to it. `read` takes the other spelling, and it is not
/// the one that is stored. With no type the two are two numbers.
#[dialog_common::test]
fn it_says_a_number_of_a_type_as_the_one_the_type_has() {
    let read = |is: &str| fact(":memory", ":a/n", "?p", is);
    let of = |premises: &str, is: &str| ruled(premises, is);
    let (given, near) = ("9007199254740993", "9007199254740992");
    let (typed, kept) = (format!("(float {given})"), format!("(float {near})"));
    assert_eq!(of(&read(&typed), &typed), of(&read(&kept), &kept));
    assert_ne!(of(&read(given), "true"), of(&read(near), "true"));
    // Inside a value, where it is said twice, and through a tie.
    assert_eq!(
        of(&read(&format!("{{:k [{typed}]}}")), "true"),
        of(&read(&format!("{{:k [{kept}]}}")), "true")
    );
    let one = of(&read(&kept), "true");
    assert_eq!(of(&(read(&typed) + &read(&kept)), "true"), one);
    let tied = read("(float ?n)") + &format!("(?n dialog/= {given})");
    assert_eq!(of(&tied, "true"), one);
    assert_eq!(of(&tied, "(float ?n)"), of(&read(&kept), &kept));
    // Its place with no type has the number as it was given.
    assert_eq!(of(&tied, "?n"), of(&read(&kept), given));

    let mut parts = Vec::new();
    collect(&one, &mut parts);
    let near = near.parse::<u128>().expect("a number");
    let at = parts
        .iter()
        .position(|part| part.same_number(&Value::UnsignedInt(near)));
    let other = replaced(&one, &Value::UnsignedInt(near + 1), &mut at.expect("it"));
    let other = other.expect("a rule");
    assert!(Definition::read(&other).is_ok());
    assert!(matches!(
        Definition::read_canonical(&other),
        Err(CanonicalError::Other)
    ));
}

/// A type that does not have a number refuses it where the rule is written,
/// and rounds none.
#[dialog_common::test]
fn it_refuses_a_number_its_type_does_not_have() {
    for (kind, number) in [
        ("natural", Value::Float(4.3)),
        ("natural", Value::SignedInt(-4)),
        ("natural8", Value::UnsignedInt(300)),
        ("integer", Value::Float(4.3)),
        ("integer8", Value::SignedInt(-129)),
        ("integer", Value::UnsignedInt(u128::MAX)),
        ("decimal1", Value::Float(4.36)),
    ] {
        let kind = TypeWord::read(kind).expect("a word");
        let term = Term::Number {
            kind,
            value: number.clone(),
        };
        let rule = with_shape(Shape::Term(term));
        assert!(
            matches!(rule.write(), Err(WriteError::NotHeld(_))),
            "{kind} {number:?}"
        );
        assert!(
            matches!(
                rule.canonical(),
                Err(CanonicalError::Write(WriteError::NotHeld(_)))
            ),
            "{kind} {number:?}"
        );
        // Through a tie as well.
        let here = Value::UnsignedInt(424_242);
        let tied =
            holding(&(fact("_", ":a/n", "?p", &format!("({kind} ?n)")) + "(?n dialog/= 424242)"));
        let mut parts = Vec::new();
        collect(&tied, &mut parts);
        let mut at = parts.iter().position(|part| *part == here).expect("it");
        let tied = replaced(&tied, &number, &mut at).expect("a rule");
        let tied = Definition::read(&tied).expect("a definition");
        assert!(
            matches!(
                tied.canonical(),
                Err(CanonicalError::Write(WriteError::NotHeld(_)))
            ),
            "{kind} {number:?} by a tie"
        );
    }
    for (kind, number) in [
        ("natural8", "255"),
        ("natural", "4.0"),
        ("integer8", "-128"),
        ("decimal2", "4.36"),
        ("float", "4.3"),
    ] {
        let typed = format!("({kind} {number})");
        ruled(&fact(":memory", ":a/n", "?p", &typed), &typed);
    }
}

/// The canonical value of the rule of `premises` that concludes `is`.
fn ruled(premises: &str, is: &str) -> Value {
    let rule = value(&format!(
        "(deduce {{:when #{{(:memory dialog/claim-one {{:the :a/go :of ?p :is true}}) {premises}}}
                  :assert #{{(_ dialog/claim-one {{:the :c/d :of ?p :is {is}}})}}}})"
    ));
    let definition = Definition::read(&rule).expect("a definition");
    let canonical = definition.canonical().expect("a canonical value");
    assert!(
        Definition::read_canonical(&canonical).is_ok(),
        "{premises} {is}"
    );
    canonical
}

/// A number tied to a variable by `=` is one rule with the number in the place
/// of the variable, seen through the type the variable has there.
#[dialog_common::test]
fn it_puts_a_tied_number_in_its_place() {
    let read = |is: &str| fact(":memory", ":a/n", "?p", is);
    for (premises, is, in_place, written) in [
        (
            read("(integer ?n)") + "(?n dialog/= 4)",
            "true",
            read("(integer 4)"),
            "true",
        ),
        (
            read("(integer ?n)") + "(4 dialog/= ?n)",
            "(integer ?n)",
            read("(integer 4)"),
            "(integer 4)",
        ),
        (read("?n") + "(?n dialog/= 4)", "?n", read("4"), "4"),
        (
            read("?n") + "(?n dialog/= 4) (?n dialog/= 4.0)",
            "?n",
            read("4"),
            "4",
        ),
        // Each place has its own type.
        (
            read("(integer ?n)") + "(?n dialog/= 4)",
            "(float ?n)",
            read("(integer 4)"),
            "(float 4)",
        ),
        // Through other variables, either way round.
        (
            read("(integer ?n)") + "(?m dialog/= ?n) (?m dialog/= ?k) (4 dialog/= ?k)",
            "[?m ?k]",
            read("(integer 4)"),
            "[4 4]",
        ),
        (
            read("(integer ?n)") + "(?n dialog/= 4) (?m dialog/= 4) (?m dialog/= ?n)",
            "?m",
            read("(integer 4)"),
            "4",
        ),
        // In a formula, a comparison, a part of a value and an `unless`.
        (
            "({:of ?n :with 1} dialog/math-sum ?s) (?s dialog/> ?n) (?n dialog/= 4)".to_string(),
            "{:a [?n ?s]}",
            "({:of 4 :with 1} dialog/math-sum ?s) (?s dialog/> 4)".to_string(),
            "{:a [4 ?s]}",
        ),
        (
            format!("(unless {}) (?n dialog/= 4)", read("[(integer ?n) ?p]")),
            "true",
            format!("(unless {})", read("[(integer 4) ?p]")),
            "true",
        ),
        (
            read("`(a ?n ?m)") + "(?n dialog/= 4)",
            "`(b ?n ?m)",
            read("`(a 4 ?m)"),
            "`(b 4 ?m)",
        ),
        // One that says nothing.
        (read("_") + "(?n dialog/= 4)", "true", read("_"), "true"),
        (read("_") + "(4 dialog/= 4.0)", "true", read("_"), "true"),
    ] {
        assert_eq!(
            ruled(&premises, is),
            ruled(&in_place, written),
            "{premises} {is}"
        );
    }
}

/// A variable that stands where a number does not keeps its `=`, and so does
/// one tied to two numbers. The value is the same in any order.
#[dialog_common::test]
fn it_keeps_a_tie_where_no_number_can_stand() {
    let read = |is: &str| fact(":memory", ":a/n", "?p", is);
    let holds = |canonical: &Value, held: &str| {
        let mut parts = Vec::new();
        collect(canonical, &mut parts);
        let equal = Value::Symbol("dialog/=".parse().expect("a symbol"));
        assert!(parts.contains(&equal), "{held}: {canonical:?}");
    };
    for (premises, is) in [
        (fact(":memory", ":a/n", "?n", "?p"), "true"),
        (fact("?n", ":a/n", "?p", "_"), "true"),
        (read("[1 ... ?n]"), "true"),
        (read("(option ?n)"), "true"),
        (read("(text ?n)"), "true"),
        (read("([:a] ?n)"), "true"),
        (read("?n") + "(integer ?n)", "true"),
        (read("?n"), "(count ?n)"),
        (read("?m") + "(?n dialog/= 5)", "?n"),
        (
            "(:memory dialog/claim-max {:the :a/n :of ?p :is (integer ?n)})".to_string(),
            "?n",
        ),
        (
            "(:memory dialog/claim-one {:the {:domain :a.list :name ?n} :of ?p :is 1})".to_string(),
            "true",
        ),
    ] {
        let one = ruled(&format!("{premises} (?n dialog/= 4)"), is);
        holds(&one, &premises);
        assert_eq!(one, ruled(&format!("(4 dialog/= ?n) {premises}"), is));
    }
    // A type said in the `=` alone is part of the rule.
    let typed = ruled(&(read("?n") + "((integer ?n) dialog/= 4)"), "true");
    holds(&typed, "a type in the tie");
    assert_ne!(typed, ruled(&read("4"), "true"));

    // A rule keeps a premise that must hold.
    for premises in ["(?n dialog/= 4)", "(4 dialog/= 4)"] {
        let rule = value(&format!(
            "(deduce {{:when #{{{premises}}}
                      :assert #{{(_ dialog/claim-one {{:the :c/d :of a:1 :is 4}})}}}})"
        ));
        let canonical = Definition::read(&rule).map(|rule| rule.canonical());
        holds(
            &canonical.expect("a definition").expect("a value"),
            premises,
        );
    }
}

/// A chain of ties is followed once, not once for each of its links.
#[dialog_common::test]
fn it_follows_a_long_chain_of_ties() {
    let links = 2_000;
    let mut premises = format!("(?v{links} dialog/= 4) ");
    for at in 0..links {
        premises += &format!("(?v{at} dialog/= ?v{}) ", at + 1);
    }
    let read = |is: &str| fact(":memory", ":a/n", "?p", is);
    assert_eq!(
        ruled(&(premises + &read("(integer ?v0)")), "true"),
        ruled(&read("(integer 4)"), "true")
    );
}

/// Two reads that ask `:deduced` as one variable, one of them with a type, are
/// two, though each is left out where the variable is named nowhere else.
#[dialog_common::test]
fn it_tells_apart_the_types_deduced_is_asked_with() {
    let read = |asked: &str| {
        format!("(_ dialog/claim-one {{:the :x/y :of {{0}} :is _ :deduced {asked}}}) ")
    };
    let of = |said: String| canonical_of(&said, &names(2, 0));
    let bound = "(unless ({1} dialog/= 1))";
    let (bare, typed) = (read("{1}"), read("(boolean {1})"));
    assert_ne!(
        of(format!("{bare} {typed} {bound}")),
        of(format!("{bare} {bound}"))
    );
    assert_ne!(
        of(format!("{typed} {bound}")),
        of(format!("{bare} {bound}"))
    );
    assert_eq!(of(typed), of(bare));
}

/// A step that leaves a premise or a variable out can lead to the next, and a
/// peer can write a rule of nothing else. Each looks at what it changes and
/// not at the whole rule.
#[dialog_common::test]
fn it_follows_each_step_without_going_over_the_rule_again() {
    // Each premise is the one before with one more of its places blank, so
    // each is the next once that one variable is named by it alone.
    let count = 300;
    let mut premises = String::new();
    for from in 0..=count {
        let parts: Vec<String> = (0..=count)
            .map(|at| match at < from {
                true => "_".to_string(),
                false => format!("?s{at}"),
            })
            .collect();
        premises += &format!(
            "(_ dialog/claim-many {{:the :r/list :of ?0 :is [{}]}}) ",
            parts.join(" ")
        );
    }
    let rule = Definition::read(&holding(&premises)).expect("a definition");
    let blanks = vec!["_"; count + 1].join(" ");
    let last = format!("(_ dialog/claim-many {{:the :r/list :of ?0 :is [{blanks}]}})");
    let settled = super::settle::settled(&rule).expect("a definition");
    assert_eq!(settled.write(), Ok(holding(&last)));
}

/// The numbers are part of the format, so they do not move.
#[dialog_common::test]
fn it_numbers_as_the_format_says() {
    let (premises, count) = rings(&[2, 3]);
    let ring = canonical_of(&premises, &names(count, 0));
    let read = canonical_of(
        &(fact("{1}", ":a/b", "{0}", "[{2} ... {3}]") + "({2} dialog/< {3})"),
        &names(4, 0),
    );
    assert_eq!(
        [ring, read].map(|value| value.reference().to_string()),
        [
            "70ada5b31237bec384dd9fc517883a28e3ea260a4f7f20905085bb504c9a4033",
            "0b1b8a548b5ce2fe25acfe177c3509fd7b92fa8475c904b9508918cb64d6421c",
        ]
    );
}

/// One of random rules, by `seed`: up to seven premises and three writes over
/// five variables. Each place of a premise takes any of the ways the grammar
/// has to fill it, so many are refused. With `held` every second shape is one
/// of those.
fn random_rule(seed: &mut u64, held: &[&str]) -> String {
    fn one<'a>(seed: &mut u64, of: &[&'a str]) -> &'a str {
        *seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963);
        of[((*seed >> 33) % of.len() as u64) as usize]
    }
    const VARIABLES: [&str; 5] = ["{0}", "{1}", "{2}", "{3}", "{4}"];
    fn filled(seed: &mut u64, form: &str) -> String {
        let mut said = String::new();
        for part in form.split('?') {
            if !said.is_empty() {
                said.push_str(one(seed, &VARIABLES));
            }
            said.push_str(part);
        }
        said
    }
    const SHAPES: [&str; 27] = [
        "?",
        "?",
        "?",
        "_",
        "4",
        "4.0",
        "\"a\"",
        "?",
        "(integer ?)",
        "(natural8 ?)",
        "(text _)",
        "(float 4)",
        "(integer 4)",
        "[? ?]",
        "[? 1]",
        "[1 2]",
        "'[1 2]",
        "{:a ? :b ?}",
        "{:b [? 1] :a 2}",
        "{:a ? ... _}",
        "[? ... ?]",
        "`(? a 1)",
        "'(a b)",
        "(option ?)",
        "`(? [? 2])",
        "{:a (option ?)}",
        "(any ?)",
    ];
    const FACT: &str = "(LAYER PICK {:the THE :of ? :is SHAPE})";
    let fact = |seed: &mut u64, form: &str| {
        let form = form
            .replace("LAYER", one(seed, &["_", "_", ":memory", "?"]))
            .replace(
                "PICK",
                one(
                    seed,
                    &[
                        "dialog/claim-one",
                        "dialog/claim-one",
                        "dialog/claim-many",
                        "dialog/claim-max",
                    ],
                ),
            )
            .replace(
                "THE",
                one(seed, &[":a/b", ":a/b", ":a/c", "{:domain :a :name ?}"]),
            )
            .replace(
                "SHAPE",
                match held.is_empty() || one(seed, &["1", "22"]).len() == 1 {
                    true => one(seed, &SHAPES),
                    false => one(seed, held),
                },
            );
        filled(seed, &form)
    };
    let mut said = String::from(" ");
    for _ in 0..one(seed, &["1", "22", "333", "4444", "55555", "7777777"]).len() {
        let form = one(
            seed,
            &[
                FACT,
                FACT,
                FACT,
                FACT,
                "(unless (LAYER PICK {:the THE :of ? :is SHAPE}))",
                "(LAYER PICK {:the THE :of ? :is SHAPE :deduced ?})",
                "(? dialog/= SHAPE)",
                "(SHAPE dialog/= ?)",
                "(? dialog/< ?)",
                "(? dialog/>= 4)",
                "(unless (? dialog/= ?))",
                "(unless (? dialog/> SHAPE))",
                "(text ?)",
                "({:of ? :with ?} dialog/math-sum ?)",
                "(? dialog/text-length ?)",
                "([? ?] dialog/= [? ?])",
            ],
        );
        said.push_str(&fact(seed, form));
        said.push(' ');
    }
    let mut writes = String::from(" ");
    for _ in 0..one(seed, &["1", "1", "22", "333"]).len() {
        let form = "(LAYER dialog/claim-one {:the THE :of ? :is SHAPE})";
        writes.push_str(&fact(seed, form));
        writes.push(' ');
    }
    match one(seed, &["deduce", "deduce", "induce", "both", "fold"]) {
        "induce" => format!("(induce {{:when #{{{said}}} :retract #{{{writes}}} :on :a/b}})"),
        "both" => {
            format!("(induce {{:when #{{{said}}} :assert #{{{writes}}} :retract #{{{writes}}}}})")
        }
        "fold" => {
            let fold = one(seed, &["(count ?)", "(distinct ?)", "(list ? by ?)"]);
            let fold = filled(
                seed,
                &format!(" (_ dialog/claim-one {{:the :c/d :of ? :is {fold}}})"),
            );
            format!("(deduce {{:when #{{{said}}} :assert #{{{fold}}}}})")
        }
        _ => format!("(deduce {{:when #{{{said}}} :assert #{{{writes}}}}})"),
    }
}

/// Whether `rule`, a [`random_rule`], deduces in a layer a variable names.
fn deduces_in_a_variable(rule: &str) -> bool {
    let written = rule.split(":assert #{").nth(1);
    rule.starts_with("(deduce")
        && written.is_some_and(|written| {
            (0..5).any(|at| written.contains(&format!("({{{at}}} dialog/claim-one")))
        })
}

/// How many of `count` random rules have a canonical value, and one reference
/// of the references of them all. A rule that `skip` says is left out counts
/// as one with none.
fn names_of_random_rules(count: usize, held: &[&str], skip: fn(&str) -> bool) -> (usize, String) {
    let mut seed = 7;
    let mut all = Vec::new();
    let mut taken = 0;
    for _ in 0..count {
        let rule = random_rule(&mut seed, held);
        let [one, other] = [0, 3].map(|turn| {
            let mut said = rule.clone();
            for (at, name) in names(5, turn).iter().enumerate() {
                said = said.replace(&format!("{{{at}}}"), &format!("?{name}"));
            }
            let definition = Definition::read(&value(&said)).ok()?;
            let said = definition.canonical();
            if let Ok(value) = &said {
                assert!(Definition::read_canonical(value).is_ok(), "{rule}");
            }
            Some(said.ok()?.reference())
        });
        assert_eq!(one, other, "{rule}");
        let one = one.filter(|_| !skip(&rule));
        taken += usize::from(one.is_some());
        all.extend(one.map_or([0; 32], |reference| *reference.as_bytes()));
    }
    (taken, Value::Bytes(all).reference().to_string())
}

/// The names of the format do not move, over many rules, over many that hold
/// sets and tuples in quoted lists, and over many that hold sets and maps with
/// variables in them. A rule that deduces in a layer a variable names had none
/// before it was accepted, and moves none of the others. One of the ten
/// thousand has another since a rule says once what it says of two variables:
/// it holds `(?2 < ?2)` and `(?3 < ?3)`.
#[dialog_common::test]
fn it_gives_random_rules_the_names_it_gave() {
    let held = [
        "`(? #{1 2})",
        "`(? [1 2])",
        "`(a {:k #{1 2}} ?)",
        "`(#{} ... ?)",
        "`(? #{#{:a} [:a]})",
        "'(a #{1 2})",
        "'#{1 2}",
    ];
    // Sets with variables in them, and maps with one for a key.
    const HOLDING: [&str; 12] = [
        "`(a #{? (b ?)} ?)",
        "`(a {? c} ?)",
        "`#{? (quote ?)}",
        "`#{? ?}",
        "`#{#{? 1} #{? ?}}",
        "`#{[? 1] [? 2] 3}",
        "`#{? ... ?}",
        "`{? 1 ? 2}",
        "`{? ?}",
        "`{:a #{? {? ?}} :b ?}",
        "`{? #{? ?} ... _}",
        "`[#{? {:k #{?}}} ?]",
    ];
    assert_eq!(
        [
            names_of_random_rules(4_000, &[], deduces_in_a_variable),
            names_of_random_rules(2_000, &held, deduces_in_a_variable),
            names_of_random_rules(4_000, &HOLDING, deduces_in_a_variable),
        ],
        [
            (
                1_666,
                "5673d56d4e6a95fb11266515b8fd8ba90e65cfe1f54eaac6c0df2bcf63e70792".into()
            ),
            (
                872,
                "ef67fffb92d23394277ed353d497fac5c058cd556002445a2bca379b350c9efd".into()
            ),
            (
                842,
                "2760d79b200aef4f122a132e44d4b71cd004ec647b44de60bb5df1dbc902a8a4".into()
            )
        ]
    );
    assert_eq!(
        [
            names_of_random_rules(4_000, &[], |_| false),
            names_of_random_rules(2_000, &held, |_| false),
            names_of_random_rules(4_000, &HOLDING, |_| false),
        ],
        [
            (
                2_070,
                "d62b7d1c9e70a3205ca8bced303648999ce905622a2a7677c27b2da476d52d92".into()
            ),
            (
                1_077,
                "7f0eadb56d525aa11cf0bf7d9f43bce0f17eba5e21083a8b22f0cb7066f25dcd".into()
            ),
            (
                978,
                "e467f8c4fa94adc0d9c67d94876cadb95e8ac48a045b388f12055de587e92615".into()
            )
        ]
    );
}

/// A set and a tuple of the same members are two values, also where a variable
/// stands beside them, so the rules that read them have two names, and the
/// value of each is the canonical one.
#[dialog_common::test]
fn it_tells_a_set_from_a_tuple_beside_a_variable() {
    for (set, tuple) in [
        ("`(a #{1 2} ?1)", "`(a [1 2] ?1)"),
        ("`(a #{} ?1)", "`(a [] ?1)"),
        ("`(a {:k #{1 2}} ?1)", "`(a {:k [1 2]} ?1)"),
    ] {
        let [set, tuple] = [set, tuple].map(|is| {
            let read =
                format!("(_ dialog/claim-one {{:the :a/b :of ?0 :is {is}}}) (?1 dialog/< 9)");
            let definition = Definition::read(&holding(&read)).expect("a definition");
            let canonical = definition.canonical().expect("a canonical value");
            Definition::read_canonical(&canonical).expect("its own canonical value");
            canonical
        });
        assert_ne!(set.reference(), tuple.reference());
    }
}

/// A write that a definition holds twice is one.
#[dialog_common::test]
fn it_takes_a_write_given_twice_for_one() {
    let said = holding(
        "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1}) (_ dialog/claim-one {:the :a/b :of ?1 :is ?0})",
    );
    let mut definition = Definition::read(&said).expect("a definition");
    let once = definition.canonical().expect("a canonical value");
    if let Definition::Deduce(rule) = &mut definition {
        rule.assert.push(rule.assert[0].clone());
        rule.when.push(rule.when[0].clone());
    }
    assert_eq!(definition.canonical(), Ok(once));
}

/// A variable no write names of which is said only what is said of another says
/// nothing more: a rule with both is the rule with one. That goes for a layer
/// alone, for what a layer or an entity holds together, under `unless`, and for
/// what is left alike once another is left out.
#[dialog_common::test]
fn it_says_once_what_it_says_of_two_variables() {
    let read = |layer: &str, the: &str, of: &str, is: &str| {
        format!("({layer} dialog/claim-one {{:the {the} :of {of} :is {is}}}) ")
    };
    let alone = |name: &str, is: &str| {
        read("_", ":a/b", "?0", &format!("?{name}")) + &read("_", ":a/c", &format!("?{name}"), is)
    };
    let absent = |name: &str| {
        read("_", ":a/b", "?0", &format!("?{name}"))
            + &format!("(unless (_ dialog/claim-one {{:the :a/c :of ?{name} :is 7}})) ")
    };
    let equal = |name: &str| read("_", ":a/b", "?0", name) + &format!("(?0 dialog/= {name}) ");
    for (one, both) in [
        (
            read("?1", ":a/b", "?0", "7"),
            read("?1", ":a/b", "?0", "7") + &read("?2", ":a/b", "?0", "7"),
        ),
        (
            read("?1", ":a/b", "?0", "7") + &read("?1", ":a/c", "?0", "_"),
            read("?1", ":a/b", "?0", "7")
                + &read("?1", ":a/c", "?0", "_")
                + &read("?2", ":a/c", "?0", "_")
                + &read("?2", ":a/b", "?0", "7"),
        ),
        (
            alone("1", "_"),
            alone("1", "?4") + &alone("2", "?4") + &alone("3", "_"),
        ),
        (absent("1"), absent("1") + &absent("2")),
        (equal("?1"), equal("?1") + &equal("?2")),
    ] {
        let [one, both] = [one, both].map(|said| {
            let read = Definition::read(&holding(&said)).expect("a definition");
            read.canonical().expect("a canonical value")
        });
        assert_eq!(one, both);
        Definition::read_canonical(&one).expect("its own canonical value");
    }
}

/// Two variables stay two where more is said of one, where a premise names both,
/// and where a write names one of them.
#[dialog_common::test]
fn it_keeps_two_variables_that_differ() {
    let read = |the: &str, of: &str, is: &str| {
        format!("(_ dialog/claim-one {{:the {the} :of {of} :is {is}}}) ")
    };
    let two = |name: &str| read(":a/b", "?0", name) + &read(":a/c", name, "7");
    for said in [
        two("?1") + &two("?2") + &read(":a/d", "?2", "8"),
        two("?1") + &two("?2") + "(?1 dialog/< ?2)",
        two("?1") + &two("?2") + &read(":a/d", "?1", "?2") + &read(":a/d", "?2", "?1"),
        two("?1") + &two("?0"),
    ] {
        let count = said.matches("(_ dialog/claim-one").count() + said.matches("dialog/<").count();
        let read = Definition::read(&holding(&said)).expect("a definition");
        let settled = super::settle::settled(&read).expect("a definition");
        let Definition::Deduce(rule) = settled else {
            panic!("a deduction")
        };
        assert_eq!(rule.when.len(), count, "{said}");
    }
}

/// A definition made in memory may hold a member of a set twice, or say a part
/// twice with its sets in another order. It is one with that which says each
/// once, in a premise and in a write.
#[dialog_common::test]
fn it_takes_a_member_of_a_set_given_twice_for_one() {
    const SET: &str = "`#{[?1 ?2] [?2 ?3] [?3 ?1] [?2 7]}";
    fn set(is: &mut Shape) -> &mut Vec<Shape> {
        match is {
            Shape::Set(members) => members,
            other => panic!("{other:?} is no set"),
        }
    }
    fn read(rule: &mut Deduce, at: usize) -> &mut Vec<Shape> {
        match &mut rule.when[at] {
            Member::Holds(Premise::Fact(fact)) => set(&mut fact.is),
            other => panic!("{other:?} is no fact"),
        }
    }
    fn written(rule: &mut Deduce, at: usize) -> &mut Vec<Shape> {
        match &mut rule.assert[at].is {
            Written::Each(is) => set(is),
            other => panic!("{other:?} is no value"),
        }
    }
    fn again(members: &mut Vec<Shape>) {
        members.push(members[0].clone());
    }
    type Change = fn(&mut Deduce);
    let changes: [(&str, Change); 8] = [
        ("a member read twice", |rule| again(read(rule, 0))),
        ("the members read in another order", |rule| {
            read(rule, 0).reverse()
        }),
        ("a premise twice, in another order", |rule| {
            rule.when.push(rule.when[0].clone());
            read(rule, 1).reverse();
        }),
        ("a premise twice, one with a member twice", |rule| {
            rule.when.push(rule.when[0].clone());
            again(read(rule, 1));
        }),
        ("a member written twice", |rule| again(written(rule, 0))),
        ("the members written in another order", |rule| {
            written(rule, 0).reverse()
        }),
        ("a write twice, in another order", |rule| {
            rule.assert.push(rule.assert[0].clone());
            written(rule, 1).reverse();
        }),
        ("a write twice, one with a member twice", |rule| {
            rule.assert.push(rule.assert[0].clone());
            again(written(rule, 1));
        }),
    ];
    let said = value(&format!(
        "(deduce {{:when #{{(_ dialog/claim-one {{:the :a/b :of ?0 :is {SET}}})}} \
         :assert #{{(_ dialog/claim-one {{:the :c/d :of ?0 :is {SET}}})}}}})"
    ));
    let definition = Definition::read(&said).expect("a definition");
    let once = definition.canonical().expect("a canonical value");
    for (what, change) in changes {
        let mut other = definition.clone();
        let Definition::Deduce(rule) = &mut other else {
            panic!("no deduction");
        };
        change(rule);
        assert_eq!(other.canonical(), Ok(once.clone()), "{what}");
    }
}

/// An `unless` over one fact of two relations leaves out what holds both, and
/// two of one relation each leave out what holds either: two rules.
#[dialog_common::test]
fn it_tells_one_absent_pair_from_two_absent_facts() {
    let fact = |the: &str, is: &str| format!("(_ dialog/claim-one {{:the {the} :of ?0 :is {is}}})");
    let (a, c) = (fact(":m/a", "5"), fact(":m/c", "3"));
    let two = holding(&format!("(unless {a}) (unless {c})"));
    let two = Definition::read(&two).expect("a definition");
    two.canonical().expect("a canonical value");
    let one = |held: &str| Definition::read(&holding(&format!("(unless #{{{held}}})")));
    let both = one(&format!("{a} {c}")).expect("a definition");
    let name = both.canonical().expect("a canonical value");
    assert_ne!(Ok(&name), two.canonical().as_ref());
    assert_eq!(
        Definition::read(&name).expect("reads").canonical(),
        Ok(name)
    );
    // Facts alone, and two: one is said without the set.
    for held in [
        "",
        &a,
        &format!("{a} (?0 dialog/= 5)"),
        &format!("{a} (natural ?0)"),
    ] {
        assert!(
            matches!(one(held), Err(ReadError::Expected { .. })),
            "{held}"
        );
    }
}

/// Which variables one `unless` says, and in which order its facts are said, is
/// nothing of the rule: one name. Facts that say the same are one, and of one
/// alone the set is left out.
#[dialog_common::test]
fn it_says_the_facts_of_one_unless_in_one_way() {
    let fact = |the: &str, of: &str, is: &str| {
        format!("(_ dialog/claim-one {{:the {the} :of {of} :is {is}}})")
    };
    let name = |held: &str| {
        let said = holding(&format!(
            "(_ dialog/claim-one {{:the :x/y :of ?0 :is ?1}}) {held}"
        ));
        let said = Definition::read(&said).expect("a definition");
        said.canonical().expect("a canonical value")
    };
    let set = |facts: &[String]| format!("(unless #{{{}}})", facts.join(" "));
    let of = |of: &str| [fact(":m/a", of, "?1"), fact(":m/c", of, "_")];
    let same = name(&set(&of("?5")));
    let twice = format!("{} {}", set(&of("?5")), set(&of("?5")));
    assert_eq!(name(&twice), same);
    assert_eq!(name(&set(&of("?9"))), same);
    let [a, c] = of("?5");
    assert_eq!(name(&set(&[c.clone(), a.clone()])), same);
    let more = fact(":m/c", "?5", "?7");
    assert_eq!(name(&set(&[more, c, a])), same);
    assert_ne!(name(&set(&of("?0"))), same);
    let one = set(&[fact(":m/a", "?5", "?7"), fact(":m/a", "?5", "?8")]);
    let one = name(&one);
    assert_eq!(one, name(&format!("(unless {})", fact(":m/a", "_", "_"))));
}

/// The items of `{0}`, named from `from`, each of three tags that differ. With
/// `linked` no two items are the same either.
fn tagged(from: usize, items: usize, linked: bool) -> (String, usize) {
    let mut said = String::new();
    let differ = |one: usize, other: usize| format!("(unless ({{{one}}} dialog/= {{{other}}})) ");
    for item in 0..items {
        let at = from + item * 4;
        said.push_str(&fact("_", ":l/item", "{0}", &format!("{{{at}}}")));
        for tag in at + 1..at + 4 {
            said.push_str(&fact(
                "_",
                ":i/tag",
                &format!("{{{at}}}"),
                &format!("{{{tag}}}"),
            ));
            for other in at + 1..tag {
                said.push_str(&differ(other, tag));
            }
        }
        for other in (0..item).filter(|_| linked) {
            said.push_str(&differ(from + other * 4, at));
        }
    }
    (said, from + items * 4)
}

/// The items of `{0}`, no two of them the same, each with one tag under 9.
fn apart(items: usize) -> (String, usize) {
    let mut said = String::new();
    for item in 0..items {
        let at = 1 + item * 2;
        said.push_str(&fact("_", ":l/item", "{0}", &format!("{{{at}}}")));
        said.push_str(&fact(
            "_",
            ":i/tag",
            &format!("{{{at}}}"),
            &format!("{{{}}}", at + 1),
        ));
        said.push_str(&format!("({{{}}} dialog/< 9) ", at + 1));
        for other in 0..item {
            said.push_str(&format!(
                "(unless ({{{}}} dialog/= {{{at}}})) ",
                1 + other * 2
            ));
        }
    }
    (said, 1 + items * 2)
}

/// Many variables that do the same are numbered without each of their orders
/// tried: in pieces of their own, joined, and one beside the other.
#[dialog_common::test]
fn it_numbers_many_variables_that_do_the_same() {
    let (branches, from) = branches(100, 2);
    let (items, count) = tagged(from, 6, false);
    for (premises, count) in [
        tagged(1, 12, false),
        tagged(1, 8, true),
        apart(25),
        rings(&[3, 4, 5, 6, 7, 8, 9]),
        rings(&[100]),
        (branches + &items, count),
    ] {
        let one = canonical_of(&premises, &names(count, 0));
        assert_eq!(canonical_of(&premises, &names(count, 5)), one);
    }
}

/// A rule of `count` variables, each beside each of `steps` further on, taken
/// around, and beside those it is so far from.
fn around(count: usize, steps: &[usize]) -> (String, usize) {
    let mut said = String::new();
    for at in 0..count {
        for step in steps {
            for other in [(at + step) % count, (at + count - step) % count] {
                said.push_str(&fact(
                    "_",
                    ":r/beside",
                    &format!("{{{at}}}"),
                    &format!("{{{other}}}"),
                ));
            }
        }
    }
    (said, count)
}

/// The rule of `premises` by the `names` given.
fn named_by(premises: &str, names: &[String]) -> Definition {
    let mut said = premises.to_string();
    for (at, name) in names.iter().enumerate() {
        said = said.replace(&format!("{{{at}}}"), &format!("?{name}"));
    }
    Definition::read(&holding(&said)).expect("a definition")
}

/// How much is done for the names an author gave differs from one to another,
/// on both sides of the bound. Whether the rule is refused does not: it is
/// decided by the canonical value.
#[dialog_common::test]
fn it_refuses_a_rule_by_any_name_or_by_none() {
    let (mut crossed, mut refused) = (0, 0);
    for (count, steps) in [
        (200, &[1][..]),
        (120, &[1]),
        (80, &[1, 2]),
        (50, &[1, 5, 9]),
    ] {
        let (premises, count) = around(count, steps);
        let answers: Vec<_> = (0..12)
            .map(|turn| {
                let definition = named_by(&premises, &names(count, turn));
                let value = settle::settled(&definition).unwrap().write().unwrap();
                let within =
                    canonical::numbered(&mut canonical::opened(&value), number::BOUND).is_ok();
                (within, definition.canonical())
            })
            .collect();
        let (_, first) = &answers[0];
        assert!(
            answers.iter().all(|(_, answer)| answer == first),
            "{count} {steps:?}"
        );
        let within = answers.iter().filter(|(within, _)| *within).count();
        crossed += usize::from(within > 0 && within < answers.len());
        match first {
            Ok(value) => {
                let read = Definition::read_canonical(value).expect("a canonical value");
                assert_eq!(read.canonical().as_ref(), Ok(value));
            }
            Err(error) => {
                assert_eq!(error, &CanonicalError::Alike);
                refused += 1;
            }
        }
    }
    assert!(crossed > 1, "{crossed}");
    assert!(refused > 0);
}

/// A value that says a rule in another way than its canonical one is not taken
/// for it.
#[dialog_common::test]
fn it_reads_a_canonical_value_alone() {
    let (premises, count) = rings(&[3, 4]);
    let definition = named_by(&premises, &names(count, 3));
    let canonical = definition.canonical().expect("a canonical value");
    assert!(
        Definition::read_canonical(&canonical)
            .is_ok_and(|read| read.write().as_ref() == Ok(&canonical))
    );
    assert_eq!(
        Definition::read_canonical(&definition.write().expect("a value")),
        Err(CanonicalError::Other)
    );
    assert!(matches!(
        Definition::read_canonical(&Value::Boolean(true)),
        Err(CanonicalError::Read(_))
    ));
}

/// What is done to number one rule has a bound.
#[dialog_common::test]
fn it_refuses_a_rule_that_takes_too_much_to_number() {
    let mut said = String::new();
    for at in 0..3_000 {
        let next = (at + 1) % 3_000;
        said.push_str(&fact(
            "_",
            ":ring/next",
            &format!("?{at}"),
            &format!("?{next}"),
        ));
    }
    let definition = Definition::read(&holding(&said)).expect("a definition");
    assert_eq!(definition.canonical(), Err(CanonicalError::Alike));
    // Forty items, no two of them the same.
    let (premises, count) = apart(40);
    let definition = named_by(&premises, &names(count, 0));
    assert_eq!(definition.canonical(), Err(CanonicalError::Alike));
}
