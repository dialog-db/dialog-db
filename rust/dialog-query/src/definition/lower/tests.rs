use super::*;
use crate::attribute::AttributeStatement;
use crate::corpus::CorpusRelation;
use crate::definition::tests::{collect, replaced, value};
use crate::definition::{BuildError, Claimed, Names, Part, ReadError, TypeWord, Unsayable};
use crate::premise::Premise as EnginePremise;
use crate::query::{Application as _, Output as _};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{ConceptQuery, Match, Negation};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::{Value as Json, json};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn definition(text: &str) -> Definition {
    Definition::read(&value(text)).unwrap_or_else(|error| panic!("{text}: {error}"))
}

fn deduced(text: &str) -> DeductiveRule {
    rule(&definition(text))
}

fn rule(form: &Definition) -> DeductiveRule {
    match form.lower() {
        Ok(Lowered::Deduce(rule)) => *rule,
        other => panic!("{form:?}: {other:?}"),
    }
}

fn refused(text: &str) -> LowerError {
    match definition(text).lower() {
        Err(error) => error,
        Ok(rule) => panic!("{text}: {rule:?}"),
    }
}

/// A deduction of `:c/d` of `?0` from `when`.
fn concluding(when: &str, is: &str) -> String {
    format!(
        "(deduce {{:when #{{{when}}} :assert #{{(_ dialog/claim-one {{:the :c/d :of ?0 :is {is}}})}}}})"
    )
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, cardinality: &str, of: Json, is: Json) -> Json {
    json!({ "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
            "where": { "of": of, "is": is } })
}

/// The deduction of `:c/d` of `?0`, `?1`, as the engine's own spelling says it.
fn spelled(when: Json, unless: Json) -> DeductiveRule {
    let compiled = said_by_the_engine(when, unless).compile();
    compiled.expect("a rule that plans")
}

fn said_by_the_engine(when: Json, unless: Json) -> DeduceDescriptor {
    serde_json::from_value(json!({
        "deduce": [{ "attribute": { "the": "c/d" }, "of": var("?0"), "is": var("?1") }],
        "when": when,
        "unless": unless,
    }))
    .expect("a rule")
}

/// The guide's effect is the rule the engine's own spelling of it is,
/// whether it fires on one relation or on several.
#[dialog_common::test]
fn it_lowers_the_effect_of_the_guide() {
    const FORM: &str = "(induce
           {:when   #{(:channel dialog/claim-one
                        {:the :demo.grocery/toggle :of _ :is {:item (entity ?0) ... _}})
                      (:memory dialog/claim-one
                        {:the :demo.grocery/done :of ?0 :is (boolean ?1)})
                      (?1 dialog/boolean-not ?2)}
            :assert #{(:memory dialog/claim-one {:the :demo.grocery/done :of ?0 :is ?2})}
            :on     ON})";
    let of = |name: &str, kind: ValueType| {
        serde_json::to_value(EngineTerm::<Any>::typed_var(name, Kind::from(kind))).expect("a term")
    };
    let within = |mut read: Json, layer: &str| {
        read["where"]["in"] = json!({ "entity:": layer });
        read
    };
    let mut descriptor: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": [{ "attribute": { "the": "demo.grocery/done", "in": "memory:" },
                                 "of": var("a"), "is": var("c") }] },
        "when": [
            within(read("demo.grocery/toggle", "one", json!({ "?": {} }), json!({ "match": {
                "map": [[{ "text:": "item" }, of("a", ValueType::Entity)]], "...": { "?": {} } } })),
                "channel:"),
            within(read("demo.grocery/done", "one", var("a"), of("b", ValueType::Boolean)), "memory:"),
            { "assert": "boolean/not", "where": { "value": var("b"), "is": var("c") } },
        ],
    }))
    .expect("a rule");
    let (toggle, done) = ("demo.grocery/toggle", "demo.grocery/done");
    for (on, relations) in [
        (format!(":{toggle}"), vec![toggle]),
        (format!("#{{:{done} :{toggle}}}"), vec![toggle, done]),
    ] {
        let form = definition(&FORM.replace("ON", &on));
        let Ok(Lowered::Induce(rule)) = form.lower() else {
            panic!("an induction: {:?}", form.lower());
        };
        descriptor.induce.label.trigger = Trigger::new(relations.into_iter().map(String::from));
        let expected = descriptor.clone().compile().expect("a rule");
        assert_eq!(rule.this(), expected.this(), "{on}");
    }
}

/// Each kind of premise is the engine's own.
#[dialog_common::test]
fn it_lowers_each_premise_to_the_engine_s() {
    let the = |is: Json| read("a/b", "one", var("?0"), is);
    let with = |mut read: Json, key: &str, held: Json| {
        read["where"][key] = held;
        read
    };
    let picked = |pick: &str| {
        let mut read = the(var("?1"));
        read["assert"]["pick"] = json!({ "aggregate": pick, "listed": [] });
        read
    };
    let entry = |keyed: &str, key: Json| {
        json!({ "assert": { "the": { "domain": "a.list", "keyed": keyed }, "cardinality": "one" },
                "where": { "of": var("?0"), "is": var("?1"), "key": key } })
    };
    let constraint =
        |name: &str| json!({ "assert": name, "where": { "of": var("?1"), "with": 3 } });
    let one = "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})";
    let cases: Vec<(String, Json)> = vec![
        (one.into(), json!([the(var("?1"))])),
        (
            "(_ dialog/claim-many {:the :a/b :of ?0 :is ?1})".into(),
            json!([read("a/b", "many", var("?0"), var("?1"))]),
        ),
        (
            "(_ dialog/claim-max {:the :a/b :of ?0 :is ?1})".into(),
            json!([picked("max")]),
        ),
        (
            "(_ dialog/claim-min {:the :a/b :of ?0 :is ?1})".into(),
            json!([picked("min")]),
        ),
        (
            "(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1})".into(),
            json!([with(the(var("?1")), "in", json!({ "entity:": "memory:" }))]),
        ),
        (
            "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1 :deduced true})".into(),
            json!([with(the(var("?1")), "deduced", json!(true))]),
        ),
        (
            "(_ dialog/claim-one {:the {:domain :a.list :name \"k\"} :of ?0 :is ?1})".into(),
            json!([entry("dictionary", json!({ "text:": "k" }))]),
        ),
        (
            "(_ dialog/claim-one {:the {:domain :a.list :name _ :by :position} :of ?0 :is ?1})".into(),
            json!([entry("sequence", var("any"))]),
        ),
        (
            format!("{one} (?1 dialog/< 3)"),
            json!([the(var("?1")), constraint("<")]),
        ),
        (
            format!("{one} (?1 dialog/<= 3)"),
            json!([the(var("?1")), constraint("<=")]),
        ),
        (
            format!("{one} (?1 dialog/> 3)"),
            json!([the(var("?1")), constraint(">")]),
        ),
        (
            format!("{one} (?1 dialog/>= 3)"),
            json!([the(var("?1")), constraint(">=")]),
        ),
        (
            format!("{one} (?1 dialog/starts-with \"a\")"),
            json!([the(var("?1")), { "assert": "starts-with",
                "where": { "of": var("?1"), "prefix": { "text:": "a" } } }]),
        ),
        (
            "(_ dialog/claim-one {:the :a/b :of ?0 :is (option ?2)}) \
             (_ dialog/claim-one {:the :a/f :of ?0 :is _}) ({:source ?2 :fallback \"-\"} dialog/coalesce ?1)"
                .into(),
            json!([
                { "assert": { "the": { "symbol:": "a/b" }, "cardinality": "one", "optional": true },
                  "where": { "of": var("?0"), "is": var("?2") } },
                read("a/f", "one", var("?0"), json!({ "?": {} })),
                { "assert": "coalesce", "where": {
                    "source": var("?2"), "fallback": { "text:": "-" }, "is": var("?1") } },
            ]),
        ),
        (
            format!("{one} (natural ?1)"),
            json!([the(var("?1")), { "assert": "type", "where": {
                "of": var("?1"), "is": Kind::from(ValueType::UnsignedInt) } }]),
        ),
    ];
    for (when, engine) in cases {
        let rule = deduced(&concluding(&when, "?1"));
        assert_eq!(rule.this(), spelled(engine, json!([])).this(), "{when}");
        // So is what its one value says.
        let form = definition(&concluding(&when, "?1"));
        let canonical = Definition::read(&form.canonical().expect("a value")).expect("a rule");
        assert_eq!(self::rule(&canonical).this(), rule.this(), "{when}");
    }
    assert_eq!(
        deduced(&concluding(
            &format!("{one} (unless (_ dialog/claim-one {{:the :a/e :of ?1 :is _}}))"),
            "?1"
        ))
        .this(),
        spelled(
            json!([the(var("?1"))]),
            json!([read("a/e", "one", var("?1"), json!({ "?": {} }))])
        )
        .this()
    );
}

/// What a definition can say and no rule can run is refused, with the reason
/// of its own.
#[dialog_common::test]
fn it_refuses_what_the_engine_does_not_run() {
    let one = "(_ dialog/claim-one {:the :a/b :of ?0 :is ?1})";
    let when = |held: &str| refused(&concluding(&format!("{one} {held}"), "?1"));
    let is = |held: &str| refused(&concluding(one, held));
    let induce = |body: &str| refused(&format!("(induce {{:when #{{{one}}} {body}}})"));

    assert_eq!(refused(&concluding("", "1")), LowerError::NoPremise);
    assert_eq!(
        refused(&concluding(
            "(unless (_ dialog/claim-one {:the :a/b :of a:1 :is _}))",
            "1"
        )),
        LowerError::NoPremise
    );
    assert_eq!(
        when("(unless (_ dialog/claim-one {:the :a/c :of ?0 :is ?9}))"),
        LowerError::UnboundInUnless("9".into())
    );
    assert_eq!(is("?9"), LowerError::UnboundInWrite("9".into()));
    assert_eq!(
        when("(unless ((text ?1) dialog/= \"a\"))"),
        LowerError::TypedInUnless("(text ?1)".into())
    );
    assert_eq!(
        when("(unless ({:of 1 :by ?1} dialog/math-quotient ?1))"),
        LowerError::QuotientInUnless
    );
    for open in [
        "({:of 1 :by ?1} dialog/math-quotient ?2)",
        "({:of ?1 :by 2} dialog/math-quotient ?2)",
        "(?9 dialog/= ?1) ({:of ?9 :by 2} dialog/math-quotient ?2)",
        "(unless ({:of ?1 :by 2} dialog/math-quotient _))",
    ] {
        assert!(
            matches!(when(open), LowerError::OpenQuotient(name) if name == "1" || name == "9"),
            "{open}"
        );
    }
    assert_eq!(
        induce(":retract #{(:channel dialog/claim-one {:the :a/go :of ?0 :is ?1})}"),
        LowerError::RetractsCommand
    );
    assert_eq!(
        induce(":assert #{(:memory dialog/claim-one {:the :a/n :of ?0 :is (count ?1)})}"),
        LowerError::FoldInInduction
    );
    assert_eq!(
        when("(?1 dialog/math-nothing ?2)"),
        LowerError::UnknownFormula("dialog/math-nothing".into())
    );
    assert_eq!(
        when("(?1 dialog/syntax-read ?2)"),
        LowerError::UnknownFormula("dialog/syntax-read".into())
    );
    assert!(matches!(
        when("({:of ?1 :plus 1} dialog/math-sum ?2)"),
        LowerError::UnknownCell { cell, .. } if cell == "plus"
    ));
    assert!(matches!(
        when("({:of ?1} dialog/math-sum ?2)"),
        LowerError::MissingCell { cell, .. } if cell == "with"
    ));
    assert!(matches!(
        when("(?1 dialog/math-sum ?2)"),
        LowerError::MissingCell { cell, .. } if cell == "with"
    ));
    assert!(matches!(
        when("({:source ?1} dialog/coalesce ?2)"),
        LowerError::MissingCell { cell, .. } if cell == "fallback"
    ));
    assert!(matches!(
        when("(_ dialog/claim-one {:the :a/B :of ?0 :is ?1})"),
        LowerError::Relation { relation, .. } if relation == "a/B"
    ));
    assert!(matches!(
        induce(":assert #{(:memory dialog/claim-one {:the :a/n :of ?0 :is ?1})} :on :a/other"),
        LowerError::Rule(TypeError::TypeInference { .. })
    ));
    assert!(matches!(
        when("(_ dialog/claim-one {:the :a/c :of ?0 :is (text ?2)}) (natural ?2)"),
        LowerError::Rule(_)
    ));

    for (held, kind, number) in [
        ("(integer ?1) (?1 dialog/= 1.5)", "integer", "1.5"),
        (
            "(1.5 dialog/= ?1) (?2 dialog/= ?1) (integer ?2)",
            "integer",
            "1.5",
        ),
        ("(natural ?1) (?1 dialog/= -4)", "natural", "-4"),
        ("((natural8 ?1) dialog/= 300)", "natural8", "300"),
    ] {
        assert!(
            matches!(
                when(held),
                LowerError::NotOfType { kind: said, number: held, .. }
                    if said == kind && held == number
            ),
            "{held}: {}",
            when(held)
        );
    }
    // A float has its nearest to any number.
    deduced(&concluding(
        &format!("{one} (float ?1) (?1 dialog/= 0.1)"),
        "?1",
    ));
    deduced(&concluding(
        &format!("{one} (integer ?1) (?1 dialog/= 4)"),
        "?1",
    ));

    // What a rule about syntax alone says, wherever it stands.
    let of_a = |held: &str| format!("(_ dialog/claim-one {{:the :a/c :of ?0 :is {held}}})");
    for (held, said) in [
        (of_a("(count ?2)"), OfSyntax::Gathered),
        (of_a("(distinct ?2)"), OfSyntax::Gathered),
        ("(keyword ?1)".into(), OfSyntax::Node),
        ("(unless (keyword ?1))".into(), OfSyntax::Node),
        (of_a("`(... ?2 b ... ?3)"), OfSyntax::Spread),
        (of_a("`(a #{(... (... ?2 b ... ?3))})"), OfSyntax::Spread),
        (of_a("`(a {?2 ?3})"), OfSyntax::Entry),
        (of_a("`(a {:k ?4 ... {?2 ?3}})"), OfSyntax::Entry),
    ] {
        let error = when(&held);
        assert!(
            matches!(&error, LowerError::OfSyntax { what, .. } if *what == said),
            "{held}: {error}"
        );
    }
    for (written, said) in [
        ("`(... ?1 b ... ?1)", OfSyntax::Spread),
        ("`(a {?1 1})", OfSyntax::Entry),
    ] {
        let error = is(written);
        assert!(
            matches!(&error, LowerError::OfSyntax { what, .. } if *what == said),
            "{written}: {error}"
        );
    }
    let Definition::Deduce(mut named) = definition(&concluding(one, "`(:a/c ?1)")) else {
        panic!("a deduction");
    };
    let claimed = Claimed {
        the: "a/c".parse().expect("a relation"),
        many: true,
        kind: Value::Boolean(true),
    };
    named.names.insert("a/c".into(), vec![claimed]);
    assert!(matches!(
        Definition::Deduce(named).lower(),
        Err(LowerError::OfSyntax {
            what: OfSyntax::Names,
            ..
        })
    ));

    let place = |error: LowerError| match error {
        LowerError::Misplaced { place, .. } => place,
        other => panic!("{other:?}"),
    };
    for (error, expected) in [
        (
            when("(_ dialog/claim-one {:the :a/c :of (text ?0) :is _})"),
            Place::Entity,
        ),
        (
            when("(_ dialog/claim-one {:the :a/c :of ?0 :is _ :deduced 1})"),
            Place::Deduced,
        ),
        (
            when("(_ dialog/claim-one {:the {:domain :a.list :name 1} :of ?0 :is _})"),
            Place::Key,
        ),
        (
            when(
                "(_ dialog/claim-one {:the {:domain :a.list :name \"no position\" :by :position} :of ?0 :is _})",
            ),
            Place::Key,
        ),
        (
            when("(_ dialog/claim-one {:the :a/c :of ?0 :is {:k _ ... (text ?2)}})"),
            Place::Rest,
        ),
        (
            when("(_ dialog/claim-one {:the :a/c :of ?0 :is (option [?2])})"),
            Place::Optional,
        ),
        (when("({:k ?1} dialog/< 3)"), Place::Compared),
        (when("(?1 dialog/starts-with 3)"), Place::Prefix),
        (
            when("({:of [?1] :with 1} dialog/math-sum ?2)"),
            Place::Number,
        ),
        (
            when("({:source [?1] :fallback 1} dialog/coalesce ?2)"),
            Place::Coalesced,
        ),
        (when("(text _)"), Place::Typed),
        (is("_"), Place::Written),
        (is("{:k _}"), Place::Written),
    ] {
        assert_eq!(place(error), expected);
    }
}

/// A definition a peer wrote, whatever part of it stands in the place of
/// another, is lowered or refused, and a rule it lowers to is one its stored
/// form reads back as.
#[dialog_common::test]
fn it_lowers_or_refuses_whatever_is_read() {
    let whole = value(
        "(induce {:when #{(?5 dialog/claim-one {:the {:domain :a.b :name ?0} :of ?1
                                         :is {:a [(text ?2) ... _] ... ?3}})
                          (unless (?2 dialog/= \"a\"))
                          (_ dialog/claim-one {:the :a/n :of ?1 :is (option (natural ?6))})
                          ({:of ?6 :by 2} dialog/math-quotient ?4)}
                  :assert #{(:memory dialog/claim-many {:the :c/d :of ?1 :is [?2 ?0]})}
                  :retract #{(?5 dialog/claim-one {:the :c/e :of ?1 :is (option ?6)})}})",
    );
    let first = Definition::read(&whole).expect("a definition").lower();
    assert!(first.is_ok(), "{first:?}");
    let mut parts = Vec::new();
    collect(&whole, &mut parts);
    let (mut lowered, mut refused) = (0, 0);
    for at in 0..parts.len() {
        for part in &parts {
            let mut left = at;
            let Some(Ok(definition)) =
                replaced(&whole, part, &mut left).map(|changed| Definition::read(&changed))
            else {
                continue;
            };
            match definition.lower() {
                Ok(Lowered::Induce(rule)) => {
                    let back = InductiveRule::restore(&rule.stored()).expect("it reads back");
                    assert_eq!(back.this(), rule.this(), "{definition:?}");
                    lowered += 1;
                }
                Ok(other) => panic!("an induction: {other:?}"),
                Err(_) => refused += 1,
            }
        }
    }
    assert!(
        lowered > 50 && refused > 50,
        "{lowered} lowered, {refused} refused"
    );
}

/// The variables made for the engine are numbered along the order a definition
/// holds its premises and writes in, and that order is no part of the rule. It
/// is not said here that a rule is taken in every order if it is in one: the
/// engine's inference goes by the order too (#1718).
#[dialog_common::test]
fn it_numbers_what_it_makes_apart_from_the_order_held() {
    for text in [
        "(deduce {:when #{(_ dialog/claim-one {:the {:domain :a.b :name _} :of ?0 :is (natural ?1)})
                          (_ dialog/claim-one {:the {:domain :a.c :name _} :of ?0 :is (natural ?2)})
                          ({:of ?1 :by ?2} dialog/math-quotient ?3) ({:of ?2 :with 1} dialog/math-sum ?4)}
                  :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is ?3})
                            (_ dialog/claim-one {:the :c/e :of ?0 :is ?4})}})",
        "(induce {:when #{(_ dialog/claim-one {:the {:domain :a.b :name _} :of ?0 :is (natural ?1)})
                          (_ dialog/claim-one {:the {:domain :a.c :name _} :of ?0 :is (natural ?2)})
                          ({:of ?1 :by ?2} dialog/math-quotient ?3) ({:of ?2 :with 1} dialog/math-sum ?4)}
                  :assert #{(:memory dialog/claim-one {:the :c/d :of ?0 :is ?3})
                            (:memory dialog/claim-one {:the :c/e :of ?0 :is ?4})}})",
    ] {
        let one = definition(text);
        let mut other = one.clone();
        let (when, assert) = match &mut other {
            Definition::Deduce(rule) => (&mut rule.when, &mut rule.assert),
            Definition::Induce(rule) => (&mut rule.when, &mut rule.assert),
        };
        for _ in 0..when.len() {
            when.rotate_left(1);
            assert.reverse();
            let mut reversed = when.clone();
            reversed.reverse();
            let this = |definition: &Definition| match definition.lower() {
                Ok(Lowered::Deduce(rule)) => rule.this(),
                Ok(Lowered::Induce(rule)) => rule.this(),
                Err(error) => panic!("{text}: {error}"),
            };
            let turned = match &one {
                Definition::Deduce(_) => Definition::Deduce(Deduce {
                    when: reversed,
                    assert: assert.clone(),
                    names: Names::new(),
                }),
                Definition::Induce(rule) => Definition::Induce(Induce {
                    when: reversed,
                    assert: assert.clone(),
                    ..rule.clone()
                }),
            };
            assert_eq!(this(&turned), this(&one), "{text}");
        }
    }
}

/// A value as deep as a reader takes is lowered.
#[dialog_common::test]
fn it_lowers_a_shape_as_deep_as_is_read() {
    let nested = |depth: usize| format!("{}?1{}", "[".repeat(depth), "]".repeat(depth));
    // A composite holds no deeper one than this makes with the form around it.
    for depth in [1, 50, 100] {
        let text = concluding(
            &format!(
                "(_ dialog/claim-one {{:the :a/b :of ?0 :is {}}})",
                nested(depth)
            ),
            "?1",
        );
        let read = definition(&text);
        assert!(read.lower().is_ok(), "{depth}: {:?}", read.lower());
    }
}

/// What the rule `form` concludes under `:c/d`, over an entity with each of
/// `facts` under `:a/n`.
async fn answers(form: &str, facts: &[Value]) -> anyhow::Result<Vec<Value>> {
    concluded(vec![deduced(form)], facts).await
}

/// What `rules` conclude under `:c/d`, over the same.
async fn concluded(rules: Vec<DeductiveRule>, facts: &[Value]) -> anyhow::Result<Vec<Value>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for is in facts {
        transaction = transaction.assert(AttributeStatement {
            the: attribute::Relation::from("a/n".parse::<CorpusRelation>()?),
            of: Entity::new()?,
            is: is.clone(),
            cardinality: Some(Cardinality::One),
        });
    }
    transaction.commit().publish().perform(&operator).await?;
    let mut registry = RuleRegistry::new();
    for rule in rules {
        registry.register(rule)?;
    }
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), EngineTerm::var("this"));
    terms.insert("d".into(), EngineTerm::var("d"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": { "d": { "the": "c/d" } } }))?,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let mut found = rows
        .iter()
        .map(|row| Ok(row.lookup(&EngineTerm::<Any>::var("d"))?.content()?))
        .collect::<anyhow::Result<Vec<_>>>()?;
    found.sort_by_key(|value| format!("{value:?}"));
    Ok(found)
}

/// A deduction concludes in the layer its definition names, or in the one its
/// premises bind (#1848). `:memory` is where one that names none concludes, and
/// the stored form says it so. A channel, a name that is no layer and a variable
/// that holds none are refused.
#[dialog_common::test]
fn it_lowers_the_layer_a_deduction_concludes_in() {
    let placed = |layer: &str, when: &str| {
        format!(
            "(deduce {{:when #{{{when}}} :assert #{{({layer} dialog/claim-one {{:the :c/d :of ?0 :is ?1}})}}}})"
        )
    };
    let read = "(?2 dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    let layers = |rule: &DeductiveRule| {
        let heads = rule.concluded().into_iter();
        heads
            .map(|field| field.descriptor().layer().cloned())
            .collect::<Vec<_>>()
    };
    assert_eq!(layers(&deduced(&placed("_", one))), [None]);
    let mut said = definition(&placed("_", one));
    if let Definition::Deduce(rule) = &mut said {
        rule.assert[0].layer = Layer::Named(memory_layer());
    }
    assert!(
        matches!(said.lower(), Err(LowerError::Unnamed(_))),
        "a conclusion there is written `_`, and in no other way"
    );
    for (layer, when, expected) in [
        (
            ":session",
            one,
            EngineTerm::from("session:".parse::<Entity>().unwrap()),
        ),
        (
            "session:draft",
            one,
            EngineTerm::from("session:draft".parse::<Entity>().unwrap()),
        ),
        (
            "memory:notes",
            one,
            EngineTerm::from("memory:notes".parse::<Entity>().unwrap()),
        ),
        ("?2", read, EngineTerm::<Entity>::var("?2")),
    ] {
        let form = definition(&placed(layer, when));
        let rule = rule(&form);
        assert_eq!(layers(&rule), [Some(expected)], "{layer}");
        assert_eq!(
            Definition::try_from(&rule).unwrap().canonical().unwrap(),
            form.canonical().unwrap(),
            "{layer}"
        );
    }
    // What is folded is concluded there as what is not.
    for (layer, when) in [(":session", one), ("?2", read)] {
        let each = rule(&definition(&placed(layer, when)));
        for fold in ["count", "distinct", "max", "min"] {
            let folding = placed(layer, when);
            let at = folding.rfind(":is ?1").expect("a value written");
            let folding = format!("{}:is ({fold} ?1){}", &folding[..at], &folding[at + 6..]);
            let folding = rule(&definition(&folding));
            assert_eq!(layers(&folding), layers(&each), "{fold} {layer}");
        }
    }
    // The stored form holds no channel here, so it is said of a rule built.
    for layer in ["channel:", "channel:mail", "app:draft"] {
        if let Definition::Deduce(rule) = &mut said {
            rule.assert[0].layer = Layer::Named(layer.parse().expect("an entity"));
        }
        let refused = said.lower();
        assert!(
            matches!(
                refused,
                Err(LowerError::Misplaced {
                    place: Place::Layer,
                    ..
                })
            ),
            "{layer}: {refused:?}"
        );
    }
    let text = format!("{one} (_ dialog/claim-one {{:the :a/t :of ?0 :is (text ?3)}})");
    let refused = refused(&placed("?3", &text));
    assert!(
        matches!(&refused, LowerError::Misplaced { place: Place::Layer, found } if found == "?3"),
        "{refused:?}"
    );
}

/// The greatest and the least of a group are the engine's own folds, by the
/// value itself or by another variable.
#[dialog_common::test]
async fn it_lowers_the_greatest_and_the_least() -> anyhow::Result<()> {
    let facts = [3u128, 1, 2].map(Value::UnsignedInt);
    let read = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    let form = |is: &str| {
        format!(
            "(deduce {{:when #{{{read}}} :assert #{{(_ dialog/claim-one {{:the :c/d :of a:1 :is {is}}})}}}})"
        )
    };
    for (is, expected) in [
        ("(max ?1)", 3),
        ("(min ?1)", 1),
        ("(max ?1 by ?1)", 3),
        ("(min ?1 by ?1)", 1),
    ] {
        assert_eq!(
            answers(&form(is), &facts).await?,
            [Value::UnsignedInt(expected)],
            "{is}"
        );
    }
    // What is picked has to be what the pick says, and no other is taken in
    // its place.
    for (is, expected) in [
        ("(max ?1 as (natural _))", vec![Value::UnsignedInt(3)]),
        ("(max ?1 by ?1 as (natural _))", vec![Value::UnsignedInt(3)]),
        ("(max ?1 as (text _))", vec![]),
        ("(max ?1 as {:k (natural _)})", vec![]),
    ] {
        assert_eq!(answers(&form(is), &facts).await?, expected, "{is}");
    }
    Ok(())
}

/// A quotient divides floats, whatever numbers it is given, and a whole zero
/// divides nothing.
#[dialog_common::test]
async fn it_divides_as_floats_and_by_no_zero() -> anyhow::Result<()> {
    let by = concluding(
        "(_ dialog/claim-one {:the :a/n :of ?0 :is (natural ?1)}) ({:of 3 :by ?1} dialog/math-quotient ?2)",
        "?2",
    );
    let facts = [Value::UnsignedInt(2), Value::UnsignedInt(0)];
    assert_eq!(answers(&by, &facts).await?, vec![Value::Float(1.5)]);
    let zero = concluding(
        "(_ dialog/claim-one {:the :a/n :of ?0 :is (natural ?1)}) ({:of ?1 :by 0} dialog/math-quotient ?2)",
        "?2",
    );
    assert_eq!(answers(&zero, &facts).await?, vec![]);
    // A member of a record is a number of its type as a fact's own value is.
    let members = [value("{:k 2}"), value("{:k 0}"), value("{:k \"t\"}")];
    for kind in ["natural", "integer"] {
        let member = concluding(
            &format!(
                "(_ dialog/claim-one {{:the :a/n :of ?0 :is {{:k ({kind} ?1)}}}}) \
                 ({{:of 3 :by ?1}} dialog/math-quotient ?2)"
            ),
            "?2",
        );
        let found = answers(&member, &members).await?;
        assert_eq!(found, vec![Value::Float(1.5)], "{kind}");
    }
    // One equal to a number written out is that number.
    let tied = concluding(
        "(_ dialog/claim-one {:the :a/n :of ?0 :is 2}) (?1 dialog/= 2) ({:of 3 :by ?1} dialog/math-quotient ?2)",
        "?2",
    );
    assert_eq!(answers(&tied, &facts).await?, vec![Value::Float(1.5)]);
    Ok(())
}

/// A whole float past 64 bits is a rule's constant, as written and as read
/// back, though a whole number so large is none that a stored rule holds. One
/// that no float is stands as a decimal of its digits, as the notation gives
/// the engine one: it was refused here, so a rule holding one was saved by a
/// text and was no rule once read back.
#[dialog_common::test]
fn it_lowers_a_whole_float_past_64_bits() {
    let writing = |large: Value| {
        let mut form = definition(
            "(deduce {:when #{(_ dialog/claim-one {:the :a/n :of ?0 :is ?1}) (?1 dialog/< 5)}
                      :assert #{(_ dialog/claim-one {:the :a/large :of ?0 :is 5})}})",
        );
        if let Definition::Deduce(rule) = &mut form {
            rule.assert[0].is = Written::Each(Shape::Term(Term::Constant(large)));
        }
        form
    };
    for large in [1e30, -1e30, f32::MAX as f64, f64::MAX] {
        let written = writing(Value::Float(large));
        let stored = written.write().expect("a form");
        let back = Definition::read(&stored).expect("a definition");
        assert_eq!(rule(&written).this(), rule(&back).this(), "{large}");
    }
    // One that no float is goes to the engine by its digits.
    let past = Value::UnsignedInt(u128::from(u64::MAX) + 2);
    let written = writing(past.clone());
    let back = Definition::read(&written.write().expect("a form")).expect("a definition");
    assert_eq!(rule(&written).this(), rule(&back).this());
    let lowered = rule(&written);
    let concluded = lowered.writes().expect("a head").assert[0].value();
    assert!(
        matches!(concluded, EngineTerm::Constant(value) if value.same_number(&past)),
        "{concluded:?}"
    );
}

/// One past 64 bits is none a length can be: a rule that asks for it answers
/// nothing, and one that leaves it out answers what it would without.
#[dialog_common::test]
async fn it_lowers_a_whole_float_past_64_bits_at_what_a_formula_makes() -> anyhow::Result<()> {
    let facts = [Value::String("ab".into())];
    let read = "(_ dialog/claim-one {:the :a/n :of ?0 :is (text ?1)})";
    let form = |length: &str| concluding(&format!("{read} {length}"), "?1");
    for (length, expected) in [
        ("(?1 dialog/text-length 2)", &facts[..]),
        ("(?1 dialog/text-length 1e30)", &[]),
        ("(unless (?1 dialog/text-length 1e30))", &facts[..]),
        ("(unless (?1 dialog/text-length 2))", &[]),
    ] {
        assert_eq!(answers(&form(length), &facts).await?, expected, "{length}");
    }
    Ok(())
}

/// A float with no fraction that a rule concludes is read as the whole number
/// it is, however the reader asks: `5.0` as its author held it, `5` as the
/// stored form gives it back, and a stored `5` are one number. The row of a
/// derived one holds it in the type it was written in, which the notation
/// shows by the reader's.
#[dialog_common::test]
async fn it_concludes_a_whole_float_as_the_number_it_is() -> anyhow::Result<()> {
    let writing = |five: Value| {
        let mut form = definition(
            "(deduce {:when #{(_ dialog/claim-one {:the :a/n :of ?0 :is _})}
                      :assert #{(_ dialog/claim-one {:the :a/five :of ?0 :is 5})}})",
        );
        if let Definition::Deduce(rule) = &mut form {
            rule.assert[0].is = Written::Each(Shape::Term(Term::Constant(five)));
        }
        form
    };
    let written = writing(Value::Float(5.0));
    let back = Definition::read(&written.write()?)?;
    assert_eq!(back, writing(Value::UnsignedInt(5)));
    let numbers = |found: &[Value]| {
        let number = |value: &Value| value.number().ok_or_else(|| value.clone());
        found.iter().map(number).collect::<Vec<_>>()
    };
    let facts = [Value::UnsignedInt(5)];
    let constant = |five: Value| Shape::Term(Term::Constant(five));
    let variable = |kind: Option<ValueType>| {
        Shape::Term(Term::Variable {
            name: "1".into(),
            kind: kind.map(|kind| Said::Type(TypeWord::new(kind).expect("a word"))),
        })
    };
    for (is, concludes) in [
        (variable(Some(ValueType::Float)), "?1"),
        (variable(Some(ValueType::UnsignedInt)), "?1"),
        (variable(None), "?1"),
        (constant(Value::Float(5.0)), "true"),
        (constant(Value::UnsignedInt(5)), "true"),
    ] {
        let reading = |the: &str| {
            let mut form = definition(&concluding(
                &format!("(_ dialog/claim-one {{:the {the} :of ?0 :is ?1}})"),
                concludes,
            ));
            if let Definition::Deduce(rule) = &mut form
                && let [Member::Holds(Premise::Fact(fact))] = rule.when.as_mut_slice()
            {
                fact.is = is.clone();
            }
            rule(&form)
        };
        let stored = concluded(vec![reading(":a/n")], &facts).await?;
        assert_eq!(stored.len(), 1, "{is:?}");
        for form in [&written, &back] {
            let derived = concluded(vec![rule(form), reading(":a/five")], &facts).await?;
            assert_eq!(numbers(&derived), numbers(&stored), "{is:?}");
        }
    }
    Ok(())
}

/// A retraction of whatever is there keeps the type it says on its attribute,
/// as the notation's rule does.
#[dialog_common::test]
fn it_lowers_a_retraction_of_a_typed_blank() {
    let retracting = |is: &str| {
        let form = definition(&format!(
            "(induce {{:when #{{(:memory dialog/claim-one {{:the :a/b :of ?0 :is _}})}}
                       :retract #{{(:memory dialog/claim-one {{:the :c/d :of ?0 :is {is}}})}}}})"
        ));
        form.lower()
    };
    let Ok(Lowered::Induce(rule)) = retracting("(text _)") else {
        panic!("{:?}", retracting("(text _)"));
    };
    let retract = &rule.descriptor().induce.retract;
    assert_eq!(
        serde_json::to_value(retract).expect("a write")[0]["attribute"]["as"],
        json!("text:")
    );
    assert!(retract[0].retracts_cell());
    assert!(matches!(
        retracting("([:a :b] _)"),
        Err(LowerError::Misplaced {
            place: Place::Written,
            ..
        })
    ));
}

/// A record read is its entries alone, as a quoted one is, and takes one that
/// holds more where it says so.
#[dialog_common::test]
async fn it_reads_a_record_that_holds_more_where_it_says_so() -> anyhow::Result<()> {
    let facts = [value("{:k 1}"), value("{:k 1 :m 2}")];
    let reading = |is: &str| {
        concluding(
            &format!("(_ dialog/claim-one {{:the :a/n :of ?0 :is {is}}})"),
            "true",
        )
    };
    assert_eq!(answers(&reading("{:k 1 ... _}"), &facts).await?.len(), 2);
    assert_eq!(answers(&reading("{:k _}"), &facts).await?.len(), 1);
    assert_eq!(answers(&reading("{:k 1}"), &facts).await?.len(), 1);
    assert_eq!(answers(&reading("'{:k 1}"), &facts).await?.len(), 1);
    // So it is where a value is compared, and in an `unless`.
    for compared in ["(?1 dialog/= {:k 1})", "(unless (?1 dialog/= {:k 1}))"] {
        let rule = |compared: &str| {
            let read = format!("(_ dialog/claim-one {{:the :a/n :of ?0 :is ?1}}) {compared}");
            concluding(&read, "true")
        };
        let quoted = rule(&compared.replace("{:k", "'{:k"));
        assert_eq!(
            deduced(&rule(compared)).this(),
            deduced(&quoted).this(),
            "{compared}"
        );
        assert_eq!(answers(&rule(compared), &facts).await?.len(), 1);
    }
    Ok(())
}

/// A listing reads one of its cases, wherever it stands, and what is written
/// under one is one of them.
#[dialog_common::test]
async fn it_reads_and_writes_one_of_the_cases() -> anyhow::Result<()> {
    let cases =
        |listing: &str| concluding("(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})", listing);
    let facts = [
        value(":a"),
        value(":b"),
        value("{:k :a}"),
        Value::from(1u64),
    ];
    let one = vec![value(":a")];
    for form in [
        concluding(
            "(_ dialog/claim-one {:the :a/n :of ?0 :is ([:a :c] ?1)})",
            "?1",
        ),
        concluding(
            "(_ dialog/claim-one {:the :a/n :of ?0 :is {:k ([:a :c] ?1)}})",
            "?1",
        ),
        concluding(
            "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1}) ([:a :c] ?1)",
            "?1",
        ),
        cases("([:a :c] ?1)"),
    ] {
        assert_eq!(answers(&form, &facts).await?, one, "{form}");
    }
    let mut empty = definition(&cases("?1"));
    if let Definition::Deduce(rule) = &mut empty {
        rule.when = vec![Member::Holds(Premise::Typed(Term::Variable {
            name: "1".into(),
            kind: Some(Said::Cases(BTreeSet::new())),
        }))];
    }
    assert!(matches!(empty.lower(), Err(LowerError::NoCase)));
    Ok(())
}

/// A record's type reads the records of it, wherever it stands, and what is
/// written under one is such a record.
#[dialog_common::test]
async fn it_reads_and_writes_the_records_of_a_type() -> anyhow::Result<()> {
    let written = |is: &str| concluding("(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})", is);
    let facts = [
        value("{:x \"a\" :y 1}"),
        value("{:x \"a\" :y 1 :z :b}"),
        value("{:x \"a\"}"),
        value("{:x 1 :y 1}"),
        value("{:y 1}"),
        value(":a"),
    ];
    for (types, held) in [
        ("{:x text :y any}", vec![0, 1]),
        ("{:x text :y (option natural)}", vec![0, 1, 2]),
        ("{:x text :z [:b :c]}", vec![1]),
        ("{:x text :z (option {:k text})}", vec![0, 2]),
    ] {
        let held: Vec<_> = held.into_iter().map(|at: usize| &facts[at]).collect();
        for form in [
            concluding(
                &format!("(_ dialog/claim-one {{:the :a/n :of ?0 :is ({types} ?1)}})"),
                "?1",
            ),
            concluding(
                &format!("(_ dialog/claim-one {{:the :a/n :of ?0 :is ?1}}) ({types} ?1)"),
                "?1",
            ),
            written(&format!("({types} ?1)")),
        ] {
            let found = answers(&form, &facts).await?;
            assert_eq!(found.len(), held.len(), "{form}: {found:?}");
            assert!(
                held.iter().all(|one| found.contains(one)),
                "{form}: {found:?}"
            );
        }
    }
    let mut empty = definition(&written("?1"));
    if let Definition::Deduce(rule) = &mut empty {
        rule.when = vec![Member::Holds(Premise::Typed(Term::Variable {
            name: "1".into(),
            kind: Some(Said::Record(Vec::new())),
        }))];
    }
    assert!(matches!(empty.lower(), Err(LowerError::NoMember)));
    Ok(())
}

/// An `unless` that takes a value apart or reads by key is of one premise to
/// the engine too, and what reads the tree's nodes is no formula.
#[dialog_common::test]
async fn it_asks_that_no_such_value_or_entry_is_there() -> anyhow::Result<()> {
    let facts = [value("{:k 1}"), value("{:k 2 :m 1}"), Value::UnsignedInt(7)];
    let found = |unless: &str| {
        concluding(
            &format!("(_ dialog/claim-one {{:the :a/n :of ?0 :is ?1}}) (unless {unless})"),
            "?1",
        )
    };
    for (unless, left) in [
        (
            "(_ dialog/claim-one {:the :a/n :of ?0 :is {:k 1}})",
            &facts[1..],
        ),
        (
            "(_ dialog/claim-one {:the :a/n :of ?0 :is {:m 1 ... _}})",
            &[facts[0].clone(), facts[2].clone()],
        ),
        ("(_ dialog/claim-one {:the :a/n :of ?0 :is {:m 1}})", &facts),
        (
            "(_ dialog/claim-many {:the :a/n :of ?0 :is {:k _ ... _}})",
            &facts[2..],
        ),
        (
            "(:memory dialog/claim-one {:the :a/n :of ?0 :is {:k (natural _) ... _}})",
            &facts[2..],
        ),
        (
            "(:session dialog/claim-one {:the :a/n :of ?0 :is {:k _ ... _}})",
            &facts[..],
        ),
        (
            "(_ dialog/claim-one {:the {:domain :a :name \"n\"} :of ?0 :is ?1})",
            &[],
        ),
        (
            "(_ dialog/claim-one {:the {:domain :a :name _} :of ?0 :is (natural _)})",
            &facts[..2],
        ),
        (
            "(_ dialog/claim-one {:the {:domain :a :name \"other\"} :of ?0 :is _})",
            &facts[..],
        ),
        (
            "(_ dialog/claim-max {:the {:domain :a :name \"n\"} :of ?0 :is 7})",
            &facts[..2],
        ),
        (
            "(_ dialog/claim-one {:the {:domain :a :name \"n\"} :of ?0 :is 7 :deduced true})",
            &facts[..],
        ),
        (
            "(_ dialog/claim-max {:the :a/n :of ?0 :is {:k 1}})",
            &facts[1..],
        ),
    ] {
        let mut left = left.to_vec();
        left.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(answers(&found(unless), &facts).await?, left, "{unless}");
    }
    for unless in [
        "(_ dialog/claim-one {:the :a/n :of ?0 :is {:k 1} :deduced true})",
        "(_ dialog/claim-one {:the {:domain :a :name \"n\"} :of ?0 :is (option ?1)})",
    ] {
        let error = refused(&found(unless));
        assert!(
            matches!(
                error,
                LowerError::Misplaced {
                    place: Place::Unless,
                    ..
                }
            ),
            "{unless}: {error}"
        );
    }
    // By a key that a premise binds, the greatest is of several entries.
    let greatest = concluding(
        "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1}) \
         (_ dialog/claim-one {:the :a/m :of ?0 :is (text ?2)}) \
         (unless (_ dialog/claim-max {:the {:domain :a :name ?2} :of ?0 :is 7}))",
        "?1",
    );
    assert!(matches!(
        refused(&greatest),
        LowerError::Rule(TypeError::SelectiveAggregate { .. })
    ));
    Ok(())
}

/// A rule may deny an entry of the collection it concludes into, and lowers to
/// what an author's rule of it is, so the program analysis judges the two
/// alike: one at another key denies nothing it concludes.
#[dialog_common::test]
fn it_lowers_a_rule_that_denies_an_entry_beside_its_own() {
    for denied in ["\"d\"", "_", "\"q\""] {
        let rule = deduced(&format!(
            "(deduce {{:when #{{(:memory dialog/claim-many {{:the :a/n :of ?0 :is (natural ?1)}}) \
                (unless (:memory dialog/claim-many \
                    {{:the {{:domain :a.e :name {denied}}} :of ?0 :is 3}}))}} \
              :assert #{{(_ dialog/claim-many \
                    {{:the {{:domain :a.e :name \"d\"}} :of ?0 :is ?1}})}}}})"
        ));
        let again = Definition::try_from(&rule).expect("a definition");
        assert!(matches!(again, Definition::Deduce(_)), "{denied}");
        assert!(
            rule.analysis().premises.iter().any(|premise| matches!(
                premise,
                EnginePremise::Unless(Negation(Proposition::Attribute(_)))
            )),
            "{denied}: {:?}",
            rule.analysis().premises
        );
    }
}

/// What reads the tree's own nodes is lowered to the resolver of that name.
#[dialog_common::test]
fn it_lowers_what_reads_a_node() {
    let node = "(_ dialog/claim-one {:the :a/node :of ?0 :is (entity ?2)}) \
                (?2 dialog/tree-node {:kind ?1})";
    let kind = json!({ "assert": "tree/node", "where": { "of": var("?2"), "kind": var("?1") } });
    let of = serde_json::to_value(EngineTerm::<Any>::typed_var(
        "?2",
        Kind::from(ValueType::Entity),
    ))
    .expect("a term");
    assert_eq!(
        deduced(&concluding(node, "?1")).this(),
        spelled(
            json!([read("a/node", "one", var("?0"), of), kind]),
            json!([])
        )
        .this()
    );
    assert_eq!(
        refused(&concluding(
            &node.replace("dialog/tree-node", "dialog/tree-nothing"),
            "?1"
        )),
        LowerError::UnknownFormula("dialog/tree-nothing".into())
    );
}

/// `(option (natural _))` in a record is what a variable nothing else names is
/// there: a member that is a natural, or is not there. That a rule of either
/// answers for a record without the member is the engine's part.
#[dialog_common::test]
fn it_lowers_a_member_that_may_be_absent_and_is_not_named() {
    let of = |term: &str| {
        let read = format!(
            "(_ dialog/claim-one {{:the :a/n :of ?0 :is {{:k (option {term})}}}}) \
             (_ dialog/claim-one {{:the :a/n :of ?0 :is ?1}})"
        );
        deduced(&concluding(&read, "?1")).this()
    };
    assert_eq!(of("(natural _)"), of("(natural ?2)"));
    assert_eq!(of("([:done] _)"), of("([:done] ?2)"));
    assert_eq!(of("_"), of("?2"));
    assert_ne!(of("(natural _)"), of("(integer _)"));
}

/// A rule reads a record without the member all the same: as the member is
/// named, as it is left unnamed, and from a definition's canonical value, where
/// one that nothing else names is not.
#[dialog_common::test]
async fn it_answers_for_a_record_without_the_member() -> anyhow::Result<()> {
    let facts = [value("{:k 1}"), value("{:k 1 :m 2}"), value("{:k 1 :o 3}")];
    for (rest, found) in [("", 2), (" ... _", 3)] {
        for (term, typed) in [
            ("?2", 0),
            ("_", 0),
            ("(natural ?2)", 0),
            ("(natural _)", 0),
            ("(text _)", 1),
        ] {
            let form = definition(&concluding(
                &format!(
                    "(_ dialog/claim-one {{:the :a/n :of ?0 :is {{:k ?1 :m (option {term}){rest}}}}})"
                ),
                "?1",
            ));
            let canonical = Definition::read(&form.canonical()?)?;
            for form in [form, canonical] {
                let answers = concluded(vec![rule(&form)], &facts).await?;
                assert_eq!(answers.len(), found - typed, "{term}{rest}: {form:?}");
            }
        }
    }
    Ok(())
}

/// A result that an `=` already compares gets no other: the rule read back
/// from what was lowered lowers to the same one. One that no other premise
/// reads is compared with nothing and gets none, so that a rule a compile
/// gives without one, as it does under `integer8`, comes back as it is. One
/// that another premise reads does get one.
#[dialog_common::test]
fn it_ties_a_result_once() -> anyhow::Result<()> {
    let read = "(_ dialog/claim-one {:the :a/n :of ?0 :is (natural ?1)})";
    let sum = "({:of ?1 :with 1} dialog/math-sum ?2)";
    let equalities = |when: &str, is: &str| {
        let rule = deduced(&concluding(when, is));
        format!("{:?}", rule.analysis().premises)
            .matches("Equality(Equality")
            .count()
    };
    assert_eq!(equalities(&format!("{read} {sum}"), "?2"), 0);
    let beside = "(_ dialog/claim-one {:the :a/o :of ?0 :is (natural ?2)})";
    assert_eq!(equalities(&format!("{read} {sum} {beside}"), "?2"), 1);
    assert_eq!(
        equalities(&format!("{read} {sum} (?2 dialog/= ?3)"), "?3"),
        1
    );
    let twice =
        format!("{read} {sum} (?2 dialog/= ?3) (_ dialog/claim-one {{:the :a/o :of ?0 :is ?2}})");
    assert_eq!(equalities(&twice, "?3"), 2);
    for when in [
        format!("{read} {sum}"),
        format!("{read} {sum} (?2 dialog/= ?3)"),
        format!("{read} {sum} {beside}"),
        twice,
    ] {
        let first = Definition::try_from(&deduced(&concluding(&when, "?2")))?;
        let again = Definition::try_from(&rule(&first))?;
        assert_eq!(first.canonical()?, again.canonical()?);
    }
    Ok(())
}

/// A number with a type finds what the type reads as the number, and answers
/// as the variable of the type tied to it does, whichever form is lowered. In
/// a record it finds the number alone, as every pattern does.
#[dialog_common::test]
async fn it_reads_a_number_through_its_type() -> anyhow::Result<()> {
    let four = Value::UnsignedInt(4);
    let near = Value::Float(4.3);
    let holds = value("{:k 4}");
    let facts = [
        four.clone(),
        near.clone(),
        Value::UnsignedInt(5),
        Value::String("4".into()),
        value("{:k 4.3}"),
        holds.clone(),
    ];
    let read = |is: &str| format!("(_ dialog/claim-one {{:the :a/n :of ?0 :is {is}}})");
    let any = read("?1");
    let cases: Vec<(String, String, Vec<Value>)> = vec![
        (read("4"), "true".into(), vec![Value::Boolean(true)]),
        (
            format!("{any} {}", read("(integer 4)")),
            "?1".into(),
            vec![four.clone(), near.clone()],
        ),
        (
            format!("{any} {} (?2 dialog/= 4)", read("(integer ?2)")),
            "?1".into(),
            vec![four.clone(), near.clone()],
        ),
        (
            format!("{any} {}", read("{:k (integer 4)}")),
            "?1".into(),
            vec![holds.clone()],
        ),
        (
            format!("{any} {} (?2 dialog/= 4)", read("{:k (integer ?2)}")),
            "?1".into(),
            vec![holds.clone()],
        ),
        (
            format!("{any} (unless {})", read("(integer 4)")),
            "?1".into(),
            facts[2..].to_vec(),
        ),
        (
            format!("{any} (unless {})", read("{:k (integer 4)}")),
            "?1".into(),
            facts[..5].to_vec(),
        ),
        (
            format!(
                "{} (unless (?1 dialog/= (integer 4)))",
                read("(natural ?1)")
            ),
            "?1".into(),
            vec![Value::UnsignedInt(5)],
        ),
        (
            format!(
                "{} ({{:of ?1 :with (natural 4)}} dialog/math-sum ?2)",
                read("(natural ?1)")
            ),
            "?2".into(),
            vec![
                Value::UnsignedInt(8),
                Value::UnsignedInt(8),
                Value::UnsignedInt(9),
            ],
        ),
        (
            read("(natural 5)"),
            "{:k (integer 4)}".into(),
            vec![value("{:k 4}")],
        ),
        (
            read("(natural 5)"),
            "(integer 4)".into(),
            vec![four.clone()],
        ),
    ];
    for (when, is, mut expected) in cases {
        let form = definition(&concluding(&when, &is));
        let canonical = Definition::read(&form.canonical()?)?;
        expected.sort_by_key(|value| format!("{value:?}"));
        for form in [form, canonical] {
            let found = concluded(vec![rule(&form)], &facts).await?;
            assert_eq!(found, expected, "{when} {is}");
        }
    }
    Ok(())
}

/// A float with a type is the nearest the type has, in an `unless` as in a
/// read, and a number the type does not have is refused.
#[dialog_common::test]
fn it_lowers_the_number_a_type_has() {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is (float ?1)})";
    for (written, near) in [
        (
            "(unless (?1 dialog/= (float 9007199254740993)))",
            "(unless (?1 dialog/= (float 9007199254740992)))",
        ),
        (
            "(_ dialog/claim-one {:the :a/m :of ?0 :is (float 9007199254740993)})",
            "(_ dialog/claim-one {:the :a/m :of ?0 :is (float 9007199254740992)})",
        ),
    ] {
        let form = |held: &str| deduced(&concluding(&format!("{one} {held}"), "?1"));
        assert_eq!(form(written).this(), form(near).this(), "{written}");
    }
    let refused = |when: &str, is: &str| refused(&concluding(&format!("{one} {when}"), is));
    let none = || LowerError::NotHeld("(natural 4.3)".into());
    for when in [
        "(_ dialog/claim-one {:the :a/m :of ?0 :is (natural 4.3)})",
        "(unless (_ dialog/claim-one {:the :a/m :of ?0 :is (natural 4.3)}))",
        "(unless (?1 dialog/= (natural 4.3)))",
    ] {
        assert_eq!(refused(when, "?1"), none(), "{when}");
    }
    for is in [
        "(natural 4.3)",
        "(option (natural 4.3))",
        "{:k (natural 4.3)}",
    ] {
        assert_eq!(refused("", is), none(), "{is}");
    }
}

/// The relation a number is written to is of the type the definition says, and
/// of none where it says none.
#[dialog_common::test]
fn it_declares_the_type_said_of_a_number_written() {
    let read = "(_ dialog/claim-one {:the :a/n :of ?0 :is _})";
    for (is, kind) in [
        ("4", None),
        ("4.5", None),
        ("-4", None),
        ("(integer 4)", Some(ValueType::SignedInt)),
        ("(natural8 4)", Some(ValueType::U8)),
        ("\"a\"", Some(ValueType::String)),
    ] {
        let rule = deduced(&concluding(read, is));
        let writes = rule.writes().expect("writes");
        assert_eq!(writes.assert[0].attribute.content_type(), kind, "{is}");
    }
}

/// A blank side of a comparison is refused, but for an `=` that must hold:
/// there it is a variable that nothing else names.
#[dialog_common::test]
async fn it_compares_a_blank_only_where_it_must_equal() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    for held in [
        "(_ dialog/>= ?1)",
        "(?1 dialog/< _)",
        "((natural _) dialog/> 3)",
        "(unless (_ dialog/> ?1))",
        "(unless (_ dialog/= ?1))",
        "(unless (?1 dialog/= (natural _)))",
    ] {
        let error = refused(&concluding(&format!("{one} {held}"), "?1"));
        assert!(
            matches!(
                error,
                LowerError::Misplaced {
                    place: Place::Compared,
                    ..
                }
            ),
            "{held}: {error}"
        );
    }
    let facts = [Value::UnsignedInt(4)];
    for held in [
        "(_ dialog/= ?1)",
        "(?1 dialog/= _)",
        "((natural _) dialog/= ?1)",
    ] {
        let form = concluding(&format!("{one} {held}"), "?1");
        assert_eq!(answers(&form, &facts).await?, facts, "{held}");
    }
    let nothing = |held: &str| refused(&concluding(&format!("{one} {held}"), "?1"));
    assert!(matches!(nothing("(_ dialog/= _)"), LowerError::Rule(_)));
    Ok(())
}

/// A number that a type does not have is refused on either side of an `=`,
/// in any order of the premises, and of a blank as of a variable.
#[dialog_common::test]
fn it_refuses_a_number_of_another_type_however_it_is_said() {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    let error = |held: &str| refused(&concluding(&format!("{one} {held}"), "?1"));
    let found = |error: LowerError| match error {
        LowerError::NotOfType { kind, number, .. } => (kind, number),
        other => panic!("{other}"),
    };
    let expected = ("integer".to_string(), "4.3".to_string());
    for held in [
        "((integer ?2) dialog/= 4.3)",
        "(4.3 dialog/= (integer ?2))",
        "((integer _) dialog/= 4.3)",
        "(4.3 dialog/= (integer _))",
        "((integer 300) dialog/= (float 4.3))",
        "((float 4.3) dialog/= (integer 300))",
        "((integer ?2) dialog/= 5) (?2 dialog/= 4.3)",
        "(?2 dialog/= 4.3) ((integer ?2) dialog/= 5)",
        "((integer ?2) dialog/= ?3) (?3 dialog/= 4.3) (?2 dialog/= 5)",
    ] {
        assert_eq!(found(error(held)), expected, "{held}");
    }
}

/// What may be absent in a record under `unless` holds a number with a type as
/// it does in a fact, and a value that is not there equals no list.
#[dialog_common::test]
async fn it_compares_what_may_be_absent_in_an_unless() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    let facts = [value("{:m 5}"), value("{:m 6}"), value("{}")];
    let form = format!("{one} (unless (?1 dialog/= {{:m (option (natural 5))}}))");
    assert_eq!(answers(&concluding(&form, "?1"), &facts).await?, facts[1..]);
    // As with a variable tied to the number in its place.
    let tied = format!("{one} (?2 dialog/= 5) (unless (?1 dialog/= {{:m (option (natural ?2))}}))");
    assert_eq!(answers(&concluding(&tied, "?1"), &facts).await?, facts[1..]);
    let missing = "(_ dialog/claim-one {:the :a/b :of ?0 :is (option ?2)}) (unless (?2 dialog/= [1.5 ... _]))";
    let form = concluding(&format!("{one} {missing}"), "?1");
    assert_eq!(answers(&form, &facts).await?.len(), 3);
    Ok(())
}

/// A number concluded into a type that does not have it is refused, tied to
/// the variable or written in its place.
#[dialog_common::test]
fn it_refuses_a_number_its_conclusion_does_not_have() {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is _})";
    for (held, is) in [
        ("(?1 dialog/= 4.3)", "(integer ?1)"),
        ("(4.3 dialog/= ?1)", "(integer ?1)"),
        ("(?1 dialog/= ?2) (?2 dialog/= 4.3)", "(integer ?1)"),
        ("", "(integer 4.3)"),
    ] {
        let error = refused(&concluding(&format!("{one} {held}"), is));
        assert!(
            matches!(
                error,
                LowerError::Rule(TypeError::TypeInference { .. }) | LowerError::NotHeld(_)
            ),
            "{held} {is}: {error:?}"
        );
    }
    // The whole number `4.0` is one.
    deduced(&concluding(
        &format!("{one} (?1 dialog/= 4.0)"),
        "(integer ?1)",
    ));
}

/// The source of a `coalesce` is needed, so a blank there is refused, and so
/// is a variable that nothing binds in either cell. With a blank for its
/// fallback it falls back on nothing and runs, as the engine has it.
#[dialog_common::test]
fn it_refuses_a_coalesce_of_no_source() {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    for (taken, blank) in [
        (":source _ :fallback 4", true),
        (":source _ :fallback _", true),
        (":source ?3 :fallback 4", false),
        (":source ?1 :fallback ?3", false),
    ] {
        for given in ["_", "?1"] {
            let formula = format!("({{{taken}}} dialog/coalesce {given})");
            let held = concluding(&format!("{one} {formula}"), "?1");
            let error = refused(&held);
            let is_said = match &error {
                LowerError::Rule(TypeError::BlankInput { .. }) => blank,
                LowerError::Rule(TypeError::RequiredBindings { .. }) => !blank,
                _ => false,
            };
            assert!(is_said, "{held}: {error:?}");
            let held = concluding(&format!("{one} (unless {formula})"), "?1");
            let error = refused(&held);
            let is_said = match &error {
                LowerError::Rule(TypeError::BlankInput { .. }) => blank,
                LowerError::UnboundInUnless(_) => !blank,
                _ => false,
            };
            assert!(is_said, "{held}: {error:?}");
        }
    }
    for formula in [
        "({:source ?1 :fallback 4} dialog/coalesce _)",
        "({:source ?1 :fallback _} dialog/coalesce _)",
        "({:source ?1 :fallback _} dialog/coalesce ?1)",
        "(unless ({:source ?1 :fallback _} dialog/coalesce 4))",
    ] {
        deduced(&concluding(&format!("{one} {formula}"), "?1"));
    }
}

/// A constant in a cell of `coalesce`, or a number that a formula gives, is
/// lowered as the variable tied to it is, and answers the same.
#[dialog_common::test]
async fn it_reads_a_constant_in_a_cell_as_a_variable_tied_to_it() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?3})";
    let facts = [Value::Float(3.5), Value::Float(4.25)];
    for (tied, placed, given, held) in [
        (
            "(4.0 dialog/= ?2) ({:source ?2 :fallback 4.0} dialog/coalesce ?1)",
            "({:source 4.0 :fallback 4.0} dialog/coalesce ?1)",
            "?1",
            2,
        ),
        (
            "(?2 dialog/= 5) ({:source ?3 :fallback ?2} dialog/coalesce ?1)",
            "({:source ?3 :fallback 5} dialog/coalesce ?1)",
            "?1",
            2,
        ),
        (
            "(?2 dialog/= 4) (?3 dialog/math-truncate ?2)",
            "(?3 dialog/math-truncate 4)",
            "?3",
            1,
        ),
        (
            "(?2 dialog/= 9007199254740993) (?3 dialog/math-truncate ?2)",
            "(?3 dialog/math-truncate 9007199254740993)",
            "?3",
            0,
        ),
        (
            "(?2 dialog/= 4) (unless (?3 dialog/math-truncate ?2))",
            "(unless (?3 dialog/math-truncate 4))",
            "?3",
            1,
        ),
    ] {
        let tied = answers(&concluding(&format!("{one} {tied}"), given), &facts).await?;
        let placed = answers(&concluding(&format!("{one} {placed}"), given), &facts).await?;
        assert_eq!(tied, placed, "{given}");
        assert_eq!(tied.len(), held, "{tied:?}");
    }
    Ok(())
}

/// What the engine has beside a quotient or a difference is no part of the
/// definition: that of the lowered rule is the one it was lowered from. Each
/// result is tied to what the rule reads by an equality, as a compiled rule
/// has it: lowering adds one where there is none and another premise reads it.
#[dialog_common::test]
fn it_gives_back_the_definition_of_arithmetic() {
    let read = "(_ dialog/claim-one {:the :a/f :of ?0 :is (float ?1)})
                (_ dialog/claim-one {:the :a/g :of ?0 :is (float ?2)})";
    for when in [
        "({:of ?1 :subtract ?2} dialog/math-difference ?5) (?3 dialog/= ?5)",
        "({:of ?1 :by ?2} dialog/math-quotient ?5) (?3 dialog/= ?5)",
        "({:of ?1 :by 3} dialog/math-quotient ?5) (?3 dialog/= ?5)",
        "({:of ?1 :by 0} dialog/math-quotient ?5) (?3 dialog/= ?5)",
        // As what stands beside a quotient for the engine.
        "({:of 1 :by ?2} dialog/math-quotient ?5) (?3 dialog/= ?5)",
        // Two by one divisor, and one of another.
        "({:of ?1 :by ?2} dialog/math-quotient ?5) (?3 dialog/= ?5) ({:of ?2 :by ?2} dialog/math-quotient ?6) (?4 dialog/= ?6)",
        "({:of ?1 :by ?2} dialog/math-quotient ?5) (?4 dialog/= ?5) ({:of ?4 :by ?1} dialog/math-quotient ?6) (?3 dialog/= ?6)",
        // One that must not hold.
        "({:of ?1 :with ?2} dialog/math-sum ?5) (?3 dialog/= ?5) (unless ({:of ?1 :by 3} dialog/math-quotient ?2))",
        "({:of ?1 :with ?2} dialog/math-sum ?5) (?3 dialog/= ?5) (unless ({:of ?1 :by ?2} dialog/math-quotient 1.5))",
        "({:of ?1 :subtract 1} dialog/math-difference ?5) (?3 dialog/= ?5)
         (unless ({:of ?1 :subtract ?2} dialog/math-difference 1.5))",
    ] {
        let form = definition(&concluding(&format!("{read} {when}"), "(float ?3)"));
        let back = Definition::try_from(&rule(&form)).unwrap_or_else(|why| panic!("{when}: {why}"));
        assert_eq!(back.canonical(), form.canonical(), "{when}");
    }
}

/// The engine's own quotient of two whole numbers is a whole number, 9 by 2 is
/// 4, as a rule stored by an earlier release has it. It has a word of its own
/// beside the quotient of floats, and comes back answering the same.
#[dialog_common::test]
async fn it_says_a_quotient_of_whole_numbers() -> anyhow::Result<()> {
    let quotient = |kind: &str, by: Json| {
        spelled(
            json!([
                read("a/n", "one", var("?0"), json!({ "?": { "name": "?2", "type": { kind: {} } } })),
                { "assert": "math/quotient", "where": { "of": var("?2"), "by": by, "is": var("?1") } },
            ]),
            json!([]),
        )
    };
    for rule in [
        quotient("natural", json!(2)),
        quotient("float", json!(2)),
        quotient("natural", var("?2")),
    ] {
        let said = format!("{:?}", rule.stored());
        assert!(said.contains("dialog/math-divide"), "{said}");
        let restored = DeductiveRule::restore(&rule.stored())?;
        assert_eq!(restored.this(), rule.this());
        let facts = [
            Value::UnsignedInt(9),
            Value::UnsignedInt(0),
            Value::Float(4.5),
        ];
        let answered = async |rule| -> anyhow::Result<BTreeSet<String>> {
            let answered = concluded(vec![rule], &facts).await?;
            Ok(answered.iter().map(|value| format!("{value:?}")).collect())
        };
        assert_eq!(answered(restored).await?, answered(rule).await?);
    }
    let nine = quotient("natural", json!(2));
    let answered = concluded(vec![nine], &[Value::UnsignedInt(9)]).await?;
    let halves = "(_ dialog/claim-one {:the :a/n :of ?0 :is (natural ?2)})
                  ({:of ?2 :by 2} dialog/math-quotient ?1)";
    let floats = rule(&definition(&concluding(halves, "?1")));
    assert_ne!(
        answered,
        concluded(vec![floats], &[Value::UnsignedInt(9)]).await?
    );
    Ok(())
}

/// The numbers a `coalesce` falls back on and gives can be of two types, as
/// `4.0` is held as `4`. It is lowered whichever they are and answers as with
/// each tied to a variable, and the definition of what it is lowered to is the
/// one it was lowered from.
#[dialog_common::test]
async fn it_lowers_a_coalesce_of_two_types_of_number() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?3})";
    let facts = [Value::Float(1.5), Value::Float(4.0), Value::SignedInt(-2)];
    let numbers = [("4", 1), ("1.5", 1), ("-2", 1), ("1.0e30", 0)];
    for (fallback, _) in numbers {
        for (given, held) in numbers {
            let tied = format!(
                "{one} (?7 dialog/= {fallback}) (?8 dialog/= {given})
                 ({{:source ?3 :fallback ?7}} dialog/coalesce ?8)"
            );
            let placed =
                format!("{one} ({{:source ?3 :fallback {fallback}}} dialog/coalesce {given})");
            let form = definition(&concluding(&placed, "?3"));
            let answered = concluded(vec![rule(&form)], &facts).await?;
            assert_eq!(answered.len(), held, "{placed}: {answered:?}");
            assert_eq!(
                answered,
                answers(&concluding(&tied, "?3"), &facts).await?,
                "{placed}"
            );
            let back = Definition::try_from(&rule(&form))?;
            assert_eq!(back.canonical(), form.canonical(), "{placed}");
        }
    }
    Ok(())
}

/// The type a `coalesce` gives its value through drops the rows of another, of
/// what must hold and of what must not, so it is part of what the rule is: two
/// rules that say another type there, or none, are two definitions, and each is
/// the one its lowered rule has.
#[dialog_common::test]
async fn it_keeps_the_type_a_coalesce_gives_its_value_through() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?3})
               (_ dialog/claim-one {:the :a/none :of ?0 :is (option ?4)})";
    let (todo, other) = ("todo:".parse()?, "other:".parse()?);
    let (todo, other) = (Value::Entity(todo), Value::Entity(other));
    let (three, x) = (Value::UnsignedInt(3), Value::String("x".into()));
    let facts = [three.clone(), x.clone(), todo.clone(), other.clone()];
    let mut named = BTreeSet::new();
    for (given, held) in [
        ("", vec![&three, &x, &todo, &other]),
        ("natural", vec![&three]),
        ("text", vec![&x]),
        ("entity", vec![&todo, &other]),
        ("[:todo]", vec![&todo]),
    ] {
        let typed = |of: &str| match given {
            "" => of.to_string(),
            kind => format!("({kind} {of})"),
        };
        let coalesce = |of: &str| {
            format!(
                "({{:source ?4 :fallback ?3}} dialog/coalesce {})",
                typed(of)
            )
        };
        let holds = concluding(&format!("{one} {}", coalesce("?1")), "?1");
        let not = concluding(&format!("{one} (unless {})", coalesce("_")), "?3");
        for (text, must) in [(holds, true), (not, false)] {
            let form = definition(&text);
            let answered = answers(&text, &facts).await?;
            for fact in &facts {
                let is = answered.contains(fact);
                assert_eq!(
                    is,
                    held.contains(&fact) == must,
                    "{text}: {fact:?}: {answered:?}"
                );
            }
            let name = form.canonical()?;
            let back = Definition::try_from(&rule(&form))?;
            assert_eq!(back.canonical()?, name, "{text}");
            assert!(named.insert(format!("{name:?}")), "{text}");
        }
    }
    Ok(())
}

/// A definition says each pattern a rule is written with: what each of the
/// items after a rest is, the last items, and the parts of a set. Its rule
/// reads what the pattern says, and gives back the same definition.
#[dialog_common::test]
async fn it_reads_items_and_members_by_a_pattern() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?9})";
    let holding = [
        value("[1 2 3]"),
        value("[1 [2 5] [3 5]]"),
        value("[[2 5]]"),
        value("(1 2 3)"),
        value("#{1 2 3}"),
        value("#{1 [2 5] [3 5]}"),
        value("7"),
    ];
    for (is, concluded, expected) in [
        ("[1 ... ?1 3]", "?1", vec![value("[2]")]),
        ("[... _ 3]", "true", vec![value("true")]),
        ("[1 ... [?1 5]]", "?1", vec![value("[2 3]")]),
        ("[... [?1 5]]", "?1", vec![value("[2]")]),
        ("[1 ... [?1 5] [3 5]]", "?1", vec![value("[2]")]),
        ("`(1 ... ?1 3)", "?1", vec![value("(2)")]),
        (
            "`#{1 (... ?1)}",
            "?1",
            vec![value("#{2 3}"), value("#{[2 5] [3 5]}")],
        ),
        (
            // A variable of what each member is is not one value, and is written
            // as what it is of each.
            "`#{1 (... [?1 5])}",
            "`#{0 (... ?1)}",
            vec![value("#{0 2 3}")],
        ),
    ] {
        for text in [
            concluding(&one.replace("?9", is), concluded),
            concluding(&format!("{one} (?9 dialog/= {is})"), concluded),
        ] {
            let form = definition(&text);
            let found = answers(&text, &holding).await?;
            let mut expected = expected.clone();
            expected.sort_by_key(|value| format!("{value:?}"));
            assert_eq!(found, expected, "{text}");
            let back = Definition::try_from(&deduced(&text))?;
            assert_eq!(back.canonical(), form.canonical(), "{text}");
        }
    }
    Ok(())
}

/// A set that is written is the set of what its parts are, and one in a premise
/// has parts that say which members each takes.
#[dialog_common::test]
async fn it_writes_the_set_of_what_its_parts_are() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    let text = concluding(one, "`#{1 ?1}");
    let facts = [Value::UnsignedInt(1), Value::UnsignedInt(2)];
    assert_eq!(
        answers(&text, &facts).await?,
        [value("#{1 2}"), value("#{1}")]
    );
    let back = Definition::try_from(&deduced(&text))?;
    assert_eq!(back.canonical(), definition(&text).canonical());
    let error = refused(&concluding(&one.replace("?1", "`#{1 ?1}"), "true"));
    assert!(matches!(error, LowerError::Set(_)), "{error}");
    Ok(())
}

/// A `coalesce` takes the set of what its parts are, alone or in a list, which
/// no premise beside it says. A list of terms is said beside it, so it is
/// refused in the cell.
#[dialog_common::test]
async fn it_falls_back_on_the_set_of_what_its_parts_are() -> anyhow::Result<()> {
    let facts = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})
                 (_ dialog/claim-one {:the :a/b :of ?0 :is (option ?2)})";
    let made = |fallback: &str| {
        let taken = format!("({{:source ?2 :fallback {fallback}}} dialog/coalesce ?3)");
        concluding(&format!("{facts} {taken}"), "?3")
    };
    for (fallback, is) in [("`#{1 ?1}", "#{1 2}"), ("[`#{?1} 3]", "[#{2} 3]")] {
        let text = made(fallback);
        assert_eq!(
            answers(&text, &[Value::UnsignedInt(2)]).await?,
            [value(is)],
            "{fallback}"
        );
        let back = Definition::try_from(&deduced(&text))?;
        assert_eq!(
            back.canonical(),
            definition(&text).canonical(),
            "{fallback}"
        );
    }
    let error = refused(&made("[?1 3]"));
    assert!(
        matches!(
            error,
            LowerError::Misplaced {
                place: Place::Coalesced,
                ..
            }
        ),
        "{error}"
    );
    Ok(())
}

/// Under `unless` a blank equals a record or a list of values, which holds
/// wherever each is there.
#[dialog_common::test]
async fn it_asks_whether_a_record_is_a_value() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})
               (_ dialog/claim-one {:the :a/b :of ?0 :is (option ?2)})";
    for (held, count) in [
        ("(unless (_ dialog/= {:k ?1}))", 0),
        // A member that is not there leaves a record of the others, and no list.
        ("(unless ({:k ?2} dialog/= _))", 0),
        ("(unless ([?2 2] dialog/= _))", 1),
        ("(unless (_ dialog/= [?1 2]))", 0),
    ] {
        let text = concluding(&format!("{one} {held}"), "true");
        let found = answers(&text, &[Value::UnsignedInt(1)]).await?;
        assert_eq!(found.len(), count, "{held}");
        let back = Definition::try_from(&deduced(&text))?;
        assert_eq!(back.canonical(), definition(&text).canonical(), "{held}");
    }
    Ok(())
}

/// A form a rule writes or reads, a list, holds what may be left out under a
/// key, and data that would read as a variable there. Its definition says the
/// first as a form does, `(option ?0)`, and the second beside the list, once
/// however often the data stands.
#[dialog_common::test]
async fn it_says_what_a_form_may_leave_out_and_data_like_a_variable() -> anyhow::Result<()> {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})
               (_ dialog/claim-one {:the :a/b :of ?0 :is (option ?2)})";
    let form = "`(:a/do {:n ?1 :note (option ?2)})";
    let text = concluding(one, form);
    let facts = [Value::UnsignedInt(1)];
    assert_eq!(answers(&text, &facts).await?, [value("(:a/do {:n 1})")]);
    let back = Definition::try_from(&deduced(&text))?;
    assert_eq!(back.canonical(), definition(&text).canonical());

    let taken = concluding(
        &format!(
            "(_ dialog/claim-one {{:the :a/n :of ?0 :is {}}})",
            form.replace("?1", "1")
        ),
        "{:note (option ?2)}",
    );
    let facts = [value("(:a/do {:n 1})"), value("(:a/do {:n 1 :note 5})")];
    let found = answers(&taken, &facts).await?;
    assert_eq!(found, [value("{:note 5}"), value("{}")]);
    let back = Definition::try_from(&deduced(&taken))?;
    assert_eq!(back.canonical(), definition(&taken).canonical());

    // The engine's rule holds the data in the list.
    let data = Pattern::from(value("(f ?who)"));
    let held = |name: &str| {
        Pattern::list([
            data.clone(),
            Pattern::from(EngineTerm::<Any>::var(name.to_string())),
        ])
    };
    let mut rules = Vec::new();
    for twice in [false, true] {
        let mut read = AttributeDescriptor::over(
            Attribute::Relation(attribute::Relation::from("a/n".parse::<CorpusRelation>()?)),
            "",
            Cardinality::One,
            None,
        );
        read = read.in_layer(EngineTerm::from(memory_layer()));
        let write = write::Write::new(read, EngineTerm::<Any>::var("e"), held("x"));
        let mut when: Vec<Proposition> = vec![
            serde_json::from_value(
                json!({ "assert": { "the": { "symbol:": "a/b" }, "cardinality": "one" },
                        "where": { "of": var("e"), "is": var("x") } }),
            )?,
            constraint::Constraint::Equality(Equality::between(
                EngineTerm::<Any>::var("y"),
                held("x"),
            ))
            .into(),
        ];
        if twice {
            when.push(when[1].clone());
        }
        let descriptor = InduceDescriptor {
            induce: write::Induce {
                when,
                unless: Vec::new(),
                assert: vec![write],
                retract: Vec::new(),
                needs: Vec::new(),
                label: Label {
                    trigger: Trigger::new(["a/b".to_string()]),
                },
            },
        };
        let form = Definition::try_from(&descriptor.compile()?)?;
        let Lowered::Induce(lowered) = form.lower()? else {
            panic!("an induction");
        };
        assert_eq!(
            Definition::try_from(&*lowered)?.canonical(),
            form.canonical()
        );
        rules.push(form.canonical()?);
    }
    assert_eq!(rules[0], rules[1]);
    Ok(())
}

/// The parts of a set have no order: a definition is the same in whatever one
/// they are written, read or written, and so is the rule it is of.
#[dialog_common::test]
fn it_is_one_definition_however_the_parts_of_a_set_are_written() {
    let one = "(_ dialog/claim-one {:the :a/n :of ?0 :is ?1})";
    let parts = ["1", "[2 5]", "(... [?2 5])", "(... {:k ?3})", "(... ?4)"];
    let mut read = BTreeSet::new();
    let mut lowered = BTreeSet::new();
    for turn in 0..parts.len() {
        let mut turned = parts;
        turned.rotate_left(turn);
        for parts in [
            turned.join(" "),
            turned.map(|part| part.replace("?2", "?7")).join(" "),
        ] {
            let text = concluding(
                &format!("{one} (?1 dialog/= `#{{{parts}}})"),
                "`#{(... ?4)}",
            );
            let form = definition(&text);
            read.insert(form.canonical().expect("a value").reference().to_string());
            let back = Definition::try_from(&rule(&form)).expect("a definition");
            lowered.insert(back.canonical().expect("a value").reference().to_string());
        }
    }
    assert_eq!(read.len(), 1);
    assert_eq!(read, lowered);
}

/// What an effect stores is compared through the number type of its relation,
/// and through none where the relation has none. The two are two rules, also
/// where a fact gives the variable that type, and each comes back as itself.
#[dialog_common::test]
fn it_gives_back_the_number_type_an_effect_writes_through() -> anyhow::Result<()> {
    for section in ["assert", "retract"] {
        let form = |is: &str| {
            definition(&format!(
                "(induce {{:when #{{(:memory: dialog/claim-one
                               {{:the :a/n :of ?0 :is (integer ?1)}})}}
                  :{section} #{{(:memory: dialog/claim-one {{:the :a/o :of ?0 :is {is}}})}}}})"
            ))
        };
        for is in ["(integer ?1)", "?1"] {
            let form = form(is);
            let Lowered::Induce(rule) = form.lower()? else {
                panic!("{is}: an effect");
            };
            let writes = rule.writes();
            let write = writes.assert.iter().chain(&writes.retract).next();
            let kind = write.and_then(|write| write.attribute.content_type());
            assert_eq!(
                kind,
                is.starts_with('(').then_some(ValueType::SignedInt),
                "{section} {is}"
            );
            let back = Definition::try_from(&*rule)?;
            assert_eq!(back.canonical()?, form.canonical()?, "{section} {is}");
        }
        assert_ne!(form("(integer ?1)").canonical()?, form("?1").canonical()?);
    }
    Ok(())
}

/// A `coalesce` built in Rust may say the type of any of its cells. The rule of
/// its definition answers as it does, whichever say one and whether it must
/// hold or must not, and two that answer differently are two definitions.
#[dialog_common::test]
async fn it_answers_by_the_types_of_the_cells_of_a_coalesce() -> anyhow::Result<()> {
    let facts = [
        Value::UnsignedInt(3),
        Value::SignedInt(-3),
        Value::Float(3.5),
        Value::String("x".into()),
        Value::Boolean(true),
    ];
    let natural = Kind::from(crate::Type::UnsignedInt);
    let text = Kind::from(crate::Type::String);
    let kinds = [
        None,
        Some(natural.clone()),
        Some(text.clone()),
        Some(natural.optional()),
        Some(text.optional()),
    ];
    let cell = |name: &str, kind: &Option<Kind>| match kind {
        Some(kind) => EngineTerm::<Any>::typed_var(name, kind.clone()),
        None => EngineTerm::var(name),
    };
    let one = json!([read("a/n", "one", var("?0"), var("b"))]);
    let absent: Proposition = serde_json::from_value(json!({
        "assert": { "the": { "symbol:": "a/none" }, "cardinality": "one", "optional": true },
        "where": { "of": var("?0"), "is": var("a") }
    }))?;
    let mut answered: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    let (mut holds, mut not) = (0, 0);
    for must in [true, false] {
        for source in &kinds {
            for fallback in &kinds {
                for is in &kinds {
                    // Nothing else binds what it gives under `unless`.
                    let gives = match (must, is) {
                        (true, is) => cell("?1", is),
                        (false, None) => EngineTerm::blank(),
                        (false, Some(is)) => EngineTerm::blank().with_kind(is.clone()),
                    };
                    let coalesce = Coalesce::new(cell("a", source), cell("b", fallback), gives);
                    let coalesce =
                        Proposition::Constraint(constraint::Constraint::Coalesce(coalesce));
                    let mut descriptor: DeduceDescriptor = serde_json::from_value(json!({
                        "deduce": [{ "attribute": { "the": "c/d" }, "of": var("?0"),
                                     "is": var(if must { "?1" } else { "b" }) }],
                        "when": one,
                    }))?;
                    descriptor.deduce.when.push(absent.clone());
                    match must {
                        true => descriptor.deduce.when.push(coalesce),
                        false => descriptor.deduce.unless.push(coalesce),
                    }
                    let said = format!("{must} {source:?} {fallback:?} {is:?}");
                    let Ok(rule) = descriptor.compile() else {
                        continue;
                    };
                    *if must { &mut holds } else { &mut not } += 1;
                    let form = Definition::try_from(&rule)?;
                    let Lowered::Deduce(lowered) = form.lower()? else {
                        panic!("a deduction");
                    };
                    let rows = concluded(vec![rule], &facts).await?;
                    let name = form.canonical()?;
                    assert_eq!(
                        Definition::try_from(&*lowered)?.canonical()?,
                        name,
                        "{said}"
                    );
                    assert_eq!(concluded(vec![*lowered], &facts).await?, rows, "{said}");
                    let same = answered.entry(format!("{name:?}"));
                    assert_eq!(same.or_insert_with(|| rows.clone()), &rows, "{said}");
                }
            }
        }
    }
    // What must hold is compiled where the source may be missing, the types
    // agree and what it gives is always there.
    assert_eq!((holds, not), (23, 125));
    Ok(())
}

/// A concept of several fields under `unless` leaves out what holds all of them,
/// and not what holds one. The definition says it as one `unless`, and the rule
/// it lowers to answers as the one built from the concept does.
#[dialog_common::test]
async fn it_leaves_out_what_holds_all_the_facts_of_one_unless() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    let held = [None, Some(3u128), Some(5)];
    for (row, one, other) in held.iter().enumerate().flat_map(|(at, one)| {
        held.iter()
            .enumerate()
            .map(move |(on, is)| (3 * at + on, one, is))
    }) {
        let of: Entity = format!("t:{row}").parse()?;
        for (the, is) in [("a/e", Some(3)), ("a/s", *one), ("a/f", *other)] {
            if let Some(is) = is {
                transaction = transaction.assert(AttributeStatement {
                    the: attribute::Relation::from(the.parse::<CorpusRelation>()?),
                    of: of.clone(),
                    is: Value::UnsignedInt(is),
                    cardinality: Some(Cardinality::One),
                });
            }
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let answers = async |rule: DeductiveRule| {
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);
        let mut terms = Parameters::new();
        terms.insert("this".into(), EngineTerm::var("this"));
        let predicate = serde_json::from_value(json!({ "with": { "d": { "the": "c/d" } } }))?;
        let rows = ConceptQuery { terms, predicate }
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let this = EngineTerm::<Any>::var("this");
        let rows = rows
            .iter()
            .map(|row| Ok(format!("{:?}", row.lookup(&this)?.content()?)));
        rows.collect::<anyhow::Result<BTreeSet<_>>>()
    };
    let blank = || json!({ "?": {} });
    let mut names = BTreeSet::new();
    for (this, one, other, count) in [
        (var("?0"), blank(), blank(), 5),
        (var("?0"), var("?1"), blank(), 7),
        (var("?0"), var("?1"), var("?1"), 8),
        (var("?0"), json!(5), json!(3), 8),
        (blank(), blank(), blank(), 0),
        (blank(), var("?1"), json!(5), 0),
    ] {
        for (first, second) in [("x", "y"), ("y", "x")] {
            let unless = json!([{
                "assert": { "with": { first: { "the": "a/s" }, second: { "the": "a/f" } } },
                "where": { "this": this, first: one, second: other },
            }]);
            let said = unless.to_string();
            let rule = spelled(json!([read("a/e", "one", var("?0"), var("?1"))]), unless);
            let form = Definition::try_from(&rule)?;
            let restored = DeductiveRule::restore(&rule.stored())?;
            let rows = answers(rule).await?;
            assert_eq!(rows.len(), count, "{said}");
            assert_eq!(answers(restored).await?, rows, "{said}");
            names.insert(format!("{:?}", form.canonical()?));
        }
    }
    assert_eq!(names.len(), 6);
    Ok(())
}

/// What a rule writes is known by the concept it was written as: a command is
/// found by it, and the rules of a cycle agree on the types it says. So the rule
/// read back from what is stored has the same, whether a fact gives the variable
/// a type or the relation has one, and with an optional field that no premise
/// gives a value.
#[dialog_common::test]
fn it_restores_the_concept_a_rule_writes() -> anyhow::Result<()> {
    let types = [None, Some("text:"), Some("natural:")];
    let field = |the: &str, kind: Option<&str>, optional: bool| {
        let mut field = json!({ "the": the });
        if let Some(kind) = kind {
            field["as"] = json!(kind);
        }
        if optional {
            field["optional"] = json!(true);
        }
        field
    };
    let mut names = BTreeSet::new();
    for (written, read, optional) in types.iter().flat_map(|written| {
        let pairs = types.iter().map(move |read| (*written, *read));
        pairs.flat_map(|(written, read)| [false, true].map(|optional| (written, read, optional)))
    }) {
        // A text into a natural is refused where the rule is compiled.
        if written.is_some() && read.is_some() && written != read {
            continue;
        }
        let head = || {
            let mut with = json!({ "v": field("out/v", written, false) });
            if optional {
                with["w"] = field("out/w", written, true);
            }
            json!({ "with": with })
        };
        let when = json!([{
            "assert": { "with": { "v": field("in/v", read, false) } },
            "where": { "this": var("this"), "v": var("v") },
        }]);
        let said = format!("{written:?} {read:?} {optional}");
        let rule: DeductiveRule =
            serde_json::from_value(json!({ "deduce": head(), "when": when }))?;
        let restored = DeductiveRule::restore(&rule.stored())?;
        assert_eq!(
            restored.conclusion().this(),
            rule.conclusion().this(),
            "{said}"
        );
        assert_eq!(restored.this(), rule.this(), "{said}");
        names.insert(rule.this());
        let rule: InductiveRule =
            serde_json::from_value(json!({ "assert!": head(), "when": when }))?;
        let restored = InductiveRule::restore(&rule.stored())?;
        assert_eq!(
            restored.conclusion().this(),
            rule.conclusion().this(),
            "{said}"
        );
        assert_eq!(restored.this(), rule.this(), "{said}");
        names.insert(rule.this());
    }
    assert_eq!(names.len(), 28);
    Ok(())
}

/// The types of the cells of a `coalesce` are said however its cells are bound:
/// the source missing or always there, the fallback always there or missing, and
/// one variable in two of the cells. Each rule answers as its definition does and
/// two that answer differently have two names. A type of a fallback that may be
/// missing is one no definition says, and that rule is refused.
#[dialog_common::test]
async fn it_answers_by_the_types_of_a_coalesce_however_it_is_bound() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    let held = [
        None,
        Some(Value::UnsignedInt(3)),
        Some(Value::SignedInt(-3)),
        Some(Value::Float(3.5)),
        Some(Value::String("x".into())),
    ];
    for source in &held {
        for fallback in &held {
            let of = Entity::new()?;
            for (the, is) in [
                ("a/e", Some(Value::Entity(of.clone()))),
                ("a/s", source.clone()),
                ("a/f", fallback.clone()),
            ] {
                if let Some(is) = is {
                    transaction = transaction.assert(AttributeStatement {
                        the: attribute::Relation::from(the.parse::<CorpusRelation>()?),
                        of: of.clone(),
                        is,
                        cardinality: Some(Cardinality::One),
                    });
                }
            }
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let answers = async |rule: DeductiveRule| {
        let mut registry = RuleRegistry::new();
        registry.register(rule)?;
        let source = TestEnv::new(&branch, &operator, registry);
        let mut terms = Parameters::new();
        terms.insert("this".into(), EngineTerm::var("this"));
        terms.insert("d".into(), EngineTerm::var("d"));
        let predicate = serde_json::from_value(json!({ "with": { "d": { "the": "c/d" } } }))?;
        let rows = ConceptQuery { terms, predicate }
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let cell = |row: &Match, name| {
            let held = row.lookup(&EngineTerm::<Any>::var(name))?.content()?;
            Ok::<_, anyhow::Error>(format!("{held:?}"))
        };
        let rows = rows
            .iter()
            .map(|row| Ok((cell(row, "this")?, cell(row, "d")?)));
        rows.collect::<anyhow::Result<BTreeSet<_>>>()
    };

    let natural = Kind::from(crate::Type::UnsignedInt);
    let text = Kind::from(crate::Type::String);
    let kinds = [
        None,
        Some(natural.clone()),
        Some(text.clone()),
        Some(natural.optional()),
        Some(text.optional()),
    ];
    let cell = |name: &str, kind: &Option<Kind>| match kind {
        Some(kind) => EngineTerm::<Any>::typed_var(name, kind.clone()),
        None => EngineTerm::var(name),
    };
    let read = |the: &str, optional: bool, is: &str| -> Result<Proposition, serde_json::Error> {
        let mut read = read(the, "one", var("?0"), var(is));
        if optional {
            read["assert"]["optional"] = json!(true);
        }
        serde_json::from_value(read)
    };
    let mut answered = BTreeMap::new();
    let mut unsaid = 0;
    for (missing_source, missing_fallback, [source, fallback, is]) in [
        (true, false, ["a", "b", "?1"]),
        (true, true, ["a", "b", "?1"]),
        (false, false, ["a", "b", "?1"]),
        (true, false, ["a", "b", "b"]),
        (true, false, ["a", "b", "a"]),
        (true, false, ["a", "a", "?1"]),
    ] {
        for (must, types) in [true, false].into_iter().flat_map(|must| {
            let types = kinds.iter().flat_map(|source| {
                let pairs = kinds
                    .iter()
                    .flat_map(|of| kinds.iter().map(move |is| (of, is)));
                pairs.map(move |(of, is)| (source, of, is))
            });
            types.map(move |types| (must, types))
        }) {
            // Nothing else binds what it gives under `unless`.
            let gives = match (must || is != "?1", types.2) {
                (true, kind) => cell(is, kind),
                (false, None) => EngineTerm::blank(),
                (false, Some(kind)) => EngineTerm::blank().with_kind(kind.clone()),
            };
            let coalesce = Proposition::Constraint(constraint::Constraint::Coalesce(
                Coalesce::new(cell(source, types.0), cell(fallback, types.1), gives),
            ));
            let mut descriptor: DeduceDescriptor = serde_json::from_value(json!({
                "deduce": [{ "attribute": { "the": "c/d" }, "of": var("?0"),
                             "is": var(if must { is } else { "e" }) }],
                "when": [],
            }))?;
            descriptor.deduce.when = vec![
                read("a/e", false, "e")?,
                read("a/s", missing_source, "a")?,
                read("a/f", missing_fallback, "b")?,
            ];
            match must {
                true => descriptor.deduce.when.push(coalesce),
                false => descriptor.deduce.unless.push(coalesce),
            }
            let said = format!("{source} {fallback} {is} {missing_fallback} {must} {types:?}");
            let rule = match descriptor.compile() {
                Ok(rule) => rule,
                Err(TypeError::NoDefinition { why, .. }) => {
                    let BuildError::Premise { why, .. } = *why else {
                        panic!("{said}: {why}");
                    };
                    assert_eq!(why, Unsayable::TypeOfMissing(fallback.into()), "{said}");
                    unsaid += 1;
                    continue;
                }
                Err(_) => continue,
            };
            let form = Definition::try_from(&rule)?;
            let lowered = self::rule(&form);
            let name = form.canonical()?;
            let back = Definition::try_from(&lowered)?.canonical()?;
            assert_eq!(back, name, "{said}");
            let rows = answers(rule).await?;
            assert_eq!(answers(lowered).await?, rows, "{said}");
            let same = answered.entry(format!("{name:?}"));
            assert_eq!(same.or_insert_with(|| rows.clone()), &rows, "{said}");
        }
    }
    assert_eq!(unsaid, 16);
    Ok(())
}

/// The facts of one entity an effect fires on are read together, but not two
/// of one relation, which one fact would be taken for, and not one it does not
/// fire on. Those of a deduction are read apart: whether a cycle settles is
/// judged by each relation.
#[dialog_common::test]
fn it_reads_the_facts_an_effect_has_of_one_entity_together() {
    let fact = |the: &str, of: &str, is: &str| {
        format!("(_ dialog/claim-many {{:the {the} :of {of} :is {is}}})")
    };
    let fields = |premises: &[EnginePremise]| -> Vec<usize> {
        let mut fields: Vec<_> = (premises.iter())
            .map(|premise| match premise {
                EnginePremise::Assert(Proposition::Concept(query)) => {
                    query.predicate.with().iter().count()
                }
                other => panic!("{other:?}"),
            })
            .collect();
        fields.sort_unstable();
        fields
    };
    let read = [
        (":a/n", "?0", "?1"),
        (":a/m", "?0", "?2"),
        (":a/k", "?1", "?2"),
    ];
    let twice = [
        (":a/n", "?0", "?1"),
        (":a/n", "?0", "?2"),
        (":a/m", "?0", "?2"),
    ];
    for (facts, on, together) in [
        (read, "", vec![1, 2]),
        (read, ":on #{:a/n :a/m}", vec![1, 2]),
        (read, ":on #{:a/n :a/k}", vec![1, 1, 1]),
        (read, ":on :a/n", vec![1, 1, 1]),
        (twice, "", vec![1, 2]),
    ] {
        let when = facts.map(|(the, of, is)| fact(the, of, is)).join(" ");
        let write = "(:memory dialog/claim-many {:the :c/d :of ?0 :is ?2})";
        let Ok(Lowered::Induce(effect)) = definition(&format!(
            "(induce {{:when #{{{when}}} :assert #{{{write}}} {on}}})"
        ))
        .lower() else {
            panic!("an induction of {when}");
        };
        let found = fields(&effect.analysis().premises);
        assert_eq!(found, together, "{when} {on}");
        let rule = deduced(&concluding(&when, "?2"));
        assert_eq!(fields(&rule.analysis().premises), [1, 1, 1], "{when}");
    }
}

/// A read of an attribute that lists its values takes the first or the last of
/// them that is held, and its definition says the list. `top` is `min` over it,
/// so the two are one rule; the other order, or the other end, is another.
#[dialog_common::test]
fn it_says_the_values_a_read_ranks_by() -> anyhow::Result<()> {
    let reading = |listed: Json, pick: &str, denied: bool| -> anyhow::Result<DeductiveRule> {
        let read = json!({
            "assert": { "with": { "v": { "the": "in/v", "as": listed, "pick": pick } } },
            "where": { "this": var("this"), "v": if denied { json!("a") } else { var("v") } },
        });
        let every = json!({
            "assert": { "with": { "v": { "the": "in/w" } } },
            "where": { "this": var("this"), "v": var("v") },
        });
        let head = json!({ "with": { "v": { "the": "out/v" } } });
        Ok(serde_json::from_value(match denied {
            true => json!({ "deduce": head, "when": [every], "unless": [read] }),
            false => json!({ "deduce": head, "when": [read] }),
        })?)
    };
    for denied in [false, true] {
        let first = reading(json!(["a", "b"]), "min", denied)?;
        let rules = [
            first.this(),
            reading(json!(["a", "b"]), "max", denied)?.this(),
            reading(json!(["b", "a"]), "min", denied)?.this(),
            reading(json!("text:"), "min", denied)?.this(),
        ];
        assert_eq!(rules.iter().collect::<BTreeSet<_>>().len(), rules.len());
        assert_eq!(
            first.this(),
            reading(json!(["a", "b"]), "top", denied)?.this()
        );
        let restored = DeductiveRule::restore(&first.stored())?;
        assert_eq!(restored.this(), first.this());
    }
    let said = |body: &str, pick: &str| {
        let rule = value(&format!(
            "(deduce {{:when #{{(memory: dialog/claim-{pick} {{:the :in/v :of ?0 :is ?1 {body}}})}} \
             :assert #{{(_ dialog/claim-one {{:the :out/v :of ?0 :is ?1}})}}}})"
        ));
        Definition::read(&rule).map(|definition| definition.write() == Ok(rule))
    };
    for pick in ["min", "max"] {
        assert_eq!(said(r#":among ["b" "a"]"#, pick), Ok(true));
        for wrong in [":among []", ":among ?1", ":among [?1]", r#":among "a""#] {
            let refused = said(wrong, pick);
            assert!(
                matches!(
                    &refused,
                    Err(ReadError::Expected {
                        expected: Part::Listed,
                        ..
                    })
                ),
                "{wrong}: {refused:?}"
            );
        }
    }
    let refused = said(r#":among ["b" "a"]"#, "one");
    assert!(
        matches!(
            &refused,
            Err(ReadError::Expected {
                expected: Part::Listed,
                ..
            })
        ),
        "{refused:?}"
    );
    Ok(())
}

/// A command is known by the claim it is written through, which the values the
/// claim lists are a part of, so an effect says them. What a rule concludes is
/// found by its relation and type, whatever a claim lists.
#[dialog_common::test]
fn it_says_the_values_an_effect_writes_among() -> anyhow::Result<()> {
    let rule = |kind: &str, listed: Json| {
        json!({
            kind: { "with": { "v": { "the": "out/v", "as": listed } } },
            "when": [{
                "assert": { "with": { "v": { "the": "in/v", "as": "text:" } } },
                "where": { "this": var("this"), "v": var("v") },
            }],
        })
    };
    let lists = [json!("text:"), json!(["a", "b"]), json!(["b", "a"])];
    let mut effects = BTreeSet::new();
    for kind in ["assert!", "retract!"] {
        for listed in &lists {
            let effect: InductiveRule = serde_json::from_value(rule(kind, listed.clone()))?;
            let restored = InductiveRule::restore(&effect.stored())?;
            assert_eq!(restored.conclusion().this(), effect.conclusion().this());
            assert_eq!(restored.this(), effect.this());
            effects.insert(effect.this());
        }
    }
    assert_eq!(effects.len(), 6);
    let mut deductions = BTreeSet::new();
    for listed in &lists {
        let deduction: DeductiveRule = serde_json::from_value(rule("deduce", listed.clone()))?;
        deductions.insert(deduction.this());
    }
    assert_eq!(deductions.len(), 1);
    Ok(())
}

/// A field read in each layer, with the layer bound to nothing, is said with a
/// variable of its own: `_` would read what rules conclude too.
#[dialog_common::test]
fn it_names_the_layer_a_read_of_each_layer_leaves_unbound() -> anyhow::Result<()> {
    let reading = |layer: Option<&str>| -> anyhow::Result<DeductiveRule> {
        let mut read = json!({
            "assert": { "with": { "v": { "the": "in/v", "in": var("where") } } },
            "where": { "this": var("this"), "v": var("v") },
        });
        if let Some(layer) = layer {
            read["where"]["where"] = var(layer);
        }
        Ok(serde_json::from_value(json!({
            "deduce": { "with": { "v": { "the": "out/v" } } },
            "when": [read],
        }))?)
    };
    let unbound = reading(None)?;
    assert_eq!(unbound.this(), reading(Some("l"))?.this());
    assert_eq!(
        DeductiveRule::restore(&unbound.stored())?.this(),
        unbound.this()
    );
    Ok(())
}

/// An effect that needs two commands is listed by each once its stored
/// definition is read again, whichever of the two it says it fires on.
#[dialog_common::test]
fn it_is_listed_by_each_command_it_needs() -> anyhow::Result<()> {
    for on in ["a/go", "a/rename"] {
        let named = super::super::text::named(&format!(
            "(induce {{:on :{on}
                      :when #{{(:channel dialog/claim-one {{:the :a/go :of _ :is (entity ?0)}})
                              (:channel dialog/claim-one {{:the :a/rename :of ?0 :is (text ?1)}})}}
                      :assert #{{(:memory dialog/claim-one {{:the :a/title :of ?0 :is (text ?1)}})}}}})"
        ));
        let rule = InductiveRule::restore(named.value())?;
        let listed: BTreeSet<&str> = rule.triggers().collect();
        assert_eq!(listed, BTreeSet::from(["a/go", "a/rename"]), "on {on}");
    }
    Ok(())
}

/// A constant written is read among the values the engine compares it with
/// ([`Kind::of_equal`]), whichever type it is of: read among every value, it
/// is not found once the entity holds a later one of another type. A map, a
/// tuple, a list and a set say no type here, since those are told apart by
/// their shapes.
#[dialog_common::test]
fn it_reads_a_constant_among_the_values_of_its_type() -> anyhow::Result<()> {
    for value in [
        Value::Bytes(vec![1, 2]),
        Value::Entity("e:1".parse()?),
        Value::Boolean(true),
        Value::String("a".into()),
        Value::UnsignedInt(1),
        Value::SignedInt(-1),
        Value::Float(1.5),
        Value::Decimal("1.25".parse()?),
        Value::Record(vec![1, 2]),
        Value::Symbol("foo/bar".parse()?),
    ] {
        let read = read_type(&value).map(Kind::from);
        assert_eq!(read, Some(Kind::of_equal(&value)), "{value:?}");
    }
    assert_eq!(read_type(&value("[1 2]")), None);
    Ok(())
}
