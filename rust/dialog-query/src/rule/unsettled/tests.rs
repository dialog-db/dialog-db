use super::*;
use crate::constraint::Coalesce;
use crate::negation::Negation;
use crate::pattern::Pattern;
use crate::query::Application as _;
use crate::selection::Selection;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::types::{Any, Typed};
use crate::{
    AttributeQuery, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, Entity, Match,
    OptionalAttributeQuery, Parameters, Planner, Relation, Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;

mod every_pair;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var<T: Typed>(name: &str) -> Term<T> {
    Term::var(name)
}

/// What a variable of an optional read says of the fact it finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// The layer the fact is in.
    Layer,
    /// The cause of the fact.
    Cause,
    /// Whether the fact was deduced.
    Deduced,
}

/// The places a read of what may be missing names by a variable.
const PLACES: [Place; 3] = [Place::Layer, Place::Cause, Place::Deduced];

/// An optional read of `the` into `is`, with `shared` in `place`.
fn optional(the: Relation, is: &str, place: Place, shared: &str) -> Premise {
    let cause = match place {
        Place::Cause => var(shared),
        _ => Term::blank(),
    };
    let one = Some(Cardinality::One);
    let read = OptionalAttributeQuery::new(the.into(), var("this"), var(is), cause, one);
    match place {
        Place::Layer => read.with_layer(var(shared)),
        Place::Cause => read,
        Place::Deduced => read.with_deduced(var(shared)),
    }
    .into()
}

/// A read of `the` into `is`, with `shared` in `place`.
fn read(the: Relation, is: &str, place: Place, shared: &str) -> Premise {
    let cause = match place {
        Place::Cause => var(shared),
        _ => Term::blank(),
    };
    let one = Some(Cardinality::One);
    let read = AttributeQuery::new(the.into(), var("this"), var(is), cause, one);
    match place {
        Place::Layer => read.with_layer(var(shared)),
        Place::Cause => read,
        Place::Deduced => read.with_deduced(var(shared)),
    }
    .into()
}

fn named() -> Premise {
    let one = Some(Cardinality::One);
    AttributeQuery::new(
        the!("person/name").into(),
        var("this"),
        var("name"),
        Term::blank(),
        one,
    )
    .into()
}

fn person() -> ConceptDescriptor {
    serde_json::from_value(json!({
        "with": { "name": { "the": "person/name", "as": "Text" } }
    }))
    .expect("a concept")
}

/// Every order of `items`.
fn orders<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
    if items.len() <= 1 {
        return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for at in 0..items.len() {
        let mut others = items.to_vec();
        let first = others.remove(at);
        for mut order in orders(&others) {
            order.insert(0, first.clone());
            all.push(order);
        }
    }
    all
}

/// The one refusal of a rule of `premises`, whichever is written first.
#[track_caller]
fn refused(premises: &[Premise]) -> UnsettledError {
    let mut said = None;
    for premises in orders(premises) {
        let error = match DeductiveRule::new(person(), premises.clone()) {
            Err(TypeError::Unsettled(error)) => error,
            other => panic!("{other:?}"),
        };
        if let Some(said) = &said {
            assert_eq!(&error, said, "{premises:?}");
        }
        said = Some(error);
    }
    said.expect("an order")
}

#[dialog_common::test]
fn it_refuses_a_layer_only_optional_reads_share() {
    let nick = optional(the!("person/nickname"), "nick", Place::Layer, "shared");
    let email = optional(the!("person/email"), "email", Place::Layer, "shared");
    let error = refused(&[named(), nick.clone(), email]);
    assert_eq!(
        error,
        UnsettledError {
            names: vec!["shared".into()],
            first: "person/email".into(),
            second: "person/nickname".into(),
        }
    );
    let said = error.to_string();
    assert!(said.starts_with("?shared is the layer of a fact"), "{said}");
    // Two of one relation, and a variable tied to the other's.
    let tied = Pattern::from(var::<Any>("shared")).is(var::<Any>("other"));
    let again = optional(the!("person/nickname"), "again", Place::Layer, "other");
    let error = refused(&[named(), nick, again, tied]);
    assert_eq!(error.names, ["other", "shared"]);
    assert_eq!(error.first, "person/nickname");
    assert_eq!(error.second, "person/nickname");
}

/// A premise that must not hold reads the layer and does not say it.
#[dialog_common::test]
fn it_refuses_it_where_a_negation_reads_it() {
    let nick = optional(the!("person/nickname"), "nick", Place::Layer, "layer");
    let email = optional(the!("person/email"), "email", Place::Layer, "layer");
    let hidden = AttributeQuery::new(
        the!("layer/hidden").into(),
        var("layer"),
        Term::blank(),
        Term::blank(),
        Some(Cardinality::One),
    );
    let Premise::Assert(hidden) = Premise::from(hidden) else {
        panic!("a read");
    };
    let hidden = Premise::Unless(Negation::not(hidden));
    let error = refused(&[named(), nick, email, hidden]);
    assert_eq!(error.names, ["layer"]);
}

/// Of several, the refusal is of the same two, however they are named.
#[dialog_common::test]
fn it_refuses_the_same_two_of_several() {
    for (one, two) in [("a", "b"), ("b", "a")] {
        let error = refused(&[
            named(),
            optional(the!("person/nickname"), "x", Place::Layer, one),
            optional(the!("person/email"), "y", Place::Layer, one),
            optional(the!("person/age"), "z", Place::Layer, two),
            optional(the!("person/city"), "w", Place::Layer, two),
        ]);
        assert_eq!(error.first, "person/age");
        assert_eq!(error.names, [two]);
    }
}

/// A concept that reads two fields, each where it may be missing, in one
/// layer is refused as two such reads are.
#[dialog_common::test]
fn it_refuses_two_fields_of_a_concept_in_one_layer() -> anyhow::Result<()> {
    let concept = |name_layer: Option<&str>| -> anyhow::Result<Premise> {
        let mut concept = json!({
            "with": {
                "name": { "the": "person/name", "as": "Text" },
                "nick": {
                    "the": "person/nickname", "as": "Text", "optional": true,
                    "in": { "?": { "name": "at" } }
                },
                "email": {
                    "the": "person/email", "as": "Text", "optional": true,
                    "in": { "?": { "name": "at" } }
                }
            }
        });
        if let Some(name) = name_layer {
            concept["with"]["name"]["in"] = json!({ "?": { "name": name } });
        }
        let mut terms = Parameters::new();
        for (cell, name) in [
            ("this", "this"),
            ("name", "name"),
            ("nick", "nick"),
            ("email", "email"),
            ("at", "layer"),
        ] {
            terms.insert(cell.into(), var(name));
        }
        Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: serde_json::from_value(concept)?,
            terms,
        })))
    };
    let kept = |premise| {
        let nick = AttributeQuery::new(
            the!("person/said").into(),
            var("this"),
            var("nick"),
            Term::blank(),
            Some(Cardinality::One),
        );
        let email = AttributeQuery::new(
            the!("person/sent").into(),
            var("this"),
            var("email"),
            Term::blank(),
            Some(Cardinality::One),
        );
        [premise, nick.into(), email.into()]
    };
    let error = refused(&kept(concept(None)?));
    assert_eq!(error.names, ["layer"]);
    assert_eq!(
        [error.first, error.second],
        ["person/email", "person/nickname"]
    );
    // The name is always there, and says the layer.
    DeductiveRule::new(person(), kept(concept(Some("at"))?).to_vec())?;
    Ok(())
}

/// Where another premise binds what two optional reads share, whichever is
/// written first, each reads what that one says. A person with no fact in the
/// layer is kept; a cause and a `deduced` are compared with a fact, as a value
/// is, and one with none is not.
#[dialog_common::test]
async fn it_reads_what_another_premise_binds() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut people = Vec::new();
    let mut transaction = branch.transaction();
    for (nick, email) in [(false, false), (true, false), (false, true), (true, true)] {
        let of = Entity::new()?;
        let text = |value: &str| value.to_string();
        transaction = transaction.assert(the!("person/name").of(of.clone()).is(text("Ann")));
        if nick {
            transaction = transaction.assert(the!("person/nickname").of(of.clone()).is(text("Al")));
        }
        if email {
            transaction = transaction.assert(the!("person/email").of(of.clone()).is(text("a@b")));
        }
        people.push((of, nick, email));
    }
    // One commit: every claim of it has one cause.
    transaction.commit().publish().perform(&operator).await?;

    for place in PLACES {
        let premises = [
            read(the!("person/name"), "name", place, "shared"),
            optional(the!("person/nickname"), "nick", place, "shared"),
            optional(the!("person/email"), "email", place, "shared"),
        ];
        let conclusion: ConceptDescriptor = serde_json::from_value(json!({
            "with": {
                "name": { "the": "out/name", "as": "Text" },
                "nick": { "the": "out/nick", "as": "Text", "optional": true },
                "email": { "the": "out/email", "as": "Text", "optional": true }
            }
        }))?;
        for premises in orders(&premises) {
            let mut rules = RuleRegistry::new();
            rules.register(DeductiveRule::unstored(
                conclusion.clone(),
                premises.clone(),
            )?)?;
            let source = TestEnv::new(&branch, &operator, rules);
            let mut terms = Parameters::new();
            for name in ["this", "name", "nick", "email"] {
                terms.insert(name.into(), var(name));
            }
            let query = ConceptQuery {
                predicate: conclusion.clone(),
                terms,
            };
            let rows = Selection::try_vec(query.evaluate(Match::new().seed(), &source)).await?;
            let mut told: Vec<_> = rows
                .iter()
                .map(|row| {
                    let of = row.lookup(&var::<Any>("this")).expect("a person");
                    let there = |name| {
                        row.lookup(&var::<Any>(name))
                            .is_ok_and(|held| held.content().is_ok())
                    };
                    (format!("{of:?}"), there("nick"), there("email"))
                })
                .collect();
            told.sort();
            let mut expected: Vec<_> = people
                .iter()
                .filter(|(_, nick, email)| place == Place::Layer || (*nick && *email))
                .map(|(of, nick, email)| {
                    let of = crate::Binding::Present(Value::Entity(of.clone()));
                    (format!("{of:?}"), *nick, *email)
                })
                .collect();
            expected.sort();
            assert_eq!(told, expected, "{place:?} {premises:?}");
        }
    }
    Ok(())
}

/// One alone names a layer as before, and two may name one each.
#[dialog_common::test]
fn it_accepts_a_variable_of_one_optional_read() -> anyhow::Result<()> {
    for place in PLACES {
        let nick = optional(the!("person/nickname"), "nick", place, "one");
        let email = optional(the!("person/email"), "email", place, "two");
        DeductiveRule::unstored(person(), vec![named(), nick, email])?;
    }
    Ok(())
}

/// An optional read whose value another premise takes only where it is there
/// is a plain read, which says the layer: the rule has one answer in every
/// order, the email missing where that layer has none.
#[dialog_common::test]
async fn it_takes_a_read_another_premise_makes_plain_to_say_the_layer() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for held in 0..8 {
        let of: Entity = format!("id:{held}").parse()?;
        let text = |value: &str| value.to_string();
        transaction = transaction.assert(the!("person/name").of(of.clone()).is(text("Ann")));
        if held & 1 != 0 {
            transaction = transaction.assert(the!("person/nickname").of(of.clone()).is(text("Al")));
        }
        if held & 2 != 0 {
            transaction = transaction.assert(the!("person/email").of(of.clone()).is(text("a@b")));
        }
        if held & 4 != 0 {
            transaction = transaction.assert(the!("person/called").of(of).is(text("Al")));
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let conclusion: ConceptDescriptor = serde_json::from_value(json!({
        "with": {
            "nick": { "the": "out/nick", "as": "Text" },
            "email": { "the": "out/email", "as": "Text", "optional": true }
        }
    }))?;
    let called = AttributeQuery::new(
        the!("person/called").into(),
        var("this"),
        var("nick"),
        Term::blank(),
        Some(Cardinality::One),
    );
    for place in PLACES {
        let premises = [
            named(),
            optional(the!("person/nickname"), "nick", place, "shared"),
            optional(the!("person/email"), "email", place, "shared"),
            called.clone().into(),
        ];
        for premises in orders(&premises) {
            let mut rules = RuleRegistry::new();
            rules.register(DeductiveRule::unstored(
                conclusion.clone(),
                premises.clone(),
            )?)?;
            let source = TestEnv::new(&branch, &operator, rules);
            let mut terms = Parameters::new();
            for name in ["this", "nick", "email"] {
                terms.insert(name.into(), var(name));
            }
            let query = ConceptQuery {
                predicate: conclusion.clone(),
                terms,
            };
            let rows = Selection::try_vec(query.evaluate(Match::new().seed(), &source)).await?;
            let mut told: Vec<_> = rows
                .iter()
                .map(|row| {
                    let of = row.lookup(&var::<Any>("this")).expect("a person");
                    let email = row.lookup(&var::<Any>("email"));
                    let email = email.is_ok_and(|held| held.content().is_ok());
                    (format!("{of:?}"), email)
                })
                .collect();
            told.sort();
            let person = |id: &str| {
                let of: Entity = id.parse().expect("an entity");
                format!("{:?}", crate::Binding::Present(Value::Entity(of)))
            };
            // A cause and a `deduced` are compared, so the email is there.
            let expected: Vec<_> = [("id:5", false), ("id:7", true)]
                .into_iter()
                .filter(|(_, email)| place == Place::Layer || *email)
                .map(|(id, email)| (person(id), email))
                .collect();
            assert_eq!(told, expected, "{place:?} {premises:?}");
        }
    }
    Ok(())
}

/// A value a layer is named by is there, so the read that finds it is a plain
/// one: two that each find the layer of the other say both.
#[dialog_common::test]
fn it_accepts_reads_in_a_layer_another_finds() -> anyhow::Result<()> {
    let nick = optional(the!("person/nickname"), "one", Place::Layer, "two");
    let email = optional(the!("person/email"), "two", Place::Layer, "one");
    let chained = optional(the!("person/email"), "three", Place::Layer, "one");
    for email in [email, chained] {
        for premises in orders(&[named(), nick.clone(), email]) {
            DeductiveRule::new(person(), premises)?;
        }
    }
    Ok(())
}

/// The layer of each of two reads is made of what the other finds or misses,
/// so neither is there before the other, and which runs first would say both.
#[dialog_common::test]
fn it_refuses_layers_made_of_what_the_other_read_misses() {
    let made = |source: &str, is: &str| -> Premise {
        let fallback: Entity = "layer:other".parse().expect("an entity");
        let made = Coalesce::new(var(source), Term::from(fallback).into(), var(is));
        Premise::Assert(Proposition::Constraint(Constraint::Coalesce(made)))
    };
    let error = refused(&[
        named(),
        optional(the!("person/nickname"), "one", Place::Layer, "left"),
        optional(the!("person/email"), "two", Place::Layer, "right"),
        made("one", "right"),
        made("two", "left"),
    ]);
    assert_eq!(
        [error.first, error.second],
        ["person/email", "person/nickname"]
    );
}

/// A premise written twice is written once.
#[dialog_common::test]
fn it_accepts_one_optional_read_written_twice() -> anyhow::Result<()> {
    let nick = optional(the!("person/nickname"), "one", Place::Layer, "two");
    DeductiveRule::new(person(), vec![named(), nick.clone(), nick])?;
    Ok(())
}

/// What is accepted answers the same in every order, and what is refused is
/// refused in every order, in the same words: each set of up to three of a
/// dozen premises, beside one that says who there is. A shared cause or
/// `deduced` is refused of none.
#[dialog_common::test]
async fn it_accepts_only_what_answers_the_same_in_every_order() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    // Bits: a nickname, an email and what someone is called, each in the
    // first of two commits, and another nickname and email in the second.
    let facts = [
        [
            the!("person/nickname"),
            the!("person/email"),
            the!("person/called"),
        ]
        .to_vec(),
        [the!("person/nickname"), the!("person/email")].to_vec(),
    ];
    let mut bit = 0;
    for (said, facts) in ["Al", "Bo"].into_iter().zip(facts) {
        let mut transaction = branch.transaction();
        for held in 0..32 {
            let of: Entity = format!("id:{held}").parse()?;
            transaction =
                transaction.assert(the!("person/name").of(of.clone()).is("Ann".to_string()));
            for (at, the) in facts.iter().enumerate() {
                if held & (1 << (bit + at)) != 0 {
                    transaction =
                        transaction.assert(the.clone().of(of.clone()).is(said.to_string()));
                }
            }
        }
        transaction.commit().publish().perform(&operator).await?;
        bit += facts.len();
    }
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let nick = || the!("person/nickname");
    let email = || the!("person/email");
    let tie = |one: &str, other: &str| Pattern::from(var::<Any>(one)).is(var::<Any>(other));
    for place in PLACES {
        let pool = [
            optional(nick(), "n", place, "l"),
            optional(nick(), "n", place, "m"),
            optional(email(), "e", place, "l"),
            optional(email(), "e", place, "m"),
            optional(email(), "n", place, "l"),
            optional(nick(), "o", place, "l"),
            read(the!("person/called"), "n", place, "k"),
            read(the!("person/called"), "c", place, "l"),
            read(email(), "e", place, "k"),
            tie("l", "m"),
            tie("n", "c"),
            tie("n", "e"),
        ];
        let mut refused = 0;
        for chosen in 0u32..(1 << pool.len()) {
            if chosen.count_ones() > 3 {
                continue;
            }
            let taken = (0..pool.len()).filter(|at| chosen & (1 << at) != 0);
            let mut premises = vec![named()];
            premises.extend(taken.map(|at| pool[at].clone()));
            let mut verdicts = BTreeSet::new();
            let mut answers = BTreeSet::new();
            for premises in orders(&premises) {
                match DeductiveRule::new(person(), premises.clone()) {
                    Ok(_) => {
                        let plan = Planner::from(premises).plan(&Environment::new())?;
                        let rows = plan
                            .evaluate(Match::new().seed(), &source)
                            .try_vec()
                            .await?;
                        let names = ["this", "n", "e", "o", "c", "l", "m", "k"];
                        let told = |row: &Match| format!("{:?}", names.map(|name| row.get(name)));
                        let mut told: Vec<String> = rows.iter().map(told).collect();
                        told.sort();
                        answers.insert(told);
                        verdicts.insert(None);
                    }
                    Err(TypeError::Unsettled(error)) => {
                        verdicts.insert(Some(error.to_string()));
                    }
                    // An equality of what no premise binds.
                    Err(_) => {}
                }
            }
            assert!(verdicts.len() < 2, "{premises:?}: {verdicts:?}");
            assert!(answers.len() < 2, "{premises:?}: {answers:#?}");
            refused += usize::from(verdicts.iter().any(Option::is_some));
        }
        assert_eq!(refused > 0, place == Place::Layer, "{place:?}: {refused}");
    }
    Ok(())
}
