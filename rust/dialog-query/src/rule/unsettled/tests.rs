use super::*;
use crate::error::TypeError;
use crate::negation::Negation;
use crate::query::Application as _;
use crate::selection::Selection;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::the;
use crate::types::Any;
use crate::{
    AttributeQuery, Cardinality, ConceptDescriptor, ConceptQuery, DeductiveRule, Entity, Match,
    OptionalAttributeQuery, Parameters, Relation, Value,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var<T: Typed>(name: &str) -> Term<T> {
    Term::var(name)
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
            other => panic!("{premises:?}: {other:?}"),
        };
        if let Some(said) = &said {
            assert_eq!(&error, said, "{premises:?}");
        }
        said = Some(error);
    }
    said.expect("an order")
}

#[dialog_common::test]
fn it_refuses_what_only_optional_reads_share() {
    for place in PLACES {
        let nick = optional(the!("person/nickname"), "nick", place, "shared");
        let email = optional(the!("person/email"), "email", place, "shared");
        let error = refused(&[named(), nick.clone(), email]);
        assert_eq!(
            error,
            UnsettledError {
                names: vec!["shared".into()],
                place,
                first: "person/email".into(),
                second: "person/nickname".into(),
            }
        );
        let said = error.to_string();
        assert!(
            said.starts_with(&format!("?shared is {} of what is read", error.place())),
            "{said}"
        );
        // Two of one relation, and a variable tied to the other's.
        let tied = Pattern::from(var::<Any>("shared")).is(var::<Any>("other"));
        let again = optional(the!("person/nickname"), "again", place, "other");
        let error = refused(&[named(), nick, again, tied]);
        assert_eq!(error.names, ["other", "shared"]);
        assert_eq!(error.first, "person/nickname");
        assert_eq!(error.second, "person/nickname");
    }
}

/// What reads it otherwise than by binding it settles nothing: a test of it,
/// a premise that must not hold, or a value made of it.
#[dialog_common::test]
fn it_refuses_it_where_another_premise_only_reads_it() {
    let nick = optional(the!("person/nickname"), "nick", Place::Layer, "layer");
    let email = optional(the!("person/email"), "email", Place::Layer, "layer");
    let hidden = AttributeQuery::new(
        the!("layer/hidden").into(),
        var("layer"),
        Term::blank(),
        Term::blank(),
        Some(Cardinality::One),
    );
    let hidden: Premise = Premise::from(hidden);
    let Premise::Assert(hidden) = hidden else {
        panic!("a read");
    };
    let made = Pattern::list([Pattern::from(var::<Any>("layer")), Term::blank().into()]);
    for other in [
        Premise::Unless(Negation::not(hidden)),
        Pattern::from(var::<Any>("made")).is(made),
    ] {
        let error = refused(&[named(), nick.clone(), email.clone(), other]);
        assert_eq!(error.names, ["layer"]);
    }
}

/// Of several, the refusal is of the same two, however they are named.
#[dialog_common::test]
fn it_refuses_the_same_two_of_several() {
    for (one, two) in [("a", "b"), ("b", "a")] {
        let error = refused(&[
            named(),
            optional(the!("person/nickname"), "x", Place::Deduced, one),
            optional(the!("person/email"), "y", Place::Deduced, one),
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
            rules.register(DeductiveRule::new(conclusion.clone(), premises.clone())?)?;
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
        DeductiveRule::new(person(), vec![named(), nick, email])?;
    }
    Ok(())
}
