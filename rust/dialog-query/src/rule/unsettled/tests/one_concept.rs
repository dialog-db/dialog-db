//! A read of one concept whose fields share a layer: by no rule, and under an
//! `unless`.

use super::*;
use crate::error::EvaluationError;

/// A person of a name, and a nickname and an email that may be missing, each
/// read in the layer `at`: the name too, where `named` says so.
fn person_in_one_layer(named: bool) -> ConceptDescriptor {
    let at = json!({ "?": { "name": "at" } });
    let mut concept = json!({ "with": {
        "name": { "the": "person/name", "as": "Text" },
        "nick": { "the": "person/nickname", "as": "Text", "optional": true, "in": at },
        "email": { "the": "person/email", "as": "Text", "optional": true, "in": at }
    } });
    if named {
        concept["with"]["name"]["in"] = at;
    }
    serde_json::from_value(concept).expect("a concept")
}

/// A read of `of` that asks for `fields`, each into a variable of its name,
/// and gives the layer `at`.
fn asking(of: ConceptDescriptor, fields: &[&str], at: Option<Term<Any>>) -> ConceptQuery {
    let mut terms = Parameters::new();
    for name in fields {
        terms.insert(name.to_string(), var(name));
    }
    if let Some(at) = at {
        terms.insert("at".into(), at);
    }
    ConceptQuery {
        predicate: of,
        terms,
    }
}

fn entity(id: &str) -> Entity {
    id.parse().expect("an entity")
}

/// Every person has a name: one no more, the others a nickname, an email or
/// both, all in the primary layer.
const PEOPLE: [(&str, bool, bool); 4] = [
    ("id:both", true, true),
    ("id:email", false, true),
    ("id:name", false, false),
    ("id:nick", true, false),
];

/// Who `rows` are of, sorted.
fn who(rows: &[Match]) -> Vec<String> {
    let of = |row: &Match| match row.lookup(&var::<Any>("this")) {
        Ok(crate::Binding::Present(Value::Entity(of))) => of.to_string(),
        other => panic!("no entity: {other:?}"),
    };
    let mut who: Vec<String> = rows.iter().map(of).collect();
    who.sort();
    who
}

/// The fields of a concept that share a layer are read where the caller or a
/// field that is always there says it, and a person is kept whatever they
/// lack. Where nothing says it the read is refused, as a rule's is: it would
/// lose a person who has one of the two.
#[dialog_common::test]
async fn it_keeps_each_person_or_refuses_the_read() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for (id, nick, email) in PEOPLE {
        let has = [
            (the!("person/name"), true),
            (the!("person/nickname"), nick),
            (the!("person/email"), email),
        ];
        for (the, _) in has.into_iter().filter(|(_, has)| *has) {
            transaction = transaction.assert(the.of(entity(id)).is("said".to_string()));
        }
    }
    transaction.commit().publish().perform(&operator).await?;
    let source = TestEnv::new(&branch, &operator, RuleRegistry::new());

    let everyone = PEOPLE.map(|(id, ..)| id.to_string()).to_vec();
    let given = |layer: Entity| Some(Term::<Any>::from(Term::from(layer)));
    let all: &[&str] = &["this", "name", "nick", "email"];
    let one: &[&str] = &["this", "name", "nick"];
    let none: &[&str] = &["this", "name"];
    let free = || Some(var::<Any>("at"));

    for (named, fields, at) in [
        (false, all, given(entity("memory:"))),
        (false, all, given(entity("layer:other"))),
        (true, all, given(entity("memory:"))),
        (true, all, free()),
        (true, all, None),
        (false, one, None),
        (false, one, Some(Term::blank())),
        (false, none, None),
        (false, none, Some(Term::blank())),
    ] {
        let query = asking(person_in_one_layer(named), fields, at.clone());
        let rows = Selection::try_vec(query.evaluate(Match::new().seed(), &source)).await?;
        assert_eq!(who(&rows), everyone, "{named} {fields:?} {at:?}");
    }
    // The layer is a variable the row that comes in holds.
    let query = asking(person_in_one_layer(false), all, free());
    let mut row = Match::new();
    row.bind(&var::<Any>("at"), Value::Entity(entity("memory:")))?;
    let rows = Selection::try_vec(query.evaluate(row.seed(), &source)).await?;
    assert_eq!(who(&rows), everyone);

    for (fields, at) in [
        (all, free()),
        (none, free()),
        (all, None),
        (all, Some(Term::blank())),
    ] {
        let query = asking(person_in_one_layer(false), fields, at.clone());
        let refused = Selection::try_vec(query.evaluate(Match::new().seed(), &source)).await;
        assert!(
            matches!(&refused, Err(EvaluationError::Unsettled(error))
                if error.names == ["at"]
                    && error.first == "person/email"
                    && error.second == "person/nickname"),
            "{fields:?} {at:?}: {refused:?}"
        );
    }

    // Everyone is such a person, so nobody is left where none is to be.
    let fields: &[&str] = &["this", "name"];
    let query = asking(person_in_one_layer(false), fields, None);
    let rule = DeductiveRule::new(stranger(), vec![named(), without(query)])?;
    let mut rules = RuleRegistry::new();
    rules.register(rule)?;
    let source = TestEnv::new(&branch, &operator, rules);
    let query = asking(stranger(), &["this", "name"], None);
    let rows = Selection::try_vec(query.evaluate(Match::new().seed(), &source)).await?;
    assert_eq!(who(&rows), Vec::<String>::new());
    Ok(())
}

fn stranger() -> ConceptDescriptor {
    let concept = json!({ "with": { "name": { "the": "out/stranger", "as": "Text" } } });
    serde_json::from_value(concept).expect("a concept")
}

fn without(query: ConceptQuery) -> Premise {
    Premise::Unless(Negation::not(Proposition::Concept(query)))
}

/// A rule that reads such a concept is refused where it leaves the layer out,
/// and where it reads it under an `unless` and nothing else says the layer.
#[dialog_common::test]
fn it_refuses_a_rule_whose_concept_says_no_layer() -> anyhow::Result<()> {
    let said = |the: Relation, is: &str| read(the, is, Place::Layer, "elsewhere");
    let kept = [
        named(),
        said(the!("person/said"), "nick"),
        said(the!("person/sent"), "email"),
    ];
    let all: &[&str] = &["this", "name", "nick", "email"];
    let place = said(the!("person/called"), "called");
    let layer = || Some(var::<Any>("elsewhere"));
    for (premise, rest, refused) in [
        (
            Premise::Assert(Proposition::Concept(asking(
                person_in_one_layer(false),
                all,
                None,
            ))),
            None,
            true,
        ),
        (
            without(asking(person_in_one_layer(false), all, None)),
            None,
            true,
        ),
        (
            without(asking(person_in_one_layer(true), all, None)),
            None,
            false,
        ),
        (
            without(asking(person_in_one_layer(false), all, layer())),
            Some(place),
            false,
        ),
    ] {
        let mut premises = kept.to_vec();
        premises.push(premise);
        premises.extend(rest);
        for premises in orders(&premises).into_iter().step_by(7) {
            let said = DeductiveRule::new(stranger(), premises.clone());
            match refused {
                true => assert!(
                    matches!(&said, Err(TypeError::Unsettled(error)) if error.names == ["at"]),
                    "{premises:?}: {said:?}"
                ),
                false => assert!(said.is_ok(), "{premises:?}: {said:?}"),
            }
        }
    }
    Ok(())
}
