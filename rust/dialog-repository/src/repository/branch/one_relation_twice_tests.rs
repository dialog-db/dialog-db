//! A concept with several fields over one relation reads, beside a rule
//! deriving that relation, what it reads where the same values are
//! stored: each field takes a value of its own, so an entity with two
//! values has a row for each pair of them. Each read is made of a branch
//! holding the rules and of one holding the values, and the two answers
//! are compared. Each scenario runs on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptQuery, DeductiveRule, Premise, Proposition, Relation,
};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn premise(concept: &Json, terms: &Json) -> Result<Premise> {
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        predicate: serde_json::from_value(concept.clone())?,
        terms: serde_json::from_value(terms.clone())?,
    })))
}

/// The rule concluding `head` where `concept` matches `terms`.
fn rule(head: Json, concept: &Json, terms: &Json) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": head },
        "when": [{ "assert": concept, "where": terms }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A text field over `the`, of one value or of `many`.
fn text(the: &str, many: bool) -> Json {
    match many {
        true => json!({ "the": the, "as": "text:", "cardinality": "many" }),
        false => json!({ "the": the, "as": "text:" }),
    }
}

/// `x/v <- x/s`, both of `many` values or of one.
fn copying(many: bool) -> Result<DeductiveRule> {
    rule(
        json!({ "v": text("x/v", many) }),
        &json!({ "with": { "s": text("x/s", many) } }),
        &json!({ "this": variable("this"), "s": variable("v") }),
    )
}

/// The values of each entity: two of one entity where a field takes many.
fn values(many: bool) -> Vec<(&'static str, &'static str)> {
    let mut values = vec![("id:a", "one"), ("id:b", "three")];
    if many {
        values.push(("id:a", "two"));
    }
    values
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    many: bool,
    values: &[(&str, &str)],
    rules: &[&DeductiveRule],
) -> Result<()> {
    let mut transaction = branch.transaction();
    for (of, is) in values {
        transaction = transaction.assert(AttributeStatement {
            the: Relation::from(the.parse::<CorpusRelation>()?),
            of: of.parse()?,
            is: Value::String((*is).into()),
            cardinality: Some(match many {
                true => Cardinality::Many,
                false => Cardinality::One,
            }),
        });
    }
    for rule in rules {
        transaction = transaction.assert(*rule);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// Each row's `names`, in order.
fn listed(rows: &[PremiseRow], names: &[&str]) -> Vec<Vec<String>> {
    let mut listed: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            names
                .iter()
                .map(|name| match row.get(name) {
                    Some(Value::String(text)) => text.clone(),
                    Some(Value::Entity(entity)) => entity.to_string(),
                    Some(other) => format!("{other:?}"),
                    None => "-".to_string(),
                })
                .collect()
        })
        .collect();
    listed.sort();
    listed
}

async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    concept: &Json,
    terms: &Json,
    names: &[&str],
) -> Result<Vec<Vec<String>>> {
    let query = PremiseQuery::new(vec![premise(concept, terms)?], names.to_vec())?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(listed(&rows, names))
}

/// The variables `terms` binds, in the order of their names.
fn bound(terms: &Json) -> Vec<&str> {
    let mut names: Vec<&str> = terms
        .as_object()
        .into_iter()
        .flat_map(|terms| terms.values())
        .filter_map(|term| term.pointer("/?/name").and_then(Json::as_str))
        .collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Concepts with several fields over `x/v`, each with the terms it is read
/// with and whether its relation holds many values.
fn reads() -> Vec<(&'static str, bool, Json, Json)> {
    let all = |names: &[&str]| {
        let mut terms = serde_json::Map::new();
        terms.insert("this".into(), variable("this"));
        for name in names {
            terms.insert((*name).into(), variable(name));
        }
        Json::Object(terms)
    };
    let one = || text("x/v", false);
    let many = || text("x/v", true);
    let any = json!({ "the": "x/v", "cardinality": "many" });
    let maybe = json!({ "the": "x/v", "as": "text:", "optional": true });
    let laid = |layer: &str| json!({ "the": "x/v", "as": "text:", "in": layer });
    let (p, q) = (variable("p"), variable("q"));
    vec![
        (
            "one value",
            false,
            json!({ "p": one(), "q": one() }),
            all(&["p", "q"]),
        ),
        (
            "many values",
            true,
            json!({ "p": many(), "q": many() }),
            all(&["p", "q"]),
        ),
        (
            "three fields",
            true,
            json!({ "p": many(), "q": many(), "r": many() }),
            all(&["p", "q", "r"]),
        ),
        (
            "names a body uses",
            true,
            json!({ "v": many(), "s": many(), "is": many() }),
            all(&["v", "s", "is"]),
        ),
        (
            "a constant in the first",
            true,
            json!({ "p": many(), "q": many() }),
            json!({ "this": variable("this"), "p": "one", "q": q }),
        ),
        (
            "a constant in the second",
            true,
            json!({ "p": many(), "q": many() }),
            json!({ "this": variable("this"), "p": p, "q": "one" }),
        ),
        (
            "a constant entity",
            true,
            json!({ "p": many(), "q": many() }),
            json!({ "this": "id:a", "p": p, "q": q }),
        ),
        (
            "one variable in both",
            true,
            json!({ "p": many(), "q": many() }),
            json!({ "this": variable("this"), "p": p, "q": p }),
        ),
        (
            "one field left out",
            true,
            json!({ "p": many(), "q": many() }),
            json!({ "this": variable("this"), "p": p }),
        ),
        (
            "the second optional",
            false,
            json!({ "p": one(), "q": maybe }),
            all(&["p", "q"]),
        ),
        (
            "the first optional",
            false,
            json!({ "p": maybe, "q": one() }),
            all(&["p", "q"]),
        ),
        (
            "the second of any type",
            true,
            json!({ "p": many(), "q": any }),
            all(&["p", "q"]),
        ),
        (
            "the first of any type",
            true,
            json!({ "p": any, "q": many() }),
            all(&["p", "q"]),
        ),
        (
            "one and many",
            false,
            json!({ "p": one(), "q": many() }),
            all(&["p", "q"]),
        ),
        (
            "many and one",
            false,
            json!({ "p": many(), "q": one() }),
            all(&["p", "q"]),
        ),
        (
            "one value, the second of any type",
            false,
            json!({ "p": one(), "q": { "the": "x/v" } }),
            all(&["p", "q"]),
        ),
        (
            "one value, the first of any type",
            false,
            json!({ "p": { "the": "x/v" }, "q": one() }),
            all(&["p", "q"]),
        ),
        (
            "a layer in the second",
            false,
            json!({ "p": one(), "q": laid("session:") }),
            all(&["p", "q"]),
        ),
        (
            "a layer in the first",
            false,
            json!({ "p": laid("session:"), "q": one() }),
            all(&["p", "q"]),
        ),
        (
            "beside a stored relation",
            true,
            json!({ "p": many(), "o": text("x/o", false), "q": many() }),
            all(&["p", "o", "q"]),
        ),
    ]
}

/// Every read of [`reads`], and a rule reading as it does, answers beside
/// the rule deriving `x/v` as it does over the values stored.
async fn matches_stored<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let mut wrong = Vec::new();
    for many in [false, true] {
        // The head as declared, and declared the other way: a field and
        // the head may differ in how many values each says there are.
        for head in [false, true] {
            let repo = test_repo(session, peer).await;
            let derived = repo.branch("derived").open().perform(session).await?;
            let stored = repo.branch("stored").open().perform(session).await?;
            let copy = rule(
                json!({ "v": text("x/v", head) }),
                &json!({ "with": { "s": text("x/s", many) } }),
                &json!({ "this": variable("this"), "s": variable("v") }),
            )?;
            commit(&derived, session, "x/s", many, &values(many), &[&copy]).await?;
            commit(&stored, session, "x/v", many, &values(many), &[]).await?;
            for branch in [&derived, &stored] {
                commit(branch, session, "x/o", false, &[("id:a", "other")], &[]).await?;
            }
            for (named, takes, fields, terms) in reads() {
                if takes != many {
                    continue;
                }
                let concept = json!({ "with": fields });
                let names = bound(&terms);
                let expected = read(&stored, session, &concept, &terms, &names).await?;
                // Nothing is written in a layer, so only a required field
                // read in one leaves nothing to compare.
                assert_eq!(expected.is_empty(), named.contains("layer"), "{named}");
                match read(&derived, session, &concept, &terms, &names).await {
                    Ok(answered) if answered == expected => {}
                    other => wrong.push(format!(
                        "{named} (head {{:many {head}}}): {other:?}, stored {expected:?}"
                    )),
                }

                // A rule concluding each variable of the read.
                let mut head_fields = serde_json::Map::new();
                for (field, term) in terms.as_object().into_iter().flatten() {
                    if let Some(name) = term.pointer("/?/name").and_then(Json::as_str)
                        && name != "this"
                    {
                        let optional = concept["with"][field]["optional"] == json!(true);
                        head_fields.insert(
                            name.to_string(),
                            json!({
                                "the": format!("y/{name}"),
                                "cardinality": "many",
                                "optional": optional
                            }),
                        );
                    }
                }
                if terms["this"] != variable("this") {
                    continue;
                }
                let through = rule(Json::Object(head_fields.clone()), &concept, &terms)?;
                for name in head_fields.keys() {
                    let field = json!({ "with": {
                        "w": { "the": format!("y/{name}"), "cardinality": "many" }
                    }});
                    let reading = json!({ "this": variable("this"), "w": variable("w") });
                    let mut answers = Vec::new();
                    for branch in [&derived, &stored] {
                        let query =
                            PremiseQuery::new(vec![premise(&field, &reading)?], ["this", "w"])?;
                        let rows = branch
                            .query()
                            .with(&through)
                            .select(query)
                            .perform(session)
                            .try_vec()
                            .await;
                        answers.push(
                            rows.map(|rows| listed(&rows, &["this", "w"]))
                                .map_err(|error| error.to_string()),
                        );
                    }
                    if answers[0].is_err() || answers[0] != answers[1] {
                        wrong.push(format!(
                            "{named} through y/{name} (head {{:many {head}}}): {answers:?}"
                        ));
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A rule writing one relation twice derives both values, read alone, in
/// two fields, or beside another relation the rule derives.
async fn heads_twice<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let derived = repo.branch("derived").open().perform(session).await?;
    let stored = repo.branch("stored").open().perform(session).await?;
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "a": text("x/v", true), "b": text("x/v", true), "c": text("x/c", false)
        } },
        "when": [{
            "assert": { "with": {
                "s": text("x/s", false), "t": text("x/t", false), "u": text("x/u", false)
            } },
            "where": {
                "this": variable("this"),
                "s": variable("a"), "t": variable("b"), "u": variable("c")
            }
        }]
    }))?;
    let twice = descriptor.compile()?;
    commit(
        &derived,
        session,
        "x/s",
        false,
        &[("id:a", "one")],
        &[&twice],
    )
    .await?;
    commit(&derived, session, "x/t", false, &[("id:a", "two")], &[]).await?;
    commit(&derived, session, "x/u", false, &[("id:a", "see")], &[]).await?;
    commit(&stored, session, "x/v", true, &values(true)[..1], &[]).await?;
    commit(&stored, session, "x/v", true, &[("id:a", "two")], &[]).await?;
    commit(&stored, session, "x/c", false, &[("id:a", "see")], &[]).await?;
    let mut wrong = Vec::new();
    for fields in [
        json!({ "p": text("x/v", true) }),
        json!({ "p": text("x/v", true), "q": text("x/v", true) }),
        json!({ "p": text("x/v", true), "c": text("x/c", false) }),
        json!({ "p": text("x/v", true), "q": text("x/v", true), "r": text("x/v", true) }),
    ] {
        let mut terms = serde_json::Map::new();
        terms.insert("this".into(), variable("this"));
        for name in fields
            .as_object()
            .into_iter()
            .flat_map(|fields| fields.keys())
        {
            terms.insert(name.clone(), variable(name));
        }
        let terms = Json::Object(terms);
        let concept = json!({ "with": fields });
        let names = bound(&terms);
        let expected = read(&stored, session, &concept, &terms, &names).await?;
        match read(&derived, session, &concept, &terms, &names).await {
            Ok(answered) if answered == expected => {}
            other => wrong.push(format!("{concept}: {other:?}, stored {expected:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A rule writing one relation from two fields of two types derives both
/// values: read in two fields, in either order, or either alone. The rule
/// is installed by a commit, and pulled from a peer.
async fn types_twice<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let number = |the: &str, cardinality: &str| json!({ "the": the, "as": "natural:", "cardinality": cardinality });
    let twice = rule(
        json!({ "a": text("x/v", true), "b": number("x/v", "many") }),
        &json!({ "with": { "t": text("s/t", false), "n": number("s/n", "one") } }),
        &json!({ "this": variable("this"), "t": variable("a"), "n": variable("b") }),
    )?;
    let repo = test_repo(session, peer).await;
    let committed = repo.branch("committed").open().perform(session).await?;
    commit(&committed, session, "s/t", false, &[], &[&twice]).await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&twice).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    let pulled = repo.branch("pulled").open().perform(session).await?;
    pulled
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    let stored = repo.branch("stored").open().perform(session).await?;
    for (branch, words, numbers) in [
        (&committed, "s/t", "s/n"),
        (&pulled, "s/t", "s/n"),
        (&stored, "x/v", "x/v"),
    ] {
        for (the, is) in [
            (words, Value::String("one".into())),
            (numbers, Value::UnsignedInt(7)),
        ] {
            branch
                .transaction()
                .assert(AttributeStatement {
                    the: Relation::from(the.parse::<CorpusRelation>()?),
                    of: "id:a".parse()?,
                    is,
                    cardinality: Some(Cardinality::Many),
                })
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
    }
    let mut wrong = Vec::new();
    for (fields, terms) in [
        (
            json!({ "a": text("x/v", true), "b": number("x/v", "many") }),
            json!({ "this": variable("this"), "a": variable("a"), "b": variable("b") }),
        ),
        (
            json!({ "a": number("x/v", "many"), "b": text("x/v", true) }),
            json!({ "this": variable("this"), "a": variable("a"), "b": variable("b") }),
        ),
        (
            json!({ "a": text("x/v", true) }),
            json!({ "this": variable("this"), "a": variable("a") }),
        ),
        (
            json!({ "b": number("x/v", "many") }),
            json!({ "this": variable("this"), "b": variable("b") }),
        ),
        (
            json!({ "v": { "the": "x/v", "cardinality": "many" } }),
            json!({ "this": variable("this"), "v": variable("v") }),
        ),
    ] {
        let concept = json!({ "with": fields });
        let names = bound(&terms);
        let expected = read(&stored, session, &concept, &terms, &names).await?;
        assert!(!expected.is_empty(), "{concept}");
        for (how, branch) in [("committed", &committed), ("pulled", &pulled)] {
            match read(branch, session, &concept, &terms, &names).await {
                Ok(answered) if answered == expected => {}
                other => wrong.push(format!("{how}: {concept}: {other:?}, stored {expected:?}")),
            }
        }
    }
    let concept = json!({ "with": {
        "w": { "the": "dialog.rule/quarantined", "cardinality": "many" }
    } });
    let terms = json!({ "this": variable("this"), "w": variable("w") });
    for (how, branch) in [("committed", &committed), ("pulled", &pulled)] {
        let aside = read(branch, session, &concept, &terms, &["this", "w"]).await?;
        if !aside.is_empty() {
            wrong.push(format!("{how}: set aside: {aside:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// `y/w <- {p: x/v, q: x/v}`, as written.
fn reading_twice() -> Result<DeductiveRule> {
    let concept = json!({ "with": { "p": text("x/v", false), "q": text("x/v", false) } });
    rule(
        json!({ "w": text("y/w", false) }),
        &concept,
        &json!({ "this": variable("this"), "p": variable("w"), "q": variable("q") }),
    )
}

/// `y/w` of each entity, read by a select, and by a subscription whose
/// rows follow a change of `x/s`; the rule diagnostics answer, with
/// nothing to report.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    how: &str,
) -> Result<()> {
    let concept = json!({ "with": { "w": text("y/w", false) } });
    let terms = json!({ "this": variable("this"), "w": variable("w") });
    let row = |of: &str, is: &str| vec![of.to_string(), is.to_string()];
    let before = vec![row("id:a", "one"), row("id:b", "three")];
    assert_eq!(
        read(branch, session, &concept, &terms, &["this", "w"]).await?,
        before,
        "{how}: a select"
    );
    for diagnostic in ["dialog.rule/error", "dialog.rule/quarantined"] {
        let concept = json!({ "with": { "w": { "the": diagnostic, "cardinality": "many" } } });
        assert_eq!(
            read(branch, session, &concept, &terms, &["this", "w"]).await?,
            Vec::<Vec<String>>::new(),
            "{how}: {diagnostic}"
        );
    }
    let query = PremiseQuery::new(vec![premise(&concept, &terms)?], ["this", "w"])?.this("this")?;
    let mut subscription = branch.subscribe(query);
    subscription.poll(session).await?;
    assert_eq!(
        listed(subscription.results(), &["this", "w"]),
        before,
        "{how}: a subscription"
    );
    commit(branch, session, "x/s", false, &[("id:a", "two")], &[]).await?;
    subscription.poll(session).await?;
    assert_eq!(
        listed(subscription.results(), &["this", "w"]),
        vec![row("id:a", "two"), row("id:b", "three")],
        "{how}: a subscription after a change"
    );
    Ok(())
}

/// The two rules installed by a commit each, in either order, by one
/// commit, and by a peer whose branch is pulled.
async fn installed<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let (copy, twice) = (copying(false)?, reading_twice()?);
    for (how, commits) in [
        ("the reading rule first", vec![vec![&twice], vec![&copy]]),
        ("the reading rule last", vec![vec![&copy], vec![&twice]]),
        ("in one commit", vec![vec![&copy, &twice]]),
    ] {
        let branch = repo
            .branch(how.replace(' ', "-"))
            .open()
            .perform(session)
            .await?;
        commit(&branch, session, "x/s", false, &values(false), &[]).await?;
        for rules in commits {
            commit(&branch, session, "x/s", false, &[], &rules).await?;
        }
        answers(&branch, session, how).await?;
    }

    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    (&twice).assert(&mut changes);
    (&copy).assert(&mut changes);
    arrive(&remote, session, changes).await?;
    let local = repo.branch("local").open().perform(session).await?;
    commit(&local, session, "x/s", false, &values(false), &[]).await?;
    local
        .pull(crate::Download::MinimalRanges)
        .from(&remote)
        .perform(session)
        .await?;
    answers(&local, session, "from a peer").await?;
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_derived_relation_in_several_fields_as_a_stored_one_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    matches_stored(&session, &peer).await
}

/// Native only: see
/// `it_reads_a_derived_relation_in_several_fields_as_a_stored_one_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_derived_relation_in_several_fields_as_a_stored_one_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    matches_stored(&session, &peer).await
}

#[dialog_common::test]
async fn it_reads_every_value_of_a_rule_writing_one_relation_twice_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    heads_twice(&session, &peer).await
}

/// Native only: see
/// `it_reads_every_value_of_a_rule_writing_one_relation_twice_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_every_value_of_a_rule_writing_one_relation_twice_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    heads_twice(&session, &peer).await
}

#[dialog_common::test]
async fn it_reads_every_value_of_a_rule_writing_one_relation_in_two_types_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    types_twice(&session, &peer).await
}

/// Native only: see
/// `it_reads_every_value_of_a_rule_writing_one_relation_in_two_types_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_every_value_of_a_rule_writing_one_relation_in_two_types_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    types_twice(&session, &peer).await
}

#[dialog_common::test]
async fn it_answers_a_rule_reading_a_derived_relation_twice_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    installed(&session, &peer).await
}

/// Native only: see
/// `it_answers_a_rule_reading_a_derived_relation_twice_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_rule_reading_a_derived_relation_twice_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    installed(&session, &peer).await
}
