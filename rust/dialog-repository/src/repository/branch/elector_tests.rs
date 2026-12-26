//! A relation that elects by what its candidates hold (#1237): each rule
//! deriving it stores how, beside the value it writes, and a read elects
//! among the candidates of every rule.
//!
//! The rules are committed, or arrive by a pull as a peer's do, and are
//! read through the relation's concept and by another rule. Answers are
//! the same whichever rule was installed first and whichever replica
//! pulled which.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

mod beside_an_entry;
mod on_a_loop;
mod wrapping;

use std::slice::from_ref;

use anyhow::Result;
use dialog_corpus::{
    Changes, Entity, Relation as CorpusRelation, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, DeductiveRule, Premise, Proposition, Relation,
};
use ipld_core::ipld::Ipld;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Download, LayerDeclaration, LayerType};

/// The relation that elects.
const LATEST: &str = "app/latest";
/// A relation another rule derives from [`LATEST`].
const SHOWN: &str = "app/shown";

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `(?p the ?is)`, every value.
fn each(the: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "many" },
        "where": { "of": variable("p"), "is": variable(is) }
    })
}

/// `(?p the ?is)` read as the relation elects it.
fn one(the: &str, is: Json) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "cardinality": "one" } } },
        "where": { "this": variable("p"), "value": is }
    })
}

/// The record `{member: ?name}`.
fn record(member: &str, name: &str) -> Json {
    json!({ "match": { "map": [[{ "text:": member }, variable(name)]] } })
}

fn rule(write: Json, when: Vec<Json>) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": [write], "when": when }))?;
    Ok(descriptor.compile()?)
}

/// `(?p :app/latest {:at ?t})` for each `from`, electing as `elect` says.
fn latest(from: &str, elect: Option<&str>) -> Result<DeductiveRule> {
    let mut write = json!({
        "attribute": { "the": LATEST, "cardinality": "one" },
        "of": variable("p"),
        "is": record("at", "t")
    });
    if let Some(apply) = elect {
        write["elect"] = json!({ "apply": apply, "member": "at" });
    }
    rule(write, vec![each(from, "t")])
}

/// The candidates 1 and 5, the greatest elected.
fn greatest() -> Result<DeductiveRule> {
    latest("e/at", Some("max"))
}

/// The candidates 3 and 8, the least elected.
fn least() -> Result<DeductiveRule> {
    latest("p/lo", Some("min"))
}

/// The candidate 2, and no elector.
fn plain() -> Result<DeductiveRule> {
    latest("p/dflt", None)
}

/// `(?p :app/shown ?r)` where `(?p :app/latest ?r)`.
fn shown() -> Result<DeductiveRule> {
    rule(
        json!({
            "attribute": { "the": SHOWN, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("r")
        }),
        vec![one(LATEST, variable("r"))],
    )
}

fn claim(the: &str, is: i128) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>()?),
        of: "p:1".parse()?,
        is: Value::SignedInt(is),
        cardinality: Some(Cardinality::Many),
    })
}

async fn install<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
) -> Result<()> {
    for rule in rules {
        branch
            .transaction()
            .assert(rule)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }
    Ok(())
}

/// The rules land one after the other as a peer's do, with nobody to refuse
/// one that puts an elector on a cycle of rules.
async fn arriving<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
) -> Result<()> {
    for rule in rules {
        let mut changes = Changes::new();
        rule.clone().assert(&mut changes);
        arrive(branch, session, changes).await?;
    }
    Ok(())
}

async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: &[(&str, i128)],
) -> Result<()> {
    let mut transaction = branch.transaction();
    for (the, is) in claims {
        transaction = transaction.assert(claim(the, *is)?);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// The facts every branch here holds.
const FACTS: [(&str, i128); 5] = [
    ("e/at", 1),
    ("e/at", 5),
    ("p/lo", 3),
    ("p/lo", 8),
    ("p/dflt", 2),
];

async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    session: &Peer<S, Session>,
) -> Result<()> {
    into.set_upstream(from).perform(session).await?;
    into.pull(Download::MinimalRanges).perform(session).await?;
    Ok(())
}

fn read(the: &str) -> Result<PremiseQuery> {
    let premise = Premise::Assert(serde_json::from_value::<Proposition>(one(
        the,
        variable("value"),
    ))?);
    Ok(PremiseQuery::new(vec![premise], ["p", "value"])?.this("p")?)
}

/// The number under `:at` in a record, spelled.
fn at(value: Option<&Value>) -> String {
    let Some(Value::Composite(record)) = value else {
        return format!("{value:?}");
    };
    match record.first(&Value::String("at".into())) {
        Some(Value::SignedInt(at)) => at.to_string(),
        Some(Value::UnsignedInt(at)) => at.to_string(),
        other => format!("{other:?} of {record:?}"),
    }
}

/// What `the` answers: `:at` of each record.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<String>> {
    let rows = branch
        .query()
        .select(read(the)?)
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.iter().map(|row| at(row.get("value"))).collect())
}

/// Every order of `rules`.
fn orders(rules: &[DeductiveRule]) -> Vec<Vec<DeductiveRule>> {
    if rules.len() < 2 {
        return vec![rules.to_vec()];
    }
    (0..rules.len())
        .flat_map(|first| {
            let mut rest = rules.to_vec();
            let head = rest.remove(first);
            orders(&rest).into_iter().map(move |mut order| {
                order.insert(0, head.clone());
                order
            })
        })
        .collect()
}

/// `rules` answer `expected` in whatever order they were installed, and
/// on two replicas that each wrote some and pulled the rest, whichever
/// pulled first.
async fn agrees<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: &[DeductiveRule],
    expected: &str,
) -> Result<()> {
    let expected = [expected.to_string()];
    for (at, order) in orders(rules).into_iter().enumerate() {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        write(&branch, session, &FACTS).await?;
        install(&branch, session, &order).await?;
        install(&branch, session, &[shown()?]).await?;
        for the in [LATEST, SHOWN] {
            assert_eq!(
                answers(&branch, session, the).await?,
                expected,
                "{the} {at}"
            );
        }

        let one = repo.branch("one").open().perform(session).await?;
        let other = repo.branch("other").open().perform(session).await?;
        for branch in [&one, &other] {
            write(branch, session, &FACTS).await?;
        }
        install(&one, session, &order[..1]).await?;
        install(&other, session, &order[1..]).await?;
        pull(&one, &other, session).await?;
        pull(&other, &one, session).await?;
        for branch in [&one, &other] {
            assert_eq!(
                answers(branch, session, LATEST).await?,
                expected,
                "pulled, {at}"
            );
        }
    }
    Ok(())
}

/// The table of the design note: one elector ranks every candidate, a
/// rule's that names none included; two each elect among their own, and
/// the ordinary election picks among those and the plain ones.
async fn elects<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let greatest_lo = latest("p/lo", Some("max"))?;
    agrees(session, peer, &[greatest()?], "5").await?;
    agrees(session, peer, &[least()?], "3").await?;
    agrees(session, peer, &[greatest()?, greatest_lo], "8").await?;
    agrees(session, peer, &[greatest()?, plain()?], "5").await?;
    agrees(session, peer, &[least()?, plain()?], "2").await?;
    Ok(())
}

#[dialog_common::test]
async fn it_elects_among_every_rules_candidates_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    elects(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_elects_among_every_rules_candidates_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_among_every_rules_candidates_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    elects(&session, &peer).await
}

/// Two electors: 5 of the greatest and 3 of the least stand, and with a
/// plain rule 2 beside them. Which of those is picked is the ordinary
/// election's to say, so what is pinned is that every order and every
/// replica answers one, the same.
#[dialog_common::test]
async fn it_keeps_the_winner_of_each_of_two_electors() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for (rules, standing) in [
        (vec![greatest()?, least()?], ["5", "3"].as_slice()),
        (vec![greatest()?, least()?, plain()?], &["5", "3", "2"]),
    ] {
        let repo = test_repo(&session, &peer).await;
        let first = repo.branch("first").open().perform(&session).await?;
        write(&first, &session, &FACTS).await?;
        install(&first, &session, &rules).await?;
        let answer = answers(&first, &session, LATEST).await?;
        assert_eq!(answer.len(), 1, "{answer:?}");
        assert!(standing.contains(&answer[0].as_str()), "{answer:?}");
        for (at, order) in orders(&rules).into_iter().enumerate() {
            let (one, other) = (format!("one-{at}"), format!("other-{at}"));
            let one = repo.branch(one).open().perform(&session).await?;
            let other = repo.branch(other).open().perform(&session).await?;
            pull(&one, &first, &session).await?;
            install(&other, &session, &order).await?;
            pull(&other, &one, &session).await?;
            pull(&one, &other, &session).await?;
            assert_eq!(answers(&one, &session, LATEST).await?, answer);
            assert_eq!(answers(&other, &session, LATEST).await?, answer);
        }
    }
    Ok(())
}

/// A record without the member ranks below every one that has it, under
/// either elector, and is elected where no other stands.
#[dialog_common::test]
async fn it_ranks_a_record_without_the_member_last() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let titled = rule(
        json!({
            "attribute": { "the": LATEST, "cardinality": "one" },
            "of": variable("p"),
            "is": record("title", "t")
        }),
        vec![each("p/dflt", "t")],
    )?;
    agrees(&session, &peer, &[greatest()?, titled.clone()], "5").await?;
    agrees(&session, &peer, &[least()?, titled.clone()], "3").await?;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    write(&branch, &session, &[("p/dflt", 2)]).await?;
    install(&branch, &session, &[greatest()?, titled]).await?;
    assert_eq!(answers(&branch, &session, LATEST).await?.len(), 1);
    Ok(())
}

/// An elector naming no member ranks the value itself.
#[dialog_common::test]
async fn it_ranks_the_value_itself_where_no_member_is_named() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for (apply, expected) in [("max", 5u128), ("min", 1)] {
        let top = rule(
            json!({
                "attribute": { "the": "app/top", "cardinality": "one" },
                "of": variable("p"),
                "is": variable("t"),
                "elect": { "apply": apply }
            }),
            vec![each("e/at", "t")],
        )?;
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        write(&branch, &session, &FACTS).await?;
        install(&branch, &session, &[top]).await?;
        let rows = branch
            .query()
            .select(read("app/top")?)
            .perform(&session)
            .try_vec()
            .await?;
        let values: Vec<_> = rows.iter().map(|row| row.get("value").cloned()).collect();
        assert_eq!(values, [Some(Value::UnsignedInt(expected))], "{apply}");
    }
    Ok(())
}

/// A subscription moves with the elected record: as candidates come and
/// go, as a rule that names no elector arrives or the one naming it goes,
/// and as a definition arrives by a pull.
#[dialog_common::test]
async fn it_keeps_the_elected_record_current() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for the in [LATEST, SHOWN] {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        write(&branch, &session, &FACTS).await?;
        install(&branch, &session, &[greatest()?, shown()?]).await?;
        let mut standing = branch.subscribe(read(the)?);
        let mut held: Vec<String> = Vec::new();
        macro_rules! moves_to {
            ($expected:expr, $why:expr) => {
                if let Some(delta) = standing.poll(&session).await? {
                    for gone in &delta.retracted {
                        let gone = at(gone.get("value"));
                        held.retain(|row| *row != gone);
                    }
                    held.extend(delta.asserted.iter().map(|row| at(row.get("value"))));
                }
                assert_eq!(held, [$expected], "{the}: {}", $why);
                assert_eq!(answers(&branch, &session, the).await?, held, "{the}");
            };
        }
        moves_to!("5", "first");
        write(&branch, &session, &[("e/at", 7)]).await?;
        moves_to!("7", "a greater one");
        branch
            .transaction()
            .retract(claim("e/at", 7)?)
            .commit()
            .publish()
            .perform(&session)
            .await?;
        moves_to!("5", "the greatest gone");
        write(&branch, &session, &[("e/at", 2)]).await?;
        moves_to!("5", "a losing one");
        install(&branch, &session, &[plain()?]).await?;
        moves_to!("5", "a plain rule");
        write(&branch, &session, &[("p/dflt", 9)]).await?;
        moves_to!("9", "a plain rule's candidate is ranked");
        let other = repo.branch("other").open().perform(&session).await?;
        write(&other, &session, &[("p/lo", 11)]).await?;
        install(&other, &session, &[latest("p/lo", Some("max"))?]).await?;
        pull(&branch, &other, &session).await?;
        moves_to!("11", "a definition arrives");
        branch
            .transaction()
            .retract(latest("p/lo", Some("max"))?)
            .commit()
            .publish()
            .perform(&session)
            .await?;
        moves_to!("9", "a definition goes");
    }
    Ok(())
}

/// A read elects within the layers it names.
#[dialog_common::test]
async fn it_elects_within_the_layers_a_read_names() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let (a, b): (Entity, Entity) = ("memory:a".parse()?, "memory:b".parse()?);
    branch
        .transaction()
        .assert(LayerDeclaration::new(a.clone(), LayerType::Branch))
        .assert(LayerDeclaration::new(b.clone(), LayerType::Branch))
        .assert(&greatest()?)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let stack = branch.stack().perform(&session).await?;
    stack
        .transaction()
        .assert(claim("e/at", 3)?)
        .assert(claim("e/at", 1)?.at(a.clone()))
        .assert(claim("e/at", 5)?.at(a.clone()))
        .assert(claim("e/at", 7)?.at(b.clone()))
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let read = |layer: Option<Json>| -> Result<PremiseQuery> {
        let mut found = json!({ "of": variable("p"), "is": variable("value") });
        if let Some(layer) = layer {
            found["in"] = layer;
        }
        let premise = json!({
            "assert": { "the": { "symbol:": LATEST }, "cardinality": "one" },
            "where": found
        });
        Ok(PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?)],
            ["p", "value"],
        )?
        .this("p")?)
    };
    for (layer, expected) in [
        (None, vec!["7"]),
        (Some(json!("memory:a")), vec!["5"]),
        (Some(json!("memory:b")), vec!["7"]),
        (Some(variable("where")), vec!["3", "5", "7"]),
        (Some(json!({ "?": {} })), vec!["7"]),
    ] {
        let rows = stack
            .query()
            .select(read(layer.clone())?)
            .perform(&session)
            .try_vec()
            .await?;
        let mut found: Vec<String> = rows.iter().map(|row| at(row.get("value"))).collect();
        found.sort();
        assert_eq!(found, expected, "in {layer:?}");
    }
    // A concept's member reads as the relation does: one written `:in _`
    // elects over every layer.
    for (layer, expected) in [(None, vec!["7"]), (Some(json!({ "?": {} })), vec!["7"])] {
        let mut value = json!({ "the": LATEST, "cardinality": "one" });
        if let Some(layer) = &layer {
            value["in"] = layer.clone();
        }
        let premise = json!({
            "assert": { "with": { "value": value } },
            "where": { "this": variable("p"), "value": variable("value") }
        });
        let query = PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?)],
            ["p", "value"],
        )?
        .this("p")?;
        let rows = stack
            .query()
            .select(query)
            .perform(&session)
            .try_vec()
            .await?;
        let mut found: Vec<String> = rows.iter().map(|row| at(row.get("value"))).collect();
        found.sort();
        assert_eq!(found, expected, "a member in {layer:?}");
    }
    Ok(())
}

/// A rule reading a relation that elects on its own cycle has no answer,
/// though it names no elector itself: 2 would stand only while the least
/// is above 2. The rule installed last is set aside, on every replica the
/// same, and the relation answers from the other: 3, which only the least's
/// rule derives.
///
/// The report names the rule by the head it is evaluated as and not as it
/// is stored, which #1229 corrects; that the name is `below`'s is to be
/// asserted then.
#[dialog_common::test]
async fn it_sets_aside_a_rule_reading_what_it_helps_to_elect() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let below = rule(
        json!({
            "attribute": { "the": LATEST, "cardinality": "one" },
            "of": variable("p"),
            "is": record("at", "n")
        }),
        vec![
            one(LATEST, record("at", "t")),
            each("p/dflt", "n"),
            json!({ "assert": ">", "where": { "of": variable("t"), "with": variable("n") } }),
        ],
    )?;
    let repo = test_repo(&session, &peer).await;
    let one = repo.branch("one").open().perform(&session).await?;
    let other = repo.branch("other").open().perform(&session).await?;
    write(&one, &session, &FACTS).await?;
    install(&one, &session, &[least()?]).await?;
    write(&other, &session, &FACTS).await?;
    write(&other, &session, &[("p/unrelated", 1)]).await?;
    arriving(&other, &session, from_ref(&below)).await?;
    pull(&one, &other, &session).await?;
    pull(&other, &one, &session).await?;
    let mut reported = Vec::new();
    for branch in [&one, &other] {
        assert_eq!(answers(branch, &session, LATEST).await?, ["3"]);
        let quarantined = PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                json!({
                    "assert": { "the": { "symbol:": "dialog.rule/quarantined" }, "cardinality": "many" },
                    "where": { "of": variable("rule"), "is": variable("concept") }
                }),
            )?)],
            ["rule", "concept"],
        )?;
        let rows = branch
            .query()
            .select(quarantined)
            .perform(&session)
            .try_vec()
            .await?;
        let rules: Vec<_> = rows.iter().map(|row| row.get("rule").cloned()).collect();
        assert_eq!(rules.len(), 1, "{rules:?}");
        reported.extend(rules);
    }
    assert_eq!(reported[0], reported[1]);
    Ok(())
}

/// Of a peer's rules that no program can hold together, the one that arrived
/// last gives way, the elector as any other: one that reads nothing of the
/// loop it makes unsettled is set aside when it is the last, and a rule that
/// answered before it goes on answering. A rule arriving later changes
/// nothing of what was set aside before.
async fn sets_aside_the_last<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let from = |the: &str, read: &str, elect: Option<&str>| {
        let mut write = json!({
            "attribute": { "the": the, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("t")
        });
        if let Some(apply) = elect {
            write["elect"] = json!({ "apply": apply });
        }
        rule(write, vec![each(read, "t")])
    };
    // Each program with the sets of its rules that do not stand together.
    type Program = (
        &'static str,
        Vec<DeductiveRule>,
        &'static [&'static [usize]],
    );
    let programs: [Program; 3] = [
        (
            "off the loop",
            vec![
                from("r/b", "r/c", None)?,
                from("r/c", "r/b", None)?,
                from("r/b", "e/at", Some("max"))?,
            ],
            &[&[0, 1, 2]],
        ),
        (
            "over a rule of itself",
            vec![
                from("r/b", "r/b", None)?,
                from("r/b", "r/d", Some("max"))?,
                from("r/d", "r/b", None)?,
            ],
            &[&[0, 1], &[1, 2]],
        ),
        (
            "beside a loop of two",
            vec![
                from("r/b", "r/c", None)?,
                from("r/c", "r/b", None)?,
                from("r/b", "e/at", Some("min"))?,
                from("r/d", "r/b", None)?,
            ],
            &[&[0, 1, 2]],
        ),
    ];
    for (name, rules, apart) in &programs {
        let places: Vec<usize> = (0..rules.len()).collect();
        for order in on_a_loop::orders(&places) {
            let why = format!("{name}, {order:?}");
            let branch = repo.branch(why.replace([',', ' ', '[', ']'], "-").as_str());
            let branch = branch.open().perform(session).await?;
            write(&branch, session, &FACTS).await?;
            let (mut kept, mut gone) = (Vec::new(), Vec::new());
            for at in order {
                arriving(&branch, session, from_ref(&rules[at])).await?;
                branch.refresh(session).await?;
                kept.push(at);
                if apart
                    .iter()
                    .any(|set| set.iter().all(|at| kept.contains(at)))
                {
                    kept.pop();
                    gone.push(rules[at].this());
                }
                let mut aside = rules_set_aside(&branch, session).await?;
                aside.sort();
                gone.sort();
                assert_eq!(aside, gone, "{why}, after {at}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_the_last_of_the_rules_that_do_not_stand_together() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    sets_aside_the_last(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_sets_aside_the_last_of_the_rules_that_do_not_stand_together` pins the
/// same programs there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_the_last_of_the_rules_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    sets_aside_the_last(&session, &peer).await
}

/// An elector counts for a read only where the read's type reads what its
/// rule derives: a text read of a relation whose rule derives records
/// elects the newest text, though the rule names `max`, and an integer read
/// elects as the rule says.
#[dialog_common::test]
async fn it_heeds_no_elector_of_a_rule_the_read_cannot_read() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let greatest = rule(
        json!({
            "attribute": { "the": "app/top", "cardinality": "one" },
            "of": variable("p"),
            "is": variable("t"),
            "elect": { "apply": "max" }
        }),
        vec![
            each("e/at", "t"),
            json!({ "assert": ">", "where": { "of": variable("t"), "with": 0 } }),
        ],
    )?;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    write(&branch, &session, &FACTS).await?;
    install(&branch, &session, &[greatest]).await?;
    for text in ["z", "a"] {
        branch
            .transaction()
            .assert(AttributeStatement {
                the: Relation::from("app/top".parse::<CorpusRelation>()?),
                of: "p:1".parse()?,
                is: Value::String(text.into()),
                cardinality: Some(Cardinality::Many),
            })
            .commit()
            .publish()
            .perform(&session)
            .await?;
    }
    for (kind, expected) in [
        ("text:", Value::String("a".into())),
        ("integer:", Value::SignedInt(5)),
    ] {
        let attribute = json!({ "the": "app/top", "cardinality": "one", "as": kind });
        let premise = json!({
            "assert": { "with": { "value": attribute } },
            "where": { "this": variable("p"), "value": variable("value") }
        });
        let query = PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?)],
            ["p", "value"],
        )?
        .this("p")?;
        let rows = branch
            .query()
            .select(query)
            .perform(&session)
            .try_vec()
            .await?;
        let found: Vec<_> = rows.iter().map(|row| row.get("value").cloned()).collect();
        assert_eq!(found, [Some(expected)], "{kind:?}");
    }
    Ok(())
}

/// `body` with the relation its electing write names holding every value.
fn starred(body: &[u8]) -> Result<Vec<u8>> {
    fn star(node: &mut Ipld) -> usize {
        match node {
            Ipld::Map(entries) if entries.contains_key("elect") => {
                let Some(Ipld::Map(attribute)) = entries.get_mut("attribute") else {
                    panic!("a write names its attribute: {entries:?}");
                };
                attribute.insert("cardinality".into(), Ipld::String("many".into()));
                1
            }
            Ipld::Map(entries) => entries.values_mut().map(star).sum(),
            Ipld::List(items) => items.iter_mut().map(star).sum(),
            _ => 0,
        }
    }
    let mut tree: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    assert_eq!(star(&mut tree), 1, "one electing write: {tree:?}");
    Ok(serde_ipld_dagcbor::to_vec(&tree)?)
}

/// A rule of a relation holding every value that names an elector, which
/// no check accepts here, arrives from a peer: the whole rule is set aside
/// and reported, the replica opens and commits, and the relation answers
/// from its other rule, as an unrelated one answers.
async fn sets_aside_an_elector_of_every_value<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let there = repo.branch("there").open().perform(session).await?;
    write(&there, session, &FACTS).await?;
    let body = starred(&greatest()?.encode())?;
    let refused = DeductiveRule::decode(&body).expect_err("no elector of every value");
    assert!(refused.to_string().contains(LATEST), "{refused}");
    let rule: Entity = "rule:starred".parse()?;
    let mut changes = Changes::new();
    changes.record(
        "dialog.rule/source".parse()?,
        rule.clone(),
        Value::Bytes(body),
        Cardinality::Many,
    );
    changes.record(
        "dialog.rule/derives".parse()?,
        rule.clone(),
        Value::Entity(format!("on:{LATEST}").parse()?),
        Cardinality::Many,
    );
    arrive(&there, session, changes).await?;

    let here = repo.branch("here").open().perform(session).await?;
    install(&here, session, &[plain()?]).await?;
    pull(&here, &there, session).await?;
    let here = repo.branch("here").open().perform(session).await?;
    assert_eq!(answers(&here, session, LATEST).await?, ["2"]);
    let query = PremiseQuery::new(
        vec![Premise::Assert(serde_json::from_value::<Proposition>(
            json!({
                "assert": { "the": { "symbol:": "dialog.rule/invalid" }, "cardinality": "many" },
                "where": { "of": variable("rule"), "is": variable("reason") }
            }),
        )?)],
        ["rule", "reason"],
    )?;
    let rows = here
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let [row] = rows.as_slice() else {
        anyhow::bail!("one rule is set aside: {rows:?}");
    };
    assert_eq!(row.get("rule"), Some(&Value::Entity(rule)));
    assert!(
        matches!(row.get("reason"), Some(Value::String(reason)) if reason.contains(LATEST)),
        "{row:?}"
    );
    install(&here, session, &[least()?]).await?;
    assert_eq!(answers(&here, session, LATEST).await?, ["2"]);
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_peers_elector_of_every_value_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    sets_aside_an_elector_of_every_value(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_sets_aside_a_peers_elector_of_every_value_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_peers_elector_of_every_value_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    sets_aside_an_elector_of_every_value(&session, &peer).await
}

/// In a keyed collection a cell is the subject and the key: each entry
/// elects among its own candidates, read at its key or beside the others.
#[dialog_common::test]
async fn it_elects_each_entry_of_a_keyed_collection() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let entries = json!({ "domain": "app.best", "keyed": "dictionary" });
    let best = |key: &str, from: &str| {
        rule(
            json!({
                "attribute": { "the": entries, "cardinality": "one" },
                "of": variable("p"),
                "key": { "text:": key },
                "is": variable("t"),
                "elect": { "apply": "max" }
            }),
            vec![each(from, "t")],
        )
    };
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    write(&branch, &session, &FACTS).await?;
    let rules = [best("a", "e/at")?, best("b", "p/lo")?, best("a", "p/dflt")?];
    install(&branch, &session, &rules).await?;
    for (key, expected) in [
        (json!("a"), vec![5u128]),
        (json!("b"), vec![8]),
        (variable("key"), vec![5, 8]),
    ] {
        let premise = json!({
            "assert": { "the": entries, "cardinality": "one" },
            "where": { "of": variable("p"), "is": variable("value"), "key": key }
        });
        let query = PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?)],
            ["p", "value"],
        )?;
        let rows = branch
            .query()
            .select(query)
            .perform(&session)
            .try_vec()
            .await?;
        let mut found: Vec<u128> = rows
            .iter()
            .filter_map(|row| match row.get("value") {
                Some(Value::UnsignedInt(value)) => Some(*value),
                _ => None,
            })
            .collect();
        found.sort();
        assert_eq!(found, expected, "at {key}");
    }
    Ok(())
}

/// A relation whose rule elects answers over one that reads itself: the
/// rule reads every value of it, which a cycle of rules can give, and the
/// election is the head's. Asked once, live, and after a later write.
#[dialog_common::test]
async fn it_elects_over_a_relation_that_reads_itself() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let reach = |from: &str| {
        rule(
            json!({
                "attribute": { "the": "app/reach", "cardinality": "many" },
                "of": variable("p"),
                "is": variable("t")
            }),
            vec![each(from, "t")],
        )
    };
    let top = |apply: &str, the: &str| {
        rule(
            json!({
                "attribute": { "the": the, "cardinality": "one" },
                "of": variable("p"),
                "is": record("at", "t"),
                "elect": { "apply": apply, "member": "at" }
            }),
            vec![each("app/reach", "t")],
        )
    };
    let rules = [
        reach("e/at")?,
        reach("app/reach")?,
        top("max", LATEST)?,
        top("min", SHOWN)?,
    ];
    for order in orders(&rules) {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        install(&branch, &session, &order).await?;
        write(&branch, &session, &FACTS).await?;
        let mut live = branch.subscribe(read(LATEST)?);
        let shown = live.poll(&session).await?.expect("a first answer");
        let shown: Vec<_> = shown
            .asserted
            .iter()
            .map(|row| at(row.get("value")))
            .collect();
        assert_eq!(shown, ["5"]);
        assert_eq!(answers(&branch, &session, LATEST).await?, ["5"]);
        assert_eq!(answers(&branch, &session, SHOWN).await?, ["1"]);
        write(&branch, &session, &[("e/at", 9)]).await?;
        let shown = live.poll(&session).await?.expect("a new answer");
        let shown: Vec<_> = shown
            .asserted
            .iter()
            .map(|row| at(row.get("value")))
            .collect();
        assert_eq!(shown, ["9"]);
        assert_eq!(answers(&branch, &session, LATEST).await?, ["9"]);
    }
    Ok(())
}

/// Two rules that differ in the elector alone are two rules of the
/// relation, whichever attribute their one body reads and whichever is
/// installed first: a peer still holding the rule as it was before its
/// author named an elector takes nothing from the one that names it.
#[dialog_common::test]
async fn it_keeps_rules_that_differ_in_the_elector_alone() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for index in 0..8 {
        let from = format!("e/s{index}");
        let plain = latest(&from, None)?;
        for (apply, expected) in [("max", "5"), ("min", "1")] {
            let electing = latest(&from, Some(apply))?;
            for order in orders(&[plain.clone(), electing]) {
                let repo = test_repo(&session, &peer).await;
                let branch = repo.branch("main").open().perform(&session).await?;
                install(&branch, &session, &order).await?;
                for at in [5, 1, 3] {
                    write(&branch, &session, &[(&from, at)]).await?;
                }
                assert_eq!(
                    answers(&branch, &session, LATEST).await?,
                    [expected],
                    "{from} {apply}"
                );
            }
        }
    }
    Ok(())
}

/// `(?p :app.best/<key> ?t)` from `when`, electing as `elect` says; `key`
/// is a text, or a variable the body binds.
fn entry(key: Json, elect: Option<&str>, when: Vec<Json>) -> Result<DeductiveRule> {
    let mut write = json!({
        "attribute": { "the": best(), "cardinality": "one" },
        "of": variable("p"),
        "key": key,
        "is": variable("t")
    });
    if let Some(apply) = elect {
        write["elect"] = json!({ "apply": apply });
    }
    rule(write, when)
}

/// The keyed collection the entries are of.
fn best() -> Json {
    json!({ "domain": "app.best", "keyed": "dictionary" })
}

/// What `:app.best/<key>` answers, by subject.
async fn entries<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    key: &str,
) -> Result<Vec<(String, u128)>> {
    let premise = json!({
        "assert": { "the": best(), "cardinality": "one" },
        "where": { "of": variable("p"), "is": variable("value"), "key": key }
    });
    let query = PremiseQuery::new(
        vec![Premise::Assert(serde_json::from_value::<Proposition>(
            premise,
        )?)],
        ["p", "value"],
    )?
    .this("p")?;
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    let mut found = Vec::new();
    for row in &rows {
        match (row.get("p"), row.get("value")) {
            (Some(Value::Entity(p)), Some(Value::UnsignedInt(at))) => {
                found.push((p.to_string(), *at));
            }
            other => anyhow::bail!("{other:?}"),
        }
    }
    found.sort();
    Ok(found)
}

fn first(at: u128) -> Vec<(String, u128)> {
    vec![("p:1".to_string(), at)]
}

/// A rule of one entry of a keyed collection says how that entry elects,
/// and nothing of the others: an entry with no elector keeps its newest
/// candidate, and one with an elector keeps that one alone.
#[dialog_common::test]
async fn it_elects_an_entry_by_the_rules_of_its_key() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let text = |key: &str| json!({ "text:": key });
    install(
        &branch,
        &session,
        &[
            entry(text("plain"), None, vec![each("p/d", "t")])?,
            entry(text("most"), Some("max"), vec![each("p/lo", "t")])?,
            entry(text("most"), None, vec![each("p/d", "t")])?,
        ],
    )
    .await?;
    for claims in [[("p/d", 7), ("p/lo", 8)], [("p/d", 3), ("p/lo", 5)]] {
        write(&branch, &session, &claims).await?;
    }
    for elect in [None, Some("max"), Some("min")] {
        if elect.is_some() {
            let other = entry(text("other"), elect, vec![each("p/lo", "t")])?;
            install(&branch, &session, &[other]).await?;
        }
        assert_eq!(entries(&branch, &session, "plain").await?, first(3));
        assert_eq!(entries(&branch, &session, "most").await?, first(8));
    }
    Ok(())
}

/// A rule concluding entries at a key it binds says how every entry
/// elects.
#[dialog_common::test]
async fn it_elects_every_entry_by_a_rule_that_binds_its_key() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let named = json!({
        "assert": { "the": { "symbol:": "p/name" }, "cardinality": "many" },
        "where": { "of": variable("p"), "is": variable("key") }
    });
    install(
        &branch,
        &session,
        &[
            entry(variable("key"), Some("max"), vec![each("e/at", "t"), named])?,
            entry(json!({ "text:": "a" }), None, vec![each("p/d", "t")])?,
        ],
    )
    .await?;
    for claims in [[("p/d", 7), ("e/at", 1)], [("p/d", 3), ("e/at", 5)]] {
        write(&branch, &session, &claims).await?;
    }
    branch
        .transaction()
        .assert(AttributeStatement {
            the: Relation::from("p/name".parse::<CorpusRelation>()?),
            of: "p:1".parse()?,
            is: Value::String("b".into()),
            cardinality: Some(Cardinality::Many),
        })
        .commit()
        .publish()
        .perform(&session)
        .await?;
    assert_eq!(entries(&branch, &session, "a").await?, first(7));
    assert_eq!(entries(&branch, &session, "b").await?, first(5));
    Ok(())
}

/// An entry whose rule reads that entry of another subject is on a cycle,
/// and so the whole collection is evaluated as one. An elector of another
/// entry sets nothing aside there, and elects its own entry.
#[dialog_common::test]
async fn it_elects_an_entry_beside_one_that_reads_itself() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let text = |key: &str| json!({ "text:": key });
    let next = json!({
        "assert": { "the": { "symbol:": "p/next" }, "cardinality": "many" },
        "where": { "of": variable("q"), "is": variable("p") }
    });
    let read = json!({
        "assert": { "the": best(), "cardinality": "one" },
        "where": { "of": variable("q"), "is": variable("t"), "key": text("a") }
    });
    let reads_itself = [
        entry(text("a"), None, vec![each("p/d", "t")])?,
        entry(text("a"), None, vec![next, read])?,
    ];
    let other = |elect| entry(text("b"), elect, vec![each("e/at", "t")]);
    let chain = |at: u128| -> Vec<(String, u128)> {
        ["p:1", "p:2", "p:3"]
            .into_iter()
            .map(|p| (p.to_string(), at))
            .collect()
    };
    for (elect, expected) in [(None, 1), (Some("max"), 5), (Some("min"), 1)] {
        for electing_last in [false, true] {
            let repo = test_repo(&session, &peer).await;
            let branch = repo.branch("main").open().perform(&session).await?;
            if !electing_last {
                install(&branch, &session, &[other(elect)?]).await?;
            }
            install(&branch, &session, &reads_itself).await?;
            if electing_last {
                install(&branch, &session, &[other(elect)?]).await?;
            }
            for (of, is) in [("p:1", "p:2"), ("p:2", "p:3")] {
                branch
                    .transaction()
                    .assert(AttributeStatement {
                        the: Relation::from("p/next".parse::<CorpusRelation>()?),
                        of: of.parse()?,
                        is: Value::Entity(is.parse()?),
                        cardinality: Some(Cardinality::Many),
                    })
                    .commit()
                    .publish()
                    .perform(&session)
                    .await?;
            }
            for claims in [[("p/d", 3), ("e/at", 5)], [("p/d", 3), ("e/at", 1)]] {
                write(&branch, &session, &claims).await?;
            }
            assert_eq!(
                entries(&branch, &session, "a").await?,
                chain(3),
                "{elect:?} {electing_last}"
            );
            assert_eq!(
                entries(&branch, &session, "b").await?,
                first(expected),
                "{elect:?} {electing_last}"
            );
        }
    }
    Ok(())
}

/// `(?p :app/top ?t)` for each `e/at`, electing as `apply` says.
fn top(apply: &str) -> Result<DeductiveRule> {
    rule(
        json!({
            "attribute": { "the": "app/top", "cardinality": "one" },
            "of": variable("p"),
            "is": variable("t"),
            "elect": { "apply": apply }
        }),
        vec![each("e/at", "t")],
    )
}

/// `(?p :app/top is)`, replacing what the writer sees in its cell.
fn topped(is: i128) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        cardinality: Some(Cardinality::One),
        ..claim("app/top", is)?
    })
}

/// What `select` answers under `value`.
async fn numbers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    select: PremiseQuery,
) -> Result<Vec<u128>> {
    branch
        .query()
        .select(select)
        .perform(session)
        .try_vec()
        .await?
        .iter()
        .map(|row| match row.get("value") {
            Some(Value::UnsignedInt(at)) => Ok(*at),
            other => anyhow::bail!("{other:?}"),
        })
        .collect()
}

/// Every fact stored in a cell is a candidate beside what the rules
/// derive: two replicas that each stored one without the other's elect
/// among both and the derived 5, whichever stands in a relation with no
/// rule. One replica's later write replaces its own earlier one.
#[dialog_common::test]
async fn it_ranks_every_stored_fact() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for (apply, expected) in [("max", 9), ("min", 4)] {
        for (here, there) in [(9, 4), (4, 9)] {
            let repo = test_repo(&session, &peer).await;
            let one = repo.branch("one").open().perform(&session).await?;
            let other = repo.branch("other").open().perform(&session).await?;
            for (branch, values) in [(&one, [12, here]), (&other, [1, there])] {
                for value in values {
                    branch
                        .transaction()
                        .assert(topped(value)?)
                        .commit()
                        .publish()
                        .perform(&session)
                        .await?;
                }
            }
            pull(&one, &other, &session).await?;
            pull(&other, &one, &session).await?;
            for branch in [&one, &other] {
                install(branch, &session, &[top(apply)?]).await?;
                write(branch, &session, &[("e/at", 5)]).await?;
                assert_eq!(
                    numbers(branch, &session, read("app/top")?).await?,
                    [expected],
                    "{apply} {here} {there}"
                );
            }
        }
    }
    Ok(())
}

/// The facts stored in every layer are candidates: 9 on the branch, 3 and
/// 6 on two layers over it, and 5 derived.
#[dialog_common::test]
async fn it_ranks_the_stored_facts_of_every_layer() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    for (apply, expected) in [("max", 9), ("min", 3)] {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        let (a, b): (Entity, Entity) = ("memory:a".parse()?, "memory:b".parse()?);
        branch
            .transaction()
            .assert(LayerDeclaration::new(a.clone(), LayerType::Branch))
            .assert(LayerDeclaration::new(b.clone(), LayerType::Branch))
            .assert(&top(apply)?)
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let stack = branch.stack().perform(&session).await?;
        for (value, layer) in [(9, None), (3, Some(a)), (6, Some(b))] {
            let transaction = match layer {
                Some(layer) => stack.transaction().assert(topped(value)?.at(layer)),
                None => stack.transaction().assert(topped(value)?),
            };
            transaction.commit().publish().perform(&session).await?;
        }
        stack
            .transaction()
            .assert(claim("e/at", 5)?)
            .commit()
            .publish()
            .perform(&session)
            .await?;
        let rows = stack
            .query()
            .select(read("app/top")?)
            .perform(&session)
            .try_vec()
            .await?;
        let values: Vec<_> = rows.iter().map(|row| row.get("value").cloned()).collect();
        assert_eq!(values, [Some(Value::UnsignedInt(expected))], "{apply}");
    }
    Ok(())
}

/// A subscription holds the elected value though a stored fact loses, and
/// moves to that fact once what beat it is retracted, stored or derived.
#[dialog_common::test]
async fn it_moves_to_a_stored_fact_that_lost() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    install(&branch, &session, &[top("max")?]).await?;
    write(
        &branch,
        &session,
        &[("app/top", 7), ("app/top", 2), ("app/top", 4), ("e/at", 5)],
    )
    .await?;
    let mut standing = branch.subscribe(read("app/top")?);
    let mut held: Vec<Option<Value>> = Vec::new();
    for (gone, expected) in [
        (None, 7),
        (Some(("app/top", 7)), 5),
        (Some(("e/at", 5)), 4),
        (Some(("app/top", 4)), 2),
    ] {
        if let Some((the, is)) = gone {
            branch
                .transaction()
                .retract(claim(the, is)?)
                .commit()
                .publish()
                .perform(&session)
                .await?;
        }
        if let Some(delta) = standing.poll(&session).await? {
            for gone in &delta.retracted {
                held.retain(|row| row.as_ref() != gone.get("value"));
            }
            held.extend(delta.asserted.iter().map(|row| row.get("value").cloned()));
        }
        assert_eq!(held, [Some(Value::UnsignedInt(expected))], "{gone:?} gone");
        assert_eq!(
            numbers(&branch, &session, read("app/top")?).await?,
            [expected],
            "{gone:?} gone, read anew"
        );
    }
    Ok(())
}

/// `(?q app.best/a ?t)`, read as its entry is elected.
fn best_of(of: &str, key: &str) -> Json {
    json!({
        "assert": { "the": best(), "cardinality": "one" },
        "where": { "of": variable(of), "is": variable("t"), "key": { "text:": key } }
    })
}

/// How many rules the branch reports as set aside.
async fn set_aside<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<usize> {
    Ok(rules_set_aside(branch, session).await?.len())
}

/// The rules the branch reports as set aside, by the identity it reports
/// each under.
async fn rules_set_aside<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<Entity>> {
    let quarantined = PremiseQuery::new(
        vec![Premise::Assert(serde_json::from_value::<Proposition>(
            json!({
                "assert": { "the": { "symbol:": "dialog.rule/quarantined" }, "cardinality": "many" },
                "where": { "of": variable("rule"), "is": variable("why") }
            }),
        )?)],
        ["rule", "why"],
    )?;
    Ok(branch
        .query()
        .select(quarantined)
        .perform(session)
        .try_vec()
        .await?
        .iter()
        .filter_map(|row| match row.get("rule") {
            Some(Value::Entity(rule)) => Some(rule.clone()),
            _ => None,
        })
        .collect())
}

/// An entry that elects and is on no cycle is read by one that is: the
/// elector sets nothing aside, whichever rule came last, and a rule that
/// answered before a peer's elector arrived still does. A subscription to
/// the reader moves with the elected value.
#[dialog_common::test]
async fn it_reads_an_electing_entry_from_a_cycle() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let text = |key: &str| json!({ "text:": key });
    let next = json!({
        "assert": { "the": { "symbol:": "p/next" }, "cardinality": "many" },
        "where": { "of": variable("q"), "is": variable("p") }
    });
    // An entry another rule may also conclude, at a key it binds.
    let any = json!({
        "assert": { "the": { "symbol:": "p/key" }, "cardinality": "many" },
        "where": { "of": variable("p"), "is": variable("k") }
    });
    for bound in [false, true] {
        for (elect, expected, after) in [("max", 5, 3), ("min", 1, 1)] {
            for electing_last in [false, true] {
                let repo = test_repo(&session, &peer).await;
                let branch = repo.branch("main").open().perform(&session).await?;
                let electing = entry(text("b"), Some(elect), vec![each("e/at", "t")])?;
                let mut rules = vec![
                    entry(text("a"), None, vec![next.clone(), best_of("q", "a")])?,
                    entry(text("a"), None, vec![best_of("p", "b")])?,
                ];
                if bound {
                    rules.push(entry(
                        variable("k"),
                        None,
                        vec![any.clone(), each("p/d", "t")],
                    )?);
                }
                if electing_last {
                    install(&branch, &session, &rules).await?;
                    install(&branch, &session, from_ref(&electing)).await?;
                } else {
                    install(&branch, &session, from_ref(&electing)).await?;
                    install(&branch, &session, &rules).await?;
                }
                branch
                    .transaction()
                    .assert(AttributeStatement {
                        the: Relation::from("p/next".parse::<CorpusRelation>()?),
                        of: "p:1".parse()?,
                        is: Value::Entity("p:2".parse()?),
                        cardinality: Some(Cardinality::Many),
                    })
                    .commit()
                    .publish()
                    .perform(&session)
                    .await?;
                write(&branch, &session, &[("e/at", 5), ("e/at", 3), ("e/at", 1)]).await?;
                let why = format!("{elect}, last {electing_last}, bound {bound}");
                let chain = |at| vec![("p:1".to_string(), at), ("p:2".to_string(), at)];
                assert_eq!(set_aside(&branch, &session).await?, 0, "{why}");
                assert_eq!(
                    entries(&branch, &session, "b").await?,
                    first(expected),
                    "{why}"
                );
                assert_eq!(
                    entries(&branch, &session, "a").await?,
                    chain(expected),
                    "{why}"
                );

                let mut standing = branch.subscribe(PremiseQuery::new(
                    vec![Premise::Assert(serde_json::from_value::<Proposition>(
                        best_of("p", "a"),
                    )?)],
                    ["p", "t"],
                )?);
                let mut held: Vec<(String, u128)> = Vec::new();
                for (gone, now) in [(None, expected), (Some(5), after)] {
                    if let Some(is) = gone {
                        branch
                            .transaction()
                            .retract(claim("e/at", is)?)
                            .commit()
                            .publish()
                            .perform(&session)
                            .await?;
                    }
                    if let Some(delta) = standing.poll(&session).await? {
                        let row = |row: &PremiseRow| match (row.get("p"), row.get("t")) {
                            (Some(Value::Entity(p)), Some(Value::UnsignedInt(t))) => {
                                (p.to_string(), *t)
                            }
                            other => panic!("{other:?}"),
                        };
                        for gone in &delta.retracted {
                            let gone = row(gone);
                            held.retain(|known| *known != gone);
                        }
                        held.extend(delta.asserted.iter().map(row));
                    }
                    held.sort();
                    assert_eq!(held, chain(now), "{why}, {gone:?} gone");
                    assert_eq!(entries(&branch, &session, "a").await?, chain(now), "{why}");
                }
            }
        }
    }
    Ok(())
}

/// An entry that elects over what its collection's cycle derives is on
/// that cycle's side: a third entry reading it is set aside, though it is
/// on no cycle itself, since the entries of a collection on a cycle are
/// evaluated together. The entries it read answer.
#[dialog_common::test]
async fn it_sets_aside_a_reader_of_an_entry_electing_over_the_cycle() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let text = |key: &str| json!({ "text:": key });
    let next = json!({
        "assert": { "the": { "symbol:": "p/next" }, "cardinality": "many" },
        "where": { "of": variable("q"), "is": variable("p") }
    });
    for (elect, set, c) in [(None, 0, first(5)), (Some("max"), 1, Vec::new())] {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        arriving(
            &branch,
            &session,
            &[
                entry(text("a"), None, vec![each("e/at", "t")])?,
                entry(text("a"), None, vec![next.clone(), best_of("q", "a")])?,
                entry(text("b"), elect, vec![best_of("p", "a")])?,
                entry(text("c"), None, vec![best_of("p", "b")])?,
            ],
        )
        .await?;
        write(&branch, &session, &[("e/at", 5)]).await?;
        assert_eq!(set_aside(&branch, &session).await?, set, "{elect:?}");
        assert_eq!(
            entries(&branch, &session, "a").await?,
            first(5),
            "{elect:?}"
        );
        assert_eq!(
            entries(&branch, &session, "b").await?,
            first(5),
            "{elect:?}"
        );
        assert_eq!(entries(&branch, &session, "c").await?, c, "{elect:?}");
    }
    Ok(())
}

/// Where a sync brings two electors of one entry, each elects among its
/// own rules' candidates, whether or not another entry of the collection
/// is on a cycle, and read by its key or among every entry.
#[dialog_common::test]
async fn it_elects_by_two_electors_of_an_entry() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let text = |key: &str| json!({ "text:": key });
    let next = json!({
        "assert": { "the": { "symbol:": "p/next" }, "cardinality": "many" },
        "where": { "of": variable("q"), "is": variable("p") }
    });
    let every = json!({
        "assert": { "the": best(), "cardinality": "one" },
        "where": { "of": variable("p"), "is": variable("value"), "key": variable("key") }
    });
    for cyclic in [false, true] {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        write(&branch, &session, &[("e/at", 7), ("e/at", 1)]).await?;
        write(&branch, &session, &[("p/lo", 3), ("p/lo", 5)]).await?;
        let mut rules = vec![
            entry(text("b"), Some("min"), vec![each("e/at", "t")])?,
            entry(text("b"), Some("max"), vec![each("p/lo", "t")])?,
        ];
        if cyclic {
            rules.push(entry(
                text("a"),
                None,
                vec![next.clone(), best_of("q", "a")],
            )?);
        }
        install(&branch, &session, &rules).await?;
        // `min` elects 1 of 1 and 7, `max` 5 of 3 and 5, and of the two
        // the ordinary election takes the newer. Over all four, `max`
        // would elect 7.
        assert_eq!(entries(&branch, &session, "b").await?, first(5), "{cyclic}");
        let every = PremiseQuery::new(
            vec![Premise::Assert(serde_json::from_value::<Proposition>(
                every.clone(),
            )?)],
            ["p", "key", "value"],
        )?;
        assert_eq!(numbers(&branch, &session, every).await?, [5], "{cyclic}");
    }
    Ok(())
}

/// Which rule goes when a peer's elector of `b` reaches the cycle and `c`
/// reads `b`: the one of the two installed last, by revision and not by
/// arrival. The elector, where it is the newer, and `c` answers as it did.
#[dialog_common::test]
async fn it_sets_aside_the_last_of_an_elector_over_the_cycle_and_its_reader() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let text = |key: &str| json!({ "text:": key });
    let next = json!({
        "assert": { "the": { "symbol:": "p/next" }, "cardinality": "many" },
        "where": { "of": variable("q"), "is": variable("p") }
    });
    for (peer_first, c) in [(false, first(5)), (true, Vec::new())] {
        let repo = test_repo(&session, &peer).await;
        let mine = repo.branch("mine").open().perform(&session).await?;
        let theirs = repo.branch("theirs").open().perform(&session).await?;
        let elector = entry(text("b"), Some("max"), vec![best_of("p", "a")])?;
        if peer_first {
            install(&theirs, &session, from_ref(&elector)).await?;
        }
        write(&mine, &session, &[("e/at", 5)]).await?;
        install(
            &mine,
            &session,
            &[
                entry(text("a"), None, vec![each("e/at", "t")])?,
                entry(text("a"), None, vec![next.clone(), best_of("q", "a")])?,
                entry(text("b"), None, vec![each("e/at", "t")])?,
                entry(text("c"), None, vec![best_of("p", "b")])?,
            ],
        )
        .await?;
        assert_eq!(entries(&mine, &session, "c").await?, first(5));
        if !peer_first {
            for at in 0..12 {
                write(&theirs, &session, &[("p/other", at)]).await?;
            }
            install(&theirs, &session, from_ref(&elector)).await?;
        }
        pull(&mine, &theirs, &session).await?;
        let why = format!("the peer's first: {peer_first}");
        assert_eq!(set_aside(&mine, &session).await?, 1, "{why}");
        assert_eq!(entries(&mine, &session, "a").await?, first(5), "{why}");
        assert_eq!(entries(&mine, &session, "b").await?, first(5), "{why}");
        assert_eq!(entries(&mine, &session, "c").await?, c, "{why}");
    }
    Ok(())
}

/// The facts of a collection whose entry `a` goes up `e/up`, from p:2's 7
/// to p:1.
async fn ascending<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<()> {
    let of = |entity: &str, the: &str, is: Value| -> Result<AttributeStatement> {
        Ok(AttributeStatement {
            the: Relation::from(the.parse::<CorpusRelation>()?),
            of: entity.parse()?,
            is,
            cardinality: Some(Cardinality::Many),
        })
    };
    branch
        .transaction()
        .assert(of("p:2", "p/d", Value::UnsignedInt(7))?)
        .assert(of("p:1", "e/up", Value::Entity("p:2".parse()?))?)
        .assert(of("p:1", "p/lo", Value::UnsignedInt(9))?)
        .assert(of("p:2", "p/lo", Value::UnsignedInt(3))?)
        .assert(of("p:1", "e/a", Value::UnsignedInt(5))?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// The entry `a`, `p/d` and what the next entity's `a` is: a recursion
/// that reads no other entry.
fn ascent() -> Result<[DeductiveRule; 2]> {
    let text = json!({ "text:": "a" });
    let up = json!({
        "assert": { "the": { "symbol:": "e/up" }, "cardinality": "many" },
        "where": { "of": variable("p"), "is": variable("q") }
    });
    Ok([
        entry(text.clone(), None, vec![each("p/d", "t")])?,
        entry(text, None, vec![up, best_of("q", "a")])?,
    ])
}

/// An elector that reads the entry it elects is set aside alone, whatever
/// else its collection holds: a recursion of another entry and a reader of
/// the electing entry, each installed after it, are not on its cycle. The
/// same is so where the recursion is a peer's.
#[dialog_common::test]
async fn it_sets_aside_no_rule_of_another_entry_for_an_elector_reading_itself() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let text = |key: &str| json!({ "text:": key });
    let faulty = entry(
        text("b"),
        Some("max"),
        vec![each("e/a", "x"), best_of("p", "b")],
    )?;
    let reader = entry(text("c"), None, vec![best_of("p", "b")])?;
    let both = |one: u128, two: u128| vec![("p:1".to_string(), one), ("p:2".to_string(), two)];
    for read in [false, true] {
        let mut rules = vec![
            entry(text("b"), None, vec![each("p/lo", "t")])?,
            faulty.clone(),
        ];
        rules.extend(read.then(|| reader.clone()));
        rules.extend(ascent()?);
        let reversed: Vec<_> = rules.iter().rev().cloned().collect();
        for (order, rules) in [("installed", &rules), ("reversed", &reversed)] {
            for split in [None, Some(2)] {
                let why = format!("{order}, read: {read}, split: {split:?}");
                let repo = test_repo(&session, &peer).await;
                let mine = repo.branch("mine").open().perform(&session).await?;
                let theirs = repo.branch("theirs").open().perform(&session).await?;
                ascending(&mine, &session).await?;
                let (first, second) = rules.split_at(split.unwrap_or(rules.len()));
                arriving(&theirs, &session, first).await?;
                arriving(&mine, &session, second).await?;
                pull(&mine, &theirs, &session).await?;
                // The faulty rule: every other answers, below.
                assert_eq!(set_aside(&mine, &session).await?, 1, "{why}");
                assert_eq!(entries(&mine, &session, "a").await?, both(7, 7), "{why}");
                assert_eq!(entries(&mine, &session, "b").await?, both(9, 3), "{why}");
                if read {
                    assert_eq!(entries(&mine, &session, "c").await?, both(9, 3), "{why}");
                }
            }
        }
    }
    Ok(())
}

/// An elector over a recursion of its collection and a reader of what it
/// elects cannot both be evaluated: the later of the two goes, and the
/// recursion, which neither elects nor reads that entry, answers whenever
/// it was installed.
#[dialog_common::test]
async fn it_keeps_the_recursion_an_elector_and_its_reader_meet_over() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let text = |key: &str| json!({ "text:": key });
    let elector = entry(text("b"), Some("max"), vec![best_of("p", "a")])?;
    let reader = entry(text("c"), None, vec![best_of("p", "b")])?;
    let sevens = vec![("p:1".to_string(), 7), ("p:2".to_string(), 7)];
    let mut rules = vec![elector, reader];
    rules.extend(ascent()?);
    let reversed: Vec<_> = rules.iter().rev().cloned().collect();
    for (rules, electing) in [(rules, true), (reversed, false)] {
        let repo = test_repo(&session, &peer).await;
        let branch = repo.branch("main").open().perform(&session).await?;
        ascending(&branch, &session).await?;
        arriving(&branch, &session, &rules).await?;
        assert_eq!(set_aside(&branch, &session).await?, 1, "{electing}");
        assert_eq!(entries(&branch, &session, "a").await?, sevens);
        let b = if electing { sevens.clone() } else { Vec::new() };
        assert_eq!(entries(&branch, &session, "b").await?, b);
        assert_eq!(entries(&branch, &session, "c").await?, Vec::new());
    }
    Ok(())
}

/// An elector of a plain relation that reads that relation is reported
/// under the identity it was installed by. One of a keyed collection that
/// reads the collection is reported by the rule it is rewritten as, elector
/// or none, which #1229 corrects.
#[dialog_common::test]
async fn it_reports_an_elector_set_aside_by_its_own_identity() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let itself = rule(
        json!({
            "attribute": { "the": SHOWN, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("t"),
            "elect": { "apply": "max" }
        }),
        vec![one(SHOWN, variable("t"))],
    )?;
    arriving(&branch, &session, from_ref(&itself)).await?;
    // Asking for the relation is what has its rules analysed.
    branch
        .query()
        .select(read(SHOWN)?)
        .perform(&session)
        .try_vec()
        .await?;
    assert_eq!(
        rules_set_aside(&branch, &session).await?,
        vec![itself.this()]
    );
    Ok(())
}
