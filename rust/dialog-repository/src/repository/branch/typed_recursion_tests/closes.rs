//! A cycle through an absence test: a rule of it reads what the cycle
//! concludes under an `unless`, if it is there, or for the one value it
//! decides on. A commit closing one is refused, `RuleError::Closes`, and
//! writes nothing. One a peer wrote is set aside and refuses no commit.
//!
//! What the graph of names clears is checked by the program in every case
//! of this suite (`QueryEnv::assert_judged`).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_query::session::Absence;

use super::*;

/// The three tests a rule here makes.
const TESTS: [Absence; 3] = [Absence::Negated, Absence::Optional, Absence::Decided];

/// A premise reading `the`, one value or `many`, as `value`.
fn reading(the: &str, cardinality: &str, value: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "assert": { "the": { "symbol:": the }, "cardinality": cardinality },
        "where": { "of": { "?": { "name": "this" } }, "is": value }
    })
}

/// A premise that holds where the one value of `the` is 1, of the entity
/// `of` names. A rule deciding on the value of the very cell it concludes
/// rewrites it and is kept (#2121), so one that closes a cycle decides on
/// another entity's.
fn deciding(the: &str, of: &str) -> serde_json::Value {
    let mut read = reading(the, "one", serde_json::json!(1));
    read["where"]["of"] = serde_json::json!({ "?": { "name": of } });
    read
}

/// `to` of an entity from its `from`.
fn passing(order: Order, to: &str, from: &str) -> Result<DeductiveRule> {
    let value = serde_json::json!({ "?": { "name": "v" } });
    order.rule(serde_json::json!({
        "deduce": [{
            "attribute": { "the": to },
            "of": { "?": { "name": "this" } },
            "is": value
        }],
        "when": [reading(from, "many", value)]
    }))
}

/// `to` of an entity from its `x/n`, reading `tested` as `absence` says. Where
/// it decides on the relation it concludes, it does on another entity's.
fn testing(order: Order, absence: Absence, to: &str, tested: &str) -> Result<DeductiveRule> {
    let value = serde_json::json!({ "?": { "name": "v" } });
    let mut rule = serde_json::json!({
        "deduce": [{
            "attribute": { "the": to },
            "of": { "?": { "name": "this" } },
            "is": value
        }],
        "when": [reading("x/n", "many", value)]
    });
    match absence {
        Absence::Negated => {
            let any = serde_json::json!({ "?": {} });
            rule["unless"] = serde_json::json!([reading(tested, "many", any)]);
        }
        Absence::Optional => {
            let mut read = reading(tested, "one", serde_json::json!({ "?": { "name": "o" } }));
            read["assert"]["optional"] = serde_json::json!(true);
            rule["when"].as_array_mut().expect("a list").push(read);
        }
        _ => {
            let of = if to == tested { "other" } else { "this" };
            let read = deciding(tested, of);
            rule["when"].as_array_mut().expect("a list").push(read);
        }
    }
    order.rule(rule)
}

/// Whether `committed` is refused for `rule`, closing a cycle through
/// `cycle` that tests `target` as `absence` says. A rule that alone tests for
/// what it concludes under `unless` is refused as that,
/// `RuleError::TestsItself`.
fn closes(
    committed: &Result<(), CommitError>,
    rule: &DeductiveRule,
    cycle: &[&str],
    (absence, target): (Absence, &str),
) -> Result<bool> {
    let through = cycle
        .iter()
        .map(|the| on(the))
        .collect::<Result<Vec<_>>>()?;
    if absence == Absence::Negated && cycle == [target] {
        return Ok(matches!(
            committed,
            Err(CommitError::InvalidRule {
                rule: named,
                reason: RuleError::TestsItself { relation, unless },
            }) if *named == rule.this() && relation == target && unless == &[target]
        ));
    }
    let target = on(target)?;
    Ok(matches!(
        committed,
        Err(CommitError::InvalidRule {
            rule: named,
            reason: RuleError::Closes { cycle, tested: Some(tested), .. },
        }) if *named == rule.this()
            && *cycle == through
            && tested.absence == absence
            && tested.target == target
    ))
}

/// Commit `rules` on `branch`, and expect the commit refused for `named`
/// ([`closes`]), nothing written, and `x/v` answered as before.
async fn refused<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rules: &[&DeductiveRule],
    named: &DeductiveRule,
    (cycle, tested): (&[&str], (Absence, &str)),
    name: &str,
) -> Result<()> {
    let before = branch.revision();
    let answers = read(branch, operator, "x/v", None).await?;
    let aside = set_aside(branch, operator).await?;
    let committed = install(branch, operator, rules).await;
    assert!(
        closes(&committed, named, cycle, tested)?,
        "{name}: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "{name}: nothing is written");
    assert_eq!(read(branch, operator, "x/v", None).await?, answers);
    assert_eq!(set_aside(branch, operator).await?, aside, "{name}");
    Ok(())
}

/// A rule is refused that closes such a cycle by itself, or with a rule
/// held, whichever of the two is written last. Of two written together, one
/// is, and the same whatever else is.
async fn closing_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    for absence in TESTS {
        let alone = testing(order, absence, "x/v", "x/v")?;
        let branch = seeded(&repo, operator, &format!("alone-{absence:?}")).await?;
        let round = (&["x/v"][..], (absence, "x/v"));
        let name = format!("alone-{absence:?}");
        refused(&branch, operator, &[&alone], &alone, round, &name).await?;

        let tests = testing(order, absence, "x/v", "y/w")?;
        let copies = passing(order, "y/w", "x/v")?;
        let round = (&["x/v", "y/w"][..], (absence, "y/w"));
        for (name, first, second) in [("tests", &tests, &copies), ("copies", &copies, &tests)] {
            let name = format!("{name}-{absence:?}");
            let branch = seeded(&repo, operator, &name).await?;
            install(&branch, operator, &[first]).await?;
            refused(&branch, operator, &[second], second, round, &name).await?;
            let last = [&tests, &copies].into_iter().max_by_key(|rule| rule.this());
            let last = last.expect("two rules");
            let branch = seeded(&repo, operator, &format!("both-{name}")).await?;
            refused(&branch, operator, &[first, second], last, round, &name).await?;
        }
    }
    Ok(())
}

/// Of three rules of one cycle, the one saved last is refused in every
/// order, and one of them where they are saved at once.
async fn orders_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let rules = [
        testing(order, Absence::Negated, "x/v", "z/u")?,
        passing(order, "y/w", "x/v")?,
        passing(order, "z/u", "y/w")?,
    ];
    let cycle = &["x/v", "y/w", "z/u"][..];
    let round = (cycle, (Absence::Negated, "z/u"));
    for taken in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let name = taken.map(|at: usize| at.to_string()).concat();
        let branch = seeded(&repo, operator, &format!("order-{name}")).await?;
        let [first, second, last] = taken.map(|at| &rules[at]);
        install(&branch, operator, &[first]).await?;
        install(&branch, operator, &[second]).await?;
        refused(&branch, operator, &[last], last, round, &name).await?;
    }
    let branch = seeded(&repo, operator, "at-once").await?;
    let last = rules.iter().max_by_key(|rule| rule.this()).expect("three");
    let every = [&rules[0], &rules[1], &rules[2]];
    refused(&branch, operator, &every, last, round, "at once").await
}

/// A rule waiting for a relation is on no cycle until a rule derives it:
/// the commit writing that one closes the cycle, and is refused for it.
async fn waiting_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let value = serde_json::json!({ "?": { "name": "v" } });
    let waits = order
        .rule(serde_json::json!({
            "deduce": [{
                "attribute": { "the": "x/v" },
                "of": { "?": { "name": "this" } },
                "is": value
            }],
            "when": [
                reading("x/n", "many", value),
                reading("q/d", "many", serde_json::json!({ "?": { "name": "d" } })),
                deciding("x/v", "other")
            ]
        }))?
        .needing(vec!["q/d".to_string()])?;
    let derives = passing(order, "q/d", "x/s")?;
    let branch = seeded(&repo, operator, "waiting").await?;
    install(&branch, operator, &[&waits]).await?;
    let round = (&["x/v"][..], (Absence::Decided, "x/v"));
    refused(&branch, operator, &[&derives], &derives, round, "waiting").await
}

/// What closes no such cycle is written: a test of what is not on it, and a
/// cycle whose rules pass one value along, or rewrite the value they read.
/// Nothing of them is set aside.
async fn accepted_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let value = serde_json::json!({ "?": { "name": "v" } });
    let rewriting = order.rule(serde_json::json!({
        "deduce": [{
            "attribute": { "the": "x/v" },
            "of": { "?": { "name": "this" } },
            "is": value
        }],
        "when": [reading("x/n", "many", value), deciding("x/v", "this")]
    }))?;
    let programs = [
        vec![passing(order, "x/v", "x/n")?, rewriting],
        vec![
            testing(order, Absence::Negated, "x/v", "x/absent")?,
            passing(order, "y/w", "x/v")?,
            passing(order, "x/v", "y/w")?,
        ],
        vec![
            passing(order, "x/v", "x/n")?,
            testing(order, Absence::Optional, "y/w", "x/v")?,
            testing(order, Absence::Decided, "z/u", "y/w")?,
        ],
        vec![testing(order, Absence::Negated, "x/v", "y/w")?],
    ];
    let (alice, _) = entities()?;
    for (at, rules) in programs.iter().enumerate() {
        let branch = seeded(&repo, operator, &format!("accepted-{at}")).await?;
        for rule in rules {
            install(&branch, operator, &[rule]).await?;
        }
        assert_eq!(
            read(&branch, operator, "x/v", None).await?,
            vec![row(&alice, "natural:1")],
            "{at}"
        );
        let (aside, _) = set_aside(&branch, operator).await?;
        assert!(aside.is_empty(), "{at}");
    }
    Ok(())
}

/// A commit that withdraws a rule of the cycle beside writing the other
/// closes none.
async fn replacing_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let tests = testing(order, Absence::Negated, "x/v", "y/w")?;
    let copies = passing(order, "y/w", "x/v")?;
    let branch = seeded(&repo, operator, "replacing").await?;
    install(&branch, operator, &[&tests]).await?;
    branch
        .transaction()
        .retract(tests)
        .assert(copies)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let (aside, _) = set_aside(&branch, operator).await?;
    assert!(aside.is_empty());
    Ok(())
}

/// One a peer wrote is set aside, `RuleError::Cycle`, and the rest answers.
/// It refuses no commit, not even one writing a rule of it again, nor one
/// reading what it concludes; one closing a cycle of its own is refused
/// beside it.
async fn arriving_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    for absence in TESTS {
        let theirs = testing(order, absence, "x/v", "x/v")?;
        let branch = seeded(&repo, operator, &format!("arriving-{absence:?}")).await?;
        install(&branch, operator, &[&passing(order, "x/v", "x/s")?]).await?;
        plant(&branch, operator, &[&theirs]).await?;
        let left_out = async || {
            let (aside, errors) = set_aside(&branch, operator).await?;
            assert_eq!(aside, vec![theirs.this()]);
            assert!(
                errors
                    .iter()
                    .any(|(rule, reason)| *rule == theirs.this() && reason.starts_with("cycle:"))
            );
            assert_eq!(
                read(&branch, operator, "x/v", None).await?,
                vec![row(&alice, "text:one")]
            );
            anyhow::Ok(())
        };
        left_out().await?;
        install(&branch, operator, &[&theirs]).await?;
        install(&branch, operator, &[&passing(order, "y/w", "x/v")?]).await?;
        left_out().await?;

        let own = testing(order, Absence::Negated, "y/w", "y/w")?;
        let round = (&["y/w"][..], (Absence::Negated, "y/w"));
        refused(&branch, operator, &[&own], &own, round, "beside").await?;

        // The commit that takes the rule out is not refused either.
        super::caused::replace(&branch, operator, &[&theirs], &[]).await?;
        let (aside, _) = set_aside(&branch, operator).await?;
        assert!(aside.is_empty(), "{absence:?}: {aside:?}");
    }
    Ok(())
}

macro_rules! cases {
    ($provider:ident, $setup:ident = $root:expr, $session:expr, { $($name:ident => $scenario:ident,)* }) => {
        mod $provider {
            use super::*;

            $(
                #[dialog_common::test]
                async fn $name() -> Result<()> {
                    let $setup = $root;
                    let (session, peer) = $session;
                    for order in Order::ALL {
                        $scenario(&session, &peer, order).await?;
                    }
                    Ok(())
                }
            )*
        }
    };
}

macro_rules! providers {
    ($cases:tt) => {
        // The volatile provider needs no root.
        cases!(volatile, _root = (), test_session_with_peer().await, $cases);

        // Native only: the filesystem provider is the native one. In the
        // browser a branch is kept in IndexedDB and OPFS, and the web run
        // of the `volatile` cases pins the same scenarios there.
        #[cfg(not(target_arch = "wasm32"))]
        cases!(
            filesystem,
            root = tempfile::tempdir()?,
            filesystem_session_with_peer(root.path()).await?,
            $cases
        );
    };
}

providers!({
    it_refuses_a_rule_closing_a_cycle_through_an_absence_test => closing_scenario,
    it_refuses_the_last_rule_of_such_a_cycle_in_every_order => orders_scenario,
    it_refuses_what_brings_a_waiting_rule_into_one => waiting_scenario,
    it_accepts_what_closes_none => accepted_scenario,
    it_accepts_one_rule_in_the_place_of_the_other => replacing_scenario,
    it_sets_a_peers_cycle_through_an_absence_test_aside => arriving_scenario,
});
