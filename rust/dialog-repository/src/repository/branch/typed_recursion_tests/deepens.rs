//! A cycle through an absence test that makes a value deeper each time
//! round, as a rule concluding `{:left ?v}` of the relation it reads `?v`
//! from: a commit closing one is refused, `RuleError::Deepens`, and writes
//! nothing. One a peer wrote is set aside and refuses no commit.
//!
//! What the graph of names clears is checked by the program in every case
//! of this suite (`QueryEnv::assert_judged`).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::*;

/// How a rule here holds the value it reads: `?v`, or `?v` in a map under
/// `left`, that many deep.
fn held(depth: usize) -> serde_json::Value {
    let value = serde_json::json!({ "?": { "name": "v" } });
    match depth {
        0 => value,
        depth => {
            let map = |inner| serde_json::json!({ "map": [[{ "text:": "left" }, inner]] });
            serde_json::json!({ "match": (0..depth).fold(value, |inner, _| map(inner)) })
        }
    }
}

/// `to` of an entity, the value held `puts` deep, from its `from`, the
/// value taken from `takes` deep. Both hold one value.
fn moving(
    order: Order,
    (to, puts): (&str, usize),
    (from, takes): (&str, usize),
) -> Result<DeductiveRule> {
    order.rule(serde_json::json!({
        "deduce": [{
            "attribute": { "the": to },
            "of": { "?": { "name": "this" } },
            "is": held(puts)
        }],
        "when": [{
            "assert": { "the": { "symbol:": from }, "cardinality": "one" },
            "where": { "of": { "?": { "name": "this" } }, "is": held(takes) }
        }]
    }))
}

/// Commit `rules` on `branch`, and expect the commit refused for `named`,
/// closing a cycle through `cycle` that goes round through `relation`,
/// nothing written and `x/v` answered as before.
async fn refused<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rules: &[&DeductiveRule],
    named: &DeductiveRule,
    (relation, cycle): (&str, &[&str]),
    name: &str,
) -> Result<()> {
    let before = branch.revision();
    let answers = read(branch, operator, "x/v", None).await?;
    let aside = set_aside(branch, operator).await?;
    let committed = install(branch, operator, rules).await;
    let through = cycle
        .iter()
        .map(|the| on(the))
        .collect::<Result<Vec<_>>>()?;
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule {
                rule,
                reason: RuleError::Deepens { relation: round, cycle, .. },
            }) if *rule == named.this() && *round == on(relation)? && *cycle == through
        ),
        "{name}: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "{name}: nothing is written");
    assert_eq!(read(branch, operator, "x/v", None).await?, answers);
    assert_eq!(set_aside(branch, operator).await?, aside, "{name}");
    Ok(())
}

/// A rule is refused that closes such a cycle by itself, or with a rule
/// held: whichever of the two is written last. Of two written together, one
/// is.
async fn closing_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let base = moving(order, ("x/v", 0), ("x/n", 0))?;
    let alone = moving(order, ("x/v", 1), ("x/v", 0))?;
    let deeper = moving(order, ("x/v", 2), ("x/v", 1))?;
    let puts = moving(order, ("x/v", 1), ("y/w", 0))?;
    let copies = moving(order, ("y/w", 0), ("x/v", 0))?;

    let branch = seeded(&repo, operator, "alone").await?;
    install(&branch, operator, &[&base]).await?;
    for rule in [&alone, &deeper] {
        let round = ("x/v", &["x/v"][..]);
        refused(&branch, operator, &[rule], rule, round, "alone").await?;
    }

    let round = ("x/v", &["x/v", "y/w"][..]);
    for (name, first, second) in [("copied", &copies, &puts), ("put", &puts, &copies)] {
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, &[&base, first]).await?;
        refused(&branch, operator, &[second], second, round, name).await?;
        let last = [&puts, &copies].into_iter().max_by_key(|rule| rule.this());
        let last = last.expect("two rules");
        let branch = seeded(&repo, operator, &format!("both-{name}")).await?;
        install(&branch, operator, &[&base]).await?;
        refused(&branch, operator, &[first, second], last, round, name).await?;
    }
    Ok(())
}

/// A rule waiting for a relation is on no cycle until a rule derives it:
/// the commit writing that one closes the cycle, and is refused for it.
async fn waiting_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let puts = order.rule(serde_json::json!({
        "deduce": [{
            "attribute": { "the": "x/v" },
            "of": { "?": { "name": "this" } },
            "is": held(1)
        }],
        "when": [
            {
                "assert": { "the": { "symbol:": "x/v" }, "cardinality": "one" },
                "where": { "of": { "?": { "name": "this" } }, "is": held(0) }
            },
            {
                "assert": { "the": { "symbol:": "q/d" }, "cardinality": "one" },
                "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "d" } } }
            }
        ]
    }))?;
    let puts = puts.needing(vec!["q/d".to_string()])?;
    let derives = moving(order, ("q/d", 0), ("x/s", 0))?;
    let branch = seeded(&repo, operator, "waiting").await?;
    install(
        &branch,
        operator,
        &[&moving(order, ("x/v", 0), ("x/n", 0))?],
    )
    .await?;
    install(&branch, operator, &[&puts]).await?;
    let round = ("x/v", &["x/v"][..]);
    refused(&branch, operator, &[&derives], &derives, round, "waiting").await
}

/// What makes no value deeper all the way round is written: a value put in
/// a map by one rule and taken out by another, one passed on in the map it
/// came in, one that comes from another relation, and one that facts bound.
async fn accepted_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let base = moving(order, ("x/v", 0), ("x/n", 0))?;
    let bounded = order.rule(serde_json::json!({
        "deduce": [{
            "attribute": { "the": "x/v" },
            "of": { "?": { "name": "this" } },
            "is": held(1)
        }],
        "when": [
            {
                "assert": { "the": { "symbol:": "x/v" }, "cardinality": "one" },
                "where": { "of": { "?": { "name": "this" } }, "is": held(0) }
            },
            {
                "assert": { "the": { "symbol:": "x/n" }, "cardinality": "one" },
                "where": { "of": { "?": { "name": "this" } }, "is": held(0) }
            }
        ]
    }))?;
    // The loop that puts a value deeper reads itself through no absence
    // test. The one that does moves no value.
    let sets = |is: serde_json::Value, when: serde_json::Value| {
        order.rule(serde_json::json!({
            "deduce": [{
                "attribute": { "the": "x/set", "cardinality": "many" },
                "of": { "?": { "name": "this" } },
                "is": is
            }],
            "when": when
        }))
    };
    let set = |is: serde_json::Value| {
        serde_json::json!({
            "assert": { "the": { "symbol:": "x/set" }, "cardinality": "many" },
            "where": { "of": { "?": { "name": "this" } }, "is": is }
        })
    };
    let under = |key: &str, value: serde_json::Value| serde_json::json!({ "match": { "map": [[{ "text:": key }, value]] } });
    let one = |the: &str, is: serde_json::Value| {
        serde_json::json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "one" },
            "where": { "of": { "?": { "name": "this" } }, "is": is }
        })
    };
    let loops = vec![
        sets(
            under("b", held(1)),
            serde_json::json!([set(under("a", held(0)))]),
        )?,
        order.rule(serde_json::json!({
            "deduce": [{
                "attribute": { "the": "x/i" },
                "of": { "?": { "name": "this" } },
                "is": 1
            }],
            "when": [set(serde_json::json!({ "?": {} }))]
        }))?,
        sets(
            under("z", serde_json::json!(1)),
            serde_json::json!([
                one("x/n", held(0)),
                { "unless": { "the": { "symbol:": "x/i" }, "cardinality": "one" },
                  "where": { "of": { "?": { "name": "this" } }, "is": 1 } }
            ]),
        )?,
    ];
    let programs = [
        vec![
            moving(order, ("y/w", 1), ("x/v", 0))?,
            moving(order, ("x/v", 0), ("y/w", 1))?,
        ],
        vec![moving(order, ("x/v", 1), ("x/v", 1))?],
        vec![moving(order, ("x/v", 0), ("x/v", 1))?],
        vec![
            moving(order, ("x/v", 1), ("y/w", 0))?,
            moving(order, ("y/w", 0), ("x/s", 0))?,
        ],
        vec![bounded],
        loops,
    ];
    for (at, rules) in programs.iter().enumerate() {
        let branch = seeded(&repo, operator, &format!("accepted-{at}")).await?;
        install(&branch, operator, &[&base]).await?;
        for rule in rules {
            install(&branch, operator, &[rule]).await?;
        }
    }
    Ok(())
}

/// The same rules are refused in whatever order they are saved, a cycle
/// through a rule held that is aside already included, and at once.
async fn orders_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let rules = [
        moving(order, ("x/v", 1), ("y/w", 2))?,
        moving(order, ("y/w", 1), ("x/v", 1))?,
        moving(order, ("x/v", 2), ("y/w", 0))?,
    ];
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let deepens = |committed: &Result<(), CommitError>| {
        matches!(
            committed,
            Err(CommitError::InvalidRule {
                reason: RuleError::Deepens { .. },
                ..
            })
        )
    };
    for taken in orders {
        let name = taken.map(|at: usize| at.to_string()).concat();
        let branch = seeded(&repo, operator, &format!("order-{name}")).await?;
        let mut refusals = 0;
        for at in taken {
            let before = branch.revision();
            let committed = install(&branch, operator, &[&rules[at]]).await;
            if committed.is_err() {
                assert!(deepens(&committed), "{name} {at}: {committed:?}");
                assert_eq!(branch.revision(), before, "{name} {at}");
                refusals += 1;
            }
        }
        assert_eq!(refusals, 1, "{name}");
    }
    let branch = seeded(&repo, operator, "at-once").await?;
    let before = branch.revision();
    let committed = install(&branch, operator, &[&rules[0], &rules[1], &rules[2]]).await;
    assert!(deepens(&committed), "{committed:?}");
    assert_eq!(branch.revision(), before);
    Ok(())
}

/// One a peer wrote is set aside, `RuleError::Cycle`, and the rest answers.
/// It refuses no commit, not even one writing it again; one closing a cycle
/// of its own is refused beside it.
async fn arriving_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let base = moving(order, ("x/v", 0), ("x/n", 0))?;
    let theirs = moving(order, ("x/v", 1), ("x/v", 0))?;
    let branch = seeded(&repo, operator, "arriving").await?;
    install(&branch, operator, &[&base]).await?;
    plant(&branch, operator, &[&theirs]).await?;

    let left_out = async || {
        let (aside, errors) = set_aside(&branch, operator).await?;
        assert_eq!(aside, vec![theirs.this()]);
        assert!(
            errors
                .iter()
                .any(|(rule, reason)| { *rule == theirs.this() && reason.starts_with("cycle:") })
        );
        assert_eq!(
            read(&branch, operator, "x/v", None).await?,
            vec![row(&alice, "natural:1")]
        );
        anyhow::Ok(())
    };
    left_out().await?;
    install(&branch, operator, &[&theirs]).await?;
    install(
        &branch,
        operator,
        &[&moving(order, ("y/w", 0), ("x/v", 0))?],
    )
    .await?;
    left_out().await?;

    let own = moving(order, ("y/w", 1), ("y/w", 0))?;
    let round = ("y/w", &["y/w"][..]);
    refused(&branch, operator, &[&own], &own, round, "beside").await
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
    it_refuses_a_rule_closing_a_cycle_that_deepens => closing_scenario,
    it_refuses_what_brings_a_waiting_rule_into_such_a_cycle => waiting_scenario,
    it_accepts_a_cycle_that_makes_no_value_deeper => accepted_scenario,
    it_refuses_the_same_rules_in_every_order => orders_scenario,
    it_sets_a_peers_cycle_that_deepens_aside => arriving_scenario,
});
