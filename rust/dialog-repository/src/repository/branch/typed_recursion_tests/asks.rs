//! The rows of a cycle of rules keep no fact's layer, its cause, or whether
//! it was deduced, and a rule of the cycle picks none of them by an order. A
//! commit over which a rule asks a relation on a cycle one of these is
//! refused, `RuleError::Unkept`, and writes nothing, whether the rule that
//! asks or one closing the cycle is written last. One a peer wrote is set
//! aside and refuses no commit.
//!
//! What the graph of names clears is checked by the program in every case
//! of this suite (`QueryEnv::assert_judged`).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_query::session::FactDetail;
use serde_json::json;

use super::*;

/// Every detail a read may ask of a fact.
const EVERY: [FactDetail; 4] = [
    FactDetail::Layer,
    FactDetail::Cause,
    FactDetail::Deduced,
    FactDetail::Pick,
];

/// `to` of an entity from its `from`, the value copied, the read asking
/// `asked` of the fact. A layer or a cause is that of an `x/n` of the entity as
/// well: a variable of one place asks for nothing.
fn moving(order: Order, to: &str, from: &str, asked: Option<FactDetail>) -> Result<DeductiveRule> {
    order.rule(copying(to, from, asked))
}

/// [`moving`], which waits for `q/d`.
fn waiting(order: Order, to: &str, from: &str, asked: Option<FactDetail>) -> Result<DeductiveRule> {
    let rule = copying_beside(to, from, asked);
    Ok(order.rule(rule)?.needing(vec!["q/d".to_string()])?)
}

/// What [`moving`] compiles, reading `q/d` beside it.
fn copying_beside(to: &str, from: &str, asked: Option<FactDetail>) -> serde_json::Value {
    let mut rule = copying(to, from, asked);
    let when = rule["when"].as_array_mut();
    when.expect("premises").push(json!({
        "assert": { "the": { "symbol:": "q/d" }, "cardinality": "many" },
        "where": { "of": { "?": { "name": "this" } }, "is": { "?": { "name": "d" } } }
    }));
    rule
}

/// What [`moving`] compiles.
fn copying(to: &str, from: &str, asked: Option<FactDetail>) -> serde_json::Value {
    let var = |name: &str| json!({ "?": { "name": name } });
    let mut read = json!({
        "assert": { "the": { "symbol:": from }, "cardinality": "many" },
        "where": { "of": var("this"), "is": var("v") }
    });
    let mut beside = json!({
        "assert": { "the": { "symbol:": "x/n" }, "cardinality": "many" },
        "where": { "of": var("this"), "is": var("n") }
    });
    let mut when = Vec::new();
    match asked {
        None => {}
        Some(FactDetail::Layer | FactDetail::Cause) => {
            let asked = if asked == Some(FactDetail::Layer) {
                "in"
            } else {
                "cause"
            };
            read["where"][asked] = var("asked");
            beside["where"][asked] = var("asked");
            when.push(beside);
        }
        Some(FactDetail::Deduced) => read["where"]["deduced"] = json!(true),
        Some(FactDetail::Pick) => {
            read["assert"]["pick"] = json!({ "aggregate": "max", "listed": [] });
        }
    }
    when.push(read);
    json!({
        "deduce": [{
            "attribute": { "the": to, "cardinality": "many" },
            "of": var("this"),
            "is": var("v")
        }],
        "when": when
    })
}

/// Commit `rule` on `branch`, and expect the commit refused for it: `asked`
/// is asked of `x/v`, on the cycle of `x/v` and `y/w`, by the rule itself or
/// by the rule held `by`. Nothing is written, and `x/v` answers as before.
async fn refused<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
    asked: FactDetail,
    by: &[&DeductiveRule],
) -> Result<()> {
    let mut by: Vec<Entity> = by.iter().map(|rule| rule.this()).collect();
    by.sort();
    let name = format!("{asked:?}, by {by:?}");
    let before = branch.revision();
    let answers = read(branch, operator, "x/v", None).await?;
    let aside = set_aside(branch, operator).await?;
    let committed = install(branch, operator, &[rule]).await;
    let round = vec![on("x/v")?, on("y/w")?];
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule {
                rule: named,
                reason: RuleError::Unkept { relation, asked: of, cycle, by: held, .. },
            }) if *named == rule.this()
                && *relation == round[0]
                && *of == asked
                && *cycle == round
                && *held == by
        ),
        "{name}: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "{name}: nothing is written");
    assert_eq!(read(branch, operator, "x/v", None).await?, answers);
    assert_eq!(set_aside(branch, operator).await?, aside, "{name}");
    Ok(())
}

/// A rule of the cycle that asks: refused, and so is the rule that closes the
/// cycle through it.
async fn member_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let base = moving(order, "x/v", "x/n", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    for asked in EVERY {
        let asks = moving(order, "y/w", "x/v", Some(asked))?;
        let branch = seeded(&repo, operator, &format!("last-{asked:?}")).await?;
        install(&branch, operator, &[&base, &back]).await?;
        refused(&branch, operator, &asks, asked, &[]).await?;
        let branch = seeded(&repo, operator, &format!("first-{asked:?}")).await?;
        install(&branch, operator, &[&base, &asks]).await?;
        refused(&branch, operator, &back, asked, &[&asks]).await?;
    }
    Ok(())
}

/// A rule outside the cycle that asks: the same, but for a pick, which is
/// made among the rows of the finished cycle.
async fn outside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let base = moving(order, "x/v", "x/n", None)?;
    let on = moving(order, "y/w", "x/v", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    for asked in EVERY {
        let asks = moving(order, "z/o", "x/v", Some(asked))?;
        let last = seeded(&repo, operator, &format!("last-{asked:?}")).await?;
        install(&last, operator, &[&base, &on, &back]).await?;
        let first = seeded(&repo, operator, &format!("first-{asked:?}")).await?;
        install(&first, operator, &[&base, &on, &asks]).await?;
        if asked != FactDetail::Pick {
            refused(&last, operator, &asks, asked, &[]).await?;
            refused(&first, operator, &back, asked, &[&asks]).await?;
            continue;
        }
        install(&last, operator, &[&asks]).await?;
        install(&first, operator, &[&back]).await?;
        for branch in [&last, &first] {
            assert_eq!(
                read(branch, operator, "z/o", None).await?,
                vec![row(&alice, "natural:1")]
            );
        }
    }
    Ok(())
}

/// A rule that asks may be reached through others alone, or wait for a
/// relation: it is found by what it reads. One the commit withdraws counts for
/// nothing.
async fn found_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let layer = Some(FactDetail::Layer);
    let base = moving(order, "x/v", "x/n", None)?;
    let on = moving(order, "y/w", "x/v", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    let asks = moving(order, "z/o", "x/v", layer)?;

    // Rules that lead to what is asked of, and rules the asking one leads to.
    let branch = seeded(&repo, operator, "beside").await?;
    let after = moving(order, "z/p", "z/o", None)?;
    let other = moving(order, "z/q", "x/v", None)?;
    install(&branch, operator, &[&base, &on, &asks, &after, &other]).await?;
    refused(&branch, operator, &back, FactDetail::Layer, &[&asks]).await?;

    // The cycle is closed by a rule that waited.
    let branch = seeded(&repo, operator, "waiting").await?;
    let waits = waiting(order, "x/v", "y/w", None)?;
    install(&branch, operator, &[&base, &on, &asks]).await?;
    install(&branch, operator, &[&waits]).await?;
    let derives = moving(order, "q/d", "x/s", None)?;
    refused(&branch, operator, &derives, FactDetail::Layer, &[&asks]).await?;

    // The rule that asks waited, and comes into force.
    let branch = seeded(&repo, operator, "waits").await?;
    let waits = waiting(order, "z/o", "x/v", layer)?;
    install(&branch, operator, &[&base, &on, &back]).await?;
    install(&branch, operator, &[&waits]).await?;
    refused(&branch, operator, &derives, FactDetail::Layer, &[&waits]).await?;

    // Two rules held apart, one of which waited, are one that asks.
    let branch = seeded(&repo, operator, "twice").await?;
    let stands = order.rule(copying_beside("z/o", "x/v", layer))?;
    install(&branch, operator, &[&base, &on, &derives]).await?;
    install(&branch, operator, &[&stands, &waits]).await?;
    let both = &[&stands, &waits];
    refused(&branch, operator, &back, FactDetail::Layer, both).await?;

    let branch = seeded(&repo, operator, "withdrawn").await?;
    install(&branch, operator, &[&base, &on, &asks]).await?;
    let transaction = branch.transaction().retract(asks.clone());
    let transaction = transaction.assert(back.clone());
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// One a peer wrote is set aside, and the rest answers. It refuses no commit,
/// not even one writing it again; one asking anew is refused beside it.
async fn arriving_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let base = moving(order, "x/v", "x/n", None)?;
    let on = moving(order, "y/w", "x/v", None)?;
    let back = moving(order, "x/v", "y/w", None)?;
    for asked in EVERY {
        let inside = moving(order, "y/w", "x/v", Some(asked))?;
        let outside = moving(order, "z/o", "x/v", Some(asked))?;
        let mut theirs = vec![inside];
        if asked != FactDetail::Pick {
            theirs.push(outside);
        }
        for (at, theirs) in theirs.iter().enumerate() {
            let branch = seeded(&repo, operator, &format!("arriving-{asked:?}-{at}")).await?;
            install(&branch, operator, &[&base, &on, &back]).await?;
            plant(&branch, operator, &[theirs]).await?;
            let left_out = async || {
                let (aside, errors) = set_aside(&branch, operator).await?;
                assert_eq!(aside, vec![theirs.this()], "{asked:?} {at}");
                assert!(
                    errors.iter().any(|(rule, reason)| {
                        *rule == theirs.this() && reason.starts_with("unkept:")
                    }),
                    "{errors:?}"
                );
                for the in ["x/v", "y/w"] {
                    assert_eq!(
                        read(&branch, operator, the, None).await?,
                        vec![row(&alice, "natural:1")]
                    );
                }
                anyhow::Ok(())
            };
            left_out().await?;
            install(&branch, operator, &[theirs]).await?;
            let more = moving(order, "z/p", "x/v", None)?;
            install(&branch, operator, &[&more]).await?;
            left_out().await?;
            let own = moving(order, "z/q", "x/v", Some(FactDetail::Layer))?;
            refused(&branch, operator, &own, FactDetail::Layer, &[]).await?;
        }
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
    it_refuses_a_rule_of_a_cycle_asking_what_no_row_keeps => member_scenario,
    it_refuses_a_rule_outside_a_cycle_asking_what_no_row_keeps => outside_scenario,
    it_finds_the_rule_that_asks_by_what_it_reads => found_scenario,
    it_sets_a_peers_rule_that_asks_aside => arriving_scenario,
});
