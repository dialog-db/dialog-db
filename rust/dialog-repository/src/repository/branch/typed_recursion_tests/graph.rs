//! That the rule graph clears a commit of rules on no cycle without the
//! program being looked at, clears none that needs looking at, and is the
//! graph of the rules held whatever came between two commits.
//!
//! Every use of a kept graph in this crate's tests compares it with one
//! built of the bodies held then, and every commit it clears is checked by
//! the program too (`QueryEnv::assert_held`, `QueryEnv::assert_judged`),
//! in the other cases of this suite as well as here.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::sync::atomic::Ordering;

use super::caused::{refused_for, refused_on, replace};
use super::*;
use crate::Stack;
use crate::rules::source_attr;
use crate::{LayerDeclaration, LayerType, PublishError, session_layer};

/// Commit `rules`, and whether the graph cleared the commit.
async fn cleared<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rules: &[&DeductiveRule],
) -> Result<bool> {
    let cache = branch.rule_cache();
    let before = cache.cleared.load(Ordering::Relaxed);
    install(branch, operator, rules).await?;
    Ok(cache.cleared.load(Ordering::Relaxed) > before)
}

/// `to` from `from`, integers.
fn link(to: &str, from: &str) -> Result<DeductiveRule> {
    let integer = Some("integer:");
    copy(Order::Written, to, integer, from, integer)
}

/// Assert `t` is refused on `branch` for the cycle it holds, and that
/// nothing is written.
async fn refused<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    t: &DeductiveRule,
    name: &str,
) {
    let before = branch.revision();
    let committed = install(branch, operator, &[t]).await;
    assert_eq!(refused_for(name, &committed), t.this(), "{name}");
    assert_eq!(branch.revision(), before, "{name}: nothing is written");
}

/// A rule apart from those held, one on top of them, one beneath them, one
/// beside a cycle and one closing a cycle of one type or concluding into it
/// under that type are cleared; one giving the cycle a second type is not,
/// and is refused.
async fn clearing_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = seeded(&repo, operator, "main").await?;
    let chain: Vec<DeductiveRule> = (0..5)
        .map(|at| link(&format!("c/r{}", at + 1), &format!("c/r{at}")))
        .collect::<Result<_>>()?;
    let chain: Vec<&DeductiveRule> = chain.iter().collect();
    assert!(cleared(&branch, operator, &chain).await?, "a chain");
    for (name, to, from, clears) in [
        ("apart", "z/a", "x/n", true),
        ("on top", "z/b", "c/r2", true),
        ("extending", "c/r6", "c/r5", true),
        ("beneath", "c/r0", "x/n", true),
        ("into the chain", "c/r3", "z/a", true),
        ("closing", "c/r0", "c/r6", true),
        ("apart from the cycle", "z/c", "z/a", true),
        ("reading the cycle", "z/d", "c/r2", true),
        ("into the cycle", "c/r1", "z/a", true),
    ] {
        let rule = link(to, from)?;
        assert_eq!(
            cleared(&branch, operator, &[&rule]).await?,
            clears,
            "{name}"
        );
    }
    let text = Some("text:");
    let second = copy(Order::Written, "c/r1", text, "x/s", text)?;
    let clearances = branch.rule_cache().cleared.load(Ordering::Relaxed);
    let before = branch.revision();
    let committed = install(&branch, operator, &[&second]).await;
    assert_eq!(refused_on("c/r1", "second", &committed), second.this());
    assert_eq!(branch.revision(), before, "nothing is written");
    let after = branch.rule_cache().cleared.load(Ordering::Relaxed);
    assert_eq!(after, clearances, "a second type is not cleared");
    let (alice, _) = entities()?;
    assert_eq!(
        read(&branch, operator, "z/d", None).await?,
        vec![row(&alice, "integer:1")],
        "the rules answer"
    );
    Ok(())
}

/// The graph follows a branch: over more commits than it keeps apart, a
/// rule withdrawn and written again, a commit refused, a transaction of
/// several, a pull and a peer's rules. Two branches of one session holding
/// different rules are judged by their own.
async fn following_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    let branch = seeded(&repo, operator, "main").await?;
    let bare = seeded(&repo, operator, "bare").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    for at in 0..40 {
        let rule = link(&format!("d/r{}", at + 1), &format!("d/r{at}"))?;
        assert!(cleared(&branch, operator, &[&rule]).await?, "{at}");
        if at % 10 == 0 {
            refused(&branch, operator, &t, "main").await;
        }
    }
    // The rules of one branch say nothing of another's.
    assert!(cleared(&bare, operator, &[&t]).await?);
    refused(&branch, operator, &t, "main").await;

    // With the cycle broken the rule lands, and one closing it again
    // beside the rule is refused.
    replace(&branch, operator, &[&r], &[]).await?;
    assert!(cleared(&branch, operator, &[&t]).await?);
    let before = branch.revision();
    let committed = install(&branch, operator, &[&r]).await;
    assert_eq!(refused_for("again", &committed), r.this());
    assert_eq!(branch.revision(), before, "nothing is written");

    // A peer's rules, and those a pull brings.
    let planted = seeded(&repo, operator, "planted").await?;
    assert!(cleared(&planted, operator, &[&link("z/a", "x/n")?]).await?);
    plant(&planted, operator, &[&i1, &i2, &r]).await?;
    refused(&planted, operator, &t, "planted").await;
    let pulled = seeded(&repo, operator, "pulled").await?;
    assert!(cleared(&pulled, operator, &[&link("z/a", "x/n")?]).await?);
    pull(&pulled, &planted, operator).await?;
    refused(&pulled, operator, &t, "pulled").await;
    Ok(())
}

/// A premise whose relation is a variable closes no cycle: the program
/// analysis draws no edge for one, so a relation typed twice only through
/// such a premise is on no cycle, whichever rule comes first, and no rule
/// is set aside. No definition says such a rule: it is laid over the read,
/// and the body of one that a branch sets aside counts for nothing. The same
/// rule naming the relation is refused, and laid, or a peer's, set aside.
async fn any_relation_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let any = reading_anything("a/r", Some("integer:"))?;
    let text = copy(Order::Written, "a/r", Some("text:"), "x/s", Some("text:"))?;
    let named = link("a/r", "a/r")?;
    let (alice, _) = entities()?;
    // The `x/n` of 1, the `x/f` of 2.5 as the integer it reads as, and the text.
    let both = ["integer:1", "integer:2", "text:one"].map(|value| row(&alice, value));
    for name in ["any-first", "any-last"] {
        let branch = seeded(&repo, operator, name).await?;
        if name == "any-first" {
            assert_never_held(&branch, operator, &any).await?;
        }
        let cleared = cleared(&branch, operator, &[&text]).await?;
        // A body the branch cannot read may be of any rule, so the graph
        // clears no commit beside one, and the program judges it.
        assert_eq!(cleared, name == "any-last", "{name}");
        if name == "any-last" {
            assert_never_held(&branch, operator, &any).await?;
        }
        assert!(set_aside(&branch, operator).await?.0.is_empty(), "{name}");
        let read = ("a/r", None);
        answers_without(&branch, operator, &[&any], read, &both, &[], name).await?;
        let (laid, aside) = ([&any, &named], [named.this()]);
        answers_without(&branch, operator, &laid, read, &both, &aside, name).await?;
        let before = branch.revision();
        let committed = install(&branch, operator, &[&named]).await;
        assert_eq!(refused_on("a/r", name, &committed), named.this());
        assert_eq!(branch.revision(), before, "{name}: nothing is written");

        let peers = seeded(&repo, operator, &format!("{name}-peer")).await?;
        plant(&peers, operator, &[&any, &text]).await?;
        assert!(set_aside(&peers, operator).await?.0.is_empty(), "{name}");
        plant(&peers, operator, &[&named]).await?;
        let (aside, _) = set_aside(&peers, operator).await?;
        assert_eq!(aside.len(), 1, "{name}: {aside:?}");
    }
    Ok(())
}

/// A premise whose relation is a variable, in a rule laid over the read, reads
/// the facts stored, and none
/// a rule derives, which one naming the relation does read. That is why it
/// is no edge of the program analysis nor of the rule graph
/// (`ProgramAnalysis::names`): if such a read ever answers what rules
/// derive, both need the edge in the same change, for a relation read so
/// may then be on a cycle.
async fn stored_alone_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let bob: Entity = "id:bob".parse()?;
    // `y/d` of whoever is the friend of an entity with an `x/secret`: no
    // fact of theirs holds the value.
    let read = |the: &str, this: &str, value: &str| {
        serde_json::json!({
            "assert": { "with": { "value": field(the, Some("entity:")) } },
            "where": { "this": { "?": { "name": this } }, "value": { "?": { "name": value } } }
        })
    };
    let derived = Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": field("y/d", Some("entity:")) } },
        "when": [read("x/friend", "other", "this"), read("x/secret", "other", "v")]
    }))?;
    // Two rules reading an entity's friend: any relation of it, and `y/d`.
    let of_friend = |to: &str, read_friend: serde_json::Value| {
        Order::Written.rule(serde_json::json!({
            "deduce": { "with": { "v": field(to, Some("entity:")) } },
            "when": [read("x/friend", "this", "friend"), read_friend]
        }))
    };
    let any = of_friend(
        "z/any",
        serde_json::json!({
            "assert": { "the": { "?": { "name": "the" } }, "cardinality": "many" },
            "where": { "of": { "?": { "name": "friend" } }, "is": { "?": { "name": "v" } } }
        }),
    )?;
    let named = of_friend("z/named", read("y/d", "friend", "v"))?;
    let branch = seeded(&repo, operator, "main").await?;
    branch
        .transaction()
        .assert(the!("x/friend").of(alice.clone()).is(bob.clone()))
        .assert(
            the!("x/stored")
                .of(bob.clone())
                .is("id:stored".parse::<Entity>()?),
        )
        .assert(
            the!("x/secret")
                .of(alice.clone())
                .is("id:secret".parse::<Entity>()?),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    install(&branch, operator, &[&derived, &named]).await?;
    let named = answered::<_, Entity>(&branch, operator, "z/named", "entity:").await?;
    assert_eq!(named, vec![(alice.clone(), "id:secret".parse()?)]);
    let any = laying(branch.query(), [&any])
        .select(query("z/any", Some("entity:"), None)?)
        .perform(operator)
        .try_vec()
        .await?;
    assert_eq!(spelled(&any)?, vec![row(&alice, "Entity(id:stored)")]);
    Ok(())
}

/// A concept declaring that a field conforms to another is read through
/// both by the rule reading that concept alone. `a/t` is derived from
/// `a/k`, and `a/k` is declared to conform to a concept of `a/t`, by a rule
/// concluding it or by one apart reading it: `a/k` is derived from no
/// `a/t`, so nothing is on a cycle, and a second type of `a/t` lands,
/// whichever rule comes first. A rule of `a/t` reading that concept itself
/// reads `a/t`, and is refused.
async fn conforming_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let integer = Some("integer:");
    let bound = |field: serde_json::Value, name: &str| {
        serde_json::json!({
            "assert": { "with": { "value": field } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": name } } }
        })
    };
    let friend = |the: &str| {
        serde_json::json!({
            "the": the, "as": "entity:",
            "conforms": { "with": { "value": field("a/t", integer) } }
        })
    };
    let conforming = Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": friend("a/k") } },
        "when": [bound(field("x/friend", Some("entity:")), "v")]
    }))?;
    let reading = Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": field("a/t", integer) } },
        "when": [
            bound(field("a/k", Some("entity:")), "k"),
            bound(field("x/n", integer), "v")
        ]
    }))?;
    let text = copy(Order::Written, "a/t", Some("text:"), "x/s", Some("text:"))?;
    let user = Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": field("z/a", Some("entity:")) } },
        "when": [bound(friend("a/k"), "v")]
    }))?;
    let plain = copy(
        Order::Written,
        "a/k",
        Some("entity:"),
        "x/friend",
        Some("entity:"),
    )?;
    let programs: [(&str, Vec<&DeductiveRule>); 2] = [
        ("head", vec![&conforming, &reading, &text]),
        ("premise", vec![&user, &plain, &reading, &text]),
    ];
    for (name, rules) in programs {
        for first in 0..rules.len() {
            let branch = seeded(&repo, operator, &format!("{name}{first}")).await?;
            for rule in rules.iter().cycle().skip(first).take(rules.len()) {
                assert!(cleared(&branch, operator, &[rule]).await?, "{name}");
            }
            assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
        }
    }
    // Reading the concept from a rule of `a/t` does close it.
    let closing = Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": field("a/t", integer) } },
        "when": [bound(friend("a/k"), "k"), bound(field("x/n", integer), "v")]
    }))?;
    let branch = seeded(&repo, operator, "closing").await?;
    install(&branch, operator, &[&text]).await?;
    let before = branch.revision();
    let committed = install(&branch, operator, &[&closing]).await;
    assert_eq!(refused_on("a/t", "closing", &committed), closing.this());
    assert_eq!(branch.revision(), before, "nothing is written");
    Ok(())
}

/// A commit that loses the race for the head leaves the graph as it was:
/// the rule it would have closed a cycle with does not count. A head reset
/// onto a line holding a cycle is judged by that line's rules.
async fn moving_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    let winner = seeded(&repo, operator, "main").await?;
    install(&winner, operator, &[&i1, &i2]).await?;
    let loser = repo.branch("main").load().perform(operator).await?;
    install(&winner, operator, &[&link("z/a", "x/n")?]).await?;
    let lost = install(&loser, operator, &[&r]).await;
    assert!(
        matches!(
            lost,
            Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
        ),
        "{lost:?}"
    );
    assert!(cleared(&winner, operator, &[&t]).await?, "r did not land");

    let ahead = seeded(&repo, operator, "ahead").await?;
    let behind = repo.branch("behind").open().perform(operator).await?;
    pull(&behind, &ahead, operator).await?;
    install(&ahead, operator, &[&i1, &i2, &r]).await?;
    let head = ahead.revision().expect("a head");
    behind.reset(head).perform(operator).await?;
    refused(&behind, operator, &t, "reset").await;
    Ok(())
}

/// The rules of a layer count while a stack has it: those of a session
/// layer until they are retracted there, and those of a durable layer
/// until its declaration is.
async fn layers_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    let cycle = [&i1, &i2, &r];
    for (name, layer) in [
        ("session", session_layer()),
        ("durable", "memory:notes".parse::<Entity>()?),
    ] {
        let durable = name == "durable";
        let declaration = || LayerDeclaration::new(layer.clone(), LayerType::Branch);
        let branch = seeded(&repo, operator, name).await?;
        if durable {
            let transaction = branch.transaction().assert(declaration());
            transaction.commit().publish().perform(operator).await?;
        }
        let stack = branch.stack().perform(operator).await?;
        let mut transaction = stack.transaction();
        for rule in cycle {
            transaction = transaction.assert(rule.clone().at(layer.clone()));
        }
        transaction.commit().publish().perform(operator).await?;
        let write = async |stack: &Stack, rule: &DeductiveRule| {
            let transaction = stack.transaction().assert(rule.clone());
            let committed = transaction.commit().publish().perform(operator).await;
            committed.map(drop)
        };
        write(&stack, &link("z/a", "x/n")?).await?;
        assert_eq!(refused_for(name, &write(&stack, &t).await), t.this());

        let mut transaction = stack.transaction();
        if durable {
            transaction = transaction.retract(declaration());
        } else {
            for rule in cycle {
                transaction = transaction.retract(rule.clone().at(layer.clone()));
            }
        }
        transaction.commit().publish().perform(operator).await?;
        let stack = match durable {
            true => stack.primary().stack().perform(operator).await?,
            false => stack,
        };
        let cache = stack.primary().rule_cache();
        let before = cache.cleared.load(Ordering::Relaxed);
        write(&stack, &t).await?;
        assert!(cache.cleared.load(Ordering::Relaxed) > before, "{name}");
    }
    Ok(())
}

/// A peer's body that reads as no rule here, under a relation a written
/// rule reads: what it leads to is not known, so the program is looked at.
/// It refuses nothing, and a typed recursion is refused beside it. A
/// commit that does not reach it is cleared as without it.
async fn unread_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    let branch = seeded(&repo, operator, "main").await?;
    assert!(cleared(&branch, operator, &[&link("z/a", "x/n")?]).await?);
    let mut changes = Changes::new();
    for (the, is) in [
        ("source", Value::Bytes(b"no rule".to_vec())),
        ("derives", Value::Entity("on:x/n".parse()?)),
    ] {
        changes.record(
            format!("dialog.rule/{the}").parse()?,
            "rule:unread".parse::<Entity>()?,
            is,
            dialog_corpus::Cardinality::Many,
        );
    }
    arrive(&branch, operator, changes).await?;
    assert!(cleared(&branch, operator, &[&link("z/c", "z/d")?]).await?);
    assert!(!cleared(&branch, operator, &[&link("z/b", "x/n")?]).await?);
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    refused(&branch, operator, &t, "main").await;
    Ok(())
}

/// Bytes that are no rule, stored by a peer under the entity of a rule held,
/// leave the graph what it is without them: a commit apart from the rule is
/// cleared, and one closing a cycle through it is refused. Withdrawing the
/// rule leaves the bytes, and the cycle is open; written again over them,
/// the rule is refused for closing it.
async fn beside_scenario<S: PeerSpace>(operator: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    for (name, bytes) in [("before", vec![0u8]), ("after", vec![0xff])] {
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, &[&i1, &i2, &r]).await?;
        let mut changes = Changes::new();
        changes.associate(
            source_attr(),
            r.this(),
            Value::Bytes(bytes),
            dialog_corpus::Cardinality::Many,
        );
        arrive(&branch, operator, changes).await?;
        for (to, from) in [("z/a", "y/w"), ("z/b", "z/a")] {
            let rule = link(to, from)?;
            assert!(cleared(&branch, operator, &[&rule]).await?, "{name}: {to}");
        }
        refused(&branch, operator, &t, name).await;

        replace(&branch, operator, &[&r], &[]).await?;
        install(&branch, operator, &[&t]).await?;
        let before = branch.revision();
        let committed = install(&branch, operator, &[&r]).await;
        assert_eq!(refused_for(name, &committed), r.this(), "{name}");
        assert_eq!(branch.revision(), before, "{name}: nothing is written");
        replace(&branch, operator, &[&t], &[&r]).await?;
        refused(&branch, operator, &t, name).await;
    }
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_clears_a_commit_on_no_cycle_by_the_graph_alone() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                clearing_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_keeps_the_graph_of_the_rules_a_branch_holds() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                following_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_closes_no_cycle_through_a_read_of_any_relation() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                any_relation_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reads_stored_facts_alone_by_a_variable_relation() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                stored_alone_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_closes_a_cycle_through_a_conforming_field_its_reader_alone_reads()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                conforming_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_judges_by_the_head_after_a_lost_race_and_a_reset() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                moving_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_counts_the_rules_of_a_layer_while_a_stack_has_it() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                layers_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_judges_by_a_rule_whatever_stands_beside_it() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                beside_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_looks_at_the_program_beside_a_body_it_cannot_read() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                unread_scenario(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser a
// branch is kept in IndexedDB and OPFS, and the web run of the `volatile`
// cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
