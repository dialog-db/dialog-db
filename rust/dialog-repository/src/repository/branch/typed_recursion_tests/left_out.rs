//! What a rule that is held and answers nothing counts for.
//!
//! One that reads leave out of a cycle typed twice counts for nothing: a
//! commit is judged beside the rules that answer, so a peer's rule left
//! out stops no sound commit. One that waits for a relation, and one left
//! out for a cycle through an absence test, count: which rule is left out
//! of the latter depends on when each was installed, and whether rules
//! are accepted does not. A commit refused for such a rule names it, and
//! lands once it is retracted.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;

use super::caused::{refused_for, refused_on, replace};
use super::*;

/// The rules a refusal says it is for though they answer nothing.
fn beside(committed: &Result<(), CommitError>) -> &[Entity] {
    match committed {
        Err(CommitError::InvalidRule {
            reason: RuleError::TypedRecursion { beside, .. },
            ..
        }) => beside,
        other => panic!("refused for a typed recursion: {other:?}"),
    }
}

/// A peer's rule `x/v` from `x/v`, beside the author's `x/v` as text, as
/// an integer and as a float. Arriving after two of the types it is left
/// out, and the third is accepted; after all three, or after the third
/// came from a peer too, the same rules answer. Arriving before the second
/// type it answers, closing a cycle, and each other type is refused.
async fn arriving_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, t, .. } = Program::new(order)?;
    let float = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
    let closing = copy(order, "x/v", None, "x/v", None)?;
    let every = vec![
        row(&alice, "float:2.5"),
        row(&alice, "integer:1"),
        row(&alice, "text:one"),
    ];
    for at in 0..=3 {
        let name = format!("after-{at}");
        let branch = seeded(&repo, operator, &name).await?;
        for (written, rule) in [&t, &i1, &float].into_iter().enumerate() {
            if written == at {
                plant(&branch, operator, &[&closing]).await?;
            }
            let head = branch.revision();
            let committed = install(&branch, operator, &[rule]).await;
            if at < 2 && written > 0 {
                assert_eq!(refused_for(&name, &committed), rule.this(), "{name}");
                assert!(beside(&committed).is_empty(), "{name}: {committed:?}");
                assert_eq!(branch.revision(), head, "{name}: nothing is written");
            } else {
                committed?;
            }
        }
        if at == 3 {
            plant(&branch, operator, &[&closing]).await?;
        }
        let (aside, _) = set_aside(&branch, operator).await?;
        let answers = read(&branch, operator, "x/v", None).await?;
        match at < 2 {
            true => {
                assert!(aside.is_empty(), "{name}: {aside:?}");
                assert_eq!(answers, vec![row(&alice, "text:one")], "{name}");
            }
            false => {
                assert_eq!(aside, vec![closing.this()], "{name}");
                assert_eq!(answers, every, "{name}");
            }
        }
    }
    let branch = seeded(&repo, operator, "peer").await?;
    install(&branch, operator, &[&t]).await?;
    install(&branch, operator, &[&i1]).await?;
    plant(&branch, operator, &[&closing]).await?;
    plant(&branch, operator, &[&float]).await?;
    let (aside, _) = set_aside(&branch, operator).await?;
    assert_eq!(aside, vec![closing.this()], "as the commit left it");
    assert_eq!(read(&branch, operator, "x/v", None).await?, every);
    Ok(())
}

/// A peer's rule of two heads that type its own cycle twice, an integer and
/// text: the head taken second is left out and the other answers. The one
/// left out counts for nothing, so a rule of integers beside it is accepted.
/// A float is a second type beside the head that answers, and is refused.
async fn alone_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let itself = both_in(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    plant(&branch, operator, &[&itself]).await?;
    assert_eq!(set_aside(&branch, operator).await?.0, vec![itself.this()]);
    let integer = copy(order, "x/v", Some("integer:"), "x/n", Some("integer:"))?;
    install(&branch, operator, &[&integer]).await?;
    assert_eq!(set_aside(&branch, operator).await?.0, vec![itself.this()]);
    let answers = read(&branch, operator, "x/v", None).await?;
    assert_eq!(answers, vec![row(&alice, "integer:1")]);
    let head = branch.revision();
    let float = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
    let committed = install(&branch, operator, &[&float]).await;
    assert_eq!(refused_for("a float", &committed), float.this());
    assert_eq!(branch.revision(), head, "nothing is written");
    Ok(())
}

/// A cycle of integers, a rule of text that waits for a relation, and one
/// that is no part of it waiting for the same: the commit deriving the
/// relation is refused, names the one of text alone, and lands once that
/// is retracted, in a commit of its own or in the same.
async fn waiting_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, .. } = Program::new(order)?;
    let waiting = waiting_copy(order, "x/v", "x/s")?;
    let apart = waiting_copy(order, "z/b", "x/m")?;
    let deriving = needed()?.0;
    for (name, together) in [("apart", false), ("together", true)] {
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, &[&i1, &i2, &r]).await?;
        plant(&branch, operator, &[&waiting, &apart]).await?;
        let head = branch.revision();
        let committed = install(&branch, operator, &[&deriving]).await;
        assert_eq!(refused_for(name, &committed), deriving.this(), "{name}");
        assert_eq!(beside(&committed), &[waiting.this()], "{name}");
        let said = format!("{:?}", committed.map_err(|error| error.to_string()));
        assert!(said.contains(&waiting.this().to_string()), "{name}: {said}");
        assert_eq!(branch.revision(), head, "{name}: nothing is written");
        if together {
            replace(&branch, operator, &[&waiting], &[&deriving]).await?;
        } else {
            replace(&branch, operator, &[&waiting], &[]).await?;
            install(&branch, operator, &[&deriving]).await?;
        }
        assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
        let integer = vec![row(&alice, "integer:1")];
        assert_eq!(read(&branch, operator, "x/v", None).await?, integer);
        let apart = vec![row(&alice, "text:m")];
        assert_eq!(read(&branch, operator, "z/b", None).await?, apart);
    }
    Ok(())
}

/// A peer's rule closing a cycle through an absence test is left out for
/// it, and still counts: a second type beside it is refused, names it, and
/// lands once it is retracted.
async fn absent_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, t, .. } = Program::new(order)?;
    let back = copy(order, "y/u", None, "x/v", None)?;
    let closing = order.rule(serde_json::json!({
        "deduce": { "with": { "v": field("x/v", None) } },
        "when": [{
            "assert": { "with": { "value": field("x/v", None) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }],
        "unless": [{
            "assert": { "with": { "value": field("y/u", None) } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": {} } }
        }]
    }))?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&t, &back]).await?;
    plant(&branch, operator, &[&closing]).await?;
    let (_, errors) = set_aside(&branch, operator).await?;
    assert!(
        matches!(
            errors.as_slice(),
            [(rule, error)] if *rule == closing.this() && error.starts_with("cycle: ")
        ),
        "{errors:?}"
    );
    let head = branch.revision();
    let committed = install(&branch, operator, &[&i1]).await;
    assert_eq!(refused_for("absent", &committed), i1.this());
    assert_eq!(beside(&committed), &[closing.this()]);
    assert_eq!(branch.revision(), head, "nothing is written");
    replace(&branch, operator, &[&closing], &[]).await?;
    install(&branch, operator, &[&i1]).await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    assert_eq!(
        read(&branch, operator, "x/v", None).await?,
        vec![row(&alice, "integer:1"), row(&alice, "text:one")]
    );
    Ok(())
}

/// `x/v` and `z/b`, both text, from `from`.
fn two_heads(order: Order, from: &str) -> Result<DeductiveRule> {
    let text = Some("text:");
    order.rule(serde_json::json!({
        "deduce": [
            {
                "attribute": field("x/v", text),
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "v" } }
            },
            {
                "attribute": field("z/b", text),
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "v" } }
            }
        ],
        "when": [{
            "assert": { "with": { "value": field(from, text) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }]
    }))
}

/// Of rules written in one revision, the one left out is the later by the
/// identity it is stored under, also where that is another than its head's:
/// a rule that needs a relation, and one with two heads.
async fn stored_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let itself = copy(order, "x/v", Some("integer:"), "x/v", Some("integer:"))?;
    let deriving = needed()?.0;
    let mut later = [0; 2];
    for at in 0..12 {
        let from = format!("x/q{at}");
        let rules = [waiting_copy(order, "x/v", &from)?, two_heads(order, &from)?];
        for (kind, rule) in rules.iter().enumerate() {
            let branch = seeded(&repo, operator, &format!("{kind}-{at}")).await?;
            install(&branch, operator, &[&deriving]).await?;
            plant(&branch, operator, &[rule, &itself]).await?;
            let last = rule.this().max(itself.this());
            later[kind] += usize::from(last == rule.this());
            let (aside, errors) = set_aside(&branch, operator).await?;
            assert_eq!(aside, vec![last], "{kind}-{at}: {errors:?}");
        }
    }
    assert!(later.iter().all(|of| (1..12).contains(of)), "{later:?}");
    Ok(())
}

/// A rule of two heads, one of which reads would leave out: refused, as
/// half of it would not answer. From a peer the other half answers.
async fn halved_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, .. } = Program::new(order)?;
    let halved = two_heads(order, "x/s")?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    let head = branch.revision();
    let committed = install(&branch, operator, &[&halved]).await;
    assert_eq!(refused_for("halved", &committed), halved.this());
    assert_eq!(branch.revision(), head, "nothing is written");
    plant(&branch, operator, &[&halved]).await?;
    assert_eq!(set_aside(&branch, operator).await?.0, vec![halved.this()]);
    for (the, answer) in [("x/v", "integer:1"), ("z/b", "text:one")] {
        let answers = read(&branch, operator, the, None).await?;
        assert_eq!(answers, vec![row(&alice, answer)], "{the}");
    }
    Ok(())
}

/// A rule laid over a query and over a subscription, `x/v` an integer, that
/// answers until a peer's rule arrives beside which it types a cycle twice:
/// the rule closing the cycle, or the one giving it another type. The next
/// poll and a new select answer from the rules held, and report the laid
/// rule: it counts as installed last, and an application laying a rule can
/// do nothing about what a peer writes.
async fn standing_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, t, .. } = Program::new(order)?;
    let closing = copy(order, "x/v", None, "x/v", None)?;
    let (integer, text) = (row(&alice, "integer:1"), row(&alice, "text:one"));
    for (name, held, arriving, first) in [
        ("closing", &t, &closing, vec![integer.clone(), text.clone()]),
        ("typing", &closing, &t, vec![integer.clone()]),
    ] {
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, &[held]).await?;
        let other = repo
            .branch(format!("{name}-peer"))
            .open()
            .perform(operator)
            .await?;
        plant(&other, operator, &[arriving]).await?;
        let mut subscription = branch.subscribe(query("x/v", None, None)?).with(i1.clone());
        subscription.poll(operator).await?;
        assert_eq!(spelled(subscription.results())?, first, "{name}");
        pull(&branch, &other, operator).await?;
        subscription.poll(operator).await?;
        let left = from_ref(&text);
        assert_eq!(spelled(subscription.results())?, left, "{name}: the poll");
        answers_without(
            &branch,
            operator,
            &[&i1],
            ("x/v", None),
            left,
            &[i1.this()],
            name,
        )
        .await?;
        // Without it nothing is set aside, and a commit of it is refused.
        assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
        let head = branch.revision();
        let committed = install(&branch, operator, &[&i1]).await;
        assert_eq!(refused_for(name, &committed), i1.this(), "{name}");
        assert_eq!(branch.revision(), head, "{name}: nothing is written");
    }
    Ok(())
}

/// Rules laid over a query that type a cycle twice by themselves: one by its
/// own text, and three together. The one installed last is left out and
/// reported, and the rest answer: one laid that the branch holds already
/// keeps its place, so the last is one it does not hold, where there is one. They fail no query: one
/// that reaches them only through a rule a peer wrote answered before that
/// rule arrived, and answers after, a rule laid that needs what it does not
/// read among them.
async fn by_itself_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, t, .. } = Program::new(order)?;
    let closing = copy(order, "x/v", None, "x/v", None)?;
    let both = both_in(order)?;
    let three = [&i1, &t, &closing];
    // Of rules installed together the identity says which is the later.
    let last_over = |base: &[&DeductiveRule]| {
        let held = |rule: &DeductiveRule| base.iter().any(|held| held.this() == rule.this());
        let laid = three.iter().filter(|rule| !held(rule));
        let last = laid.map(|rule| rule.this()).max();
        last.or_else(|| three.iter().map(|rule| rule.this()).max())
            .ok_or_else(|| anyhow::anyhow!("no rule"))
    };
    let bases: [(&str, &[&DeductiveRule]); 4] = [
        ("nothing", &[]),
        ("text", &[&t]),
        ("closing", &[&closing]),
        ("faulty", &three),
    ];
    for (name, base) in bases {
        let branch = seeded(&repo, operator, name).await?;
        plant(&branch, operator, base).await?;
        let held = read(&branch, operator, "x/v", None).await?;
        let (mut aside, _) = set_aside(&branch, operator).await?;
        aside.push(both.this());
        let read = ("x/v", None);
        answers_without(&branch, operator, &[&both], read, &held, &aside, name).await?;
        let last = [last_over(base)?];
        let kept: Vec<String> = [(&i1, "integer:1"), (&t, "text:one")]
            .into_iter()
            .filter(|(rule, _)| rule.this() != last[0])
            .map(|(_, value)| row(&alice, value))
            .collect();
        answers_without(&branch, operator, &three, read, &kept, &last, name).await?;
    }
    let last = last_over(&[])?;
    let branch = seeded(&repo, operator, "reached").await?;
    let other = repo.branch("reaching").open().perform(operator).await?;
    let reaching = copy(order, "z/o", None, "x/v", None)?;
    plant(&other, operator, &[&reaching]).await?;
    let unread = copy(order, "x/v", None, "x/f", None)?
        .laid()
        .needing(vec![needed()?.1])?;
    let laid = [&i1, &t, &closing, &unread];
    let mut subscription = branch.subscribe(query("z/o", None, None)?);
    for rule in laid {
        subscription = subscription.with(rule.clone());
    }
    subscription.poll(operator).await?;
    assert_eq!(spelled(subscription.results())?, Vec::<String>::new());
    pull(&branch, &other, operator).await?;
    subscription.poll(operator).await?;
    // As where a commit wrote the rules kept, and no other.
    let oracle = seeded(&repo, operator, "oracle").await?;
    let mut left: Vec<&DeductiveRule> = vec![&reaching];
    left.extend(three.into_iter().filter(|rule| rule.this() != last));
    install(&oracle, operator, &left).await?;
    let kept = read(&oracle, operator, "z/o", None).await?;
    assert!(!kept.is_empty(), "it answers through the peer's rule");
    assert_eq!(spelled(subscription.results())?, kept, "the poll");
    answers_without(
        &branch,
        operator,
        &laid,
        ("z/o", None),
        &kept,
        &[last],
        "reached",
    )
    .await?;
    // The one that needs what it does not read is reported for that,
    // beside the answer and to a query asking for errors.
    let layer = laid
        .iter()
        .fold(branch.query(), |layer, rule| layer.with(*rule));
    let answer = layer.select(query("z/o", None, None)?).perform(operator);
    let report = answer.report();
    answer.try_vec().await?;
    let needing: Vec<Entity> = report
        .entries()
        .into_iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped {
                rule,
                reason: RuleError::NeedsUnread { .. },
                ..
            } => Some(rule),
            _ => None,
        })
        .collect();
    assert_eq!(needing, [unread.this()], "beside the answer");
    let errors = layer
        .select(query("dialog.rule/error", Some("text:"), None)?)
        .perform(operator)
        .try_vec()
        .await?;
    let row = format!("{} text:needs-unread", unread.this());
    let said = spelled(&errors)?;
    let said: Vec<_> = said.iter().filter(|said| said.starts_with(&row)).collect();
    assert_eq!(said.len(), 1, "to a query: {errors:?}");
    Ok(())
}

/// A held rule that answers is not named as one to retract, though the
/// commit is the first to derive what it reads: it waits for nothing, and
/// what it answers is told apart from what it is reached through.
async fn answering_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let integer = Some("integer:");
    let typed = copy(order, "y/w", None, "x/f", Some("float:"))?;
    let untyped = copy(order, "y/w", None, "x/f", None)?;
    let float = copy(order, "x/f", Some("float:"), "x/g", Some("float:"))?;
    let saved = copy(order, "x/f", integer, "y/w", integer)?;
    for (name, held, reading) in [
        ("typed", &[&typed, &float][..], &typed),
        ("untyped", &[&untyped, &float][..], &untyped),
    ] {
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, held).await?;
        let answers = vec![row(&alice, "float:2.5")];
        assert_eq!(
            read(&branch, operator, "y/w", None).await?,
            answers,
            "{name}"
        );
        let head = branch.revision();
        let committed = install(&branch, operator, &[&saved]).await;
        assert_eq!(refused_on("x/f", name, &committed), saved.this(), "{name}");
        assert_eq!(
            beside(&committed),
            &[] as &[Entity],
            "{name}: {}",
            reading.this()
        );
        assert_eq!(branch.revision(), head, "{name}: nothing is written");
    }
    // Without the rule that concludes `x/f` a float, its one type is the
    // integer of the rule saved. That one reads 2.5 as 2, which is not handed
    // on: what `y/w` copies is the value `x/f` holds, the 2.5 stored.
    let branch = seeded(&repo, operator, "read").await?;
    install(&branch, operator, &[&typed]).await?;
    install(&branch, operator, &[&saved]).await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    for (the, rows) in [
        ("y/w", vec!["float:2.5"]),
        ("x/f", vec!["float:2.5", "integer:2"]),
    ] {
        let rows: Vec<_> = rows.into_iter().map(|value| row(&alice, value)).collect();
        assert_eq!(read(&branch, operator, the, None).await?, rows, "{the}");
    }
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr, {
        $($name:ident => $scenario:ident),* $(,)?
    }) => {
        mod $provider {
            use super::*;

            $(
                #[dialog_common::test]
                async fn $name() -> Result<()> {
                    let $root = $make;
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
    it_counts_a_peers_rule_left_out_for_nothing => arriving_scenario,
    it_leaves_out_the_head_that_types_its_own_cycle_twice => alone_scenario,
    it_names_the_waiting_rule_a_commit_is_refused_for => waiting_scenario,
    it_names_the_rule_left_out_for_an_absence_a_commit_is_refused_for => absent_scenario,
    it_orders_the_rules_of_one_revision_by_the_identity_stored => stored_scenario,
    it_refuses_a_rule_half_of_which_reads_would_leave_out => halved_scenario,
    it_answers_without_a_laid_rule_once_a_peers_rule_clashes_with_it => standing_scenario,
    it_leaves_out_one_of_laid_rules_typing_a_cycle_twice_by_themselves => by_itself_scenario,
    it_names_no_rule_that_answers_beside_a_refusal => answering_scenario,
});
