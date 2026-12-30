//! What a commit, and a rule laid over a read, answers for: a relation a
//! cycle of rules types twice where they gave the cycle a type it did not
//! have, and nothing that was there already.
//!
//! A cycle typed twice that a peer or an older release left stops no
//! commit, upgrade, migration, query or subscription: a rule of it is set
//! aside and reported. One a commit does cause is refused by every way
//! the rule reads the cycle, judged by the rules in force once the
//! commit's own retractions are applied, and whichever order the rules
//! were written in.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use dialog_query::AttributeStatement;

use super::super::rule_layer_tests::rule_facts;
use super::*;
use crate::session_layer;

/// `y/w` of the `x/friend` of an entity whose friend has an integer
/// `x/v`: the cycle's relation read through a field conforming to a
/// concept, `nested` deep.
fn through_a_friend(order: Order, nested: bool) -> Result<DeductiveRule> {
    let numbered = serde_json::json!({ "with": { "v": { "the": "x/v", "as": "integer:" } } });
    let friend = |target: serde_json::Value| {
        serde_json::json!({ "with": {
            "friend": { "the": "x/friend", "as": "entity:", "conforms": target }
        } })
    };
    let read = match nested {
        false => friend(numbered),
        true => friend(friend(numbered)),
    };
    order.rule(serde_json::json!({
        "deduce": { "with": { "w": { "the": "y/w" } } },
        "when": [{
            "assert": read,
            "where": { "this": { "?": { "name": "this" } }, "friend": { "?": { "name": "w" } } }
        }]
    }))
}

/// `rules` committed on a fresh branch over `base`, which arrived from a
/// peer, retracting `retracted`: the commit's own answer, and the branch.
pub(super) async fn committed_over<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    base: &[&DeductiveRule],
    retracted: &[&DeductiveRule],
    rules: &[&DeductiveRule],
) -> Result<(Branch, Result<(), CommitError>)> {
    let branch = seeded(repo, operator, name).await?;
    plant(&branch, operator, base).await?;
    let committed = replace(&branch, operator, retracted, rules).await;
    Ok((branch, committed))
}

/// Retract `retracted` and assert `rules` in one commit.
pub(super) async fn replace<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    retracted: &[&DeductiveRule],
    rules: &[&DeductiveRule],
) -> Result<(), CommitError> {
    let mut transaction = branch.transaction();
    for rule in retracted {
        transaction = transaction.retract((*rule).clone());
    }
    for rule in rules {
        transaction = transaction.assert((*rule).clone());
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// Assert `committed` is refused for a typed recursion on `x/v`, and name
/// the rule it is refused for.
pub(super) fn refused_for(name: &str, committed: &Result<(), CommitError>) -> Entity {
    refused_on("x/v", name, committed)
}

/// Assert `committed` is refused for a typed recursion on `relation`, and
/// name the rule it is refused for.
pub(super) fn refused_on(
    relation: &str,
    name: &str,
    committed: &Result<(), CommitError>,
) -> Entity {
    let on = on(relation).expect("an entity");
    match committed {
        Err(CommitError::InvalidRule {
            rule,
            reason: RuleError::TypedRecursion {
                relation: typed, ..
            },
        }) if *typed == on => rule.clone(),
        other => panic!("{name}: refused for a typed recursion on {relation}: {other:?}"),
    }
}

/// A peer's cycle typing `x/v` twice, a rule of it set aside, and a local
/// rule `z/a` that only reads `x/v`: the commit is accepted whether the
/// peers' rules arrived before it or after, `z/a` answers, and what is
/// set aside is what was.
async fn reading_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let all = [&i1, &i2, &r, &t];
    let reading = copy(order, "z/a", None, "x/v", Some("integer:"))?;
    let replicas = arrived(&repo, operator, &[&i1, &i2, &r], &[&t]).await?;
    let mut answers = Vec::new();
    for (name, replica) in &replicas {
        let before = set_aside(replica, operator).await?;
        install(replica, operator, &[&reading]).await?;
        assert_eq!(set_aside(replica, operator).await?, before, "{name}");
        quarantined(&repo, operator, name, replica, &all).await?;
        answers.push(read(replica, operator, "z/a", None).await?);
    }
    // The same commit, before the peers' rules arrive.
    let late = seeded(&repo, operator, "late").await?;
    install(&late, operator, &[&reading]).await?;
    for from in ["first", "second"] {
        let from = repo.branch(from).open().perform(operator).await?;
        pull(&late, &from, operator).await?;
    }
    assert_eq!(
        set_aside(&late, operator).await?,
        set_aside(&replicas[0].1, operator).await?
    );
    answers.push(read(&late, operator, "z/a", None).await?);
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[0], answers[2]);
    assert_eq!(
        answers[0],
        read(&late, operator, "x/v", Some("integer:")).await?,
        "z/a answers what x/v does"
    );
    Ok(())
}

/// Over a peer's cycle typing `x/v` as an integer and as text, a commit
/// adding one more rule of either type is accepted, whichever rule has
/// the least identity, where the rule that closed the cycle is the one left
/// out: the cycle has both types without it. One adding a
/// third type is refused, and names the rule adding it, where the rules
/// that answer are a cycle, and accepted where the rule that closed it is
/// the one left out.
async fn widening_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let base = [&i1, &i2, &r, &t];
    for as_ in ["integer:", "text:"] {
        // Of the rules of the type, one with the least identity of all
        // and one without.
        for least in [true, false] {
            let more = (0..1000)
                .map(|at| {
                    let from = format!("x/q{at}");
                    copy(order, "x/v", Some(as_), &from, Some(as_))
                })
                .find(|more| {
                    more.as_ref().map_or(true, |more| {
                        base.iter().all(|rule| more.this() < rule.this()) == least
                    })
                })
                .ok_or_else(|| anyhow::anyhow!("no rule of {as_} with least {least}"))??;
            let name = format!("{}-{least}", as_.replace(':', ""));
            // The rule that closes the cycle came last, so it is the one
            // set aside, whatever the rules are named.
            let branch = seeded(&repo, operator, &name).await?;
            plant(&branch, operator, &[&i1, &i2, &t]).await?;
            plant(&branch, operator, &[&r]).await?;
            install(&branch, operator, &[&more]).await?;
            let every = [&i1, &i2, &r, &t, &more];
            quarantined(&repo, operator, &name, &branch, &every).await?;
        }
    }
    let float = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
    let branch = seeded(&repo, operator, "open").await?;
    plant(&branch, operator, &[&i1, &i2, &t]).await?;
    plant(&branch, operator, &[&r]).await?;
    install(&branch, operator, &[&float]).await?;
    assert_eq!(set_aside(&branch, operator).await?.0, vec![r.this()]);
    let branch = seeded(&repo, operator, "float").await?;
    plant(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&t]).await?;
    let committed = install(&branch, operator, &[&float]).await;
    assert_eq!(refused_for("float", &committed), float.this());
    let Err(CommitError::InvalidRule {
        reason: RuleError::TypedRecursion {
            expected, found, ..
        },
        ..
    }) = &committed
    else {
        unreachable!("refused above");
    };
    assert!(
        [expected, found].contains(&&Type::Float),
        "the type added is named: {committed:?}"
    );
    let (held, _) = set_aside(&branch, operator).await?;
    assert!(!held.contains(&float.this()), "nothing is written");
    Ok(())
}

/// A cycle closed through a field conforming to a concept, one deep and
/// two: `x/v` an integer from `y/w`, `y/w` through a friend's integer
/// `x/v`, and `x/v` as text from `x/s`. In every order the three are
/// committed in, the last is refused and nothing of it written, as is one
/// commit of the three; from a peer, a rule is set aside.
async fn conforming_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i2, t, .. } = Program::new(order)?;
    for nested in [false, true] {
        let friend = through_a_friend(order, nested)?;
        let rules = [&i2, &t, &friend];
        for [a, b, c] in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let name = format!("friend-{nested}-{a}{b}{c}");
            let branch = seeded(&repo, operator, &name).await?;
            install(&branch, operator, &[rules[a]]).await?;
            install(&branch, operator, &[rules[b]]).await?;
            let before = branch.revision();
            let committed = install(&branch, operator, &[rules[c]]).await;
            assert_eq!(refused_for(&name, &committed), rules[c].this());
            assert_eq!(branch.revision(), before, "{name}: nothing is written");
            assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
        }
        refused(
            &repo,
            operator,
            &format!("friend-{nested}-once"),
            &[],
            &rules,
            None,
            [Type::SignedInt, Type::String],
        )
        .await?;
        let name = format!("friend-{nested}-peer");
        let branch = seeded(&repo, operator, &name).await?;
        plant(&branch, operator, &rules).await?;
        quarantined(&repo, operator, &name, &branch, &rules).await?;
    }
    Ok(())
}

/// One commit retracts the rules of an integer cycle and writes the same
/// cycle typed as text: it is judged by the rules left, accepted, sets
/// nothing aside and answers as text. A commit retracting too little of
/// the cycle, or a rule it also writes, is refused.
async fn replacing_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let t2 = copy(order, "x/v", Some("text:"), "y/w", None)?;
    let integers = [&i1, &i2, &r];
    let texts = [&t, &t2, &r2];
    let (branch, committed) =
        committed_over(&repo, operator, "whole", &integers, &integers, &texts).await?;
    committed?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    for the in ["x/v", "y/w"] {
        assert_eq!(
            read(&branch, operator, the, None).await?,
            vec![row(&alice, "text:one")],
            "{the}"
        );
    }
    // The integer rules left still type the cycle.
    let (branch, committed) =
        committed_over(&repo, operator, "part", &integers, &[&i1], &[&t]).await?;
    assert_eq!(refused_for("part", &committed), t.this());
    assert_eq!(
        read(&branch, operator, "x/v", None).await?,
        vec![row(&alice, "integer:1")],
        "part: nothing is written, the retraction neither"
    );
    // Retracted and asserted again, a rule stands.
    let (_, committed) = committed_over(
        &repo,
        operator,
        "again",
        &integers,
        &integers,
        &[&i1, &i2, &r, &t],
    )
    .await?;
    refused_for("again", &committed);
    // A commit that retracts the peer's rule a cycle is typed twice by
    // leaves a cycle of one type.
    let broken = [&i1, &i2, &r, &t];
    let (branch, committed) = committed_over(&repo, operator, "mend", &broken, &[&t], &[]).await?;
    committed?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    Ok(())
}

/// The rules of a session layer, retracted there and replaced in one
/// commit: judged without them, as those of the primary are.
async fn replacing_in_a_layer_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let t2 = copy(order, "x/v", Some("text:"), "y/w", None)?;
    let branch = seeded(&repo, operator, "main").await?;
    let stack = branch.stack().perform(operator).await?;
    let mut transaction = stack.transaction();
    for rule in [&i1, &i2, &r] {
        transaction = transaction.assert(rule.clone().at(session_layer()));
    }
    transaction.commit().publish().perform(operator).await?;
    let one = stack
        .transaction()
        .assert(t.clone().at(session_layer()))
        .commit()
        .publish()
        .perform(operator)
        .await
        .map(drop);
    assert_eq!(refused_for("in the layer", &one), t.this());
    let one = stack
        .transaction()
        .assert(t.clone())
        .commit()
        .publish()
        .perform(operator)
        .await
        .map(drop);
    assert_eq!(refused_for("in the primary", &one), t.this());
    let mut transaction = stack.transaction();
    for rule in [&i1, &i2, &r] {
        transaction = transaction.retract(rule.clone().at(session_layer()));
    }
    for rule in [&t, &t2, &r2] {
        transaction = transaction.assert(rule.clone().at(session_layer()));
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(())
}

/// A subscription that lays `x/v` an integer from `x/q` over an integer
/// cycle, and a peer's text rule of `x/v` that arrives while it stands:
/// the laid rule types nothing anew, so the next poll answers, as a
/// select laying it does, with a rule set aside. A laid rule of another
/// type than the cycle's is left out, before the peer's rule arrives and,
/// where that one is left out, after.
async fn laid_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    branch
        .transaction()
        .assert(the!("x/q").of(alice.clone()).is(7i64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    let other = repo.branch("other").open().perform(operator).await?;
    plant(&other, operator, &[&t]).await?;
    let laid = copy(order, "x/v", Some("integer:"), "x/q", Some("integer:"))?;
    let mut subscriptions = Vec::new();
    for as_ in [Some("integer:"), None] {
        let mut subscription = branch
            .subscribe(query("x/v", as_, None)?)
            .with(laid.clone());
        subscription.poll(operator).await?;
        assert_eq!(
            spelled(subscription.results())?,
            vec![row(&alice, "integer:1"), row(&alice, "integer:7")]
        );
        subscriptions.push((as_, subscription));
    }
    let float = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
    // Of another type than the cycle's it is left out, the rest answering.
    let both = vec![row(&alice, "integer:1"), row(&alice, "integer:7")];
    let laying = [&laid, &float];
    let read = ("x/v", None);
    answers_without(
        &branch,
        operator,
        &laying,
        read,
        &both,
        &[float.this()],
        "before",
    )
    .await?;
    pull(&branch, &other, operator).await?;
    for (as_, subscription) in &mut subscriptions {
        subscription.poll(operator).await?;
        let selected = branch
            .query()
            .with(&laid)
            .select(query("x/v", *as_, None)?)
            .perform(operator)
            .try_vec()
            .await?;
        assert_eq!(
            spelled(subscription.results())?,
            spelled(&selected)?,
            "{as_:?}: the poll answers what a select does"
        );
    }
    // Beside a cycle that answers it is left out still. Where a rule that
    // closes the cycle is the one left out, there is none that answers.
    let (mut aside, _) = set_aside(&branch, operator).await?;
    let mut answers = both;
    if aside == vec![t.this()] {
        aside.push(float.this());
    } else {
        answers.extend([row(&alice, "float:2.5"), row(&alice, "text:one")]);
        answers.sort();
    }
    answers_without(&branch, operator, &laying, read, &answers, &aside, "after").await?;
    Ok(())
}

/// The facts an earlier release stored `rules` as, each under an entity
/// that is not its identity now, landed on `branch` as a peer's data.
async fn stored_earlier<S: PeerSpace>(
    repo: &crate::Repository,
    branch: &Branch,
    operator: &Peer<S, Session>,
    scratch: &str,
    rules: &[&DeductiveRule],
) -> Result<()> {
    let scratch = repo.branch(scratch).open().perform(operator).await?;
    plant(&scratch, operator, rules).await?;
    let mut changes = Changes::new();
    for rule in rules {
        let before = Entity::new()?;
        for fact in rule_facts(&scratch, operator, &rule.this()).await? {
            AttributeStatement {
                the: dialog_query::Relation::from(fact.the),
                of: before.clone(),
                is: fact.is,
                cardinality: Some(dialog_query::Cardinality::Many),
            }
            .assert(&mut changes);
        }
    }
    arrive(branch, operator, changes).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A replica holding, as an earlier release stored them, an integer
/// cycle, a text rule of its relation and an unrelated rule: the upgrade
/// and the migration each complete and move every rule, a rule of the
/// cycle is set aside and reported, and the unrelated rule answers. The
/// upgrade run again commits nothing.
async fn upgrading_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let all = [&i1, &i2, &r, &t];
    let unrelated = copy(order, "z/m", None, "x/m", Some("text:"))?;
    for name in ["upgrade", "migrate"] {
        let branch = seeded(&repo, operator, name).await?;
        stored_earlier(
            &repo,
            &branch,
            operator,
            &format!("{name}-scratch"),
            &[&i1, &i2, &r, &t, &unrelated],
        )
        .await?;
        let upgraded = match name {
            "upgrade" => branch.migrate().perform(operator).await?.rules,
            _ => branch.migrate().perform(operator).await?.rules,
        };
        assert_eq!(upgraded.reinstalled.len(), 5, "{name}: {upgraded:?}");
        quarantined(&repo, operator, name, &branch, &all).await?;
        assert_eq!(
            read(&branch, operator, "z/m", None).await?,
            vec![row(&alice, "text:m")],
            "{name}: the unrelated rule answers"
        );
        let again = branch.migrate().perform(operator).await?.rules;
        assert_eq!(again.revision, None, "{name}: {again:?}");
    }
    Ok(())
}

/// Every order of `items`.
pub(super) fn orders(items: &[usize]) -> Vec<Vec<usize>> {
    if items.is_empty() {
        return vec![Vec::new()];
    }
    items
        .iter()
        .flat_map(|first| {
            let rest: Vec<usize> = items.iter().copied().filter(|item| item != first).collect();
            orders(&rest).into_iter().map(move |mut order| {
                order.insert(0, *first);
                order
            })
        })
        .collect()
}

/// `rules` committed one at a time in every order: whether a commit is
/// refused depends on the rules held and the one written, never on the
/// order they came in, and one commit of a set is refused exactly when no
/// order of single commits lands it. Returns the sets refused, each by
/// the positions of its rules.
async fn order_free<S: PeerSpace>(
    repo: &crate::Repository,
    operator: &Peer<S, Session>,
    name: &str,
    rules: &[&DeductiveRule],
) -> Result<Vec<Vec<usize>>> {
    let every: Vec<usize> = (0..rules.len()).collect();
    let mut verdicts: BTreeMap<Vec<usize>, bool> = BTreeMap::new();
    for order in orders(&every) {
        let spelled: String = order.iter().map(usize::to_string).collect();
        let branch = seeded(repo, operator, &format!("{name}-{spelled}")).await?;
        let mut held = Vec::new();
        for at in order {
            held.push(at);
            held.sort_unstable();
            let committed = install(&branch, operator, &[rules[at]]).await;
            if committed.is_err() {
                assert_eq!(refused_for(name, &committed), rules[at].this());
            }
            let refused = committed.is_err();
            let verdict = *verdicts.entry(held.clone()).or_insert(refused);
            assert_eq!(verdict, refused, "{name}: {held:?}, in the order {spelled}");
            if refused {
                break;
            }
        }
    }
    for (set, refused) in &verdicts {
        let spelled: String = set.iter().map(usize::to_string).collect();
        let branch = seeded(repo, operator, &format!("{name}-once-{spelled}")).await?;
        let together: Vec<&DeductiveRule> = set.iter().map(|at| rules[*at]).collect();
        let committed = install(&branch, operator, &together).await;
        assert_eq!(
            committed.is_err(),
            *refused,
            "{name}: {set:?} in one commit"
        );
    }
    Ok(verdicts
        .into_iter()
        .filter_map(|(set, refused)| refused.then_some(set))
        .collect())
}

/// Whether a commit is refused does not depend on the order its rules
/// and those beneath were written in: for an integer cycle with a text
/// rule beside it; for a text cycle through a negation with an integer
/// rule beside it, which the negation alone breaks; and for a program
/// with both, a cycle typed twice sharing a rule with a cycle through a
/// negation. That program without its rule of text is accepted: the cycle
/// reads `x/v` as text and concludes it an integer alone.
async fn ordering_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    assert_eq!(
        order_free(&repo, operator, "typed", &[&i2, &r, &t]).await?,
        vec![vec![0, 1, 2]]
    );
    let negating = |head: &str, as_: &str, from: &str, unless: &str| {
        order.rule(serde_json::json!({
            "deduce": { "with": { "v": { "the": head, "as": as_ } } },
            "when": [{
                "assert": { "with": { "s": { "the": from, "as": as_ } } },
                "where": { "this": { "?": { "name": "this" } }, "s": { "?": { "name": "v" } } }
            }],
            "unless": [{
                "assert": { "with": { "u": { "the": unless, "as": as_ } } },
                "where": { "this": { "?": { "name": "this" } }, "u": "one" }
            }]
        }))
    };
    let texts = negating("x/v", "text:", "x/s", "y/u")?;
    let back = copy(order, "y/u", Some("text:"), "x/v", Some("text:"))?;
    assert_eq!(
        order_free(&repo, operator, "negation", &[&texts, &back, &i1]).await?,
        Vec::<Vec<usize>>::new()
    );
    // `y/w` from `x/v` as text, unless `y/u`, closes both: with I2 the
    // cycle typed twice, with `back` the one through the negation.
    let closing = negating("y/w", "text:", "x/v", "y/u")?;
    let from_w = copy(order, "y/u", Some("text:"), "y/w", Some("text:"))?;
    assert_eq!(
        order_free(&repo, operator, "both", &[&closing, &from_w, &i2, &t]).await?,
        vec![vec![0, 1, 2, 3], vec![0, 2, 3]]
    );
    Ok(())
}

/// The rule a refusal names when the commit writes several that make up
/// the cycle: the first, in the order of their identities, that the rules
/// before it do not land with. Of rules that are all needed for it, that
/// is the greatest; of those each enough alone, the least; and one that
/// is not needed, as I1 is not beside I2, or R2, which concludes no `x/v`,
/// is never named.
async fn naming_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let more = copy(order, "x/v", Some("text:"), "x/m", Some("text:"))?;
    let least = |rules: &[&DeductiveRule]| rules.iter().map(|rule| rule.this()).min();
    let greatest = |rules: &[&DeductiveRule]| rules.iter().map(|rule| rule.this()).max();
    for (name, base, rules, named) in [
        (
            "text-before",
            vec![&t],
            vec![&i1, &i2, &r],
            greatest(&[&i2, &r]),
        ),
        (
            "texts",
            vec![&i1, &i2, &r],
            vec![&t, &more, &r2],
            least(&[&t, &more]),
        ),
        (
            "program",
            vec![],
            vec![&i1, &i2, &r, &t],
            greatest(&[&i2, &r, &t]),
        ),
    ] {
        // `z/a` reads the cycle and is no part of it.
        let outside = copy(order, "z/a", None, "x/v", Some("integer:"))?;
        let mut written = rules;
        written.push(&outside);
        let branch = seeded(&repo, operator, name).await?;
        install(&branch, operator, &base).await?;
        let committed = install(&branch, operator, &written).await;
        assert_eq!(Some(refused_for(name, &committed)), named, "{name}");
        written.reverse();
        let committed = install(&branch, operator, &written).await;
        assert_eq!(
            Some(refused_for(name, &committed)),
            named,
            "{name}, written in reverse"
        );
    }
    Ok(())
}

/// A rule concluding the entry of the dictionary `k.d` of an entity under
/// `key` as `as_`, from the entity's `from`.
pub(super) fn entry_from(
    order: Order,
    key: &serde_json::Value,
    as_: &str,
    from: &str,
) -> Result<DeductiveRule> {
    order.rule(serde_json::json!({
        "deduce": [{
            "attribute": {
                "the": { "domain": "k.d", "keyed": "dictionary" },
                "as": as_,
                "cardinality": "many"
            },
            "of": { "?": { "name": "this" } },
            "key": key,
            "is": { "?": { "name": "v" } }
        }],
        "when": [
            {
                "assert": { "with": { "value": { "the": from } } },
                "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "v" } } }
            },
            {
                "assert": { "with": { "key": { "the": "x/s", "as": "text:" } } },
                "where": { "this": { "?": { "name": "this" } }, "key": { "?": { "name": "k" } } }
            }
        ]
    }))
}

/// `y/w` of an entity from the entry under `c` of its dictionary `k.d`,
/// read as `as_`: as an entry of the dictionary, or as the relation
/// `k.d/c`.
pub(super) fn from_entry(order: Order, as_: &str, keyed: bool) -> Result<DeductiveRule> {
    if !keyed {
        return copy(order, "y/w", None, "k.d/c", Some(as_));
    }
    order.rule(serde_json::json!({
        "deduce": { "with": { "w": { "the": "y/w" } } },
        "when": [{
            "assert": { "with": { "entry": {
                "the": { "domain": "k.d", "keyed": "dictionary" },
                "as": as_,
                "cardinality": "many"
            } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "entry": { "the": { "text:": "c" }, "is": { "?": { "name": "w" } } }
            }
        }]
    }))
}

/// A cycle through an entry of a keyed collection, its head naming the
/// entry or binding the key: typed twice by another head, it is refused in
/// every order and as one commit, and from a peer
/// a rule of it is set aside, the same one in every order of arrival, and
/// stops no commit. A read of the relation `k.d/c` runs none of the
/// collection's rules, so rules reading an entry so close no cycle: they
/// are accepted in every order, and nothing is set aside. That the read
/// runs none of them is a fault (#1082); once it does, they close one.
async fn keyed_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let collection = on("k.d/_symbol")?;
    let named = serde_json::json!({ "text:": "c" });
    let bound = serde_json::json!({ "?": { "name": "k" } });
    for (head, key) in [("named", &named), ("bound", &bound)] {
        for keyed in [true, false] {
            let integers = entry_from(order, key, "integer:", "y/w")?;
            let texts = entry_from(order, key, "text:", "x/s")?;
            let reads = from_entry(order, "integer:", keyed)?;
            if !keyed {
                let reads_text = from_entry(order, "text:", keyed)?;
                let rules = [&integers, &reads, &texts, &reads_text];
                let name = format!("{head}-apart");
                assert_eq!(
                    order_free(&repo, operator, &name, &rules).await?,
                    Vec::<Vec<usize>>::new()
                );
                let branch = seeded(&repo, operator, &name).await?;
                install(&branch, operator, &rules).await?;
                read(&branch, operator, "y/w", None).await?;
                assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
                continue;
            }
            let cases = [("head", vec![&integers, &reads, &texts])];
            for (what, rules) in cases {
                let name = format!("{head}-{what}");
                let every: Vec<usize> = (0..rules.len()).collect();
                let mut orders = orders(&every);
                for positions in &orders {
                    let (last, first) = positions.split_last().expect("rules");
                    let spelled: String = positions.iter().map(usize::to_string).collect();
                    let branch = seeded(&repo, operator, &format!("{name}-{spelled}")).await?;
                    for at in first {
                        install(&branch, operator, &[rules[*at]]).await?;
                    }
                    let before = branch.revision();
                    let committed = install(&branch, operator, &[rules[*last]]).await;
                    assert!(
                        matches!(
                            &committed,
                            Err(CommitError::InvalidRule {
                                rule,
                                reason: RuleError::TypedRecursion { relation, .. },
                            }) if *rule == rules[*last].this() && *relation == collection
                        ),
                        "{name}-{spelled}: {committed:?}"
                    );
                    assert_eq!(branch.revision(), before, "{name}: nothing is written");
                }
                let branch = seeded(&repo, operator, &format!("{name}-once")).await?;
                let committed = install(&branch, operator, &rules).await;
                assert!(
                    matches!(
                        &committed,
                        Err(CommitError::InvalidRule {
                            reason: RuleError::TypedRecursion { .. },
                            ..
                        })
                    ),
                    "{name}, in one commit: {committed:?}"
                );
                orders.truncate(2);
                for (arrival, positions) in orders.iter().enumerate() {
                    let name = format!("{name}-peer-{arrival}");
                    let branch = seeded(&repo, operator, &name).await?;
                    for at in positions {
                        plant(&branch, operator, &[rules[*at]]).await?;
                    }
                    let (aside, errors) = set_aside(&branch, operator).await?;
                    let last = positions.last().expect("rules");
                    assert_eq!(
                        aside,
                        vec![rules[*last].this()],
                        "{name}: the last to arrive"
                    );
                    assert!(
                        errors
                            .iter()
                            .all(|(_, error)| error.starts_with("typed-recursion: ")),
                        "{name}: {errors:?}"
                    );
                    let reading = copy(order, "z/a", None, "k.d/c", Some("integer:"))?;
                    install(&branch, operator, &[&reading]).await?;
                    read(&branch, operator, "z/a", None).await?;
                }
            }
        }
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
    it_commits_a_rule_only_reading_a_relation_a_peers_cycle_types_twice => reading_scenario,
    it_commits_a_rule_of_a_type_a_peers_cycle_already_has => widening_scenario,
    it_refuses_a_cycle_typed_twice_through_a_conforming_field => conforming_scenario,
    it_judges_a_commit_by_the_rules_its_retractions_leave => replacing_scenario,
    it_judges_a_commit_by_the_rules_its_retractions_leave_in_a_layer => replacing_in_a_layer_scenario,
    it_answers_a_laid_rule_once_a_peer_types_its_cycle_twice => laid_scenario,
    it_upgrades_and_migrates_a_replica_holding_a_cycle_typed_twice => upgrading_scenario,
    it_refuses_the_same_rules_in_every_order => ordering_scenario,
    it_names_the_first_rule_the_others_do_not_land_with => naming_scenario,
    it_refuses_a_keyed_collection_a_cycle_types_twice => keyed_scenario,
});
