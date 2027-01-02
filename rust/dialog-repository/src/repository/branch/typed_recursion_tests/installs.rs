//! Which rule of a cycle typed twice is set aside: the one whose install
//! gave the cycle its second type. The rules are taken in the order of
//! their installs, the identity each is stored under settling those of
//! one revision, and each that
//! would type a cycle twice beside the ones kept before it is left out. So
//! a rule that was working stays, whichever identity the later one has,
//! and a sound rule installed after the fault is not taken in its place.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;

use dialog_corpus::Change;

use super::caused::{refused_for, replace};
use super::verdicts::many_headed;
use super::*;

/// Of `rules`, tried in turn, one that comes before every one of `beside`
/// by identity, and one that comes after every one.
fn at_both_ends(
    beside: &[&DeductiveRule],
    mut rules: impl FnMut(usize) -> Result<DeductiveRule>,
) -> Result<[DeductiveRule; 2]> {
    let (mut least, mut greatest) = (None, None);
    for at in 0..1000 {
        let rule = rules(at)?;
        if beside.iter().all(|other| rule.this() < other.this()) {
            least.get_or_insert(rule);
        } else if beside.iter().all(|other| rule.this() > other.this()) {
            greatest.get_or_insert(rule);
        }
        if least.is_some() && greatest.is_some() {
            break;
        }
    }
    let missing = || anyhow::anyhow!("no rule at both ends");
    Ok([least.ok_or_else(missing)?, greatest.ok_or_else(missing)?])
}

/// Numbers below what each is asked under, the same from one seed on every
/// platform: SplitMix64.
fn draws(seed: u64) -> impl FnMut(usize) -> usize {
    let mut state = seed;
    move |below| {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % below as u64) as usize
    }
}

/// Assert `branch` sets aside `aside` alone, for a typed recursion, and
/// answers `x/v` and `y/w` with alice's integer.
async fn keeps_the_integers<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    aside: &DeductiveRule,
    name: &str,
) -> Result<()> {
    let (alice, _) = entities()?;
    let (quarantined, errors) = set_aside(branch, operator).await?;
    assert_eq!(quarantined, vec![aside.this()], "{name}: {errors:?}");
    assert!(
        matches!(
            errors.as_slice(),
            [(rule, error)] if *rule == aside.this() && error.starts_with("typed-recursion: ")
        ),
        "{name}: {errors:?}"
    );
    for the in ["x/v", "y/w"] {
        assert_eq!(
            read(branch, operator, the, None).await?,
            vec![row(&alice, "integer:1")],
            "{name}: {the}"
        );
    }
    Ok(())
}

/// Rules of integers that work, and a later one of text that closes a
/// cycle of theirs, or concludes into one: the later is set aside whether
/// its identity is before or after theirs, and the older answer as before.
async fn later_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, .. } = Program::new(order)?;
    let text = Some("text:");
    let ends = at_both_ends(&[&i1, &i2, &r], |at| {
        copy(order, "x/v", text, &format!("x/q{at}"), text)
    })?;
    for (at, later) in ends.iter().enumerate() {
        let name = format!("into-{at}");
        let branch = seeded(&repo, operator, &name).await?;
        install(&branch, operator, &[&i1, &i2, &r]).await?;
        plant(&branch, operator, &[later]).await?;
        keeps_the_integers(&branch, operator, later, &name).await?;
    }
    let closers = at_both_ends(&[&i1, &r], |at| {
        order.rule(serde_json::json!({
            "deduce": { "with": { "v": field("x/v", text) } },
            "when": [{
                "assert": { "with": { "value": field("y/w", None) } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "v" } }
                }
            }, {
                "assert": { "with": { "value": field(&format!("x/q{at}"), None) } },
                "where": { "this": { "?": { "name": "this" } }, "value": { "?": {} } }
            }]
        }))
    })?;
    for (at, later) in closers.iter().enumerate() {
        let name = format!("closing-{at}");
        let branch = seeded(&repo, operator, &name).await?;
        install(&branch, operator, &[&i1, &r]).await?;
        plant(&branch, operator, &[later]).await?;
        keeps_the_integers(&branch, operator, later, &name).await?;
    }
    Ok(())
}

/// A cycle a peer's rule typed twice, and a sound rule of the cycle's
/// first type committed after: the commit is accepted, the peer's stays
/// the one set aside, and the new one answers, whichever its identity.
async fn sound_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let integer = Some("integer:");
    let ends = at_both_ends(&[&i1, &i2, &r, &t], |at| {
        copy(order, "x/v", integer, &format!("x/q{at}"), integer)
    })?;
    for (at, sound) in ends.iter().enumerate() {
        let name = format!("sound-{at}");
        let branch = seeded(&repo, operator, &name).await?;
        install(&branch, operator, &[&i1, &i2, &r]).await?;
        plant(&branch, operator, &[&t]).await?;
        install(&branch, operator, &[sound]).await?;
        keeps_the_integers(&branch, operator, &t, &name).await?;
        for at in 0..1000 {
            let from = format!("x/q{at}");
            if copy(order, "x/v", integer, &from, integer)?.this() == sound.this() {
                let the: dialog_query::Relation = from.parse()?;
                branch
                    .transaction()
                    .assert(the.of(alice.clone()).is(7i64))
                    .commit()
                    .publish()
                    .perform(operator)
                    .await?;
                break;
            }
        }
        // The sound rule's value stands beside the older one, and is the one
        // that `y/w` is copied from: it reads one value, which is the newest.
        for (the, expected) in [
            (
                "x/v",
                vec![row(&alice, "integer:1"), row(&alice, "integer:7")],
            ),
            ("y/w", vec![row(&alice, "integer:7")]),
        ] {
            assert_eq!(
                read(&branch, operator, the, None).await?,
                expected,
                "{name}: the sound rule answers, {the}"
            );
        }
    }
    Ok(())
}

/// Two replicas each install one half of a cycle, neither seeing the
/// other's, and pull from each other: both set aside the same rule and
/// answer the same, opened again too, and so does one that pulls both.
async fn halves_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    for (at, halves) in [
        [vec![&i1, &i2, &r], vec![&t]],
        [vec![&i1, &i2, &t], vec![&r]],
    ]
    .iter()
    .enumerate()
    {
        let names = [format!("one-{at}"), format!("other-{at}")];
        let one = seeded(&repo, operator, &names[0]).await?;
        let other = repo
            .branch(names[1].as_str())
            .open()
            .perform(operator)
            .await?;
        pull(&other, &one, operator).await?;
        install(&one, operator, &halves[0]).await?;
        install(&other, operator, &halves[1]).await?;
        pull(&one, &other, operator).await?;
        pull(&other, &one, operator).await?;
        pull(&one, &other, operator).await?;
        let third = format!("third-{at}");
        let fresh = repo.branch(third.as_str()).open().perform(operator).await?;
        pull(&fresh, &other, operator).await?;
        let mut seen = Vec::new();
        for name in names.iter().chain([&third]) {
            let reopened = repo.branch(name.as_str()).open().perform(operator).await?;
            for replica in [&one, &other, &fresh, &reopened] {
                seen.push((
                    set_aside(replica, operator).await?,
                    read(replica, operator, "x/v", None).await?,
                    read(replica, operator, "y/w", None).await?,
                ));
            }
        }
        let ((quarantined, errors), ..) = &seen[0];
        assert_eq!(quarantined.len(), 1, "{at}: {errors:?}");
        for other in &seen {
            assert_eq!(*other, seen[0], "{at}");
        }
    }
    Ok(())
}

/// Two replicas install and retract the same rules, each in revisions of
/// its own and some of them again, pulling from each other between: once
/// both hold what the other wrote, both set aside the same rules and answer
/// the same, and so does one that pulls them after.
async fn shared_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program {
        i1, i2, r, t, r2, ..
    } = Program::new(order)?;
    let rules = [&i1, &i2, &r, &t, &r2];
    let mut draw = draws(1363);
    let mut left_out = 0;
    for run in 0..12 {
        let one = seeded(&repo, operator, &format!("shared-one-{run}")).await?;
        let other = format!("shared-other-{run}");
        let other = repo.branch(other.as_str()).open().perform(operator).await?;
        pull(&other, &one, operator).await?;
        let replicas = [&one, &other];
        let mut steps = Vec::new();
        for _ in 0..10 {
            let (at, rule) = (draw(2), draw(rules.len()));
            match draw(6) {
                0 => {
                    steps.push(format!("{at} pulls"));
                    pull(replicas[at], replicas[1 - at], operator).await?;
                }
                1 => {
                    steps.push(format!("{at} retracts {rule}"));
                    replace(replicas[at], operator, &[rules[rule]], &[]).await?;
                }
                _ => {
                    steps.push(format!("{at} installs {rule}"));
                    plant(replicas[at], operator, &[rules[rule]]).await?;
                }
            }
        }
        pull(&one, &other, operator).await?;
        pull(&other, &one, operator).await?;
        pull(&one, &other, operator).await?;
        let fresh = format!("shared-fresh-{run}");
        let fresh = repo.branch(fresh.as_str()).open().perform(operator).await?;
        pull(&fresh, &other, operator).await?;
        let mut seen = Vec::new();
        for replica in [&one, &other, &fresh] {
            seen.push((
                set_aside(replica, operator).await?,
                read(replica, operator, "x/v", None).await?,
                read(replica, operator, "y/w", None).await?,
            ));
        }
        left_out += usize::from(!seen[0].0.0.is_empty());
        assert_eq!(seen[0], seen[1], "{run}: {steps:?}");
        assert_eq!(seen[0], seen[2], "{run}, pulled after: {steps:?}");
    }
    assert!(left_out > 2, "{left_out} runs leave a rule out");
    Ok(())
}

/// A cycle of integers that a peer's text rule typed twice, and is set
/// aside for. A commit of one more rule that reads would leave out beside
/// it, whichever identity it has, is refused and named, alone or beside a
/// sound rule, and writes nothing. One that only reads the relation as text
/// is accepted.
async fn refused_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&t]).await?;
    keeps_the_integers(&branch, operator, &t, "before").await?;
    let [first, last] = at_both_ends(&[&i1, &i2, &r, &t], |at| {
        copy(
            order,
            "x/v",
            Some("text:"),
            &format!("x/q{at}"),
            Some("text:"),
        )
    })?;
    let sound = copy(order, "x/v", Some("integer:"), "x/i", Some("integer:"))?;
    let head = branch.revision();
    for (name, rule) in [("first", &first), ("last", &last)] {
        for rules in [vec![rule], vec![rule, &sound]] {
            let committed = install(&branch, operator, &rules).await;
            assert_eq!(refused_for(name, &committed), rule.this(), "{name}");
            assert_eq!(branch.revision(), head, "{name}: nothing is written");
        }
    }
    keeps_the_integers(&branch, operator, &t, "after").await?;
    // R2 closes a cycle too, and reads `x/v` as text. It concludes no `x/v`,
    // so it is accepted, and no text is there for it: T stays left out.
    install(&branch, operator, &[&r2]).await?;
    keeps_the_integers(&branch, operator, &t, "with R2").await
}

/// Over the same cycle a commit of a rule that answers is accepted, and so
/// is one of a fact, of a rule apart, of a text rule with the cycle opened
/// in the same commit, and of the rules held already, saved again: a rule
/// set aside before refuses none of them.
async fn beside_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&t]).await?;
    let sound = at_both_ends(&[&i1, &i2, &r, &t], |at| {
        let from = format!("x/q{at}");
        copy(order, "x/v", Some("integer:"), &from, Some("integer:"))
    })?;
    let apart = copy(order, "own/b", None, "own/a", None)?;
    for rule in sound.iter().chain([&apart]) {
        install(&branch, operator, &[rule]).await?;
        keeps_the_integers(&branch, operator, &t, "a rule that answers").await?;
    }
    let entity: Entity = "id:e".parse()?;
    let fact = the!("own/a").of(entity).is("a".to_string());
    let transaction = branch.transaction().assert(fact);
    transaction.commit().publish().perform(operator).await?;
    keeps_the_integers(&branch, operator, &t, "a fact").await?;
    install(&branch, operator, &[&t]).await?;
    keeps_the_integers(&branch, operator, &t, "the one set aside, again").await?;
    let text = copy(order, "x/v", Some("text:"), "x/m", Some("text:"))?;
    replace(&branch, operator, &[&r], &[&text]).await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    Ok(())
}

/// Over histories of rules a peer wrote in any order, a commit of one rule
/// not held is refused where every read would leave it out, which is asked
/// of a branch the rule reaches as a peer's does, and nowhere else. One
/// accepted answers, and one refused writes nothing.
async fn alike_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, r2 } = Program::new(order)?;
    let text = copy(order, "x/v", Some("text:"), "y/w", None)?;
    let float = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
    let closing = copy(order, "x/v", None, "x/v", None)?;
    let rules = [&i1, &i2, &r, &t, &r2, &text, &float, &closing];
    let mut draw = draws(1229);
    let (mut accepted, mut refused) = (0, 0);
    for run in 0..120 {
        let names = [format!("local-{run}"), format!("planted-{run}")];
        let branch = seeded(&repo, operator, &names[0]).await?;
        let mut left: Vec<usize> = (0..rules.len()).collect();
        let mut history = Vec::new();
        for _ in 0..2 + draw(4) {
            let at = left.swap_remove(draw(left.len()));
            history.push(at);
            plant(&branch, operator, &[rules[at]]).await?;
        }
        let at = left[draw(left.len())];
        let rule = rules[at];
        let name = format!("{run}: {history:?}, then {at}");
        let planted = repo
            .branch(names[1].as_str())
            .open()
            .perform(operator)
            .await?;
        pull(&planted, &branch, operator).await?;
        plant(&planted, operator, &[rule]).await?;
        let (aside, _) = set_aside(&planted, operator).await?;
        let head = branch.revision();
        let committed = install(&branch, operator, &[rule]).await;
        let out = aside.contains(&rule.this());
        assert_eq!(committed.is_err(), out, "{name}: {committed:?}");
        if out {
            refused += 1;
            assert_eq!(refused_for(&name, &committed), rule.this(), "{name}");
            assert_eq!(branch.revision(), head, "{name}: nothing is written");
        } else {
            accepted += 1;
            assert_eq!(set_aside(&branch, operator).await?.0, aside, "{name}");
        }
    }
    assert!(
        accepted > 9 && refused > 9,
        "{accepted} accepted, {refused} refused"
    );
    Ok(())
}

/// The later rule of a cycle typed twice comes back into force once the
/// older rule closing the cycle is retracted.
async fn retracted_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&t]).await?;
    keeps_the_integers(&branch, operator, &t, "before").await?;
    replace(&branch, operator, &[&i2], &[]).await?;
    assert_eq!(set_aside(&branch, operator).await?, (vec![], vec![]));
    assert_eq!(
        read(&branch, operator, "x/v", None).await?,
        vec![row(&alice, "integer:1"), row(&alice, "text:one")]
    );
    Ok(())
}

/// A rule not committed yet counts as installed last: laid over a read of
/// a cycle a peer typed twice, one of the later type is left out, whether
/// its identity is before every rule held or after, and those held answer
/// as without it.
async fn laid_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&t]).await?;
    let text = Some("text:");
    let ends = at_both_ends(&[&i1, &i2, &r, &t], |at| {
        // Of `x/m`, whose value would answer, and of the absence of one
        // more relation, so that there are many of them.
        order.rule(serde_json::json!({
            "deduce": { "with": { "v": field("x/v", text) } },
            "when": [{
                "assert": { "with": { "value": field("x/m", text) } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "v" } }
                }
            }],
            "unless": [{
                "assert": { "with": { "value": field(&format!("x/q{at}"), None) } },
                "where": { "this": { "?": { "name": "this" } }, "value": { "?": {} } }
            }]
        }))
    })?;
    for laid in &ends {
        for the in ["x/v", "y/w"] {
            let answers = branch
                .query()
                .with(laid)
                .select(query(the, None, None)?)
                .perform(operator)
                .try_vec()
                .await?;
            assert_eq!(spelled(&answers)?, vec![row(&alice, "integer:1")], "{the}");
        }
    }
    Ok(())
}

/// A rule of text that waited for a relation since before a cycle of
/// integers was installed, and is brought into force by a rule a peer
/// installs after it: the fault came with that install, so the rule that
/// waited is set aside and those that worked stay.
async fn waited_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, .. } = Program::new(order)?;
    let waiting = waiting_copy(order, "x/v", "x/s")?;
    let deriving = needed()?.0;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&waiting]).await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&deriving]).await?;
    keeps_the_integers(&branch, operator, &waiting, "waited").await
}

/// Saving rules held already moves none of them: neither the working
/// document after a peer's conflicting rule arrived, alone or with a rule
/// added, nor the peer's own. One retracted and written again counts from
/// then.
async fn again_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let Program { i1, i2, r, t, .. } = Program::new(order)?;
    let branch = seeded(&repo, operator, "main").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    plant(&branch, operator, &[&t]).await?;
    keeps_the_integers(&branch, operator, &t, "before").await?;
    install(&branch, operator, &[&i1, &i2, &r]).await?;
    keeps_the_integers(&branch, operator, &t, "saved again").await?;
    let added = copy(order, "x/v", Some("integer:"), "x/i", Some("integer:"))?;
    install(&branch, operator, &[&i1, &i2, &r, &added]).await?;
    keeps_the_integers(&branch, operator, &t, "saved with a rule added").await?;
    install(&branch, operator, &[&t]).await?;
    keeps_the_integers(&branch, operator, &t, "the later saved again").await?;
    let replica = repo.branch("replica").open().perform(operator).await?;
    pull(&replica, &branch, operator).await?;
    keeps_the_integers(&replica, operator, &t, "pulled").await?;
    // Written anew it is the last, and closes a cycle the text rule and the
    // integers feed.
    replace(&branch, operator, &[&r], &[]).await?;
    plant(&branch, operator, &[&r]).await?;
    let (quarantined, errors) = set_aside(&branch, operator).await?;
    assert_eq!(quarantined, vec![r.this()], "written anew: {errors:?}");
    pull(&replica, &branch, operator).await?;
    assert_eq!(set_aside(&replica, operator).await?.0, vec![r.this()]);
    Ok(())
}

/// Land, as a peer's data arrives, the facts of `rule` that `keep` takes
/// by their relation and value.
async fn plant_rows<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: &DeductiveRule,
    keep: impl Fn(&str, &Value) -> bool,
) -> Result<()> {
    let mut every = Changes::new();
    rule.clone().assert(&mut every);
    let mut changes = Changes::new();
    for (of, the, change) in every.iter() {
        let Change::Assert(is, cardinality) = change else {
            anyhow::bail!("a rule is written by assertions: {change:?}");
        };
        if keep(the.as_str(), is) {
            changes.associate(the.clone(), of.clone(), is.clone(), *cardinality);
        }
    }
    arrive(branch, operator, changes).await?;
    Ok(())
}

/// A merge of an older release can take a write from a fact and leave the
/// fact, so the revision a rule is indexed at may be older than the one that
/// installed it, differ between its two heads, or be gone with the index
/// row. A text rule of `x/v` and `z/h` stands so beside a peer's integer
/// cycle on `x/v`. Whatever is lost, two replicas that pulled the same
/// commits in opposite orders read and save, and set aside and answer the
/// same: by what the rows say, the rule or the integer it came after.
async fn damaged_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, _) = entities()?;
    let text = Some("text:");
    let Program { i1, .. } = Program::new(order)?;
    let closing = copy(order, "x/v", None, "x/v", None)?;
    let apart = copy(order, "z/u", None, "x/m", None)?;
    let heads = many_headed(order, &[("x/v", text), ("z/h", text)], "x/s", text)?;
    let (integer, one) = (row(&alice, "integer:1"), row(&alice, "text:one"));
    let on_cycle = Value::Entity(on("x/v")?);
    let index = "dialog.rule/derives";
    // The index rows the rule arrives with before its rivals do and those it
    // arrives with after, of the cycle's head or of the other, `None` being
    // both; what is set aside; and the answer of `x/v`. `z/h` answers in all.
    let cases = [
        // Written again after the integers, and that write lost.
        ("older", [None, Some(false)], Some(&i1), &one),
        ("newer", [Some(false), Some(true)], Some(&heads), &integer),
        ("gone", [Some(false), Some(false)], None, &integer),
    ];
    for (name, [before, after], left_out, on_x) in cases {
        let takes = |rows: Option<bool>| {
            let on_cycle = on_cycle.clone();
            move |the: &str, is: &Value| {
                the != index || rows.is_none_or(|cycle| (*is == on_cycle) == cycle)
            }
        };
        let rivals = repo
            .branch(format!("{name}-rivals"))
            .open()
            .perform(operator)
            .await?;
        for rule in [&apart, &closing, &i1] {
            plant(&rivals, operator, &[rule]).await?;
        }
        let damaged = seeded(&repo, operator, &format!("{name}-damaged")).await?;
        plant_rows(&damaged, operator, &heads, takes(before)).await?;
        let early = repo
            .branch(format!("{name}-early"))
            .open()
            .perform(operator)
            .await?;
        pull(&early, &damaged, operator).await?;
        pull(&damaged, &rivals, operator).await?;
        plant_rows(&damaged, operator, &heads, takes(after)).await?;
        let late = repo
            .branch(format!("{name}-late"))
            .open()
            .perform(operator)
            .await?;
        for (into, from) in [
            (&early, &rivals),
            (&early, &damaged),
            (&late, &damaged),
            (&late, &rivals),
        ] {
            pull(into, from, operator).await?;
        }
        let aside: Vec<Entity> = left_out.into_iter().map(|rule| rule.this()).collect();
        let answers = [("x/v", on_x), ("z/h", &one)];
        let reading = copy(order, "z/r", None, "x/v", None)?;
        let float = copy(order, "x/v", Some("float:"), "x/f", Some("float:"))?;
        for (at, replica) in [("early", &early), ("late", &late)] {
            let name = format!("{name}, {at}");
            for saved in [false, true] {
                if saved {
                    // A fact and a rule that reads the cycle land, and one
                    // that types it once more is refused for that alone.
                    replica
                        .transaction()
                        .assert(the!("x/w").of(alice.clone()).is("again".to_string()))
                        .commit()
                        .publish()
                        .perform(operator)
                        .await?;
                    install(replica, operator, &[&reading]).await?;
                    let head = replica.revision();
                    let refused = install(replica, operator, &[&float]).await;
                    assert_eq!(refused_for(&name, &refused), float.this(), "{name}");
                    assert_eq!(replica.revision(), head, "{name}: nothing is written");
                    let read = read(replica, operator, "z/r", None).await?;
                    assert_eq!(read, from_ref(on_x), "{name}");
                }
                let (quarantined, _) = set_aside(replica, operator).await?;
                assert_eq!(quarantined, aside, "{name}: saved {saved}");
                for (the, answer) in answers {
                    let read = read(replica, operator, the, None).await?;
                    assert_eq!(read, from_ref(answer), "{name}: {the}, saved {saved}");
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
    it_sets_aside_the_later_rule_whatever_its_identity => later_scenario,
    it_keeps_a_sound_rule_installed_after_the_fault => sound_scenario,
    it_sets_aside_the_same_rule_where_each_replica_wrote_half => halves_scenario,
    it_sets_aside_the_same_rules_where_both_replicas_wrote_them => shared_scenario,
    it_refuses_a_rule_that_every_read_would_leave_out => refused_scenario,
    it_accepts_what_answers_beside_a_rule_set_aside => beside_scenario,
    it_refuses_one_rule_where_reads_would_leave_it_out => alike_scenario,
    it_brings_the_later_rule_back_once_the_older_is_retracted => retracted_scenario,
    it_counts_a_rule_not_committed_as_installed_last => laid_scenario,
    it_keeps_the_place_of_a_rule_saved_again => again_scenario,
    it_counts_a_rule_that_waited_from_when_its_need_is_derived => waited_scenario,
    it_answers_alike_where_a_rules_install_is_lost => damaged_scenario,
});
