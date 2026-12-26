//! The effects of a layer that does not read run once it does, over what
//! came since they last ran, and the other effects go on meanwhile (#1370).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;

use dialog_corpus::DialogCorpusError;

use super::*;
use crate::CommitError;

const THIRD: &str = "memory:third";
pub(super) const LOG: &str = "memory:log";
const FILLER: usize = 1500;

mod claims;

/// An effect on `cmd/done` read in `on`, one effect for each `on`. It
/// adds the title the primary holds to `memory:log`: a firing that reads every
/// layer, as one that writes into the primary or replaces a value does, waits
/// while one is away ([`super::saved`]).
fn effect_on(on: &str) -> Result<Changes> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let seen = json!({
        "the": "log/seen",
        "as": "text:",
        "in": LOG,
        "cardinality": "many",
    });
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "seen": seen } },
        "when": [
            {
                "assert": { "with": { "done": text("cmd/done", Some(on)) } },
                "where": { "this": var("this"), "done": var("done") }
            },
            {
                "assert": { "with": { "title": text("doc/title", Some(PRIMARY)) } },
                "where": { "this": var("this"), "title": var("seen") }
            }
        ]
    }))?;
    let mut changes = Changes::new();
    let label = Label {
        trigger: Some("cmd/done".into()),
    };
    rule.labeled(label)?.assert(&mut changes);
    Ok(changes)
}

/// The branch `name` with its layers and titles for `documents`.
async fn layered<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    documents: &[&str],
) -> Result<Branch> {
    let branch = repo.branch(name).open().perform(operator).await?;
    declare(&branch, operator).await?;
    for layer in [OTHER, THIRD, LOG] {
        let layer = LayerDeclaration::new(layer.parse()?, LayerType::Branch);
        alone!(branch, operator, layer);
    }
    let mut titles = Changes::new();
    for of in documents {
        let title = Value::String("a".into());
        titles.associate("doc/title".parse()?, of.parse()?, title, Cardinality::Many);
    }
    stacked!(branch, operator, titles);
    Ok(branch)
}

/// [`super::fired`], of what the effects wrote into `memory:log`.
async fn fired<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<Vec<String>> {
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    let rows = seen(&stack, operator, Some(LOG)).await?;
    if !rows.is_empty() {
        stack.assert(taken(&rows)?).perform(operator).await?;
        branch.refresh(operator).await?;
    }
    Ok(rows)
}

fn taken(rows: &[String]) -> Result<Changes> {
    let mut taken = Changes::new();
    for row in rows {
        let of = row.split(' ').next().unwrap_or_default().parse()?;
        let a = Value::String("a".into());
        taken.dissociate_in(LOG.parse()?, "log/seen".parse()?, of, a);
    }
    Ok(taken)
}

pub(super) fn root(minted: &Revision) -> Blake3Hash {
    Blake3Hash::from(*minted.tree.hash())
}

/// Commit through a stack of its own that does not read `blocks`.
pub(super) async fn commit_without<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    name: &str,
    blocks: &[(Blake3Hash, Fault)],
    changes: Changes,
) -> Result<u64> {
    HeldCaches::of(operator).clear();
    let failing = Failing::new(operator.clone());
    for (block, fault) in blocks {
        failing.fault(block.clone(), *fault);
    }
    let through = repo.branch(name).open().perform(&failing).await?;
    stacked!(through, &failing, changes);
    Ok(failing.failed())
}

/// An effect that ran before its layer went away fires once it is back on
/// what another layer received, and on what this replica wrote, meanwhile,
/// though an effect of the primary did run. What was owed before the layer
/// went is not lost either.
async fn settled<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let rule = mint_apart(&repo, &operator, "rule", effect_on(NOTES)?).await?;
    let facts = mint_apart(&repo, &operator, "facts", done(&["doc:1"])?).await?;
    for (case, unrelated, before, own, fault) in [
        ("unrelated", true, false, false, Fault::Away),
        ("gone", true, false, false, Fault::Absent),
        ("alone", false, false, false, Fault::Away),
        ("owed", true, true, false, Fault::Away),
        ("own", true, false, true, Fault::Away),
        ("own-alone", false, false, true, Fault::Away),
    ] {
        let branch = layered(&repo, &operator, case, &["doc:1", "doc:2"]).await?;
        point_at(&branch, &operator, OTHER, &rule).await?;
        stacked!(branch, &operator, note("doc:5")?);
        if unrelated {
            stacked!(branch, &operator, effect_on(THIRD)?);
        }
        let mut fires = Vec::new();
        if !own {
            point(&branch, &operator, &facts).await?;
            fires.push(row("doc:1", "a"));
        }
        if before {
            alone!(branch, &operator, note("doc:6")?);
        }
        let away = [(root(&rule), fault)];
        let change = match own {
            true => write(NOTES, "cmd/done", "doc:2", "a")?,
            false => note("doc:7")?,
        };
        if own {
            fires.push(row("doc:2", "a"));
        }
        let failed = commit_without(&repo, &operator, case, &away, change).await?;
        assert!(failed > 0, "{case}: the commit asked for the layer");
        // Longer than one commit, and one on the branch alone among them.
        commit_without(&repo, &operator, case, &away, note("doc:8")?).await?;
        alone!(branch, &operator, note("doc:9")?);
        HeldCaches::of(&operator).clear();
        let branch = repo.branch(case).open().perform(&operator).await?;
        stacked!(branch, &operator, note("doc:10")?);
        assert_eq!(fired(&branch, &operator).await?, fires, "{case}");
        for at in 0..2 {
            stacked!(branch, &operator, note(&format!("doc:2{at}"))?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
        }
    }
    Ok(())
}

/// Two effects, each in a layer of its own, away in turn and at once: each
/// fires once on what came while its layer was away, the other at once.
async fn in_turn<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let one = mint_apart(&repo, &operator, "one", effect_on(NOTES)?).await?;
    let two = mint_apart(&repo, &operator, "two", effect_on(PRIMARY)?).await?;
    let documents = ["doc:1", "doc:2", "doc:3", "doc:4", "doc:5", "doc:6"];
    let branch = layered(&repo, &operator, "main", &documents).await?;
    point_at(&branch, &operator, OTHER, &one).await?;
    point_at(&branch, &operator, THIRD, &two).await?;
    stacked!(branch, &operator, note("doc:50")?);
    let away = |minted: &Revision| (root(minted), Fault::Away);
    // The facts in `memory:notes` fire the one, those in the primary the
    // other.
    let mut steps = documents.chunks(2);
    for (blocks, now, then) in [
        (vec![away(&one)], 1, 0),
        (vec![away(&two)], 0, 1),
        (vec![away(&one), away(&two)], 2, 0),
    ] {
        let pair = steps.next().expect("two documents a step");
        let mut changes = write(NOTES, "cmd/done", pair[0], "a")?;
        changes.merge(done(&pair[1..])?);
        commit_without(&repo, &operator, "main", &blocks, changes).await?;
        let rows = |of: &[&str]| -> Vec<String> { of.iter().map(|of| row(of, "a")).collect() };
        HeldCaches::of(&operator).clear();
        // What the layer that read fired is there before the other reads.
        let branch = repo.branch("main").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        let read = seen(&stack, &operator, Some(LOG)).await?;
        let at_once = if now == 2 {
            vec![]
        } else {
            rows(&pair[now..=now])
        };
        assert_eq!(read, at_once, "{pair:?}");
        stacked!(branch, &operator, note("doc:51")?);
        assert_eq!(fired(&branch, &operator).await?, rows(pair), "{then}");
        stacked!(branch, &operator, note("doc:52")?);
        assert_eq!(fired(&branch, &operator).await?, NONE);
    }
    // One stays away while the other comes back.
    let changes = write(NOTES, "cmd/done", "doc:7", "a")?;
    let titles = |of: &str| write(PRIMARY, "doc/title", of, "a");
    stacked!(branch, &operator, titles("doc:7")?);
    stacked!(branch, &operator, titles("doc:8")?);
    let both = [away(&one), away(&two)];
    commit_without(&repo, &operator, "main", &both, changes).await?;
    commit_without(&repo, &operator, "main", &both, done(&["doc:8"])?).await?;
    commit_without(&repo, &operator, "main", &both[..1], note("doc:53")?).await?;
    HeldCaches::of(&operator).clear();
    let branch = repo.branch("main").open().perform(&operator).await?;
    let stack = branch.stack().perform(&operator).await?;
    assert_eq!(
        seen(&stack, &operator, Some(LOG)).await?,
        [row("doc:8", "a")]
    );
    stacked!(branch, &operator, note("doc:54")?);
    let fires = [row("doc:7", "a"), row("doc:8", "a")];
    assert_eq!(fired(&branch, &operator).await?, fires);
    stacked!(branch, &operator, note("doc:55")?);
    assert_eq!(fired(&branch, &operator).await?, NONE);
    Ok(())
}

/// An effect its layer no longer holds when it is back fires on nothing that
/// came meanwhile, and one the primary holds too ran with the primary's.
async fn moved_on<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let rule = mint_apart(&repo, &operator, "rule", effect_on(NOTES)?).await?;
    let bare = mint_apart(&repo, &operator, "bare", note("doc:30")?).await?;
    for (case, withdraw) in [("withdrawn", true), ("twice-held", false)] {
        let branch = layered(&repo, &operator, case, &["doc:1", "doc:2"]).await?;
        point_at(&branch, &operator, OTHER, &rule).await?;
        stacked!(branch, &operator, note("doc:5")?);
        if !withdraw {
            stacked!(branch, &operator, effect_on(NOTES)?);
        }
        let away = [(root(&rule), Fault::Away)];
        let change = write(NOTES, "cmd/done", "doc:1", "a")?;
        commit_without(&repo, &operator, case, &away, change).await?;
        HeldCaches::of(&operator).clear();
        let branch = repo.branch(case).open().perform(&operator).await?;
        if withdraw {
            point_at(&branch, &operator, OTHER, &bare).await?;
        } else {
            let stack = branch.stack().perform(&operator).await?;
            assert_eq!(
                seen(&stack, &operator, Some(LOG)).await?,
                [row("doc:1", "a")]
            );
            // Firing again, it would copy this one too.
            alone!(
                branch,
                &operator,
                write(PRIMARY, "doc/title", "doc:1", "b")?
            );
        }
        let branch = repo.branch(case).open().perform(&operator).await?;
        stacked!(branch, &operator, note("doc:6")?);
        let fires = [row("doc:1", "a")];
        let fires = &fires[usize::from(withdraw)..];
        assert_eq!(fired(&branch, &operator).await?, fires, "{case}");
    }
    Ok(())
}

/// An effect saved again unchanged, while its layer is away or as it comes
/// back, fires once for each fact that stands: a save installs it, and an
/// effect that is installed runs over what holds. That is what it does where
/// its layer was never away (`read`). Saved in another layer too, it fires
/// with that one.
async fn saved_again<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let settled = mint_apart(&repo, &operator, "settled", done(&["doc:1"])?).await?;
    let arrived = mint_apart(&repo, &operator, "settled", done(&["doc:2"])?).await?;
    for (case, times, while_away, elsewhere) in [
        ("read", 1, false, false),
        ("returns", 1, false, false),
        ("away", 1, true, false),
        ("twice", 2, true, false),
        ("elsewhere", 1, false, true),
    ] {
        let donor = format!("rule-{case}");
        let mut rule = mint_apart(&repo, &operator, &donor, effect_on(NOTES)?).await?;
        let branch = layered(&repo, &operator, case, &["doc:1", "doc:2", "doc:3"]).await?;
        point_at(&branch, &operator, OTHER, &rule).await?;
        point(&branch, &operator, &settled).await?;
        stacked!(branch, &operator, note("doc:5")?);
        assert_eq!(fired(&branch, &operator).await?, [row("doc:1", "a")]);

        let mut away = vec![(root(&rule), Fault::Away)];
        point(&branch, &operator, &arrived).await?;
        if case != "read" {
            let failed = commit_without(&repo, &operator, case, &away, note("doc:6")?).await?;
            assert!(failed > 0, "{case}: the commit asked for the layer");
        }
        for at in 0..times {
            let again = mint_apart(&repo, &operator, &donor, effect_on(NOTES)?).await?;
            assert_ne!(root(&again), root(&rule), "{case}: it was written again");
            rule = again;
            point_at(&branch, &operator, OTHER, &rule).await?;
            if while_away {
                away.push((root(&rule), Fault::Away));
                let body = note(&format!("doc:7{at}"))?;
                commit_without(&repo, &operator, case, &away, body).await?;
            }
        }
        HeldCaches::of(&operator).clear();
        let branch = repo.branch(case).open().perform(&operator).await?;
        if elsewhere {
            stacked!(branch, &operator, effect_on(NOTES)?);
        }
        stacked!(branch, &operator, note("doc:8")?);
        assert_eq!(
            fired(&branch, &operator).await?,
            [row("doc:1", "a"), row("doc:2", "a")],
            "{case}"
        );
        for at in 0..2 {
            stacked!(branch, &operator, note(&format!("doc:2{at}"))?);
            assert_eq!(fired(&branch, &operator).await?, NONE, "{case}: once");
        }
        // It goes on firing on what comes later.
        stacked!(branch, &operator, write(NOTES, "cmd/done", "doc:3", "a")?);
        assert_eq!(
            fired(&branch, &operator).await?,
            [row("doc:3", "a")],
            "{case}"
        );
    }
    Ok(())
}

/// A layer that arrives with an effect and reads but for one block, whichever
/// that is, fires once on what another received with it. The commit that asks
/// for the block of the rule's body and finds it away is refused, and nothing
/// is lost by it.
async fn in_part<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let mut rows = effect_on(NOTES)?;
    for at in 0..FILLER {
        let body = Value::String("a".into());
        let of = format!("doc:x{at}").parse()?;
        rows.associate("doc/body".parse()?, of, body, Cardinality::Many);
    }
    let rule = mint_apart(&repo, &operator, "rule", rows).await?;
    let facts = mint_apart(&repo, &operator, "facts", done(&["doc:1"])?).await?;
    let first = repo.branch("rule").open().perform(&operator).await?;
    let blocks = reachable_blocks(&operator, first.of(), [root(&rule)]).await?;
    assert!(blocks.len() > 5, "{} blocks", blocks.len());
    let mut refused = 0;
    for (at, block) in blocks.into_iter().enumerate() {
        let name = format!("part-{at}");
        let branch = layered(&repo, &operator, &name, &["doc:1", "doc:2"]).await?;
        point_at(&branch, &operator, OTHER, &rule).await?;
        point(&branch, &operator, &facts).await?;
        let away = [(block, Fault::Away)];
        let commit = commit_without(&repo, &operator, &name, &away, note("doc:5")?).await;
        refused += usize::from(commit.is_err());
        HeldCaches::of(&operator).clear();
        let branch = repo.branch(&name).open().perform(&operator).await?;
        let mut fires = fired(&branch, &operator).await?;
        for at in 0..2 {
            stacked!(branch, &operator, note(&format!("doc:2{at}"))?);
            fires.extend(fired(&branch, &operator).await?);
        }
        assert_eq!(fires, [row("doc:1", "a")], "{name}");
    }
    assert!(refused <= 1, "{refused} commits were refused");
    Ok(())
}

/// A small deterministic generator (xorshift64*).
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % bound
    }

    fn coin(&mut self) -> bool {
        self.below(2) == 0
    }
}

/// How often each document fired.
async fn count<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    counts: &mut BTreeMap<String, usize>,
) -> Result<()> {
    for row in fired(branch, operator).await? {
        *counts.entry(row).or_default() += 1;
    }
    Ok(())
}

/// What an order fired.
struct Told {
    /// How often each document it brought fired.
    counts: Vec<usize>,
    /// Those an effect was to fire on.
    wanted: BTreeSet<usize>,
    /// What was done, for a failure to say.
    steps: String,
}

/// How the layers of an order are pointed at their trees.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Pointing {
    /// At one tree, and any may be away.
    One,
    /// At each beside those before it, and any may be away.
    Rivals,
    /// As [`Pointing::Rivals`], and none is ever away.
    RivalsRead,
}

/// Run the order of `seed`, and answer what it fired: `None` where the effect
/// was never put.
async fn order<S: PeerSpace>(
    repo: &Repository<Credential>,
    operator: &Peer<S, Session>,
    seed: u64,
    pointing: Pointing,
) -> Result<Option<Told>> {
    let rivals = pointing != Pointing::One;
    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let documents: Vec<String> = (0..30).map(|at| format!("doc:{at}")).collect();
    let titled: Vec<&str> = documents.iter().map(String::as_str).collect();
    let name = format!("order-{seed}-{pointing:?}").to_lowercase();
    let branch = layered(repo, operator, &name, &titled).await?;
    let kept = [NOTES, OTHER, PRIMARY][rng.below(3) as usize];
    // Read in the primary, it fires on what this replica writes itself.
    let on = if rng.coin() { PRIMARY } else { NOTES };
    let rule = effect_on(on)?;
    if rng.coin() {
        stacked!(branch, operator, effect_on(THIRD)?);
    }
    let mut trees: Vec<(&str, Revision)> = Vec::new();
    let (mut next, mut put) = (0, false);
    let mut wanted: Vec<&str> = Vec::new();
    let mut counts = BTreeMap::new();
    let mut steps = Vec::new();
    for at in 0..5 + rng.below(8) {
        let step = rng.below(6);
        let mut body = note(&format!("doc:9{at}"))?;
        let own = on == PRIMARY && !matches!(step, 0 | 1 | 3) && (put || step != 2) && rng.coin();
        if own {
            body.merge(done(&[titled[next]])?);
            wanted.push(titled[next]);
            next += 1;
        }
        match step {
            0 | 1 => {
                let mut donor = format!("{name}-notes");
                if rivals && rng.coin() {
                    donor.push_str("-apart");
                }
                let facts = mint_apart(repo, operator, &donor, done(&[titled[next]])?).await?;
                if on == NOTES {
                    wanted.push(titled[next]);
                }
                next += 1;
                if rivals {
                    claims::point_beside(&branch, operator, NOTES, &facts).await?;
                } else {
                    point(&branch, operator, &facts).await?;
                    trees.retain(|(layer, _)| *layer != NOTES);
                }
                trees.push((NOTES, facts));
            }
            2 if !put => {
                put = true;
                if kept == PRIMARY {
                    stacked!(branch, operator, rule.clone());
                } else {
                    let layer = kept.trim_start_matches("memory:");
                    let donor = format!("{name}-{layer}");
                    let minted = mint_apart(repo, operator, &donor, rule.clone()).await?;
                    if rivals {
                        claims::point_beside(&branch, operator, kept, &minted).await?;
                    } else {
                        point_at(&branch, operator, kept, &minted).await?;
                        trees.retain(|(layer, _)| *layer != kept);
                    }
                    trees.push((kept, minted));
                }
            }
            3 => alone!(branch, operator, body),
            // The effect's layer is moved: by one that holds the effect, or by
            // one that does not.
            2 if rivals && kept == OTHER && rng.coin() => {
                let mut donor = format!("{name}-other");
                if rng.coin() {
                    donor.push_str("-apart");
                }
                let moved = mint_apart(repo, operator, &donor, body).await?;
                claims::point_beside(&branch, operator, OTHER, &moved).await?;
                trees.push((OTHER, moved));
                if own {
                    wanted.pop();
                }
            }
            2 | 4 => {
                let fault = if rng.coin() {
                    Fault::Away
                } else {
                    Fault::Absent
                };
                let away: Vec<_> = trees
                    .iter()
                    .filter(|_| rng.coin() && pointing != Pointing::RivalsRead)
                    .map(|(_, minted)| (root(minted), fault))
                    .collect();
                let commit = commit_without(repo, operator, &name, &away, body);
                if let Err(error) = commit.await {
                    // A firing read every layer: nothing landed.
                    let unread = matches!(
                        error.downcast_ref(),
                        Some(CommitError::Fact(DialogCorpusError::UnreadLayer { .. }))
                    );
                    if !unread {
                        return Err(error);
                    }
                    if own {
                        wanted.pop();
                    }
                    steps.push("refused".into());
                }
                HeldCaches::of(operator).clear();
                steps.push(format!("{} away", away.len()));
            }
            _ => {
                stacked!(branch, operator, body);
            }
        }
        steps.push(step.to_string());
        if put && rng.below(4) == 0 {
            steps.push("count".into());
            count(&branch, operator, &mut counts).await?;
        }
    }
    if !put {
        return Ok(None);
    }
    for _ in 0..3 {
        count(&branch, operator, &mut counts).await?;
        stacked!(branch, operator, note("doc:80")?);
    }
    let fires = |of: &&str| counts.get(&row(of, "a")).copied().unwrap_or_default();
    let brought = titled[..next].iter();
    Ok(Some(Told {
        counts: brought.clone().map(fires).collect(),
        wanted: (0..next)
            .filter(|at| wanted.contains(&titled[*at]))
            .collect(),
        steps: format!("{kept} on {on}, {steps:?}"),
    }))
}

/// Whatever the order in which layers receive, go away and come back, and
/// commits are made, each document fires once.
async fn any_order<S: PeerSpace>(operator: Peer<S, Session>, peer: Peer<S>) -> Result<()> {
    let repo = test_repo(&operator, &peer).await;
    let (mut ran, mut wrong) = (0, Vec::new());
    for seed in SEEDS {
        let order = Box::pin(order(&repo, &operator, seed, Pointing::One));
        let Some(told) = order.await? else { continue };
        ran += 1;
        for (at, count) in told.counts.iter().enumerate() {
            if *count != usize::from(told.wanted.contains(&at)) {
                wrong.push(format!("{seed}: doc:{at} fired {count}, {}", told.steps));
            }
        }
    }
    assert!(ran > 0);
    assert!(wrong.is_empty(), "of {ran} orders: {wrong:#?}");
    Ok(())
}

const SEEDS: Range<u64> = 1..41;

on_both_providers! {
    settled:
        it_fires_a_settled_effect_when_its_layer_is_back_on_a_volatile_replica,
        it_fires_a_settled_effect_when_its_layer_is_back_on_a_filesystem_replica;
    in_turn:
        it_fires_the_effects_of_layers_away_in_turn_once_on_a_volatile_replica,
        it_fires_the_effects_of_layers_away_in_turn_once_on_a_filesystem_replica;
    moved_on:
        it_fires_no_effect_that_left_or_ran_elsewhere_on_a_volatile_replica,
        it_fires_no_effect_that_left_or_ran_elsewhere_on_a_filesystem_replica;
    saved_again:
        it_fires_an_effect_saved_again_while_its_layer_was_away_once_on_a_volatile_replica,
        it_fires_an_effect_saved_again_while_its_layer_was_away_once_on_a_filesystem_replica;
    in_part:
        it_fires_once_from_a_layer_that_read_in_part_on_a_volatile_replica,
        it_fires_once_from_a_layer_that_read_in_part_on_a_filesystem_replica;
    any_order:
        it_fires_once_in_any_order_on_a_volatile_replica,
        it_fires_once_in_any_order_on_a_filesystem_replica;
}
