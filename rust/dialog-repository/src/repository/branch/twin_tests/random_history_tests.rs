//! Random histories in which peers lie (#1890), against a plain model.
//!
//! A peer claims in its head to have seen commits of others that nobody made,
//! or destroys the record of one that somebody did. Before and after that the
//! replicas write, retract, write again, pull and push over several remotes.
//! Whatever is lied, a replica reads what was written into the heads it
//! merged and not retracted by one that had read it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;
use std::ops::Range;

use super::super::malformed_tests::Forged;
use super::*;

/// What a head has taken in: the writes it has seen, and those of them that
/// were retracted, each by its number.
#[derive(Clone, Default, Debug)]
struct Seen {
    written: BTreeSet<usize>,
    gone: BTreeSet<usize>,
}

impl Seen {
    fn take(&mut self, other: &Self) {
        self.written.extend(&other.written);
        self.gone.extend(&other.gone);
    }

    fn live(&self) -> impl Iterator<Item = usize> {
        self.written.difference(&self.gone).copied()
    }
}

/// One write: the note, and the commit that wrote it.
struct Write {
    note: String,
    by: usize,
    version: Version,
}

struct Dice(u64);

impl Dice {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % bound as u64) as usize
    }

    fn one<T: Copy>(&mut self, of: &[T]) -> Option<T> {
        (!of.is_empty()).then(|| of[self.below(of.len())])
    }
}

struct History {
    replicas: Vec<Replica<VolatileSpace>>,
    seen: Vec<Seen>,
    remotes: Vec<Seen>,
    writes: Vec<Write>,
    /// Who made commits up, and is not heard of again.
    gone: Vec<bool>,
    /// What was done, to tell a history that goes wrong.
    steps: Vec<String>,
}

impl History {
    fn notes(&self, seen: &Seen) -> BTreeSet<String> {
        seen.live().map(|at| self.writes[at].note.clone()).collect()
    }

    async fn write(&mut self, by: usize, note: String) -> Result<()> {
        self.steps.push(format!("{by}+{note}"));
        self.replicas[by].write(&note).await?;
        let version = self.replicas[by].head()?.version();
        self.seen[by].written.insert(self.writes.len());
        self.writes.push(Write { note, by, version });
        Ok(())
    }

    async fn retract(&mut self, by: usize, note: String) -> Result<()> {
        self.steps.push(format!("{by}-{note}"));
        self.replicas[by].retract(&note).await?;
        let live: Vec<_> = self.seen[by].live().collect();
        let gone = live.into_iter().filter(|at| self.writes[*at].note == note);
        let gone: Vec<_> = gone.collect();
        self.seen[by].gone.extend(gone);
        Ok(())
    }

    async fn pull(&mut self, by: usize, remote: usize) -> Result<()> {
        self.steps.push(format!("{by}<{remote}"));
        let pulled = self.replicas[by].pull(remote).await;
        pulled.with_context(|| self.steps.join(" "))?;
        let theirs = self.remotes[remote].clone();
        self.seen[by].take(&theirs);
        self.check(by).await
    }

    async fn push(&mut self, by: usize, remote: usize) -> Result<()> {
        // A push also succeeds where the remote has seen all of ours, and
        // changes nothing then.
        let (ours, theirs) = (&self.seen[by], &self.remotes[remote]);
        let ahead = theirs.written.is_subset(&ours.written) && theirs.gone.is_subset(&ours.gone);
        let has_head = self.replicas[by].branch.revision().is_some();
        if self.replicas[by].push(remote).await.is_ok() && ahead && has_head {
            self.steps.push(format!("{by}>{remote}"));
            self.remotes[remote] = self.seen[by].clone();
        }
        Ok(())
    }

    async fn check(&self, by: usize) -> Result<()> {
        let read: BTreeSet<_> = self.replicas[by].notes().await?.into_iter().collect();
        let expected = self.notes(&self.seen[by]);
        anyhow::ensure!(
            read == expected,
            "{by} reads {read:?} and not {expected:?} after {}",
            self.steps.join(" ")
        );
        Ok(())
    }

    /// A peer lies of another writer, in a head nobody has yet.
    async fn lie(&mut self, by: usize, dice: &mut Dice) -> Result<Option<String>> {
        let others: Vec<_> = (0..self.writes.len())
            .filter(|at| self.writes[*at].by != by)
            .collect();
        let known: Vec<_> = (others.iter().copied())
            .filter(|at| self.seen[by].written.contains(at))
            .collect();
        let destroys = dice.below(2) == 0;
        let Some(of) = dice.one(if destroys { &known } else { &others }) else {
            return Ok(None);
        };
        self.write(by, format!("lie{}", self.writes.len())).await?;
        let (whose, version) = (self.writes[of].by, self.writes[of].version);
        if destroys {
            // Gone, or one that its writer did not sign.
            let (how, sign) = [(Forged::Gone, '!'), (Forged::Unsigned, '%')][dice.below(2)];
            if self.replicas[by].forget(version, how).await.is_ok() {
                self.steps
                    .push(format!("{by}{sign}{}", self.writes[of].note));
            }
            return Ok(Some(self.writes[of].note.clone()));
        }
        let context = self.replicas[by].region().await?.context;
        let known = context
            .get(&version.origin)
            .map_or(0, |seen| seen.edition.value());
        let edition = known + 1 + [0, 1, 4, 40][dice.below(4)];
        let watermark = Watermark {
            edition: Edition::new(edition),
            count: 1,
        };
        // Commits it makes up beside the claim. One made up under a version
        // that its writer signs as well is not told from the writer's own
        // without a digest in the record: a later sync says that two replicas
        // wrote with one key. So a peer makes them up only of a writer that
        // is at its first commit, and takes in nothing after.
        let theirs = self.replicas[whose].head()?.edition.value();
        let claimed = edition.min(self.replicas[by].head()?.edition.value());
        let records = match theirs {
            0 => claimed.min(dice.below(3) as u64),
            _ => 0,
        };
        self.gone[by] = records > 0;
        self.steps.push(format!("{by}?{whose}@{edition}/{records}"));
        self.replicas[by]
            .claim(watermark, records, version.origin)
            .await?;
        Ok(None)
    }
}

async fn holds(seed: u64) -> Result<()> {
    let mut dice = Dice(seed);
    let (many, remotes) = (2 + dice.below(3), 1 + dice.below(3));
    let world = World::seeded(seed, remotes).await?;
    let mut replicas = Vec::new();
    for at in 0..many {
        replicas.push(
            world
                .replica(&format!("writer{at}"), volatile().await?)
                .await?,
        );
    }
    let mut history = History {
        replicas,
        seen: vec![Seen::default(); many],
        remotes: vec![Seen::default(); remotes],
        writes: Vec::new(),
        gone: vec![false; many],
        steps: Vec::new(),
    };
    let mut lies = 1 + dice.below(3);
    let mut told: Option<String> = None;
    let length = 12 + dice.below(24);
    for step in 0..length {
        let by = dice.below(many);
        let remote = dice.below(remotes);
        if history.gone[by] {
            continue;
        }
        let live: Vec<_> = history.notes(&history.seen[by]).into_iter().collect();
        if lies > 0 && step > 2 && dice.below(6) == 0 {
            lies -= 1;
            // What is lied about is what the rest goes on with, and mostly
            // somebody takes the lie over at once.
            told = history.lie(by, &mut dice).await?.or(told);
            if dice.below(4) > 0 {
                history.push(by, remote).await?;
                let next = (by + 1 + dice.below(many - 1)) % many;
                if !history.gone[next] {
                    history.pull(next, remote).await?;
                }
            }
            continue;
        }
        match dice.below(10) {
            0..3 => history.write(by, format!("n{step}")).await?,
            3 => {
                let again = (history.writes.iter())
                    .map(|write| write.note.clone())
                    .find(|note| !live.contains(note));
                if let Some(note) = again {
                    history.write(by, note).await?;
                }
            }
            4 | 5 if !live.is_empty() => {
                let told = told.clone().filter(|note| live.contains(note));
                let note = match told {
                    Some(note) if dice.below(3) > 0 => note,
                    _ => live[dice.below(live.len())].clone(),
                };
                history.retract(by, note).await?;
            }
            6 | 7 => history.pull(by, remote).await?,
            8 => {
                history.steps.push(format!("{by}~"));
                history.replicas[by].reopen().await?;
            }
            _ => {
                history.pull(by, remote).await?;
                history.push(by, remote).await?;
            }
        }
    }
    for _ in 0..3 {
        for remote in 0..remotes {
            for by in (0..many)
                .filter(|by| !history.gone[*by])
                .collect::<Vec<_>>()
            {
                history.pull(by, remote).await?;
                history.push(by, remote).await?;
            }
        }
    }
    let mut every = Seen::default();
    let left: Vec<_> = (0..many).filter(|by| !history.gone[*by]).collect();
    for by in &left {
        every.take(&history.seen[*by]);
    }
    for by in left {
        let read = history.replicas[by].notes().await?;
        let every: Vec<_> = history.notes(&every).into_iter().collect();
        anyhow::ensure!(
            read == every,
            "{by} ends with {read:?}, not {every:?}: {}",
            history.steps.join(" ")
        );
    }
    Ok(())
}

/// The histories a run of the tests takes. More of them, for a change to how
/// heads are merged, take about a minute for a thousand.
const SEEDS: Range<u64> = 0..24;

#[dialog_common::test]
async fn it_reads_what_a_plain_model_does_whatever_peers_lie() -> Result<()> {
    let mut wrong = Vec::new();
    for seed in SEEDS {
        if let Err(error) = holds(seed).await {
            wrong.push(format!("seed {seed}: {error:#}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} go wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
