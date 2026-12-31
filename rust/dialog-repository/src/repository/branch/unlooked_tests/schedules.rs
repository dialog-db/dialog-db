//! Random schedules over the engine, each run twice: with a device that
//! writes while the remote is away, and with the remote always there.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Error, Result, ensure};

use super::*;

/// What one step of a schedule does, on one of four branches: the two of the
/// device that loses the remote, then the two of the one that never does.
#[derive(Debug, Clone, Copy)]
enum Step {
    /// The first device loses the remote, or has it again.
    Away(bool),
    /// The branch writes the value that the key held at first.
    Save(usize, usize),
    /// The branch takes that value out.
    TakeOut(usize, usize),
    /// The branch writes more than any other did.
    Much(usize),
    /// The branch pulls from the remote.
    Pull(usize),
    /// The branch pulls from the remote and pushes to it.
    Push(usize),
    /// The branch pushes to the remote.
    Give(usize),
    /// The branch pulls from the other one of its device.
    Beside(usize),
    /// The branch pushes to the other one of its device.
    Hand(usize),
}

impl Step {
    /// The branch that takes the step.
    fn at(self) -> Option<usize> {
        match self {
            Self::Away(_) => None,
            Self::Save(at, _) | Self::TakeOut(at, _) => Some(at),
            Self::Much(at)
            | Self::Pull(at)
            | Self::Push(at)
            | Self::Give(at)
            | Self::Beside(at)
            | Self::Hand(at) => Some(at),
        }
    }

    /// Whether the step can be refused: a hand-over that is no step forward for
    /// the other branch, whatever the remote does, and with the remote `away`
    /// what a branch of that device asks of it. So can taking out what the
    /// device never saw. A write is refused for one reason only: the rules have
    /// yet to run over what a pull brought, and it is not all here (#2315).
    fn may_be_refused(self, away: bool, error: &Error) -> bool {
        match self {
            Self::Hand(_) => true,
            Self::Pull(at)
            | Self::Push(at)
            | Self::Give(at)
            | Self::Beside(at)
            | Self::TakeOut(at, _) => away && at < 2,
            Self::Save(at, _) | Self::Much(at) => {
                let said = format!("{error:#}");
                let walks = said.contains("watermark diff");
                away && at < 2 && walks && said.contains("is not in the local archive")
            }
            Self::Away(_) => false,
        }
    }
}

const KEYS: usize = 3;

/// The fact that a key of the schedule stands for.
type Told = (String, Value);

/// How the facts of a schedule are spelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spelled {
    /// Each its own way, in an entity of its own.
    Apart,
    /// The first two are values of one entity that differ in their type alone.
    Alike,
}

fn facts(rng: &mut Numbers, spelled: Spelled) -> Result<Vec<Told>> {
    let keys = (0..KEYS).map(|_| 100 + rng.below(ENTITIES - 100));
    let mut facts: Vec<Told> = keys.map(|key| (format!("id:{key}"), text(key))).collect();
    if spelled == Spelled::Alike {
        let of = facts[0].0.clone();
        for (fact, is) in facts.iter_mut().zip(spelled_alike()?) {
            *fact = (of.clone(), is);
        }
    }
    Ok(facts)
}

/// Numbers that a seed fixes, the same on every platform (splitmix64).
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, end: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((mixed ^ (mixed >> 31)) % end as u64) as usize
    }
}

fn schedule(rng: &mut Numbers) -> Vec<Step> {
    let steps = 10 + rng.below(20);
    let mut schedule = vec![Step::Away(true)];
    // The branches beside each device's own meet the remote for the first time
    // in the schedule. One that has written more by then merges into its own
    // tree, where nothing but a record takes a fact out.
    for branch in [1, 3] {
        if rng.below(2) == 0 {
            schedule.push(Step::Much(branch));
        }
    }
    for _ in 0..steps {
        // Most is done on the device that is away.
        let branch = match rng.below(3) {
            0 => rng.below(4),
            _ => rng.below(2),
        };
        let key = rng.below(KEYS);
        schedule.push(match rng.below(20) {
            0..3 => Step::Away(rng.below(10) < 7),
            3..8 => Step::Save(branch, key),
            8..12 => Step::TakeOut(branch, key),
            12 => Step::Much(branch),
            13 | 14 => Step::Pull(branch),
            15 | 16 => Step::Push(branch),
            17 | 18 => Step::Beside(branch),
            _ => Step::Hand(branch),
        });
    }
    schedule
}

/// The four branches, the env each is used through, and the branch at the
/// remote as each device knows it.
struct World {
    branches: Vec<Branch>,
    envs: Vec<Env>,
    remotes: Vec<ConnectedBranch>,
}

impl World {
    async fn new(facts: &[Told]) -> Result<Self> {
        let mut held = texts(ENTITIES)?;
        for (of, is) in facts {
            let (the, of) = ("note/text".parse()?, of.parse()?);
            held.associate(the, of, is.clone(), Cardinality::Many);
        }
        let devices = beside(held, test_session_with_peer().await).await?;
        let ((other, there), (branch, env)) = devices;
        let (mut branches, mut envs, mut remotes) = (vec![], vec![], vec![]);
        for (main, env) in [(branch, env), (other, there)] {
            save(&main, &env, says("id:7", text(1), Cardinality::Many)?).await?;
            let beside = main.subject().branch("beside").open();
            let beside = beside.perform(&env).await?;
            main.push_to(&beside).perform(&env).await?;
            main.push().to(&beside).perform(&env).await?;
            beside.refresh(&env).await?;
            pull(&beside, &main, &env).await?;
            save(&beside, &env, says("id:7", text(2), Cardinality::Many)?).await?;
            let remote = remote_of(&main, &env).await?;
            for branch in [main, beside] {
                branches.push(branch);
                envs.push(env.clone());
                remotes.push(remote.clone());
            }
        }
        Ok(Self {
            branches,
            envs,
            remotes,
        })
    }

    async fn pull(&self, at: usize) -> Result<()> {
        let (branch, env) = (&self.branches[at], &self.envs[at]);
        let pull = branch.pull(Download::MinimalRanges);
        pull.from(self.remotes[at].clone()).perform(env).await?;
        branch.refresh(env).await?;
        Ok(())
    }

    async fn give(&self, at: usize) -> Result<()> {
        let push = self.branches[at].push().to(self.remotes[at].clone());
        push.perform(&self.envs[at]).await?;
        Ok(())
    }

    async fn take(&self, step: Step, facts: &[Told]) -> Result<()> {
        match step {
            Step::Away(away) => self.envs[0].offline(away),
            Step::Save(at, key) => {
                let (of, is) = &facts[key];
                let says = says(of, is.clone(), Cardinality::Many)?;
                save(&self.branches[at], &self.envs[at], says).await?;
            }
            Step::TakeOut(at, key) => {
                let (branch, env) = (&self.branches[at], &self.envs[at]);
                let (of, is) = &facts[key];
                take_out(branch, env, of, is.clone()).await?;
            }
            Step::Much(at) => write_much(&self.branches[at], &self.envs[at]).await?,
            Step::Pull(at) => self.pull(at).await?,
            Step::Push(_) => bail!("a pull and a push, taken apart"),
            Step::Give(at) => self.give(at).await?,
            Step::Beside(at) => {
                pull(&self.branches[at], &self.branches[at ^ 1], &self.envs[at]).await?;
            }
            Step::Hand(at) => {
                let push = self.branches[at].push().to(&self.branches[at ^ 1]);
                push.perform(&self.envs[at]).await?;
            }
        }
        Ok(())
    }

    async fn refresh(&self) -> Result<()> {
        for (branch, env) in self.branches.iter().zip(&self.envs) {
            branch.refresh(env).await?;
        }
        Ok(())
    }

    /// Every branch syncs until all hold the same, and what that is.
    async fn settled(&self, facts: &[Told]) -> Result<Vec<BTreeMap<String, Vec<Value>>>> {
        self.envs[0].offline(false);
        for _ in 0..3 {
            for at in 0..4 {
                self.pull(at).await?;
                self.give(at).await?;
                self.refresh().await?;
            }
        }
        let mut held_by = Vec::new();
        for (branch, env) in self.branches.iter().zip(&self.envs) {
            let mut found = BTreeMap::new();
            for (of, _) in facts {
                found.insert(of.clone(), held(branch, env, of).await?);
            }
            held_by.push(found);
        }
        Ok(held_by)
    }
}

/// What the remote has of the tree a save did not look at, once it answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Remote {
    /// All of it.
    Whole,
    /// Nothing until the schedule is over: it has yet to be copied there.
    Behind,
}

/// Runs the schedule of `seed` both ways, and says how many saves were noted.
async fn compare(seed: u64, remote: Remote, spelled: Spelled) -> Result<usize> {
    let mut rng = Numbers(seed);
    let facts = facts(&mut rng, spelled)?;
    let schedule = schedule(&mut rng);

    let world = World::new(&facts).await?;
    let (mut taken, mut noted, mut away) = (Vec::new(), 0, false);
    let mut lacking = BTreeSet::new();
    let steps = schedule.into_iter().flat_map(|step| match step {
        Step::Push(at) => vec![Step::Pull(at), Step::Give(at)],
        step => vec![step],
    });
    for step in steps {
        let asked = world.envs[0].asked();
        let before = world.branches[0].unlooked().noted(&world.envs[0]).await?;
        if let Step::Away(now) = step {
            away = now;
        }
        match world.take(step, &facts).await {
            Ok(()) => taken.push(step),
            Err(error) if step.may_be_refused(away, &error) => {}
            // Whatever that device asks a remote that lacks a part of the tree.
            Err(_) if !lacking.is_empty() && step.at().is_some_and(|at| at < 2) => {}
            Err(error) => return Err(error.context(format!("seed {seed}: {step:?} is refused"))),
        }
        world.refresh().await?;
        let after = world.branches[0].unlooked().noted(&world.envs[0]).await?;
        let new = after.difference(&before).count();
        noted += new;
        if remote == Remote::Behind && new > 0 {
            let env = &world.envs[0];
            for name in env.asked().difference(&asked) {
                let read =
                    nodes::Read::<CorpusNode>::new(world.branches[0].subject(), name.clone());
                if read.locally().perform(env).await?.is_none() {
                    env.fault(name.clone(), Fault::Absent);
                    lacking.insert(name.clone());
                }
            }
        }
    }
    let aside = world.branches[0].unlooked().aside().len();
    world.envs[0].heal();
    let found = world.settled(&facts).await?;
    let left = world.branches[0].unlooked().noted(&world.envs[0]).await?;

    let ideal = World::new(&facts).await?;
    for step in &taken {
        if !matches!(step, Step::Away(_)) {
            ideal.take(*step, &facts).await?;
            ideal.refresh().await?;
        }
    }
    let wanted = ideal.settled(&facts).await?;
    ensure!(
        found == wanted,
        "seed {seed}: {found:?}, and with the remote there {wanted:?}, after {taken:?} over {facts:?}"
    );
    let cell = world.branches[0].unlooked();
    ensure!(
        left.is_empty() && cell.aside().is_empty(),
        "seed {seed}: {left:?} is left open, or something aside"
    );
    Ok(match remote {
        Remote::Whole => noted,
        Remote::Behind => aside,
    })
}

/// Whatever a device writes, takes out and hands from branch to branch with the
/// remote away, every branch comes to hold what it would had the remote been
/// there all along.
///
/// The seeds are those of 400 at which a device that settles nothing comes to
/// other facts.
#[dialog_common::test]
async fn it_comes_to_what_an_online_device_would() -> Result<()> {
    let mut noted = 0;
    for seed in [
        1038, 1060, 1163, 1166, 2012, 2096, 2126, 2162, 2165, 2182, 2186,
    ] {
        noted += compare(seed, Remote::Whole, Spelled::Apart).await?;
    }
    assert!(
        noted > 11,
        "too few saves were made without a look: {noted}"
    );
    Ok(())
}

/// The same where two values of an entity are spelled the same.
///
/// The seeds are those of 300 at which a record that names a value by its hash
/// alone comes to other facts.
#[dialog_common::test]
async fn it_comes_to_the_same_with_values_spelled_the_same() -> Result<()> {
    for seed in [121, 155, 262] {
        compare(seed, Remote::Whole, Spelled::Alike).await?;
    }
    Ok(())
}

/// The same where the remote lacks that part of the tree until the schedule is
/// over: what was set aside is settled late, after other lines were merged.
///
/// At the first seed a device that never asks again comes to other facts.
#[dialog_common::test]
async fn it_comes_to_the_same_where_a_part_turns_up_late() -> Result<()> {
    let mut aside = 0;
    for seed in [1022, 1000, 1001, 1002, 1003, 1004, 1005, 1006, 1007, 1008] {
        aside += compare(seed, Remote::Behind, Spelled::Apart).await?;
    }
    assert!(aside > 1, "too few saves were set aside: {aside}");
    Ok(())
}
