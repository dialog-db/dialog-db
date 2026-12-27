//! What the lookups of a recursion ask for beside the one that is waited for.
//!
//! These count what a replica that holds nothing fetches from a remote, which
//! a replica on the web does the same way: the remote these stand up is a
//! directory, which only a native test can have. What a step looks up first,
//! which this goes by, is tested on both (`first_lookup`).

use super::first_lookup::{counting, installed, names, read, var, written};
use super::remote::Shared;
use super::*;
use crate::helpers::{Counting, Failing, Order as Round};
use dialog_common::Blake3Hash;
use dialog_corpus::Selector;
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::StreamExt as _;
use std::collections::HashSet;

/// How many things that are not asked about each relation is stored of, so
/// that what it holds of `t:1` lies in blocks of its own.
const OTHERS: usize = 1_500;

/// A remote that holds `rule` and `facts`, each of its relations among those
/// of [`OTHERS`], and replicas that hold nothing.
struct Cold {
    session: Peer<VolatileSpace, Session>,
    shared: Shared,
}

/// What a replica that held nothing read, and what for.
struct Waited {
    counts: usize,
    /// The round trips, by how many blocks each fetched.
    rounds: Vec<usize>,
    asked: HashSet<Blake3Hash>,
    failed: u64,
}

impl Cold {
    async fn of(rule: DeductiveRule, facts: &[(&str, String, String)]) -> Result<Self> {
        let (session, peer) = test_session_with_peer().await;
        let mut changes = installed(rule)?;
        let relations: BTreeSet<_> = facts.iter().map(|(the, ..)| *the).collect();
        for the in relations {
            for at in 0..OTHERS {
                names(&mut changes, the, format!("f:{at}"), format!("g:{at}"))?;
            }
        }
        for (the, of, is) in facts {
            names(&mut changes, the, of.clone(), is.clone())?;
        }
        let shared = Shared::new(&session, &peer).await?;
        arrive(&shared.main, &session, changes).await?;
        shared.main.push().perform(&session).await?;
        Ok(Cold { session, shared })
    }

    /// Every count, read by a replica that holds nothing and whose reads of
    /// `failing` fail, with or without fetching on a guess.
    async fn read(&self, guessing: bool, failing: &HashSet<Blake3Hash>) -> Result<Waited> {
        let (operator, profile) = test_session_with_peer().await;
        let replica = self
            .shared
            .replica(&self.session, &operator, &profile)
            .await?;
        replica
            .pull(Download::MinimalRanges)
            .perform(&operator)
            .await?;
        let counting = match guessing {
            true => Counting::new(operator),
            false => Counting::new(operator).on_demand(),
        };
        let nodes = Failing::new(counting.clone());
        failing.iter().for_each(|node| nodes.fail(node.clone()));
        let reading = replica.select(query("n/count", None, None)?);
        let reading = reading.perform(&nodes).try_vec();
        let (rows, rounds) = counting.rounds(Round::Together, reading).await;
        Ok(Waited {
            counts: rows?.len(),
            rounds,
            asked: nodes.asked(),
            failed: nodes.failed(),
        })
    }
}

/// How many things name the one that is left out.
const NAMING: usize = 20_000;

/// `t:1` names two things by `a/r`, which the rule goes on to. Of each it looks
/// up first whether it names `e:1` by `b/r`, which binds nothing, and then what
/// names it by `w/r`. The first thing is left out by that, though [`NAMING`]
/// name it, and one names the second, which names `e:1` too. What is stored of
/// the two lies apart from what was read of `t:1`, so the rule waits for it.
async fn leaving_one_out() -> Result<Cold> {
    let mut facts = vec![
        ("a/r", "t:1".to_string(), "b:1".to_string()),
        ("a/r", "t:1".to_string(), "b:2".to_string()),
        ("b/r", "b:2".to_string(), "e:1".to_string()),
        ("w/r", "p:one".to_string(), "b:2".to_string()),
        ("b/r", "p:one".to_string(), "e:1".to_string()),
    ];
    facts.extend((0..NAMING).map(|at| ("w/r", format!("p:{at}"), "b:1".to_string())));
    let lookups = vec![
        read("a/r", "a", var("q")),
        written("b/r", "q"),
        read("w/r", "p", var("q")),
        written("b/r", "p"),
    ];
    Cold::of(counting(1, lookups)?, &facts).await
}

/// The lookups that could run are asked for together, so a rule waits for four
/// of them as long as for one, though it makes one after the other.
#[dialog_common::test]
async fn it_waits_once_for_the_lookups_that_could_run() -> Result<()> {
    const EVERY: [&str; 4] = ["a/r", "h/r", "p/r", "w/r"];
    // What names a thing lies apart by the relation, where what is stored of
    // it lies together.
    let mut facts = Vec::from(EVERY.map(|the| (the, "e:2".to_string(), "t:1".to_string())));
    facts.push(("b/r", "e:2".to_string(), "e:1".to_string()));
    let lookups = |of: &[&str]| -> Vec<_> {
        let of = of.iter().enumerate();
        of.flat_map(|(at, the)| {
            let named = format!("p{at}");
            [read(the, &named, var("a")), written("b/r", &named)]
        })
        .collect()
    };
    let nothing = HashSet::new();
    let single = Cold::of(counting(1, lookups(&EVERY[..1]))?, &facts).await?;
    let single = single.read(true, &nothing).await?;
    let every = Cold::of(counting(1, lookups(&EVERY))?, &facts).await?;
    let ahead = every.read(true, &nothing).await?;
    assert_eq!((single.counts, ahead.counts), (2, 2));
    // A tree may be a level deeper for the rule in it.
    assert!(
        ahead.rounds.len() <= single.rounds.len() + 1,
        "{:?} for four, {:?} for one",
        ahead.rounds,
        single.rounds
    );
    // Nothing is guessed on demand, where each is waited for.
    let demanded = every.read(false, &nothing).await?;
    assert_eq!(demanded.counts, 2);
    assert!(
        demanded.rounds.len() > ahead.rounds.len(),
        "{:?} on demand, {:?} ahead",
        demanded.rounds,
        ahead.rounds
    );
    Ok(())
}

/// A guess asks for the two ends of what the lookup would read, however much
/// that is, so little is fetched for one that is not made.
#[dialog_common::test]
async fn it_guesses_the_ends_of_a_lookup_that_may_not_be_made() -> Result<()> {
    let cold = leaving_one_out().await?;
    let nothing = HashSet::new();
    let guessed = cold.read(true, &nothing).await?;
    let demanded = cold.read(false, &nothing).await?;
    assert_eq!((guessed.counts, demanded.counts), (2, 2));
    let beside = guessed.asked.difference(&demanded.asked).count();
    assert!((1..=8).contains(&beside), "{beside} blocks on a guess");
    // All that names the thing left out is many blocks.
    let main = &cold.shared.main;
    let nodes = Failing::new(cold.session.clone());
    let left_out = Value::Entity("b:1".parse()?);
    let naming = Selector::new().the("w/r".parse()?).is(left_out);
    let naming = main.claims().select(naming).perform(&nodes).await?;
    assert_eq!(naming.count().await, NAMING);
    let whole = nodes.asked().len();
    assert!(whole > 4 * 8, "fixture: {whole} blocks");
    Ok(())
}

/// A block that only a guess asked for fails nothing where it cannot be read.
#[dialog_common::test]
async fn it_is_not_failed_by_a_block_it_only_guessed_at() -> Result<()> {
    let cold = leaving_one_out().await?;
    let nothing = HashSet::new();
    let guessed = cold.read(true, &nothing).await?;
    let demanded = cold.read(false, &nothing).await?;
    let only: HashSet<_> = guessed.asked.difference(&demanded.asked).cloned().collect();
    assert!(!only.is_empty(), "fixture: a block is asked for on a guess");
    let failing = cold.read(true, &only).await?;
    assert!(failing.failed > 0, "fixture: the guess failed");
    assert_eq!(failing.counts, 2);
    // One that is needed fails the read.
    assert!(cold.read(true, &demanded.asked).await.is_err());
    Ok(())
}

/// Where the first lookup finds what it reads on the replica and leaves
/// nothing, no other is asked for.
#[dialog_common::test]
async fn it_guesses_nothing_where_the_first_lookup_need_not_wait() -> Result<()> {
    let facts = [
        ("a/r", "t:1".to_string(), "e:1".to_string()),
        ("w/r", "e:1".to_string(), "t:1".to_string()),
    ];
    let rule = counting(
        1,
        vec![read("w/r", "p", var("a")), read("a/r", "a", var("q"))],
    )?;
    let cold = Cold::of(rule, &facts).await?;
    let main = &cold.shared.main;
    // The source holds every block in memory.
    let read = main.select(query("n/count", None, None)?);
    assert_eq!(read.perform(&cold.session).try_vec().await?.len(), 2);
    let counting = Counting::new(cold.session.clone());
    let read = main.select(query("n/count", None, None)?);
    assert_eq!(read.perform(&counting).try_vec().await?.len(), 2);
    assert_eq!(counting.count("Preload"), 0, "{:?}", counting.snapshot());
    Ok(())
}
