//! Replicas that keep in step through `Branch::replicate` over several
//! remotes: whether they come to rest once nobody writes (#1459). They print
//! what they find and assert nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use anyhow::Result;
use dialog_corpus::{Cardinality, Fact, Instruction, Value};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_ucan::UcanAddress;
use dialog_remote_ucan::helpers::UcanServiceAddress;
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::stream::{self, select_all};
use futures_util::{FutureExt as _, StreamExt as _, future::join_all};
use tokio::time::{sleep, timeout};

use super::Replicated;
use crate::helpers::connect;
use crate::{Branch, ConnectedBranch, Download, RepositoryExt as _, SiteAddress};

struct R {
    session: Peer<VolatileSpace, Session>,
    branch: Branch,
    remotes: Vec<ConnectedBranch>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Write(usize),
    Pull(usize, usize),
    Push(usize, usize),
}

/// How the replicas sync.
#[derive(Clone, Copy, Debug, PartialEq)]
enum How {
    /// `Branch::replicate`, told by the remotes' watches.
    Watched,
    /// `Branch::replicate` on ticks a few milliseconds apart, no watches.
    Ticks,
    /// Pull and push one remote after the other, all replicas at once.
    InTurn,
    /// Pull every remote, then push every one, all replicas at once.
    PullsFirst,
}

struct Rng(u64);
impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = (self.0)
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

async fn write(r: &R, of: &str) -> Result<()> {
    let fact = Fact {
        the: "note/body".parse()?,
        of: format!("note:{of}").parse()?,
        is: Value::String(of.into()),
    };
    let note = Instruction::Assert(fact, Cardinality::Many);
    r.branch
        .commit(stream::iter([note]))
        .perform(&r.session)
        .await?;
    Ok(())
}

async fn world(
    service: &UcanServiceAddress,
    writers: usize,
    remotes: usize,
    how: How,
) -> Result<Vec<R>> {
    let mut address = UcanAddress::new(&service.endpoint);
    if how == How::Watched {
        address = address.with_socket(&service.socket);
    }
    let address = SiteAddress::Ucan(address);
    let (operator, profile) = test_session_with_peer().await;
    let repo = profile
        .space(unique_name("replicating"))
        .create()
        .perform(&operator)
        .await?;
    let mut rs: Vec<R> = vec![];
    for _ in 0..writers {
        let (session, peer) = test_session_with_peer().await;
        let grant = repo
            .access()
            .claim(&repo)
            .delegate(peer.did())
            .perform(&operator)
            .await?;
        peer.access().save(grant).perform(&session).await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(&session)
            .await?;
        let origin = connect("origin", address.clone(), repo.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let mut tracked = vec![];
        for at in 0..remotes {
            // Each remote branch is a head of its own, as one of another
            // service is.
            let remote = origin
                .branch(format!("m{at}"))
                .open()
                .perform(&session)
                .await?;
            branch.pull_from(remote.clone()).perform(&session).await?;
            branch.push_to(remote.clone()).perform(&session).await?;
            tracked.push(remote);
        }
        rs.push(R {
            session,
            branch,
            remotes: tracked,
        });
    }
    Ok(rs)
}

struct End {
    one: bool,
    quiet: bool,
    moves: usize,
    errors: BTreeMap<String, usize>,
}

async fn run(
    service: &UcanServiceAddress,
    program: &[Op],
    writers: usize,
    remotes: usize,
    how: How,
    during: bool,
    cap: usize,
    seed: u64,
) -> Result<End> {
    let rs = world(service, writers, remotes, how).await?;
    write(&rs[0], "base").await?;
    for at in 0..remotes {
        rs[0]
            .branch
            .push()
            .to(&rs[0].remotes[at])
            .perform(&rs[0].session)
            .await?;
    }
    for r in &rs[1..] {
        r.branch
            .pull(Download::MinimalRanges)
            .from(&r.remotes[0])
            .perform(&r.session)
            .await?;
    }
    let step = async |at: usize, op: Op| -> Result<()> {
        match op {
            Op::Write(who) => write(&rs[who], &format!("n{who}.{at}")).await?,
            Op::Pull(who, from) => {
                let r = &rs[who];
                let _ = r
                    .branch
                    .pull(Download::MinimalRanges)
                    .from(&r.remotes[from])
                    .perform(&r.session)
                    .await;
            }
            Op::Push(who, to) => {
                let r = &rs[who];
                let _ = r.branch.push().to(&r.remotes[to]).perform(&r.session).await;
            }
        }
        Ok(())
    };
    if !during {
        for (at, op) in program.iter().enumerate() {
            step(at, *op).await?;
        }
    }
    let mut errors: BTreeMap<String, usize> = BTreeMap::new();
    let (mut moves, mut quiet) = (0, false);
    let heads = || -> Vec<_> {
        rs.iter()
            .map(|r| r.branch.revision().map(|head| head.version()))
            .collect()
    };
    let writing = async {
        if during {
            let mut rng = Rng(seed | 1);
            for (at, op) in program.iter().enumerate() {
                sleep(Duration::from_millis(rng.below(8) as u64)).await;
                if let Op::Write(_) = op {
                    // A pull that lands meanwhile refuses the commit: it is made again.
                    let mut tries = 0;
                    while let Err(error) = step(at, *op).await {
                        tries += 1;
                        if tries % 500 == 0 {
                            println!(
                                "ZW seed {seed} step {at} {op:?} refused {tries} times: {error:#}"
                            );
                        }
                        sleep(Duration::from_millis(1)).await;
                    }
                }
            }
        }
    };
    let began = std::time::Instant::now();
    match how {
        How::Watched | How::Ticks => {
            let streams = rs.iter().enumerate().map(|(who, r)| {
                let ticks = stream::unfold(
                    Rng(seed.wrapping_add(who as u64 * 77) | 1),
                    move |mut rng| async move {
                        // A tick is also what sends a commit made meanwhile.
                        let least = if how == How::Watched { 50 } else { 5 };
                        sleep(Duration::from_millis(least + rng.below(20) as u64)).await;
                        Some(((), rng))
                    },
                );
                r.branch
                    .replicate(Download::MinimalRanges)
                    .every(ticks.boxed())
                    .perform(&r.session)
                    .boxed()
            });
            let mut events = select_all(streams);
            let mut writing = Box::pin(writing.fuse());
            let mut wrote = false;
            loop {
                let next = tokio::select! {
                    () = &mut writing, if !wrote => { wrote = true; continue; }
                    next = timeout(Duration::from_millis(400), events.next()) => next,
                };
                match next {
                    Err(_) if wrote => {
                        quiet = true;
                        break;
                    }
                    Err(_) => {}
                    Ok(None) => break,
                    Ok(Some(Ok(Replicated::Unwatched(_)))) => {
                        *errors.entry("unwatched".into()).or_default() += 1
                    }
                    Ok(Some(Ok(_))) => moves += 1,
                    Ok(Some(Err(error))) => {
                        *errors
                            .entry(error.to_string().chars().take(60).collect())
                            .or_default() += 1
                    }
                }
                if moves >= cap {
                    break;
                }
                if began.elapsed() > Duration::from_secs(20) {
                    println!(
                        "ZW seed {seed}: wrote {wrote}, {moves} moves, {errors:?}, heads {:?}",
                        heads()
                    );
                    break;
                }
            }
        }
        How::InTurn | How::PullsFirst => {
            // Each replica syncs on its own, all at the same time, until none
            // of them moved in a round.
            let mut writing = Some(Box::pin(writing));
            let mut still = 0;
            while still < 3 && moves < cap {
                let before = heads();
                let syncing = join_all(rs.iter().enumerate().map(|(who, r)| {
                    let wait =
                        Rng(seed.wrapping_add((moves * 31 + who * 7) as u64) | 1).below(6) as u64;
                    async move {
                        sleep(Duration::from_millis(wait)).await;
                        let pull = async |at: usize| {
                            r.branch
                                .pull(Download::MinimalRanges)
                                .from(&r.remotes[at])
                                .perform(&r.session)
                                .await
                                .is_err()
                        };
                        let push = async |at: usize| {
                            r.branch
                                .push()
                                .to(&r.remotes[at])
                                .perform(&r.session)
                                .await
                                .is_err()
                        };
                        let mut failed = 0;
                        if how == How::InTurn {
                            for at in 0..remotes {
                                failed += usize::from(pull(at).await);
                                failed += usize::from(push(at).await);
                            }
                        } else {
                            for at in 0..remotes {
                                failed += usize::from(pull(at).await);
                            }
                            for at in 0..remotes {
                                failed += usize::from(push(at).await);
                            }
                        }
                        failed
                    }
                }));
                let failed: usize = match writing.take() {
                    Some(writing) => tokio::join!(syncing, writing).0.into_iter().sum(),
                    None => syncing.await.into_iter().sum(),
                };
                if failed > 0 {
                    *errors.entry("refused".into()).or_default() += failed;
                }
                let moved = before
                    .iter()
                    .zip(heads())
                    .filter(|(a, b)| **a != *b)
                    .count();
                moves += moved;
                still = if moved == 0 && failed == 0 {
                    still + 1
                } else {
                    0
                };
            }
            quiet = still >= 3;
        }
    }
    let trees: BTreeSet<String> = rs
        .iter()
        .map(|r| format!("{:?}", r.branch.revision().map(|h| h.tree)))
        .collect();
    Ok(End {
        one: trees.len() == 1,
        quiet,
        moves,
        errors,
    })
}

#[dialog_common::test]
async fn zz_replicate(service: UcanServiceAddress) -> Result<()> {
    let from = |name: &str, or: usize| std::env::var(name).ok().map_or(or, |v| v.parse().unwrap());
    let (many, cap) = (from("MANY", 20), from("CAP", 150));
    let only = std::env::var("HOW").ok();
    use Op::{Pull, Push, Write};
    let short = [Pull(2, 1), Write(2), Write(0), Push(2, 1), Write(1)];
    for how in [How::Watched, How::Ticks, How::InTurn, How::PullsFirst] {
        if only
            .as_ref()
            .is_some_and(|only| *only != format!("{how:?}"))
        {
            continue;
        }
        for (writers, remotes) in [(3, 1), (2, 2), (3, 2), (2, 3), (3, 3)] {
            for during in [false, true] {
                let (mut never, mut apart, mut moved, mut errors) = (0, 0, vec![], BTreeMap::new());
                for seed in from("FROM", 0) as u64..(from("FROM", 0) + many) as u64 {
                    let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
                    for _ in 0..4 {
                        rng.below(2);
                    }
                    let program: Vec<Op> = (0..14)
                        .map(|_| {
                            let (who, at) = (rng.below(writers), rng.below(remotes));
                            match rng.below(3) {
                                0 => Write(who),
                                1 => Pull(who, at),
                                _ => Push(who, at),
                            }
                        })
                        .collect();
                    let end =
                        run(&service, &program, writers, remotes, how, during, cap, seed).await?;
                    never += usize::from(!end.quiet);
                    apart += usize::from(end.quiet && !end.one);
                    moved.push(end.moves);
                    for (what, count) in end.errors {
                        *errors.entry(what).or_insert(0) += count;
                    }
                }
                moved.sort();
                println!(
                    "ZR {how:?} {writers} writers {remotes} remotes, written while syncing {during}: {never} of {many} still moving at {cap} moves, {apart} at rest apart, moves median {} most {}, errors {errors:?}",
                    moved[moved.len() / 2],
                    moved[moved.len() - 1]
                );
            }
        }
        let mut never = vec![];
        for seed in 0..10 {
            let end = run(&service, &short, 3, 2, how, false, cap, seed).await?;
            never.push((end.quiet, end.one, end.moves));
        }
        println!("ZR {how:?} the shortest program, ten times (rest, one tree, moves): {never:?}");
    }
    Ok(())
}
