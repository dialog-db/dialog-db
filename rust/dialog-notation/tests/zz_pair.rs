//! Scratch, review of #2194: the trips of a cold read, and the time of a warm one.
#![allow(deprecated)]
use anyhow::{Context as _, Result};
use dialog_common::{Held, Holds as _};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::live::Live;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::helpers::{Counting, Order};
use dialog_repository::{Branch, ConnectedReplica, Download, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Did as Principal;
use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;
#[path = "support/session.rs"]
mod session;
use session::Notebook;
/// The replica of `subject` that the peer at `address` serves, which is neither
/// of the two that sync through it.
async fn connect(
    address: &SiteAddress,
    subject: Principal,
    session: &Peer<VolatileSpace, Session>,
) -> Result<ConnectedReplica> {
    let did: Principal = "did:web:origin.test".parse()?;
    (contact(&did).add_address(address.clone()).name("origin"))
        .perform(session)
        .await?;
    let replica = contact(&did).connect().repository(subject).open();
    Ok(replica.perform(session).await?)
}

type Env = Peer<VolatileSpace, Session>;

/// A branch that a second replica can follow through a folder.
struct Origin {
    /// Held by both replicas for as long as either is: no other test counts
    /// the requests of this one as its own.
    uncounted: Held,
    writer: Env,
    repository: Repository<SignerCredential>,
    address: SiteAddress,
    branch: Branch,
}

impl Origin {
    async fn new() -> Result<Origin> {
        let uncounted: Held = Arc::new(simulation::uncounted().await);
        let (writer, profile) = test_session_with_peer().await;
        writer.hold("uncounted".into(), uncounted.clone());
        let repository = (profile.space(unique_name("syntax-rules")).create())
            .perform(&writer)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("syntax-rules"));
        let site = FileSystem::open(&location).await?;
        (repository.did().credential().key("self"))
            .save(Credential::Signer(repository.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect(&address, repository.did(), &writer).await?;
        let branch = repository.branch("main").open().perform(&writer).await?;
        let served = remote.branch("main").open().perform(&writer).await?;
        branch.set_upstream(served).perform(&writer).await?;
        Ok(Origin {
            uncounted,
            writer,
            repository,
            address,
            branch,
        })
    }

    /// A replica at the head of the branch, holding none of its blocks.
    async fn replica(&self) -> Result<(Env, Branch)> {
        let writer = &self.writer;
        (self.branch.push().perform(writer).await?).context("push")?;
        let (reader, peer) = test_session_with_peer().await;
        reader.hold("uncounted".into(), self.uncounted.clone());
        let access = self.repository.access();
        let granted = access.claim(&self.repository).delegate(peer.did());
        peer.access()
            .save(granted.perform(writer).await?)
            .perform(&reader)
            .await?;
        let replica = (peer.space(unique_name("replica")).open())
            .perform(&reader)
            .await?;
        let origin = connect(&self.address, self.repository.did(), &reader).await?;
        let branch = replica.branch("main").open().perform(&reader).await?;
        let tracked = origin.branch("main").open().perform(&reader).await?;
        branch.set_upstream(tracked).perform(&reader).await?;
        (branch.pull(Download::MinimalRanges).perform(&reader))
            .await?
            .context("the replica adopts the head")?;
        Ok((reader, branch))
    }
}



const CLAIMS: &str = "(claim :g/score :the app.g/score :as natural) (claim :g/top :the app.g/top :as natural) (claim :p/at :the app.p/at :as natural)";

use dialog_query::concept::query::affected::{ZOLD, ZSAY};
use std::sync::atomic::Ordering;
/// The trips and blocks of one poll, the old way and the new, of the same tree.
#[dialog_common::test]
async fn zz_pair() -> Result<()> {
    let top = "(assert (?g :g/top* ?n) (?g :g/score* ?n))";
    let max = "(assert (?g :g/top (max ?n)) (?g :g/score* ?n))";
    let count = "(assert (?g :g/top (count ?n)) (?g :g/score* ?n))";
    let won = "(assert (?p :p/won* ?n) (?p :p/at ?n) (?g :g/top* ?n))";
    let open = "(assert (?p :p/won* ?n) (?p :p/at ?n) (unless (_ :g/top* ?n)))";
    let (join, unless, ruled) = ("(?p :p/at ?n) (?g :g/top* ?n)", "(?p :p/at ?n) (unless (_ :g/top* ?n))", "(?p :p/won* ?n)");
    for (what, rules, read) in [("join", vec![top], join), ("join max", vec![max], join), ("rule join", vec![top, won], ruled), ("join count", vec![count], join), ("unless many", vec![top], unless), ("unless count many", vec![count], unless), ("unless", vec![top], unless),
        ("stored twice", vec![], "(?p :p/at ?n) (?g :g/score ?n) (?h :g/score ?n)"), ("both", vec![top], "(?p :p/at ?n) (?g :g/top* ?n) (?h :g/score* ?n)"), ("both unless", vec![top], "(?p :p/at ?n) (?g :g/top* ?n) (unless (_ :p/won* ?n))"), ("stored join", vec![], "(?p :p/at ?n) (?g :g/score ?n)"), ("stored unless", vec![], "(?p :p/at ?n) (unless (_ :g/score ?n))"), ("stored unless many", vec![], "(?p :p/at ?n) (unless (_ :g/score ?n))"), ("stored join few", vec![], "(?p :p/at ?n) (?g :g/score ?n)"),
        ("stored rule unless", vec!["(assert (?p :p/won* ?n) (?p :p/at ?n) (unless (_ :g/score ?n)))"], ruled), ("stored rule join", vec!["(assert (?p :p/won* ?n) (?p :p/at ?n) (?g :g/score ?n))"], ruled), ("unless max", vec![max], unless), ("join few", vec![top], join), ("unless max many", vec![max], unless), ("rule unless many", vec![top, open], ruled)] {
        for games in [10usize, 50, 250, 1000, 2000] {
            for again in 0..2 {
            let origin = Origin::new().await?;
            let mut book = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
            book.submit(&format!("{CLAIMS} (claim :p/won :the app.p/won :as natural)")).await?;
            for rule in &rules { book.submit(rule).await?; }
            let mut text = String::new();
            let apart = if (what.ends_with("many") || what.ends_with("few")) { games * 10 } else { 0 };
            let star = if what.starts_with("stored") { "" } else { "*" };
            for at in 0..games { let to = if at < 3 { at } else { at + apart }; writeln!(text, "(assert (g:{at} :g/score{star} {at})) (assert (p:{at} :p/at {to}))")?; }
            writeln!(text, "(assert (p:x :p/at {}))", games * 2)?;
            book.submit(&text).await?;
            let select = format!("(select {read})");
            let mut far = Vec::new();
            for (ahead, few) in [(false, usize::MAX), (false, 16), (true, usize::MAX), (true, 16)] {
                let (reader, branch) = origin.replica().await?;
                let env = Counting::new(reader.clone());
                let env = if ahead { env } else { env.on_demand() };
                let mut live = Live::new(branch.clone()).standing(book.select(&select)?)?;
                live.poll(&env).await?;
                far.push((ahead, few, reader, branch, env, live));
            }
            book.submit(&format!("(assert (g:1 :g/score{star} {}))", games * 2)).await?;
            (origin.branch.push().perform(&origin.writer).await?).context("push")?;
            let mut said = String::new();
            let mut kept = None;
            for (ahead, few, reader, branch, env, live) in &mut far {
                branch.pull(Download::MinimalRanges).perform(reader).await?;
                ZOLD.store(*few != 16, Ordering::SeqCst);
                let say = false;
                if say { eprintln!("ZP POLL {what} {games} ahead {ahead} {}", if *few == 16 { "new" } else { "old" }); }
                ZSAY.store(say, Ordering::SeqCst);
                let at = Instant::now();
                let (rows, rounds) = env.rounds(Order::ALL[0], live.poll(env)).await;
                ZSAY.store(false, Ordering::SeqCst);
                let ms = at.elapsed().as_secs_f64() * 1e3;
                let rows = rows?.map(|rows| rows.iter().count());
                anyhow::ensure!(kept.is_none_or(|kept| kept == rows), "differs");
                kept = Some(rows);
                write!(said, " | {} {} {}/{} {ms:.0}ms", if *ahead { "ahead" } else { "demand" }, if *few == 16 { "new" } else { "old" }, rounds.len(), rounds.iter().sum::<usize>())?;
            }
            println!("ZQ {what} {games} {kept:?}{said}");
            }
        }
    }
    Ok(())
}
