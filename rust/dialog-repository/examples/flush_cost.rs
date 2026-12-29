//! What it costs a commit and a pull to flush what they write to the disk:
//! each new file, then the directory that names it, then the head and its
//! directory. For #2387. Not to be merged.
//!
//! ```sh
//! cargo run --release -p dialog-repository --example flush_cost
//! ```
//!
//! It writes only in a new folder of the system's temporary directory, or of
//! the one named as its argument, and removes it at the end.

#![allow(deprecated)]

use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

use anyhow::Result;
use dialog_capability::{Did, Subject};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, open_peer_as, test_owned};
use dialog_peer::{Peer, Session};
use dialog_query::{Entity, the};
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    Branch, ConnectedReplica, Download, RepositoryExt as _, SiteAddress, contact, peer_did,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::fs::flush;
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_storage::resource::Resource as _;

type Here = Peer<NativeSpace, Session>;

/// What was measured with and without the flushes.
#[derive(Default)]
struct Row {
    times: [Vec<f64>; 2],
    files: [u64; 2],
    flushes: [u64; 2],
}

impl Row {
    fn begin(on: bool) -> (Instant, u64, u64) {
        flush::ON.store(on, Relaxed);
        (
            Instant::now(),
            flush::WRITTEN.load(Relaxed),
            flush::FLUSHED.load(Relaxed),
        )
    }

    fn end(&mut self, on: bool, (start, files, flushes): (Instant, u64, u64)) {
        let at = usize::from(on);
        self.times[at].push(start.elapsed().as_secs_f64() * 1000.0);
        self.files[at] += flush::WRITTEN.load(Relaxed) - files;
        self.flushes[at] += flush::FLUSHED.load(Relaxed) - flushes;
        flush::ON.store(false, Relaxed);
    }

    fn say(mut self, name: &str) {
        for (at, flushed) in ["no", "yes"].into_iter().enumerate() {
            let times = &mut self.times[at];
            times.sort_by(f64::total_cmp);
            let runs = times.len();
            println!(
                "| {name} | {flushed} | {runs} | {:.1} | {:.1} | {:.1} | {:.1} |",
                times[runs / 2],
                times[runs * 9 / 10],
                self.files[at] as f64 / runs as f64,
                self.flushes[at] as f64 / runs as f64,
            );
        }
    }
}

async fn peer(home: &Path, seed: &Seed) -> Result<(Here, Peer<NativeSpace>)> {
    let at = Location::new(
        Directory::At(home.to_string_lossy().into_owned()),
        seed.name("profile"),
    );
    let storage = test_owned(Storage::<NativeSpace>::default()).await;
    let profile = open_peer_as(storage, at, seed.credential("profile").await?).await?;
    let session = profile.session(b"bench").space(profile.state());
    let session = session.allow(Subject::any()).await?;
    Ok((session, profile))
}

async fn connect(address: SiteAddress, subject: Did, env: &Here) -> Result<ConnectedReplica> {
    let did = peer_did(&address)?;
    let known = contact(&did).add_address(address).name("origin");
    known.perform(env).await?;
    let replica = contact(&did).connect().repository(subject).open();
    Ok(replica.perform(env).await?)
}

/// Commit `facts` new facts.
async fn commit(branch: &Branch, env: &Here, facts: u64, next: &mut u64) -> Result<()> {
    let mut edit = branch.transaction();
    for _ in 0..facts {
        *next += 1;
        let entity: Entity = format!("test:{next}").parse()?;
        let title = the!("note/title").of(entity);
        edit = edit.assert(title.is(format!("note number {next}")));
    }
    edit.commit().publish().perform(env).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let root = match std::env::args().nth(1) {
        Some(at) => tempfile::tempdir_in(at)?,
        None => tempfile::tempdir()?,
    };
    println!(
        "{} {}, in {}\n",
        std::env::consts::OS,
        std::env::consts::ARCH,
        root.path().parent().unwrap_or(root.path()).display()
    );

    let (writer_home, reader_home) = (root.path().join("writer"), root.path().join("reader"));
    std::fs::create_dir_all(&writer_home)?;
    std::fs::create_dir_all(&reader_home)?;
    let (writer, writer_profile) = peer(&writer_home, &Seed::new(1)).await?;
    let (reader, reader_profile) = peer(&reader_home, &Seed::new(2)).await?;

    let source = writer_profile.space("notes").create();
    let source = source.perform(&writer).await?;
    let location = Location::new(
        Directory::At(root.path().to_string_lossy().into_owned()),
        "remote",
    );
    let site = FileSystem::open(&location).await?;
    let key = source.did().credential().key("self");
    let signer = dialog_credentials::Credential::Signer(source.credential().clone());
    key.save(signer).perform(&site).await?;
    let grant = source.access().claim(&source);
    let grant = grant
        .delegate(reader_profile.did())
        .perform(&writer)
        .await?;
    let access = reader_profile.access().save(grant);
    access.perform(&reader).await?;
    let address = SiteAddress::Fs(FsAddress::new(location));

    let branch = source.branch("main").open().perform(&writer).await?;
    let origin = connect(address.clone(), source.did(), &writer).await?;
    let remote = origin.branch("main").open().perform(&writer).await?;
    branch.set_upstream(remote).perform(&writer).await?;

    let replica = reader_profile.space("copy").open().perform(&reader).await?;
    let copy = replica.branch("main").open().perform(&reader).await?;
    let origin = connect(address, source.did(), &reader).await?;
    let remote = origin.branch("main").open().perform(&reader).await?;
    copy.set_upstream(remote).perform(&reader).await?;

    println!("| what | flushed | runs | median ms | 90% ms | files | flushes |");
    println!("|---|---|--:|--:|--:|--:|--:|");
    let mut next = 0;
    // With and without take turns, so that both see the same trees and the
    // same machine.
    for (name, facts, runs) in [("commit of 1 fact", 1, 200), ("commit of 1,000", 1_000, 24)] {
        let mut row = Row::default();
        for run in 0..runs {
            let on = run % 2 == 1;
            let began = Row::begin(on);
            commit(&branch, &writer, facts, &mut next).await?;
            row.end(on, began);
        }
        row.say(name);
    }
    branch.push().perform(&writer).await?;
    copy.pull(Download::Everything).perform(&reader).await?;
    for (name, download) in [
        ("pull of 1,000, by reference", Download::MinimalRanges),
        ("pull of 1,000, all fetched", Download::Everything),
    ] {
        let mut row = Row::default();
        for run in 0..16 {
            commit(&branch, &writer, 1_000, &mut next).await?;
            branch.push().perform(&writer).await?;
            let on = run % 2 == 1;
            let began = Row::begin(on);
            copy.pull(download.clone()).perform(&reader).await?;
            row.end(on, began);
        }
        row.say(name);
    }
    root.close()?;
    Ok(())
}
