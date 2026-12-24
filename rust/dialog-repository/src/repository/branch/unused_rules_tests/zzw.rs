use super::*;
use dialog_common::time::Instant;
use dialog_effects::storage::Directory;
use dialog_peer::helpers::{open_peer, test_owned};
use dialog_storage::provider::storage::Storage;
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::NativeSpace as Durable;
#[cfg(target_arch = "wasm32")]
use dialog_storage::provider::storage::WebSpace as Durable;

async fn durable(directory: Directory, name: &str) -> Result<(Peer<Durable, Session>, Peer<Durable>)> {
    let peer = open_peer(test_owned(Storage::<Durable>::default()).await, Location::new(directory, name)).await?;
    let session = peer.session(b"test").space(peer.state()).allow(dialog_capability::Subject::any()).await?;
    Ok((session, peer))
}

impl Origin {
    async fn zz_connected<S: PeerSpace>(
        &self,
        (session, peer): (Peer<S, Session>, Peer<S>),
        ahead: bool, name: &str,
    ) -> Result<(
        Replica<S>,
        crate::Repository<dialog_credentials::Credential>,
        Branch,
    )> {
        peer.access()
            .save(
                self.repository
                    .access()
                    .claim(&self.repository)
                    .delegate(peer.did())
                    .perform(&self.operator)
                    .await?,
            )
            .perform(&session)
            .await?;
        let repository = peer
            .space(name.to_string())
            .open()
            .perform(&session)
            .await?;
        let origin = connect(
            "origin",
            self.address.clone(),
            self.repository.did(),
            &session,
        )
        .await?;
        let branch = repository.branch("main").open().perform(&session).await?;
        let upstream = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(upstream).perform(&session).await?;
        if !ahead {
            Provider::<Speculation>::execute(&session, ())
                .await
                .set_budget(FetchBudget::ZERO);
        }
        Ok((Counting::new(session), repository, branch))
    }
}

/// Reads of the store so far: the read calls of this process, or of IndexedDB.
#[cfg(not(target_arch = "wasm32"))]
fn store_reads() -> u64 { std::fs::read_to_string("/proc/self/io").unwrap().lines().find_map(|l| l.strip_prefix("syscr: ").map(|n| n.trim().parse().unwrap())).unwrap() }
#[cfg(target_arch = "wasm32")]
fn store_reads() -> u64 {
    js_sys::eval("(() => { if (globalThis.__reads === undefined) { globalThis.__reads = 0; for (const type of [IDBObjectStore, IDBIndex]) for (const name of ['get', 'getAll', 'getAllKeys', 'getKey', 'openCursor', 'count']) { const real = type.prototype[name]; type.prototype[name] = function (...all) { globalThis.__reads += 1; return real.apply(this, all); }; } } return globalThis.__reads; })()").unwrap().as_f64().unwrap() as u64
}

fn ms(since: Instant) -> f64 { since.elapsed().as_secs_f64() * 1000.0 }
fn median(mut of: Vec<f64>) -> f64 { of.sort_by(f64::total_cmp); of[of.len() / 2] }

/// One row: `times` commits of `rows` facts, each on a replica held whole,
/// opened again before each where `reopened`.
async fn zz_row(origin: &Origin, what: &str, rows: usize, times: usize, reopened: bool) -> Result<String> {
    #[cfg(not(target_arch = "wasm32"))]
    let root = tempfile::tempdir()?;
    let directory = || {
        #[cfg(not(target_arch = "wasm32"))]
        return Directory::At(root.path().to_string_lossy().into_owned());
        #[cfg(target_arch = "wasm32")]
        return Directory::Temp;
    };
    let (home, space) = (unique_name("warm"), unique_name("replica"));
    let (mut env, _r, mut branch) = origin.zz_connected(durable(directory(), &home).await?, true, &space).await?;
    branch.pull(Download::Everything).perform(&env).await?.context("a head")?;
    let the = if what == "rules" { "stuff/name" } else { "plain/name" };
    let (mut took, mut reads) = (Vec::new(), Vec::new());
    for turn in 0..=times {
        if reopened {
            let (session, peer) = durable(directory(), &home).await?;
            let repository = peer.space(space.clone()).open().perform(&session).await?;
            branch = repository.branch("main").open().perform(&session).await?;
            env = Counting::new(session);
        }
        let mut staged = Vec::new();
        for row in 0..rows { staged.push(text(the, &format!("id:new-{turn}-{row}"), "new")?); }
        env.reset();
        let before = store_reads(); let since = Instant::now();
        branch.transaction().integrate(staged.into_iter().collect::<Changes>()).commit().publish().perform(&env).await?;
        let (ms, read) = (ms(since), store_reads() - before);
        anyhow::ensure!(env.count("Hydrate") == 0, "warm: {:?}", env.snapshot());
        if turn > 0 { took.push(ms); reads.push(read as f64); }
    }
    let routes = crate::Routes::of(&env).fetches(branch.of());
    Ok(format!("{what} reopened={reopened} | {:.2} ms {} reads | remote {routes}", median(took), median(reads)))
}

#[dialog_common::test]
async fn zz_warm() -> Result<()> {
    let mut report = String::new();
    for unused in [0usize, 100, 1000] {
        let origin = Origin::holding(unused, Bodies::Inline).await?;
        for (what, rows, times) in [("one", 1usize, 15usize), ("rules", 1, 15), ("import", 2000, 3)] {
            for reopened in [false, true] {
                report += &format!("WARM unused={unused} {}\n", zz_row(&origin, what, rows, times, reopened).await?);
            }
        }
    }
    Err(anyhow::anyhow!("{report}"))
}

/// The merge, on replicas of each kind: what each fetched to prepare and
/// then to merge.
#[dialog_common::test]
async fn zz_merge() -> Result<()> {
    let mut report = String::new();
    for round in 0..4 {
        let origin = Origin::publish(Bodies::Inline).await?;
        let mut replicas = Vec::new();
        Operation::PullAFact.moves(&origin).await?;
        Operation::PullARule.moves(&origin).await?;
        for (ahead, alone) in [(false, false), (true, false), (true, false), (false, true), (true, true)] {
            let peers = Seed::new(SEED + 1).session_with_peer().await;
            let replica = origin.replica(peers, ahead).await?;
            #[cfg(zz_alone)]
            if alone { dialog_common::Holds::hold(&replica.0, crate::repository::branch::transaction::ahead::ALONE.into(), std::sync::Arc::new(())); }
            replica.0.reset();
            Operation::Merge.prepare(&replica.0, &replica.2).await?;
            let mut prepared: Vec<String> = replica.0.fetched().iter().map(|b| format!("{}:{}", &format!("{}", Blake3Hash::hash(b))[7..13], origin.bodies_in(b).len())).collect();
            prepared.sort();
            replicas.push((ahead, alone, replica, prepared));
        }
        Operation::Merge.moves(&origin).await?;
        for (ahead, alone, (env, repository, branch), prepared) in &replicas {
            env.reset();
            Operation::Merge.perform(env, repository, branch).await?;
            let mut merged: Vec<String> = env.fetched().iter().map(|b| format!("{}:{}", &format!("{}", Blake3Hash::hash(b))[7..13], origin.bodies_in(b).len())).collect();
            merged.sort();
            report += &format!("MERGE {round} ahead={ahead} alone={alone} prepared {prepared:?} merged {merged:?}\n");
        }
    }
    Err(anyhow::anyhow!("{report}"))
}
