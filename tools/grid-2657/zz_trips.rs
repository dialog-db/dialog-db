//! What a device that holds nothing of a space 0.5.0 wrote waits for to join,
//! migrate and push it: with a pull, a migration and a push, and with the call.
#![allow(dead_code)]
use anyhow::Result;
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::Location;
use dialog_peer::helpers::Seed;
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{Download, Repository, RepositoryExt as _, SiteAddress, contact};
use dialog_varsig::Principal as _;
use futures_util::StreamExt as _;

#[path = "../../dialog-repository/src/repository/branch/migrate_once_tests/replica.rs"]
mod replica;

const SHARED: [(usize, &[u8]); 2] = [
    (20, include_bytes!("../../dialog-repository/src/repository/branch/transaction/fixtures/v0.5.0-shared-20.json.zst")),
    (1000, include_bytes!("../../dialog-repository/src/repository/branch/transaction/fixtures/v0.5.0-shared-1000.json.zst")),
];

fn told() -> String {
    let rows: Vec<String> = simulation::tally().rows().map(|(kind, count, _)| format!("{} {count}", kind.label())).collect();
    format!("{} trips | {}", simulation::longest_chain(), rows.join(", "))
}

#[tokio::test(start_paused = true)]
async fn trips() -> Result<()> {
    let _turn = simulation::counting().await;
    for (rules, packed) in SHARED {
        for seed in 0..std::env::var("SEEDS").map_or(1, |n| n.parse::<u64>().expect("a number")) {
        for joined in [false] {
            for way in ["three", "call"] {
                for ahead in [true] {
                let shared = tempfile::tempdir()?;
                replica::unpack(packed, shared.path())?;
                let site = shared.path().join("site");
                let keys = Seed::new(2036 + seed);
                let (session, peer) = keys.session_with_peer().await;
                if !ahead {
                    use dialog_capability::Provider;
                    Provider::<dialog_corpus::Speculation>::execute(&session, ()).await.set_budget(dialog_corpus::FetchBudget::ZERO);
                }
                let owner = Ed25519Signer::import(&[7; 32]).await?;
                let owner: Repository<SignerCredential> = SignerCredential::from(owner).into();
                let grant = owner.access().claim(&owner).delegate(peer.did()).perform(&session).await?;
                peer.access().save(grant).perform(&session).await?;
                let space = peer.space(keys.name("replica")).create().with_credential(keys.signer("replica").await?).perform(&session).await?;
                let host = Ed25519Signer::import(&[9; 32]).await?;
                let address = SiteAddress::Fs(FsAddress::new(Location::at(site.to_string_lossy().to_string())));
                contact(&host.did()).add_address(address).name("origin").perform(&session).await?;
                let origin = contact("origin").connect().repository(owner.did()).open().perform(&session).await?;
                let branch = space.branch("main").open().perform(&session).await?;
                let tracked = origin.branch("main").open().perform(&session).await?;
                branch.set_upstream(tracked).perform(&session).await?;
                if joined {
                    branch.pull(Download::MinimalRanges).perform(&session).await?;
                }
                simulation::lockstep(true);
                simulation::reset_tally();
                if way == "call" {
                    branch.migrate().sync(Download::MinimalRanges).perform(&session).await?;
                } else {
                    branch.pull(Download::MinimalRanges).perform(&session).await?;
                    branch.refresh(&session).await?;
                    assert!(branch.needs_migration(&session).await?);
                    branch.migrate().perform(&session).await?;
                    branch.refresh(&session).await?;
                    branch.push().perform(&session).await?;
                }
                println!("TRIPS {rules} rules, {}, {}, {way}: {}", if joined { "has the head" } else { "holds nothing" }, if ahead { "reading ahead" } else { "not ahead" }, told());
                simulation::lockstep(false);
                branch.refresh(&session).await?;
                assert!(!branch.needs_migration(&session).await?);
                // The next sync, with nothing due.
                simulation::lockstep(true);
                simulation::reset_tally();
                if way == "call" {
                    branch.migrate().sync(Download::MinimalRanges).perform(&session).await?;
                } else {
                    branch.pull(Download::MinimalRanges).perform(&session).await?;
                    branch.push().perform(&session).await?;
                }
                println!("TRIPS {rules} rules, the sync after, {way}: {}", told());
                simulation::lockstep(false);
                let _ = futures_util::stream::empty::<()>().next().await;
                }
            }
        }
    }
}    Ok(())
}
