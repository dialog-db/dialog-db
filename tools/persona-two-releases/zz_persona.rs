//! One program for both releases (#2035). STEPS is comma-separated; OUT is
//! where the store lies. Prints; asserts nothing.
#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]
use anyhow::Result;
use dialog_capability::Subject;
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_grant, test_owned, test_state};
use dialog_peer::{Peer, SpaceVaultExt as _};
use dialog_repository::RepositoryExt as _;
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_varsig::Principal as _;

async fn key(seed: u8) -> Result<SignerCredential> {
    Ok(SignerCredential::from(Ed25519Signer::import(&[seed; 32]).await?))
}

async fn open(out: &str) -> Result<Peer<NativeSpace>> {
    let storage = test_owned(Storage::<NativeSpace>::new()).await;
    let me = key(7).await?;
    Ok(Peer::new(me.clone())
        .at(Location::new(Directory::At(out.into()), "home"))
        .space(test_state(&me.did()))
        .with(storage)
        .grant(test_grant().await)
        .build()
        .await?)
}

#[tokio::test]
async fn zz_persona() -> Result<()> {
    let (Ok(out), Ok(steps)) = (std::env::var("OUT"), std::env::var("STEPS")) else {
        return Ok(());
    };
    let custodian = key(8).await?;
    for step in steps.split(',') {
        // Each step is a process of its own as far as the store goes.
        let peer = match open(&out).await {
            Ok(peer) => peer,
            Err(error) => {
                println!("ZZ {step}: the peer does not open: {error}");
                continue;
            }
        };
        let said: Result<String> = async {
            Ok(match step {
                "onboard" => {
                    let vault = peer.state().vault("account").create().perform(&peer).await?;
                    vault.add(custodian.did()).perform(&peer).await?;
                    vault.delegate(peer.did()).perform(&peer).await?;
                    format!("made {}", vault.did())
                }
                "authority" => format!("{}", peer.authority().await?),
                "account" | "persona" => {
                    let vault = peer.state().vault(step).load().via(&custodian).perform(&peer).await?;
                    format!("opens {}", vault.did())
                }
                "space" | "another" => {
                    let session = peer.session(b"zz").space(peer.state()).allow(Subject::any()).await?;
                    format!("opens {}", peer.space(step).open().perform(&session).await?.did())
                }
                "rename" => rename(&peer).await?,
                other => format!("no step {other}"),
            })
        }
        .await;
        let head = peer.state().revision().map(|at| format!("{at:?}"));
        let head = head.map(|at| at.chars().take(70).collect::<String>());
        match said {
            Ok(said) => println!("ZZ {step}: {said}; head {head:?}"),
            Err(error) => println!("ZZ {step}: REFUSED {error:#}; head {head:?}"),
        }
    }
    Ok(())
}
