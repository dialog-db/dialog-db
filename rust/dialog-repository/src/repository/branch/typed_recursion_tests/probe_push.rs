//! Not for merging. What a push carries after 20 held rules were saved
//! again unchanged, over a branch of 2,000 facts, against a push of one
//! fact: the new files at a remote on the filesystem, the requests that
//! reach it, and the longest run of them each sent after the answer to the last
//!
//! `TMPDIR=<an empty directory> cargo test -p dialog-repository --lib --
//! --nocapture probe_push`

use std::path::Path;

use dialog_corpus::{Cardinality, Update as _};

use super::remote::Shared;
use super::*;
use crate::helpers::Counting;

/// The files under `at` and their bytes.
fn stored(at: &Path) -> Result<(u64, u64)> {
    let (mut files, mut bytes) = (0, 0);
    for entry in std::fs::read_dir(at)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            let (more, held) = stored(&entry.path())?;
            files += more;
            bytes += held;
        } else {
            files += 1;
            bytes += entry.metadata()?.len();
        }
    }
    Ok((files, bytes))
}

fn remote() -> Result<(u64, u64)> {
    let (mut files, mut bytes) = (0, 0);
    for entry in std::fs::read_dir(std::env::temp_dir())? {
        let entry = entry?;
        if entry
            .file_name()
            .to_string_lossy()
            .contains("shared-remote")
        {
            let (more, held) = stored(&entry.path())?;
            files += more;
            bytes += held;
        }
    }
    Ok((files, bytes))
}

#[dialog_common::test]
async fn probe_push() -> Result<()> {
    let (owner, profile) = test_session_with_peer().await;
    let shared = Shared::new(&owner, &profile).await?;
    let branch = &shared.main;
    let rules: Vec<DeductiveRule> = (0..20)
        .map(|at| {
            let (to, from) = (format!("p/to{at}"), format!("p/from{at}"));
            copy(Order::Written, &to, Some("text:"), &from, Some("text:"))
        })
        .collect::<Result<_>>()?;
    let rules: Vec<&DeductiveRule> = rules.iter().collect();
    let mut facts = Changes::new();
    for at in 0..2000 {
        let is = Value::String(format!("title {at}"));
        facts.associate(
            "doc/title".parse()?,
            format!("doc:{at}").parse()?,
            is,
            Cardinality::One,
        );
    }
    let written = branch.transaction().assert(facts);
    written.commit().publish().perform(&owner).await?;
    install(branch, &owner, &rules).await?;
    branch.push().perform(&owner).await?;
    println!("PUSH the remote holds {:?} files and bytes", remote()?);
    for save in 0..12 {
        let before = remote()?;
        let what = if save % 6 == 0 {
            let mut one = Changes::new();
            let is = Value::String(format!("changed {save}"));
            one.associate("doc/title".parse()?, "doc:7".parse()?, is, Cardinality::One);
            let written = branch.transaction().assert(one);
            written.commit().publish().perform(&owner).await?;
            "one fact"
        } else {
            install(branch, &owner, &rules).await?;
            "20 rules saved again"
        };
        let env = Counting::new(owner.clone());
        branch.push().perform(&env).await?;
        let after = remote()?;
        let requests: u64 = env
            .snapshot()
            .iter()
            .filter(|(name, _)| name.contains("Fork<"))
            .map(|(_, count)| count)
            .sum();
        println!(
            "PUSH {save} {what}: {} new files, {} bytes, {requests} requests, {} one after another",
            after.0 - before.0,
            after.1 - before.1,
            env.fetch_chain()
        );
    }
    Ok(())
}
