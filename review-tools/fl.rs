//! review probe: one replica on disk, driven a line at a time
use crate::{Branch, Download, Repository, RepositoryExt as _, SiteAddress, contact};
use anyhow::Result;
use dialog_capability::Subject;
use dialog_corpus::{Changes, Fact, Instruction, Selector, Value};
use dialog_credentials::{Credential, Ed25519Signer, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::Location;
use dialog_peer::helpers::{open_peer_as, test_owned};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::Storage;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Principal;
use futures_util::TryStreamExt as _;
use std::io::{BufRead as _, Write as _};
use std::path::PathBuf;
macro_rules! facts { ($v:expr, $op:expr) => { async {
    let rows: Vec<_> = $v.claims().select(Selector::new().the("user/name".parse()?)).to_owned().perform($op).await?.try_collect().await?;
    let mut n: Vec<String> = rows.into_iter().map(|f| match f.is { Value::String(s) => s, x => format!("{x:?}") }).collect(); n.sort(); Ok::<_, anyhow::Error>(n.join(",")) } } }
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn fl() -> Result<()> {
    let dir = PathBuf::from(std::env::var("DIR")?);
    let me: u8 = std::env::var("ME")?.parse()?;
    let fresh = std::env::var("FRESH").is_ok();
    let key = Ed25519Signer::import(&[100 + me; 32]).await?;
    let profile = open_peer_as(test_owned(Storage::temp()).await, Location::profile("person"), key.into()).await?;
    let op = profile.session(b"test").space(profile.state()).allow(Subject::any()).await?;
    let owner = Ed25519Signer::import(&[7u8; 32]).await?;
    if fresh {
        let owned: Repository<SignerCredential> = SignerCredential::from(owner.clone()).into();
        let chain = owned.access().claim(&owned).delegate(profile.did()).perform(&op).await?;
        profile.access().save(chain).perform(&op).await?;
        let vault = Location::at(dir.join("vault").to_string_lossy().to_string());
        if !dir.join("vault").exists() {
            owned.did().credential().key("self").save(Credential::Signer(owned.credential().clone())).perform(&FileSystem::open(&vault).await?).await?;
        }
        let host = Principal::did(&Ed25519Signer::generate().await?);
        contact(&host).add_address(SiteAddress::Fs(FsAddress::new(vault))).name("origin").perform(&op).await?;
    }
    let repo = profile.space("replica").open().perform(&op).await?;
    let mut branch: Branch = match repo.branch("main").open().perform(&op).await { Ok(b) => b, Err(e) => { println!("@@ERR open {e:#}"); return Ok(()); } };
    let origin = contact("origin").connect().repository(Principal::did(&owner)).open().perform(&op).await?;
    if fresh { let up = origin.branch("main").open().perform(&op).await?; branch.set_upstream(up).perform(&op).await?; }
    println!("@@ready"); std::io::stdout().flush()?;
    for line in std::io::stdin().lock().lines() {
        let line = line?; let (cmd, arg) = line.split_once(' ').unwrap_or((&line, ""));
        let run = async { Ok::<String, anyhow::Error>(match cmd {
            "put" | "off" => { let mut all = vec![]; for a in arg.split(',') { let f = fact(a)?; all.push(if cmd == "put" { Instruction::Assert(f, MANY) } else { Instruction::Retract(f) }); } branch.transaction().integrate(all.into_iter().collect::<Changes>()).commit().publish().perform(&op).await?; "ok".into() }
            "pull" => format!("ok {}", branch.pull(Download::MinimalRanges).perform(&op).await?.is_some()),
            "assume" => format!("ok {}", branch.pull(Download::MinimalRanges).assuming_upstream().perform(&op).await?.is_some()),
            "push" => format!("ok {}", branch.push().perform(&op).await?.is_some()),
            "look" => format!("{}", facts!(branch, &op).await?),
            "reopen" => { branch = repo.branch("main").open().perform(&op).await?; "ok".into() }
            "level" => level(&branch),
            "peek" => { let far = origin.branch("main").open().perform(&op).await?; match far.fetch().perform(&op).await? { None => "none".into(), Some(r) => { branch.pull(Download::MinimalRanges).perform(&op).await.ok(); let s = repo.snapshot(r.clone()); format!("{}", facts!(s, &op).await?) } } }
            "peekin" => { let far = branch.fetch().perform(&op).await?; match far.into_iter().next().and_then(|f| f.revision) { None => "none".into(), Some(r) => { branch.download(Download::Everything).of(r.clone()).perform(&op).await?; let s = repo.snapshot(r); format!("{}", facts!(s, &op).await?) } } }
            "cell" => facts!(branch, &op).await?,
            "do" | "passes" => { let mut all = vec![]; for a in arg.split(',') { let (k, n) = a.split_at(1); let f = Fact { of: "cell:0".parse()?, ..fact(n)? }; all.push(match k { "+" => Instruction::Assert(f, MANY), "=" => Instruction::Assert(f, ONE), _ => Instruction::Retract(f) }); }
                if cmd == "do" { let mut t = branch.transaction(); for i in all { t = t.integrate([i].into_iter().collect::<Changes>()); } t.commit().publish().perform(&op).await?; } else { let mut it = all.into_iter(); let mut b = branch.transaction().integrate([it.next().unwrap()].into_iter().collect::<Changes>()).commit().perform(&op).await?; for i in it { b = b.assert([i].into_iter().collect::<Changes>()).commit().amend().perform(&op).await?; } b.publish().perform(&op).await?; } "ok".into() }
            "head" => format!("{:?}", branch.revision().map(|r| r.tree)),
            _ => anyhow::bail!("no {cmd}") }) };
        let out = run.await.unwrap_or_else(|e| format!("ERR {e:#}")).replace('\n', " ");
        println!("@@{out}"); std::io::stdout().flush()?;
    }
    Ok(())
}
