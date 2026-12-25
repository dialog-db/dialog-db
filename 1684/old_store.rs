//! A store one release writes and another opens: a throwaway check.
use anyhow::Result;
use dialog_capability::Subject;
use dialog_corpus::{Entity, Selector, Value, selector::Constrained};
use dialog_credentials::{Ed25519Signer, Signer, SignerCredential};
use dialog_effects::storage::{Directory, Location};
use dialog_peer::Peer;
use dialog_peer::helpers::{onboard, test_grant, test_state, test_system};
use dialog_query::InductiveRule;
use dialog_repository::{Branch, Download, RepositoryExt as _};
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_varsig::Principal as _;
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn read(the: &str, kind: &str, field: &str, is: &str) -> Json {
    json!({ "assert": { "with": { field: { "the": the, "as": kind } } }, "where": { "this": var("this"), field: var(is) } })
}
fn labels(the: &str) -> InductiveRule {
    serde_json::from_value(json!({ "assert!": { "with": { "label": { "the": the, "as": "text:" } } }, "when": [read("user/name", "text:", "name", "label")] })).unwrap()
}
/// One more visit for each name written, which its own write feeds.
fn counts() -> InductiveRule {
    serde_json::from_value(json!({ "assert!": { "with": { "visits": { "the": "user/visits", "as": "natural:" } } }, "when": [ read("user/name", "text:", "name", "name"), read("user/visits", "natural:", "visits", "before"), { "assert": "math/sum", "where": { "of": var("before"), "with": 1, "is": var("visits") } } ] })).unwrap()
}
type Session = Peer<NativeSpace, dialog_peer::Session>;
macro_rules! write { ($branch:expr, $env:expr, $($statement:expr),+) => {{ $branch.transaction()$(.assert($statement))+.commit().publish().perform($env).await?; $branch.refresh($env).await?; }} }
macro_rules! fact { ("user/name", $of:expr, $is:expr) => { dialog_query::the!("user/name").of($of.parse::<Entity>()?).is($is.to_string()).cardinality(dialog_query::Cardinality::One) }; ("out/label", $of:expr, $is:expr) => { dialog_query::the!("out/label").of($of.parse::<Entity>()?).is($is.to_string()).cardinality(dialog_query::Cardinality::One) }; ("plain/note", $of:expr, $is:expr) => { dialog_query::the!("plain/note").of($of.parse::<Entity>()?).is($is.to_string()).cardinality(dialog_query::Cardinality::One) }; ("user/visits", $of:expr, $is:expr) => { dialog_query::the!("user/visits").of($of.parse::<Entity>()?).is($is).cardinality(dialog_query::Cardinality::One) }; }
async fn state(branch: &Branch, env: &Session, when: &str) -> Result<()> {
    let mut said = vec![];
    for of in ["id:ann", "id:bob", "id:cat", "id:dan"] { for the in ["out/label", "user/visits"] {
        let selector: Selector<Constrained> = Selector::new().of(of.parse()?).the(the.parse()?);
        let facts: Vec<_> = branch.claims().select(selector).to_owned().perform(env).await?.try_collect().await?;
        for fact in facts { said.push(format!("{of} {} {}", if the == "out/label" { "label" } else { "visits" }, match fact.is { Value::String(it) => it, Value::UnsignedInt(it) => it.to_string(), it => format!("{it:?}") })); }
    } }
    println!("{when}: {}", said.join(", ")); Ok(())
}
async fn session(root: &str) -> Result<(Session, Peer<NativeSpace>)> {
    let base = Directory::At(root.to_string());
    let credential = SignerCredential(Signer::from(Ed25519Signer::import(&[7u8; 32]).await?));
    let storage = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
    let peer = Peer::new(credential.clone()).at(Location::new(base.clone(), "peer")).with(storage).space(test_state(&credential.did())).grant(test_grant().await).base(base).await?;
    onboard(&peer).await?;
    let session = peer.session(b"test").space(peer.state()).allow(Subject::any()).await?;
    Ok((session, peer))
}
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (env, peer) = session(&args[2]).await?;
    let env = &env;
    let repo = peer.space("repo").open().perform(env).await?;
    let main = repo.branch("main").open().perform(env).await?;
    let donor = repo.branch("donor").open().perform(env).await?;
    match args[1].as_str() {
        "write" => {
            write!(donor, env, fact!("plain/note", "id:n", "first"));
            main.pull(Download::MinimalRanges).from(&donor).perform(env).await?; main.refresh(env).await?;
            write!(main, env, fact!("user/visits", "id:ann", 0u64), fact!("user/visits", "id:bob", 0u64), fact!("user/visits", "id:cat", 0u64), fact!("user/visits", "id:dan", 0u64));
            write!(main, env, labels("out/label"));
            if args.iter().any(|arg| arg == "loop") { write!(main, env, counts()); }
            write!(main, env, fact!("user/name", "id:ann", "Ann"));
            state(&main, env, "old: ann fired").await?;
            write!(main, env, fact!("out/label", "id:ann", "Edited"));
            write!(donor, env, fact!("user/name", "id:bob", "Bob"));
            main.pull(Download::MinimalRanges).from(&donor).perform(env).await?; main.refresh(env).await?;
            state(&main, env, "old: bob pulled").await?;
            // Another replica of the older release, whose app installs its rules at each start.
            let other = repo.branch("other").open().perform(env).await?;
            other.pull(Download::MinimalRanges).from(&main).perform(env).await?; other.refresh(env).await?;
            let before = other.revision().map(|it| it.tree); write!(other, env, labels("out/label")); println!("old: installing again moved the other's tree: {}", other.revision().map(|it| it.tree) != before);
            state(&other, env, "old: the other installed its rules again").await?;
        }
        "new" => {
            state(&main, env, "new: opened").await?;
            if args.iter().any(|arg| arg == "commit") { write!(main, env, fact!("plain/note", "id:n", "second")); state(&main, env, "new: after a commit").await?; }
            if args.iter().any(|arg| arg == "cat") { write!(main, env, fact!("user/name", "id:cat", "Cat")); state(&main, env, "new: cat written before the upgrade").await?; }
            #[cfg(new)]
            {
                let upgraded = main.upgrade_rules().perform(env).await; if let Err(error) = &upgraded { println!("the upgrade fails: {error}"); write!(main, env, fact!("user/name", "id:dan", "Dan")); state(&main, env, "new: dan written after it").await?; } let upgraded = upgraded?; main.refresh(env).await?;
                println!("upgraded {} rewritten {} undecodable {} unmapped {}", upgraded.reinstalled.len(), upgraded.rewritten.len(), upgraded.undecodable.len(), upgraded.unmapped.len());
                state(&main, env, "new: upgraded").await?;
                write!(main, env, fact!("out/label", "id:bob", "Edited"));
                write!(main, env, fact!("user/name", "id:dan", "Dan"));
                write!(main, env, fact!("out/label", "id:dan", "Edited"));
                state(&main, env, "new: bob edited, dan written and edited").await?;
                let upgraded = main.upgrade_rules().perform(env).await?; main.refresh(env).await?; println!("again {}", upgraded.reinstalled.len());
                write!(main, env, fact!("plain/note", "id:n", "third"));
                state(&main, env, "new: later").await?;
                let other = repo.branch("other").open().perform(env).await?;
                main.pull(Download::MinimalRanges).from(&other).perform(env).await?; main.refresh(env).await?;
                write!(main, env, fact!("plain/note", "id:n", "fourth"));
                state(&main, env, "new: pulled the older replica").await?;
                let upgraded = main.upgrade_rules().perform(env).await?; main.refresh(env).await?;
                println!("moved {}", upgraded.reinstalled.len());
                state(&main, env, "new: upgraded again").await?;
                write!(main, env, labels("out/label"));
                state(&main, env, "new: this release's app installs its rules again").await?;
            }
        }
        _ => {}
    }
    Ok(())
}
