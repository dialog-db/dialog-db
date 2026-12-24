#![allow(deprecated)]
//! Two values of one cell.
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Selector, Update as _, Value};
use dialog_identity::SpaceHandle;
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_repository::{Branch, Download, RepositoryExt as _};
use futures_util::StreamExt;
macro_rules! commit { ($b:expr, $e:expr, $c:expr) => { { let c = $c; let (b, e) = ($b, $e); async move { b.transaction().assert(c).commit().publish().perform(e).await.map(|_| ()) } } } }
fn put(of: &str, values: Vec<Value>, one: bool) -> Result<Changes> { let mut c = Changes::new(); for v in values { c.associate("doc/tag".parse()?, of.parse()?, v, if one { Cardinality::One } else { Cardinality::Many }); } Ok(c) }
async fn show<E: dialog_repository::registry::RegistryEnv>(b: &Branch, env: &E) -> Result<String> { let mut r: Vec<String> = Vec::new(); for f in b.claims().select(Selector::new().the("doc/tag".parse()?).of("id:doc".parse()?)).perform(env).await?.collect::<Vec<_>>().await { let f = f?; let v = f.versions().map(|v| format!("{v:?}")).map(|v| { let (o, e) = v.split_once("edition").unwrap(); format!("{}{}", &o[o.len() - 8..o.len() - 3], e.trim_end_matches('}')) }).collect::<Vec<_>>(); r.push(format!("{:?} {v:?}", f.to_owned()?.is)); } Ok(r.join(", ")) }
#[tokio::test]
async fn cells() -> Result<()> {
    let s = |v: &str| Value::String(v.into());
    for apart in [false, true] {
        let (env, peer) = test_session_with_peer().await; let repo = SpaceHandle { peer: peer.did(), name: unique_name("repo") }.open().perform(&env).await?;
        let a = repo.branch("a").open().perform(&env).await?; let b = repo.branch("b").open().perform(&env).await?;
        if apart { commit!(&a, &env, put("id:doc", vec![s("red")], false)?).await?; commit!(&a, &env, put("id:doc", vec![s("blue")], false)?).await?; } else { commit!(&a, &env, put("id:doc", vec![s("red"), s("blue")], false)?).await?; }
        b.pull(Download::MinimalRanges).from(&a).perform(&env).await?;
        let mut c = Changes::new(); c.dissociate("doc/tag".parse()?, "id:doc".parse()?, s("red")); commit!(&a, &env, c).await?;
        for i in 0..3 { commit!(&b, &env, put(&format!("id:x{i}"), vec![s("x")], false)?).await?; }
        println!("CELL two commits {apart}: before, a {} | b {}", show(&a, &env).await?, show(&b, &env).await?);
        b.pull(Download::MinimalRanges).from(&a).perform(&env).await?; println!("CELL   b after its pull: {}", show(&b, &env).await?);
        a.pull(Download::MinimalRanges).from(&b).perform(&env).await?; println!("CELL   a after its pull: {}", show(&a, &env).await?);
    }
    let (env, peer) = test_session_with_peer().await; let repo = SpaceHandle { peer: peer.did(), name: unique_name("repo") }.open().perform(&env).await?;
    let r0 = repo.branch("r0").open().perform(&env).await?; let r1 = repo.branch("r1").open().perform(&env).await?;
    macro_rules! say { ($w:expr) => { println!("NUM {}: r0 {} | r1 {}", $w, show(&r0, &env).await?, show(&r1, &env).await?) } }
    commit!(&r1, &env, put("id:doc", vec![s("a")], false)?).await?; commit!(&r1, &env, put("id:doc", vec![Value::SignedInt(4)], false)?).await?; commit!(&r0, &env, put("id:doc", vec![Value::Float(4.3)], true)?).await?; say!("written");
    r1.pull(Download::MinimalRanges).from(&r0).perform(&env).await?; say!("r1 pulls r0"); r0.pull(Download::MinimalRanges).from(&r1).perform(&env).await?; say!("r0 pulls r1");
    commit!(&r1, &env, put("id:doc", vec![Value::SignedInt(4)], true)?).await?; say!("r1 one 4"); commit!(&r0, &env, put("id:x", vec![s("x")], false)?).await?;
    r1.pull(Download::MinimalRanges).from(&r0).perform(&env).await?; say!("r1 pulls r0"); r0.pull(Download::MinimalRanges).from(&r1).perform(&env).await?; say!("r0 pulls r1");
    Ok(())
}
