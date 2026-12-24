use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Entity, Output as _, Parameters, Term, the, types::Any};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::Counting;
use dialog_repository::{Download, RepositoryExt as _, SiteAddress, contact};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;

fn rule(to: &str, from: &str) -> DeductiveRule {
    let d: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "v": { "the": to, "as": "integer:" } } },
        "when": [{ "assert": { "with": { "value": { "the": from, "as": "integer:" } } },
            "where": { "this": { "?": { "name": "this" } }, "value": { "?": { "name": "v" } } } }]
    })).unwrap();
    d.compile().unwrap()
}
fn query(the: &str) -> ConceptQuery {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": { "value": { "the": the, "as": "integer:", "cardinality": "many" } } })).unwrap();
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::<Any>::var("this"));
    terms.insert("value".into(), Term::<Any>::var("value"));
    ConceptQuery { predicate, terms }
}
macro_rules! connect { ($did:expr, $address:expr, $subject:expr, $env:expr) => {{
    let did = $did;
    contact(&did).add_address($address).name("origin").perform($env).await?;
    contact(&did).connect().repository($subject).open().perform($env).await?
}}}
#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    let sizes: Vec<usize> = std::env::args().skip(1).map(|n| n.parse().unwrap()).collect();
    println!("held | what | blocks | bytes");
    for n in sizes {
        let far = test_session_with_peer().await.1;
        let (owner, owner_profile) = test_session_with_peer().await;
        let source = owner_profile.space(unique_name("src")).create().perform(&owner).await?;
        let location = Location::new(Directory::Temp, unique_name("remote"));
        let site = FileSystem::open(&location).await?;
        source.did().credential().key("self").save(Credential::Signer(source.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let main = source.branch("main").open().perform(&owner).await?;
        let origin = connect!(far.did(), address.clone(), source.did(), &owner);
        main.set_upstream(origin.branch("main").open().perform(&owner).await?).perform(&owner).await?;
        for part in 0..n.div_ceil(1000) {
            let mut t = main.transaction();
            for k in part * 1000..n.min((part + 1) * 1000) { t = t.assert(rule(&format!("held.d{}/c{k}", k % 97), &format!("base.d{}/n{k}", k % 89))); }
            t.commit().publish().perform(&owner).await?;
        }
        let mut t = main.transaction();
        for k in 0..20 { t = t.assert(rule(&format!("chain/r{}", k + 1), &format!("chain/r{k}"))); }
        t.commit().publish().perform(&owner).await?;
        let mut t = main.transaction();
        for k in 0..500u32 { t = t.assert(the!("plain/fact").of(format!("id:p{k}").parse::<Entity>()?).is(k)); }
        t.commit().publish().perform(&owner).await?;
        main.push().perform(&owner).await?;
        for (d, len) in [("one", 1), ("three", 3), ("ten", 10)] {
            let mut t = main.transaction();
            for k in 0..len { t = t.assert(rule(&format!("{d}/r{}", k + 1), &format!("{d}/r{k}"))); }
            t.commit().publish().perform(&owner).await?;
        }
        main.push().perform(&owner).await?;
        for what in ["facts", "unrelated rule", "one away", "three away", "ten away"] {
            let (operator, profile) = test_session_with_peer().await;
            let grant = source.access().claim(&source).delegate(profile.did()).perform(&owner).await?;
            profile.access().save(grant).perform(&operator).await?;
            let env = Counting::new(operator).in_rounds();
            let env = if std::env::var("AHEAD").is_ok() { env } else { env.on_demand() };
            let replica = profile.space(unique_name("replica")).open().perform(&env).await?;
            let origin = connect!(far.did(), address.clone(), source.did(), &env);
            let branch = replica.branch("main").open().perform(&env).await?;
            branch.set_upstream(origin.branch("main").open().perform(&env).await?).perform(&env).await?;
            if what != "open and pull" { branch.pull(Download::MinimalRanges).perform(&env).await?; }
            let facts = async |at: i64| -> anyhow::Result<()> {
                branch.transaction().assert(the!("own/fact").of("id:own".parse::<Entity>()?).is(at)).commit().publish().perform(&env).await?; Ok(())
            };
            let write = async |to: &str, from: &str| -> anyhow::Result<()> {
                branch.transaction().assert(rule(to, from)).commit().publish().perform(&env).await?; Ok(())
            };
            let read = async |the: &str| -> anyhow::Result<()> { branch.select(query(the)).perform(&env).try_vec().await?; Ok(()) };
            match what {
                "facts twice" => facts(1).await?,
                "second rule" => write("own/a", "own/b").await?,
                "rule after a pull of one" | "merge bringing a rule" => {
                    write("own/a", "own/b").await?;
                    main.transaction().assert(rule(&format!("late/x{n}"), "late/y")).commit().publish().perform(&owner).await?;
                    main.push().perform(&owner).await?;
                    if what == "rule after a pull of one" { branch.pull(Download::MinimalRanges).perform(&env).await?; }
                }
                _ => {}
            }
            env.reset();
            match what {
                "rule on a cold snapshot" => {
                    let snapshot = replica.snapshot(branch.revision().unwrap());
                    snapshot.transaction().assert(rule("own/c", "own/d")).commit().perform(&env).await?;
                }
                "open and pull" | "merge bringing a rule" => { branch.pull(Download::MinimalRanges).perform(&env).await?; }
                "facts" => facts(1).await?,
                "facts twice" => facts(2).await?,
                "rule at the chain's end" => write("own/a", "chain/r20").await?,
                "read of the chain's end" => read("chain/r20").await?,
                "one away" => write("own/a", "one/r1").await?,
                "three away" => write("own/a", "three/r3").await?,
                "ten away" => write("own/a", "ten/r10").await?,
                "read three" => read("three/r3").await?,
                "read ten" => read("ten/r10").await?,
                "read of nothing held" => read("own/none").await?,
                "unrelated rule, then a read" => { write("own/c", "own/d").await?; read("own/none").await?; }
                _ => write("own/c", "own/d").await?,
            }
            let own = if what == "unrelated rule" { "own/c" } else if what == "facts" { "own/none" } else { "own/a" };
            let save = (env.round_trips(), env.fetched_blocks().0);
            read(own).await?;
            let both = (env.round_trips(), env.fetched_blocks().0);
            println!("{n:>6} | {what:<15} | save {:>2}/{:<3} | read {:>2}/{:<3} | both {:>2}/{:<3}", save.0, save.1, both.0 - save.0, both.1 - save.1, both.0, both.1);
            if false { println!("{n:>6} | {what:<15} | trips {:>2} | blocks {:>3} | {}", env.round_trips(), env.count("Hydrate"), env.fetched_bytes()); }
        }
    }
    Ok(())
}
