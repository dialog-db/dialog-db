
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_remote_fs::FsAddress;
use dialog_repository::helpers::{Counting, connect, DELAY_MS};
use dialog_repository::{Download, RepositoryExt as _, SiteAddress};
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use std::sync::atomic::Ordering::SeqCst;
use anyhow::Context as _;

/// `L: text` written here, `P: text` written by the origin, pushed and pulled.
#[tokio::test(start_paused = true)]
async fn zz_cold() -> Result<()> {
    let size: u64 = std::env::var("SIZE").ok().and_then(|x| x.parse().ok()).unwrap_or(2000);
    let only = std::env::var("ONLY").unwrap_or_default();
    let mv = |lo: u64| format!("(assert (w:1 :w/lo {lo})) (assert (w:1 :w/hi {})) (assert (w:1 :w/from \"{}\")) (assert (w:1 :w/to \"{}\"))", lo + 6, key(lo), key(lo + 6));
    let plan: Vec<(&str, String)> = vec![("near", mv(6)), ("far", mv(size / 2)), ("back", mv(5)), ("end", mv(size - 3)), ("past", mv(size + 9)), ("mid", mv(size / 3)),
        ("cell", "(assert (w:1 :w/pre \"b2\"))".into()), ("list", "(assert (w:1 :w/list l:2)) (assert (w:1 :w/next i:77))".into()), ("edit", format!("(assert (i:{} :i/body \"new\"))", size / 3 + 1)), ("out", format!("(assert (i:{} :i/key 3))", size / 5))];
    for (name, doc, sel) in shapes() {
        if !only.is_empty() && !only.split(',').any(|o| o == name) { continue; }
        let seed = Seed::new(1313);
        let _entropy: entropy::Seeded = seed.entropy();
        let (op, profile) = seed.session_with_peer().await;
        let repo = profile.space(seed.name("zz")).create().with_credential(seed.signer("space").await?).perform(&op).await?;
        let location = Location::new(Directory::Temp, unique_name("zz"));
        let site = FileSystem::open(&location).await?;
        repo.did().credential().key("self").save(dialog_credentials::Credential::Signer(repo.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repo.did(), &op).await?;
        let up = repo.branch("main").open().perform(&op).await?;
        let served = remote.branch("main").open().perform(&op).await?;
        up.set_upstream(served).perform(&op).await?;
        let mut an = Analyzer::new()?.with_policies(dialog_html::policies());
        let ust = up.stack().perform(&op).await?;
        let mut text = String::from(CLAIMS);
        for i in 0..size {
            text += &format!("(assert (i:{i} :i/key {i} :i/body \"b{} {:.<80}\" :i/list l:{} :i/tag* \"t{}\" :i/a {} :i/b {}))\n(assert (l:1 :l/item* {{\"{}\" i:{i}}}))\n", i % 7, "", i % (size / 4), i % 4, i % 9, i % 5, key(i));
            if i % 5 == 0 { text += &format!("(assert (i:{i} :i/hide \"h\" :i/note \"b1\"))"); }
        }
        for l in 0..size / 4 { text += &format!("(assert (l:{l} :i/body \"list{l}\" :l/rank {l}))"); }
        text += "(assert (i:3 :i/v \"on\")) (assert (i:8 :i/v \"on\")) (assert (w:1 :w/lo 5 :w/hi 11 :w/pre \"dark\" :w/alt* \"b1\" :w/list l:1 :w/next i:3 :w/from \"k0005\" :w/to \"k0011\"))";
        put(&mut an, &up, &ust, &op, &text).await?;
        if let Err(e) = put(&mut an, &up, &ust, &op, &doc).await { println!("ERR {name} {e:#}"); continue; }
        up.push().perform(&op).await?.context("push")?;
        let checked = check(&mut an.clone(), &sel);
        let Some(q) = checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None }) else { continue };
        for whose in ["L", "P"] { for ahead in [false, true] {
            if whose == "P" { // a fresh origin state each time is not needed: moves are absolute
                put(&mut an, &up, &ust, &op, &mv(5)).await?; put(&mut an, &up, &ust, &op, "(assert (w:1 :w/pre \"dark\")) (assert (w:1 :w/list l:1)) (assert (w:1 :w/next i:3))").await?;
                up.push().perform(&op).await?;
            }
            let (session, peer) = Seed::new(77).session_with_peer().await;
            peer.access().save(repo.access().claim(&repo).delegate(peer.did()).perform(&op).await?).perform(&session).await?;
            let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
            let origin = connect("origin", address.clone(), repo.did(), &session).await?;
            let br = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            br.set_upstream(tracked).perform(&session).await?;
            Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
            let env = Counting::new(session);
            br.pull(Download::MinimalRanges).perform(&env).await?;
            let st = br.stack().perform(&env).await?;
            let _held = Live::over(st.clone()).standing(&q)?;
            let mut kept = st.subscription(q.select.clone()).counting();
            let clock = |env: &Counting<_>| { env.reset(); DELAY_MS.store(1000, SeqCst); tokio::time::Instant::now() };
            let stop = |env: &Counting<_>, at: tokio::time::Instant| { DELAY_MS.store(0, SeqCst); format!("{}/{}", (at.elapsed().as_millis() + 500) / 1000, env.count("Hydrate")) };
            let at = clock(&env); kept.poll(&env).await?;
            let mut line = format!("first {}", stop(&env, at));
            for (step, text) in &plan {
                if whose == "L" { let at = clock(&env); put(&mut an, &br, &st, &env, text).await?; line += &format!(" | {step} w{}", stop(&env, at)); }
                else { put(&mut an, &up, &ust, &op, text).await?; up.push().perform(&op).await?; let at = clock(&env); br.pull(Download::MinimalRanges).perform(&env).await?; br.refresh(&env).await?; line += &format!(" | {step} w{}", stop(&env, at)); }
                let was = kept.rows_read().unwrap_or(0);
                let at = clock(&env); kept.poll(&env).await?;
                line += &format!(" p{} r{} n{}", stop(&env, at), kept.rows_read().unwrap_or(0) - was, kept.results().len());
            }
            let mut fresh = st.subscription(q.select.clone()); fresh.poll(&env).await?;
            let (mut a, mut b) = (listed(&q, kept.results()), listed(&q, fresh.results())); a.sort(); b.sort();
            println!("C {name} {whose} {} | {line} | {}", if ahead { "ahead" } else { "demand" }, if a == b { "SAME" } else { "WRONG" });
        } }
    }
    Ok(())
}

/// `L: text` written here, `P: text` written by the origin, pushed and pulled.
#[tokio::test(start_paused = true)]
async fn zz_try() -> Result<()> {
    let size: u64 = std::env::var("SIZE").ok().and_then(|x| x.parse().ok()).unwrap_or(2000);
    let only = std::env::var("ONLY").unwrap_or_default();
    let mv = |lo: u64| format!("(assert (w:1 :w/lo {lo})) (assert (w:1 :w/hi {})) (assert (w:1 :w/from \"{}\")) (assert (w:1 :w/to \"{}\"))", lo + 6, key(lo), key(lo + 6));
    let plan: Vec<(&str, String)> = vec![("near", mv(6)), ("far", mv(size / 2)), ("back", mv(5)), ("end", mv(size - 3)), ("past", mv(size + 9)), ("mid", mv(size / 3)),
        ("cell", "(assert (w:1 :w/pre \"b2\"))".into()), ("list", "(assert (w:1 :w/list l:2)) (assert (w:1 :w/next i:77))".into()), ("edit", format!("(assert (i:{} :i/body \"new\"))", size / 3 + 1)), ("out", format!("(assert (i:{} :i/key 3))", size / 5))];
    for (name, doc, sel) in shapes() {
        if !only.is_empty() && !only.split(',').any(|o| o == name) { continue; }
        let seed = Seed::new(1313);
        let _entropy: entropy::Seeded = seed.entropy();
        let (op, profile) = seed.session_with_peer().await;
        let repo = profile.space(seed.name("zz")).create().with_credential(seed.signer("space").await?).perform(&op).await?;
        let location = Location::new(Directory::Temp, unique_name("zz"));
        let site = FileSystem::open(&location).await?;
        repo.did().credential().key("self").save(dialog_credentials::Credential::Signer(repo.credential().clone())).perform(&site).await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repo.did(), &op).await?;
        let up = repo.branch("main").open().perform(&op).await?;
        let served = remote.branch("main").open().perform(&op).await?;
        up.set_upstream(served).perform(&op).await?;
        let mut an = Analyzer::new()?.with_policies(dialog_html::policies());
        let ust = up.stack().perform(&op).await?;
        let mut text = String::from(CLAIMS);
        for i in 0..size {
            text += &format!("(assert (i:{i} :i/key {i} :i/body \"b{} {:.<80}\" :i/list l:{} :i/tag* \"t{}\" :i/a {} :i/b {}))\n(assert (l:1 :l/item* {{\"{}\" i:{i}}}))\n", i % 7, "", i % (size / 4), i % 4, i % 9, i % 5, key(i));
            if i % 5 == 0 { text += &format!("(assert (i:{i} :i/hide \"h\" :i/note \"b1\"))"); }
        }
        for l in 0..size / 4 { text += &format!("(assert (l:{l} :i/body \"list{l}\" :l/rank {l}))"); }
        text += "(assert (i:3 :i/v \"on\")) (assert (i:8 :i/v \"on\")) (assert (w:1 :w/lo 5 :w/hi 11 :w/pre \"dark\" :w/alt* \"b1\" :w/list l:1 :w/next i:3 :w/from \"k0005\" :w/to \"k0011\"))";
        put(&mut an, &up, &ust, &op, &text).await?;
        if let Err(e) = put(&mut an, &up, &ust, &op, &doc).await { println!("ERR {name} {e:#}"); continue; }
        up.push().perform(&op).await?.context("push")?;
        let checked = check(&mut an.clone(), &sel);
        let Some(q) = checked.steps().iter().find_map(|s| match s { Step::Query(q) => Some((**q).clone()), _ => None }) else { continue };
        for whose in ["P"] { for ahead in [false, true] {
            let n: u64 = std::env::var("ROUNDS").ok().and_then(|x| x.parse().ok()).unwrap_or(40);
            let (session, peer) = Seed::new(77).session_with_peer().await;
            peer.access().save(repo.access().claim(&repo).delegate(peer.did()).perform(&op).await?).perform(&session).await?;
            let replica = peer.space(unique_name("replica")).open().perform(&session).await?;
            let origin = connect("origin", address.clone(), repo.did(), &session).await?;
            let br = replica.branch("main").open().perform(&session).await?;
            let tracked = origin.branch("main").open().perform(&session).await?;
            br.set_upstream(tracked).perform(&session).await?;
            Provider::<Speculation>::execute(&session, ()).await.set_budget(if ahead { FetchBudget::default() } else { FetchBudget::ZERO });
            let env = Counting::new(session);
            br.pull(Download::MinimalRanges).perform(&env).await?;
            let st = br.stack().perform(&env).await?;
            let _held = Live::over(st.clone()).standing(&q)?;
            let mut kept = st.subscription(q.select.clone()).counting();
            let clock = |env: &Counting<_>| { env.reset(); DELAY_MS.store(1000, SeqCst); tokio::time::Instant::now() };
            let stop = |env: &Counting<_>, at: tokio::time::Instant| { DELAY_MS.store(0, SeqCst); format!("{}/{}", (at.elapsed().as_millis() + 500) / 1000, env.count("Hydrate")) };
            let at = clock(&env); kept.poll(&env).await?;
            let mut line = format!("first {} r{}", stop(&env, at), kept.rows_read().unwrap_or(0));
            println!("T {name} {} {line}", if ahead { "ahead" } else { "demand" });
            for round in 0..n {
                let every: u64 = std::env::var("EVERY").ok().and_then(|x| x.parse().ok()).unwrap_or(1);
                let mut text = String::new();
                for i in (0..size).step_by(every as usize) { text += &format!("(assert (i:{i} :i/c {}))", round * 2 + u64::from(ahead)); }
                put(&mut an, &up, &ust, &op, &text).await?;
                let set = if let Ok(how) = std::env::var("SET") { mv(match how.as_str() { "walk" => 5 + round * 3, "back" => 5 + (round % 2) * 100, "rand" => 5 + (round * 7919) % (size - 20), _ => 5 + round % 2 }) } else { format!("(assert (w:1 :w/pre \"p{}\"))", round * 2 + u64::from(ahead)) };
                put(&mut an, &up, &ust, &op, &set).await?; up.push().perform(&op).await?;
                br.pull(Download::MinimalRanges).perform(&env).await?; br.refresh(&env).await?;
                let was = kept.rows_read().unwrap_or(0); let full = kept.recomputes();
                let at = clock(&env); kept.poll(&env).await?;
                println!("T {name} {} round {round} trips/blocks {} rows {} full {} n{}", if ahead { "ahead" } else { "demand" }, stop(&env, at), kept.rows_read().unwrap_or(0) - was, kept.recomputes() - full, kept.results().len());
            }
        } }
    }
    Ok(())
}
