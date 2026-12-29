#![cfg(not(target_arch = "wasm32"))]
use anyhow::Result;
use dialog_capability::Provider;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_remote_fs::simulation;
#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/replicas.rs"]
mod replicas;
use replicas::Origin;

#[tokio::test(start_paused = true)]
async fn zz_cost() -> Result<()> {
    for kind in ["any", "natural", "natural8"] {
        let claims = format!("(concept :w/r :the up.w/r :as any) (concept :c/r :the up.w/r :as {{:m {kind}}}) (concept :c/n :the up.w/n :as {kind}) (concept :w/n :the up.w/n :as any) (concept :c/u :the up.w/u :as {kind}) (concept :fill/v :the up.fill/v :as text)");
        let origin = Origin::counting().await?;
        let mut author = Notebook::on(origin.writer.clone(), origin.branch.clone())?;
        author.submit(&claims).await?;
        let pad = "p".repeat(160);
        for part in 0..5 {
            let facts: Vec<String> = (part * 800..(part + 1) * 800).map(|at| format!(
                "(assert (x:{at} :w/r {{:m {}}})) (assert (x:{at} :w/n {})) (assert (x:{at} :fill/v \"{at}{pad}\"))", at + 10, at + 10)).collect();
            author.submit(&facts.join(" ")).await?;
        }
        author.submit("(assert (t:1 :w/r {:m 2})) (assert (t:2 :w/r {:m 2.5})) (assert (t:1 :w/n 2)) (assert (t:2 :w/n 2.5)) (assert (k:1 :c/u 2))").await?;
        for body in ["(?p :c/r {:m ?v})", "(k:1 :c/u ?v) (?p :c/n ?v)", "(k:1 :c/u ?v) (?p :c/r {:m ?v})", "(?p :c/r {:m ?v}) (k:1 :c/u ?v)", "(?p :c/r {:m 2})", "(k:1 :c/u ?v) (t:2 :c/r {:m ?v})"] {
            for ahead in [true, false] {
                let (reader, branch) = origin.replica().await?;
                if !ahead { Provider::<Speculation>::execute(&reader, ()).await.set_budget(FetchBudget::ZERO); }
                let mut notebook = Notebook::on(reader, branch)?;
                notebook.reopen(&[&claims])?;
                simulation::lockstep(true);
                simulation::reset_tally();
                let started = tokio::time::Instant::now();
                let rows = notebook.submit(&format!("(select {body})")).await;
                let trips = started.elapsed().as_millis();
                simulation::lockstep(false);
                let rows = rows.map(|r| r.0.len());
                println!("ZC {kind:8} {body:36} ahead {ahead:5}: rows {:?} trips {trips} tally {:?}", rows.map_err(|e| e.to_string()), simulation::tally());
            }
        }
    }
    Ok(())
}
