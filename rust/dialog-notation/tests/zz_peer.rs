use anyhow::Result;
use dialog_corpus::Changes;
use dialog_query::Statement as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_repository::Download;
use serde_json::json;
#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The facts a peer stores of a rule whose read says a record `depth` deep.
fn rule_facts(depth: usize) -> Result<Changes> {
    let thread = std::thread::Builder::new().stack_size(1 << 30).spawn(move || -> Result<Changes> {
        let mut kind = json!({"type": {"text": {}}});
        for _ in 0..depth { kind = json!({"type": {"map": {}}, "records": [[["z", kind]]]}); }
        let v = |n: &str| json!({"?": {"name": n}});
        let d: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{"attribute": {"the": "x.g/o", "cardinality": "many"}, "of": v("this"), "is": v("v")}],
            "when": [{"assert": {"the": {"symbol:": "x.g/n"}, "cardinality": "one"}, "where": {"of": v("this"), "is": {"?": {"name": "v", "type": kind}}}}]
        }))?;
        let rule = d.compile()?;
        let mut changes = Changes::default();
        rule.clone().assert(&mut changes);
        println!("PEER {depth} rule {}", rule.this());
        Ok(changes)
    })?;
    thread.join().map_err(|_| anyhow::anyhow!("peer thread"))?
}

/// A peer's rule whose read says a deeply nested record.
#[tokio::test]
async fn zz_peer_deep() -> Result<()> {
    let depth: usize = std::env::var("DEEP")?.parse()?;
    let (mut main, mut peer) = Notebook::open_two().await?;
    main.submit("(concept :g/n :the x.g/n :as any) (concept :g/o :the x.g/o :as any) (assert (s:1 :g/n {:z 1}))").await?;
    peer.submit("(concept :g/n :the x.g/n :as any) (assert (s:2 :g/n 2))")
        .await?;
    peer.branch
        .transaction()
        .integrate(rule_facts(depth)?)
        .commit()
        .publish()
        .perform(&peer.operator)
        .await?;
    println!("PEER {depth} stored");
    main.branch
        .set_upstream(&peer.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(Download::MinimalRanges)
        .perform(&main.operator)
        .await?;
    println!("PEER {depth} pulled");
    println!(
        "PEER {depth} unrelated {:?}",
        main.submit("(select (?s :g/n ?v))").await?.0
    );
    println!(
        "PEER {depth} its relation {:?}",
        main.submit("(select (?s :g/o ?v))").await?.0
    );
    main.submit("(assert (s:3 :g/n 3))").await?;
    main.submit("(concept :q/q :the dialog.rule/quarantined :as any) (concept :q/i :the dialog.rule/invalid :as any)").await?;
    for q in ["(select (?r :q/q* ?v))", "(select (?r :q/i* ?v))"] {
        println!(
            "PEER {depth} {q} {}",
            format!("{:?}", main.submit(q).await?.0)
                .chars()
                .take(300)
                .collect::<String>()
        );
    }
    Ok(())
}
