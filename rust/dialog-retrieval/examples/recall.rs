//! Compare approximate retrieval with exhaustive search on caller-supplied vectors.
use anyhow::{Context, Result, ensure};
use dialog_capability::{Subject, did};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_retrieval::{Id, Index, Passage, Probe, Profile};
use dialog_storage::provider::Volatile;
use serde::Deserialize;
use std::{collections::BTreeMap, io::stdin};

#[derive(Deserialize)]
struct Input {
    profile: Profile,
    passages: BTreeMap<Id, Passage>,
    queries: Vec<Vec<i16>>,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let input: Input =
        serde_json::from_reader(stdin().lock()).context("expected a retrieval fixture on stdin")?;
    ensure!(
        !input.queries.is_empty() && !input.passages.is_empty(),
        "supply passages and queries"
    );
    let env = Volatile::new();
    let catalog = ArchiveScope::new(Subject::from(did!("key:zRecall"))).index();
    let batch = input
        .passages
        .into_iter()
        .map(|(id, p)| (id, Some(p)))
        .collect();
    let index = Index::new(catalog)
        .apply(&env, input.profile, batch)
        .await?;
    let mut total = 0;
    let mut hits = [0; 4];
    let widths = [1, 4, 8, 32];
    for q in input.queries {
        let exact = index.nearest(&env, &q, Probe::Exact, 10).await?;
        total += exact.len();
        for (i, width) in widths.into_iter().enumerate() {
            let probe = Probe::Beam {
                width,
                candidates: 100,
            };
            let approx = index.nearest(&env, &q, probe, 10).await?;
            hits[i] += approx.iter().filter(|pair| exact.contains(pair)).count();
        }
    }
    println!("root {:?}", index.root());
    for (width, n) in widths.into_iter().zip(hits) {
        println!(
            "width {width:2}   recall@10 {:.3} ({n}/{total})",
            n as f64 / total as f64
        );
    }
    Ok(())
}
