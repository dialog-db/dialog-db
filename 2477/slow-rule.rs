//! How long a rule takes that reads its own relation twice, with a stored
//! relation between. Put this in place of `rust/dialog-repository/benches/rule_cache.rs`
//! and `cargo bench -p dialog-repository --bench rule_cache`. `THINGS="500 1000"`.
#![allow(deprecated)]
use std::time::Instant;

use dialog_capability::Subject;
use dialog_effects::storage::Location;
use dialog_peer::helpers::{open_peer, test_storage};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, Entity, Parameters, Term, the};
use dialog_repository::RepositoryExt as _;
use serde_json::{Value, json};

fn read(the: &str, of: &str, is: &str) -> Value {
    let kind = if the == "g/text" { "text:" } else { "entity:" };
    json!({
        "assert": { "with": { "v": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": { "?": { "name": of } }, "v": { "?": { "name": is } } }
    })
}

fn rule(when: Value) -> DeductiveRule {
    serde_json::from_value::<DeductiveRuleDescriptor>(json!({
        "deduce": { "with": { "v": { "the": "g/reach", "as": "entity:", "cardinality": "many" } } },
        "when": when
    }))
    .expect("a rule")
    .compile()
    .expect("compiles")
}

fn main() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let base = || rule(json!([read("g/link", "this", "v")]));
    let things = std::env::var("THINGS").unwrap_or("500 1000 2000".into());
    for (name, first) in [
        ("closure", json!([read("g/reach", "this", "by"), read("g/reach", "by", "v")])),
        ("closure, a text between", json!([read("g/reach", "this", "by"), read("g/text", "by", "t"), read("g/reach", "by", "v")])),
        ("one step, a text between", json!([read("g/reach", "this", "by"), read("g/text", "by", "t"), read("g/link", "by", "v")])),
        ("own twice", json!([read("g/reach", "this", "v"), read("g/reach", "v", "w")])),
        ("own twice, a text between", json!([read("g/reach", "this", "v"), read("g/text", "this", "t"), read("g/reach", "v", "w")])),
    ] {
        for things in things.split(' ').map(|n| n.parse::<usize>().unwrap()) {
            let rules = [rule(first.clone()), base()];
            runtime.block_on(async {
                let id = format!("slow-{}-{things}", name.replace([' ', ','], "-"));
                let storage = test_storage().await;
                let profile = open_peer(storage, Location::profile(id.clone())).await.unwrap();
                let operator = profile.session(b"bench").space(profile.state()).allow(Subject::any()).await.unwrap();
                let repo = profile.space(id).open().perform(&operator).await.unwrap();
                let branch = repo.branch("main").open().perform(&operator).await.unwrap();
                let mut tx = branch.transaction();
                let node = |at: usize| format!("id:n{at:06}").parse::<Entity>().unwrap();
                for at in 0..things {
                    // Chains of four links.
                    if at % 5 != 4 {
                        tx = tx.assert(the!("g/link").of(node(at)).is(node(at + 1)));
                    }
                    tx = tx.assert(the!("g/text").of(node(at)).is(format!("text {at}")));
                }
                for rule in rules {
                    tx = tx.assert(rule);
                }
                tx.commit().publish().perform(&operator).await.unwrap();
                let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "v": { "the": "g/reach", "as": "entity:", "cardinality": "many" } } })).unwrap();
                let mut terms = Parameters::new();
                terms.insert("this".into(), Term::var("this"));
                terms.insert("v".into(), Term::var("v"));
                let from = Instant::now();
                let rows: Vec<ConceptConclusion> = branch.query().select(ConceptQuery { predicate, terms }).perform(&operator).try_vec().await.unwrap();
                println!("{name} | {things} | {} rows | {} ms", rows.len(), from.elapsed().as_millis());
            });
        }
    }
}
