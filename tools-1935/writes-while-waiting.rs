#![allow(warnings)]
use anyhow::Result;
use base58::ToBase58 as _;
use dialog_common::Blake3Hash;
use dialog_corpus::{Changes, Entity, Relation, Statement as _, Update as _, Value};
use dialog_effects::archive::prelude::*;
use dialog_peer::helpers::{open_peer, test_storage, unique_name};
use dialog_effects::storage::Location;
use dialog_capability::Subject;
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::attribute::statement::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, InductiveRule, Term};
use crate::helpers::{reachable_blocks, test_repo};
use crate::{LayerDeclaration, LayerType};

fn notes() -> Entity { "memory:notes".parse().unwrap() }
fn fact(the: &str, of: String, is: Value) -> AttributeStatement {
    let the: Relation = the.parse().unwrap();
    AttributeStatement { the: QueryRelation::from(the), of: of.parse().unwrap(), is, cardinality: Some(dialog_query::attribute::Cardinality::Many) /*PICK*/ }
}
fn note(c: &mut Changes, id: &str) { fact("doc/note", format!("doc:{id}"), Value::String(id.into())).at(notes()).assert(c); }
fn rule() -> InductiveRule {
    serde_json::from_value(serde_json::json!({
        "assert!": { "with": { "seen": { "the": "log/seen", "as": "text:" } } },
        "when": [
            { "assert": { "with": { "target": { "the": "cmd.ping/target", "as": "Entity" } } },
              "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": "doc" } } } },
            { "assert": { "with": { "note": { "the": "doc/note", "as": "text:", "in": "memory:notes" } } },
              "where": { "this": { "?": { "name": "doc" } }, "note": { "?": { "name": "seen" } } } }
        ]
    })).unwrap()
}
fn said<T, E: std::fmt::Display>(r: Result<T, E>, ok: impl Fn(T) -> String) -> String { match r { Ok(t) => ok(t), Err(_) => "fails".into() } }

#[tokio::test]
async fn zz_v() -> Result<()> {
    let mut tally = std::collections::BTreeMap::new();
    for at in 0..60usize {
        let place = Location::profile(unique_name("zz"));
        let peer = open_peer(test_storage().await, place.clone()).await?;
        let env = &peer.session(b"test").space(peer.state()).allow(Subject::any()).await?;
        let repo = test_repo(env, &peer).await;
        let branch = repo.branch("main").open().perform(env).await?;
        branch.transaction().assert(LayerDeclaration::new(notes(), LayerType::Branch)).commit().publish().perform(env).await?;
        branch.transaction().assert(rule()).commit().publish().perform(env).await?;
        let stack = branch.stack().perform(env).await?;
        let mut many = Changes::new();
        for i in 0..3000 { note(&mut many, &format!("a{i:04}")); }
        stack.transaction().assert(many).commit().publish().perform(env).await?;
        let tree = stack.pointed(&notes()).unwrap().tree;
        let root = Blake3Hash::from(*tree.hash());
        let mut blocks: Vec<_> = reachable_blocks(env, &repo.did(), [root.clone()]).await?.into_iter().filter(|b| *b != root).collect();
        blocks.sort_by_key(|b| b.as_bytes().to_vec());
        if at >= blocks.len() { break; }
        let lost = blocks[at].as_bytes().as_slice().to_base58();
        peer.storage().volatile_archive(&repo.did()).unwrap().retain_blocks(&repo.did(), DEFAULT_CATALOG, |digest| digest != lost);
        let again = open_peer(peer.storage().clone(), place).await?;
        let env = &again.session(b"test").space(again.state()).allow(Subject::any()).await?;
        let open = async || -> Result<_> {
            let fresh = crate::Repository::from(repo.credential().clone());
            let branch = fresh.branch("main").open().perform(env).await?;
            Ok(branch.stack().perform(env).await?)
        };
        let read = async |stack: &crate::Stack| {
            let q = stack.query();
            let the = Term::from(QueryRelation::from("doc/note".parse::<Relation>().unwrap()));
            let q = q.select(AttributeQuery::from(the.of(Term::<Entity>::var("e")).is(Term::<String>::var("v"))).with_layer(Term::Constant(Value::Entity(notes())))).perform(env).try_vec().await;
            said(q, |r| format!("{}", r.len()))
        };
        let write = async |stack: &crate::Stack, id: &str| { let mut c = Changes::new(); note(&mut c, id); said(stack.transaction().assert(c).commit().publish().perform(env).await, |_| "lands".into()) };
        let Ok(stack) = open().await else { *tally.entry("does not open".to_string()).or_insert(0) += 1; continue };
        let mut line = format!("read {}", read(&stack).await);
        let mut pings = std::collections::BTreeSet::new();
        for i in (0..3000).step_by(100) {
            let mut c = Changes::new();
            fact("cmd.ping/target", format!("cmd:{i}"), Value::Entity(format!("doc:a{i:04}").parse()?)).assert(&mut c);
            pings.insert(said(stack.transaction().assert(c).commit().publish().perform(env).await, |_| "lands".into()));
        }
        let seen = async |stack: &crate::Stack| {
            let q = stack.query();
            let the = Term::from(QueryRelation::from("log/seen".parse::<Relation>().unwrap()));
            let q = q.select(AttributeQuery::from(the.of(Term::<Entity>::var("e")).is(Term::<String>::var("v")))).perform(env).try_vec().await;
            said(q, |r| match r.len() { 30 => "all".into(), 0 => "none".into(), _ => "some".into() })
        };
        line += &format!(" | pings {pings:?}, fired {} | read {}", seen(&stack).await, read(&stack).await);
        let w = write(&stack, "zz").await;
        line += &format!(" | write {w} | read {}", read(&stack).await);
        let anew = match open().await { Ok(s) => write(&s, "zy").await, Err(_) => "does not open".into() };
        line += &format!(" | write through a stack opened anew {anew}");
        *tally.entry(line).or_insert(0) += 1;
    }
    for (k, v) in tally { println!("ZZ {v:>3} {k}"); }
    Ok(())
}
