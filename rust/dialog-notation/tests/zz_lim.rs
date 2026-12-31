//! Scratch: the limits.
#![cfg(not(target_arch = "wasm32"))]
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _, Value};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_query::concept::query::{ConceptQuery, ZB_OFF};
use dialog_query::query::Output as _;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{Parameters, Term};
use dialog_repository::RepositoryExt as _;
use serde_json::{Value as Json, json};
use std::sync::atomic::Ordering;
use std::time::Instant;

fn at(name: &str, or: usize) -> usize { std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or) }
fn var(name: &str) -> Json { json!({ "?": { "name": name } }) }
fn thing(at: usize) -> String { format!("t:{at}") }
fn rel(the: &str, of: &str, is: Json) -> Json { json!({ "assert": { "the": { "symbol:": the }, "cardinality": "many" }, "where": { "of": var(of), "is": is } }) }
fn with(of: &str, note: &str) -> Json { json!({ "assert": { "with": { "k": { "the": "g/kind", "as": "text:", "cardinality": "many" }, "n": { "the": "g/note", "as": "text:", "cardinality": "many" } } }, "where": { "this": var(of), "k": "open", "n": var(note) } }) }
fn rule(head: &str, when: Vec<Json>) -> Json { json!({ "deduce": [{ "attribute": { "the": head, "as": "entity:", "cardinality": "many" }, "of": var("a"), "is": var("z") }], "when": when }) }
fn hwm() -> usize { std::fs::read_to_string("/proc/self/status").unwrap().lines().find(|l| l.starts_with("VmHWM")).unwrap().split_whitespace().nth(1).unwrap().parse::<usize>().unwrap() / 1024 }
fn rss() -> usize { std::fs::read_to_string("/proc/self/status").unwrap().lines().find(|l| l.starts_with("VmRSS")).unwrap().split_whitespace().nth(1).unwrap().parse::<usize>().unwrap() / 1024 }

#[tokio::test]
async fn zz_lim() -> Result<()> {
    let (size, rows, note, shape) = (at("ZSIZE", 2000), at("ZROWS", 50), at("ZNOTE", 100), at("ZSHAPE", 0));
    let chain = at("ZCHAIN", 1);
    let mut rules = Vec::new(); let mut top = "d/p".to_string();
    match shape {
        // A concept with a long text in it; the kind holds the link.
        0 => { rules.push(rule("d/p", vec![rel("g/up", "a", var("z"))])); rules.push(rule("d/p", vec![with("a", "n"), rel("g/up", "a", var("y")), rel("d/p", "y", var("z"))])); }
        // The row holds the link.
        1 => { rules.push(rule("d/p", vec![rel("g/up", "a", var("z"))])); rules.push(rule("d/p", vec![rel("d/p", "a", var("y")), rel("g/up", "y", var("z")), with("z", "n")])); }
        // Relations apart.
        2 => { rules.push(rule("d/p", vec![rel("g/up", "a", var("z"))])); rules.push(rule("d/p", vec![rel("d/p", "a", var("y")), rel("g/up", "y", var("z")), rel("g/kind", "z", json!("open")), rel("g/note", "z", var("n"))])); }
        // Recursions one over the other.
        3 | 4 => for n in 0..chain {
            let own = format!("d/p{n}"); let under = if n == 0 { "g/up".to_string() } else { format!("d/p{}", n - 1) };
            rules.push(rule(&own, vec![rel(&under, "a", var("z"))]));
            if shape == 3 { rules.push(rule(&own, vec![rel(&own, "a", var("y")), rel("g/up", "y", var("z")), rel("g/kind", "z", json!("open"))])); }
            else { rules.push(rule(&own, vec![rel("g/kind", "a", json!("open")), rel("g/up", "a", var("y")), rel(&own, "y", var("z")), rel(&under, "y", var("w"))])); }
            top = own;
        },
        // One cycle of many rules.
        _ => { for n in 0..chain { let own = format!("d/p{n}"); let next = format!("d/p{}", (n + 1) % chain);
            rules.push(rule(&own, vec![rel("g/up", "a", var("z"))])); rules.push(rule(&own, vec![rel(&next, "a", var("y")), rel("g/up", "y", var("z")), rel("g/kind", "z", json!("open"))])); } top = "d/p0".into(); }
    }
    let (session, peer) = test_session_with_peer().await;
    let repo = peer.space(unique_name("lim")).open().perform(&session).await?;
    let branch = repo.branch("main").open().perform(&session).await?;
    let mut changes = Changes::new();
    for rule in &rules { serde_json::from_value::<DeduceDescriptor>(rule.clone())?.compile()?.assert(&mut changes); }
    for one in 0..size {
        let t = |s: String| Value::String(s);
        changes.associate("g/kind".parse()?, thing(one).parse()?, t("open".into()), Cardinality::Many);
        if note > 0 { changes.associate("g/note".parse()?, thing(one).parse()?, t(format!("{one:0>note$}")), Cardinality::Many); }
        if one > 0 && one <= rows { changes.associate("g/up".parse()?, thing(one).parse()?, Value::Entity(thing(one / 2).parse()?), Cardinality::Many); }
    }
    branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
    let off = std::env::var("ZOFFS").is_ok(); ZB_OFF.store(off, Ordering::SeqCst);
    let query = || -> Result<ConceptQuery> { let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("v".into(), Term::var("v"));
        Ok(ConceptQuery { predicate: serde_json::from_value(json!({ "with": { "v": { "the": top, "as": "entity:", "cardinality": "many" } } }))?, terms }) };
    std::fs::write("/proc/self/clear_refs", "5").ok();
    let (before, began) = (rss(), Instant::now());
    let found = branch.query().select(query()?).perform(&session).try_vec().await;
    let said = match &found { Ok(rows) => rows.len().to_string(), Err(error) => format!("{error}").chars().take(80).collect() };
    println!("ZL shape {shape} size {size} rows {rows} note {note} chain {chain} {} | answer {said} {} ms, before {before} MB, peak {} MB", if off { "off" } else { "on" }, began.elapsed().as_millis(), hwm());
    Ok(())
}

#[tokio::test]
async fn zz_live() -> Result<()> {
    for (size, kinds) in [(12000usize, 1000usize), (12000, 300), (3000, 600), (20000, 60), (6000, 1200)] { for (way, name) in ["kind holds", "row holds"].iter().enumerate() { for links in [1usize, 3] {
        let (session, peer) = test_session_with_peer().await;
        let repo = peer.space(unique_name("live")).open().perform(&session).await?;
        let branch = repo.branch("main").open().perform(&session).await?;
        let link = if way == 0 { rel("g/link", "z", var("y")) } else { rel("g/link", "y", var("z")) };
        let rules = [rule("d/p", vec![rel("g/up", "a", var("z"))]), rule("d/p", vec![rel("d/p", "a", var("y")), link, rel("g/kind", "z", json!("open"))])];
        let mut changes = Changes::new();
        for rule in &rules { serde_json::from_value::<DeduceDescriptor>(rule.clone())?.compile()?.assert(&mut changes); }
        let mut seed = 77u64; let mut below = |n: usize| { seed ^= seed << 13; seed ^= seed >> 7; seed ^= seed << 17; (seed % n as u64) as usize };
        let e = |one: usize| -> Result<Value> { Ok(Value::Entity(thing(one).parse()?)) };
        for one in 0..size { for _ in 0..links { changes.associate("g/link".parse()?, thing(one).parse()?, e(below(size))?, Cardinality::Many); } }
        for one in 0..kinds { changes.associate("g/kind".parse()?, thing(one * (size / kinds)).parse()?, Value::String("open".into()), Cardinality::Many); }
        for one in 0..20 { changes.associate("g/up".parse()?, thing(below(size) + one * 0).parse()?, e(below(size))?, Cardinality::Many); }
        branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
        let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("v".into(), Term::var("v"));
        let query = ConceptQuery { predicate: serde_json::from_value(json!({ "with": { "v": { "the": "d/p", "as": "entity:", "cardinality": "many" } } }))?, terms };
        let mut lives = [branch.subscribe(query.clone()), branch.subscribe(query)];
        for live in &mut lives { live.poll(&session).await?; }
        let mut took = [Vec::new(), Vec::new()]; let mut told = 0;
        for turn in 0..16 {
            let mut changes = Changes::new(); changes.associate("g/up".parse()?, format!("n:{turn}").parse()?, e(below(size))?, Cardinality::Many);
            branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
            for step in 0..2 { let which = (turn + step) % 2; ZB_OFF.store(which == 0, Ordering::SeqCst); let began = Instant::now(); let delta = lives[which].poll(&session).await?; took[which].push(began.elapsed().as_micros()); told += delta.map_or(0, |it| it.asserted.len()); }
        }
        let show = |mut it: Vec<u128>| { it.sort(); format!("median {:.1} worst {:.1} ms", it[it.len() / 2] as f64 / 1000.0, it[it.len() - 1] as f64 / 1000.0) };
        let [off, on] = took;
        println!("ZV {size}/{kinds} {name} links {links} | rows a save {:.1} | off {} | on {}", told as f64 / 32.0, show(off), show(on));
    } } }
    Ok(())
}

/// Equal numbers stored as other types, on both sides of a tie.
#[tokio::test]
async fn zz_num() -> Result<()> {
    use dialog_query::concept::query::{ZB_FAR, ZB_NEARS};
    let head = |the: &str, of: &str, is: &str, kind: Option<&str>| { let mut attribute = json!({ "the": the, "cardinality": "many" }); if let Some(kind) = kind { attribute["as"] = json!(kind); } json!([{ "attribute": attribute, "of": var(of), "is": var(is) }]) };
    let number = std::env::var("ZAS").ok(); let number = number.as_deref();
    let rules = [
        json!({ "deduce": head("d/p", "a", "z", Some("entity:")), "when": [rel("g/up", "a", var("z"))] }),
        json!({ "deduce": head("d/p", "a", "z", Some("entity:")), "when": [rel("d/p", "a", var("y")), rel("g/size", "y", var("n")), rel("g/num", "z", var("n")), rel("g/kind", "z", json!("open"))] }),
        json!({ "deduce": head("d/v", "a", "n", number), "when": [rel("d/p", "a", var("y")), rel("g/size", "y", var("n")), rel("g/num", "z", var("n")), rel("g/kind", "z", json!("open"))] }),
        json!({ "deduce": head("d/p", "a", "z", Some("entity:")), "when": [rel("d/v", "a", var("n")), rel("g/num", "z", var("n")), rel("g/kind", "z", json!("shut"))] }),
    ];
    let (session, peer) = test_session_with_peer().await;
    let repo = peer.space(unique_name("num")).open().perform(&session).await?;
    let branch = repo.branch("main").open().perform(&session).await?;
    let mut changes = Changes::new();
    for rule in &rules { serde_json::from_value::<DeduceDescriptor>(rule.clone())?.compile()?.assert(&mut changes); }
    let stored = |n: usize, how: usize| match how % 3 { 0 => Value::UnsignedInt(n as u128), 1 => Value::SignedInt(n as i128), _ => Value::Float(n as f64) };
    for one in 0..200usize {
        changes.associate("g/kind".parse()?, thing(one).parse()?, Value::String(if one % 3 == 0 { "shut" } else { "open" }.into()), Cardinality::Many);
        changes.associate("g/num".parse()?, thing(one).parse()?, stored(one % 60, one / 60), Cardinality::Many);
        changes.associate("g/size".parse()?, thing(one).parse()?, stored((one * 7 + 1) % 60, one % 3), Cardinality::Many);
        if one < 3 { changes.associate("g/up".parse()?, thing(one).parse()?, Value::Entity(thing(one + 9).parse()?), Cardinality::Many); }
    }
    branch.transaction().integrate(changes).commit().publish().perform(&session).await?;
    for the in ["d/v", "d/p"] { let mut before: Option<Vec<String>> = None; for how in ["off", "far", "on"] {
        ZB_OFF.store(how == "off", Ordering::SeqCst); ZB_FAR.store(how == "far", Ordering::SeqCst); let nears = ZB_NEARS.load(Ordering::SeqCst);
        let mut v = json!({ "the": the, "cardinality": "many" }); if the == "d/p" { v["as"] = json!("entity:"); } else if let Some(kind) = number { v["as"] = json!(kind); }
        let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("v".into(), Term::var("v"));
        let query = ConceptQuery { predicate: serde_json::from_value(json!({ "with": { "v": v } }))?, terms };
        let mut rows: Vec<String> = branch.query().select(query).perform(&session).try_vec().await?.iter().map(|row| format!("{} {:?}", row.entity(), row.source().value_of("v"))).collect(); rows.sort();
        println!("ZN {the} {how} near={} rows={} {}", ZB_NEARS.load(Ordering::SeqCst) - nears, rows.len(), match &before { Some(before) if *before != rows => { let gone: Vec<_> = before.iter().filter(|it| !rows.contains(it)).take(3).collect(); let new: Vec<_> = rows.iter().filter(|it| !before.contains(it)).take(3).collect(); format!("DIFFERS: not {gone:?}, but {new:?}") } _ => format!("{:?}", rows.iter().take(4).collect::<Vec<_>>()) });
        if before.is_none() { before = Some(rows); }
    } }
    Ok(())
}

/// A fact said and taken back in one commit, by layer and by how it is written.
#[tokio::test]
async fn zz_taken() -> Result<()> {
    use dialog_repository::{LayerDeclaration, LayerType};
    for (order, held) in [("+-", false), ("-+", false), ("+-", true), ("-+", true)] { for (way, layer) in [("plain", "memory:"), ("at", "memory:"), ("at", "memory:one"), ("two", "memory:one"), ("other", "memory:one")] {
        let (session, peer) = test_session_with_peer().await;
        let repo = peer.space(unique_name("lay")).open().perform(&session).await?;
        let mut branch = repo.branch("main").open().perform(&session).await?;
        let layer: dialog_corpus::Entity = layer.parse()?;
        branch.transaction().assert(LayerDeclaration::new("memory:one".parse()?, LayerType::Branch)).commit().publish().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        let one = |add: bool, extra: bool| -> Result<Changes> { let mut changes = Changes::new(); let (the, of, is) = ("g/up".parse()?, "t:0".parse()?, Value::Entity("t:2".parse()?));
            if add { changes.associate(the, of, is, Cardinality::Many) } else { changes.dissociate(the, of, is) } if extra { changes.associate("g/up".parse()?, "t:9".parse()?, Value::Entity("t:8".parse()?), Cardinality::Many); } Ok(changes) };
        if held { stack.transaction().assert(one(true, false)?.at(layer.clone())).commit().publish().perform(&session).await?; }
        let mut both = Changes::new();
        for sign in order.chars() { let (the, of, is) = ("g/up".parse()?, "t:0".parse()?, Value::Entity("t:2".parse()?)); if sign == '+' { both.associate(the, of, is, Cardinality::Many) } else { both.dissociate(the, of, is) } }
        let written = stack.transaction();
        let written = match way {
            "plain" => written.assert(both),
            "at" => written.assert(both.at(layer.clone())),
            "two" => { let mut written = written; for sign in order.chars() { written = written.assert(one(sign == '+', false)?.at(layer.clone())); } written }
            _ => written.assert(both.at(layer.clone())).assert(one(true, true)?.at("memory:".parse::<dialog_corpus::Entity>()?)),
        };
        written.commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;
        let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("v".into(), Term::var("v"));
        let query = ConceptQuery { predicate: serde_json::from_value(json!({ "with": { "v": { "the": "g/up", "as": "entity:", "cardinality": "many" } } }))?, terms };
        let rows = stack.query().select(query).perform(&session).try_vec().await?.len();
        println!("ZQ {order} held before {held} {way} {layer}: {rows} rows");
    } }
    Ok(())
}

/// As above, of a fact that a rule concludes too.
#[tokio::test]
async fn zz_taken_rule() -> Result<()> {
    use dialog_repository::{LayerDeclaration, LayerType};
    let gone = |changes: &mut Changes, the: &str| -> Result<()> { changes.dissociate(the.parse()?, "t:0".parse()?, if the == "g/kind" { Value::String("open".into()) } else { Value::Entity("t:2".parse()?) }); Ok(()) };
    let said = |changes: &mut Changes, the: &str| -> Result<()> { changes.associate(the.parse()?, "t:0".parse()?, if the == "g/kind" { Value::String("open".into()) } else { Value::Entity("t:2".parse()?) }, Cardinality::Many); Ok(()) };
    for of_rule in ["memory:", "memory:one", "memory:two"] { for fact in ["memory:", "memory:one"] { for ends in ["same", "later", "never said"] { for order in ["+-", "-"] {
        if ends == "never said" && order == "-" { continue }
        let (session, peer) = test_session_with_peer().await;
        let repo = peer.space(unique_name("lay")).open().perform(&session).await?;
        let mut branch = repo.branch("main").open().perform(&session).await?;
        let mut rules = Changes::new();
        serde_json::from_value::<DeduceDescriptor>(rule("d/p", vec![rel("g/up", "a", var("z")), rel("g/kind", "a", json!("open"))]))?.compile()?.assert(&mut rules);
        branch.transaction().assert(LayerDeclaration::new("memory:one".parse()?, LayerType::Branch)).assert(LayerDeclaration::new("memory:two".parse()?, LayerType::Branch)).integrate(rules).commit().publish().perform(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        let (mut link, mut kind) = (Changes::new(), Changes::new()); said(&mut link, "g/up")?; if ends != "never said" { said(&mut kind, "g/kind")?; }
        stack.transaction().assert(link.at("memory:".parse::<dialog_corpus::Entity>()?)).assert(kind.at(of_rule.parse::<dialog_corpus::Entity>()?)).commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;
        let (mut both, mut end) = (Changes::new(), Changes::new());
        for sign in order.chars() { if sign == '+' { said(&mut both, "d/p")? } else { gone(&mut both, "d/p")? } }
        gone(&mut end, "g/kind")?;
        let mut written = stack.transaction().assert(both.at(fact.parse::<dialog_corpus::Entity>()?));
        if ends == "same" { written = written.assert(end.clone().at(of_rule.parse::<dialog_corpus::Entity>()?)); }
        written.commit().publish().perform(&session).await?; branch.refresh(&session).await?;
        if ends == "later" { stack.transaction().assert(end.at(of_rule.parse::<dialog_corpus::Entity>()?)).commit().publish().perform(&session).await?; branch.refresh(&session).await?; }
        let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("v".into(), Term::var("v"));
        let query = ConceptQuery { predicate: serde_json::from_value(json!({ "with": { "v": { "the": "d/p", "as": "entity:", "cardinality": "many" } } }))?, terms };
        let rows = stack.query().select(query).perform(&session).try_vec().await?.len();
        println!("ZQ rule's support in {of_rule}, taken {ends}; fact {order} in {fact}: {rows} rows{}", if rows > 0 { " <- LEFT" } else { "" });
    } } } }
    Ok(())
}

/// A fact a rule concludes, said and taken back, by layer.
#[tokio::test]
async fn zz_taken_layers() -> Result<()> {
    use dialog_peer::helpers::test_repo; use dialog_repository::{LayerDeclaration, LayerType};
    let up = || -> Result<Value> { Ok(Value::Entity("t:2".parse()?)) };
    for fact in ["memory:", "memory:one", "session:"] { for order in ["+-", "-", "+ then -"] { for ruled in [true, false] {
        let (session, peer) = test_session_with_peer().await;
        let repo = test_repo(&session, &peer).await;
        let mut branch = repo.branch("main").open().perform(&session).await?;
        let mut first = Changes::new();
        if ruled { serde_json::from_value::<DeduceDescriptor>(rule("d/p", vec![rel("g/up", "a", var("z")), rel("g/kind", "a", json!("open"))]))?.compile()?.assert(&mut first); }
        LayerDeclaration::new("memory:one".parse()?, LayerType::Branch).assert(&mut first);
        first.associate("g/up".parse()?, "t:0".parse()?, up()?, Cardinality::Many);
        first.associate("g/kind".parse()?, "t:0".parse()?, Value::String("open".into()), Cardinality::Many);
        branch.transaction().assert(first).commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;
        let stack = branch.stack().perform(&session).await?;
        let layer: dialog_corpus::Entity = fact.parse()?;
        let steps: Vec<&str> = if order == "+ then -" { vec!["+", "-"] } else { vec![order] };
        for step in steps {
            let mut both = Changes::new();
            for sign in step.chars() { let (the, of) = ("d/p".parse()?, "t:0".parse()?); if sign == '+' { both.associate(the, of, up()?, Cardinality::Many) } else { both.dissociate(the, of, up()?) } }
            stack.transaction().assert(both.at(layer.clone())).commit().publish().perform(&session).await?;
            branch.refresh(&session).await?;
        }
        let rows = || async { let mut terms = Parameters::new(); terms.insert("this".into(), Term::var("this")); terms.insert("v".into(), Term::var("v"));
            let query = ConceptQuery { predicate: serde_json::from_value(json!({ "with": { "v": { "the": "d/p", "as": "entity:", "cardinality": "many" } } }))?, terms };
            Ok::<_, anyhow::Error>(stack.query().select(query).perform(&session).try_vec().await?.len()) };
        let while_ruled = rows().await?;
        let mut end = Changes::new(); end.dissociate("g/kind".parse()?, "t:0".parse()?, Value::String("open".into()));
        stack.transaction().assert(end.at("memory:".parse::<dialog_corpus::Entity>()?)).commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;
        let after = rows().await?;
        println!("ZQ rule {ruled}; {order} in {fact}: {while_ruled} rows, {after} once the rule's support is gone{}", if after > 0 { " <- LEFT" } else { "" });
    } } }
    Ok(())
}
