use crate::helpers::{arrive, test_repo};
    use crate::{Branch, Repository};
    use anyhow::Result;
    use dialog_corpus::{Changes, Entity, Statement as _};
    use dialog_peer::helpers::test_session_with_peer;
    use dialog_peer::{Peer, PeerSpace, Session};
    use dialog_query::query::Output as _;
    use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor};
    use dialog_query::types::Any;
    use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, the};
    use serde_json::{Value as Json, json};
    
    pub struct Rng(u64);
    impl Rng {
        pub fn new(seed: u64) -> Self { Rng(seed) }
        pub fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        pub fn below(&mut self, n: usize) -> usize {
            ((self.next() >> 11) % n as u64) as usize
        }
        pub fn pick<'a, T>(&mut self, of: &'a [T]) -> &'a T {
            &of[self.below(of.len())]
        }
    }
    
    pub fn var(name: &str) -> Json {
        json!({ "?": { "name": name } })
    }
    
    pub fn fld(the: &str, as_: &str) -> Json {
        if as_.is_empty() { json!({ "the": the }) } else { json!({ "the": the, "as": as_ }) }
    }
    
    pub fn compile(json: Json) -> Result<DeductiveRule> {
        if json["deduce"].is_array() {
            let d: DeduceDescriptor = serde_json::from_value(json)?;
            return Ok(d.compile()?);
        }
        let d: DeductiveRuleDescriptor = serde_json::from_value(json)?;
        Ok(d.compile()?)
    }
    
    pub async fn seeded<S: PeerSpace>(repo: &Repository, op: &Peer<S, Session>, name: &str) -> Result<Branch> {
        let alice: Entity = "id:alice".parse()?;
        let bob: Entity = "id:bob".parse()?;
        let branch = repo.branch(name).open().perform(op).await?;
        branch.transaction()
            .assert(the!("x/n").of(alice.clone()).is(1i64))
            .assert(the!("x/s").of(alice.clone()).is("one".to_string()))
            .assert(the!("x/f").of(alice.clone()).is(2.5f64))
            .assert(the!("x/n").of(bob.clone()).is(7i64))
            .assert(the!("x/friend").of(alice.clone()).is(bob.clone()))
            .assert(the!("x/friend").of(bob.clone()).is(alice.clone()))
            .assert(the!("x/w").of(bob.clone()).is("w".to_string()))
            .commit().publish().perform(op).await?;
        Ok(branch)
    }
    
    pub async fn plant<S: PeerSpace>(b: &Branch, op: &Peer<S, Session>, rules: &[&DeductiveRule]) -> Result<()> {
        let mut c = Changes::new();
        for r in rules { (*r).clone().assert(&mut c); }
        arrive(b, op, c).await?;
        Ok(())
    }
    
    fn q(rel: &str, as_: &str) -> ConceptQuery {
        let mut f = fld(rel, as_); f["cardinality"] = json!("many");
        let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "value": f } })).unwrap();
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert("value".to_string(), Term::<Any>::var("value"));
        ConceptQuery { predicate, terms }
    }
    fn rows(rows: &[dialog_query::ConceptConclusion]) -> Vec<String> {
        let mut out: Vec<String> = rows.iter().map(|r| format!("{} {:?}", r.get::<Entity>("this").unwrap(), r.source().lookup(&Term::<Any>::var("value")).and_then(|b| b.content()))).collect();
        out.sort(); out
    }
    fn dict(as_: &str) -> Json {
        let mut e = json!({ "the": { "domain": "k.d", "keyed": "dictionary" }, "cardinality": "many" });
        if !as_.is_empty() { e["as"] = json!(as_); }
        e
    }
    
    /// One premise binding ?v from an entity's `from`.
    fn premise(rng: &mut Rng, var_name: &str) -> Json {
        let t = *rng.pick(&["", "integer:", "integer:", "text:"]);
        match rng.below(9) {
            0 => json!({ "assert": { "with": { "value": fld("k.d/c", t) } }, "where": { "this": var("this"), "value": var(var_name) } }),
            1 => json!({ "assert": { "the": { "symbol:": "k.d/c" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var(var_name) } }),
            2 => json!({ "assert": { "the": { "symbol:": "k.d/c" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var(var_name), "in": var("layer") } }),
            3 => json!({ "assert": { "with": { "entry": dict(t) } }, "where": { "this": var("this"), "entry": { "the": { "text:": "c" }, "is": var(var_name) } } }),
            4 => json!({ "assert": { "with": { "entry": dict(t) } }, "where": { "this": var("this"), "entry": { "the": var("kk"), "is": var(var_name) } } }),
            5 | 6 => json!({ "assert": { "with": { "value": fld("x/v", t) } }, "where": { "this": var("this"), "value": var(var_name) } }),
            7 => json!({ "assert": { "the": { "symbol:": "x/v" }, "cardinality": "many" }, "where": { "of": var("this"), "is": var(var_name) } }),
            _ => json!({ "assert": { "with": { "p": fld("k.d/c", t), "q": fld("x/v", *rng.pick(&["", "integer:"])) } }, "where": { "this": var("this"), "p": var(var_name), "q": var("q") } }),
        }
    }
    
    fn keyed_rule(rng: &mut Rng) -> Json {
        let t = *rng.pick(&["", "integer:", "integer:", "text:"]);
        let (base, bt) = *rng.pick(&[("x/n", "integer:"), ("x/n", "integer:"), ("x/s", "text:")]);
        let stored = json!({ "assert": { "with": { "value": fld(base, bt) } }, "where": { "this": var("this"), "value": var("v") } });
        let absent = rng.below(5) == 0;
        let (body, unless) = if rng.below(3) == 0 { (stored, None) }
            else if absent { let mut p = premise(rng, "z"); if let Some(w) = p["where"].as_object_mut() { w.remove("in"); } (stored, Some(p)) }
            else { (premise(rng, "v"), None) };
        let mut when = vec![body];
        let write = match rng.below(6) {
            0 | 1 => json!({ "attribute": fld("k.d/c", t), "of": var("this"), "is": var("v") }),
            2 => { json!({ "attribute": dict(t), "of": var("this"), "key": { "text:": "c" }, "is": var("v") }) }
            3 => { when.push(json!({ "assert": { "with": { "key": fld("x/k", "text:") } }, "where": { "this": var("this"), "key": var("k") } }));
                   json!({ "attribute": dict(t), "of": var("this"), "key": var("k"), "is": var("v") }) }
            _ => json!({ "attribute": fld("x/v", t), "of": var("this"), "is": var("v") }),
        };
        let mut r = json!({ "deduce": [write], "when": when });
        if rng.below(12) == 0 { r["deduce"][0]["fold"] = json!({ "apply": "count" }); r["deduce"][0]["attribute"] = fld("x/v", "natural:"); if let Some(o) = r["deduce"][0].as_object_mut() { o.remove("key"); } }
        if let Some(u) = unless { r["unless"] = json!([u]); }
        r
    }
    
    fn env(name: &str, default: u64) -> u64 { std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(default) }
    
    #[dialog_common::test]
    async fn subscription_against_select() -> Result<()> {
        let (op, peer) = test_session_with_peer().await;
        let from = env("P_FROM", 1);
        let mut bad = std::collections::BTreeSet::new();
        for seed in from..from + env("P_N", 300) {
            let repo = test_repo(&op, &peer).await;
            let mut rng = Rng::new(seed.wrapping_mul(0xE7037ED1A0B428DB) | 1);
            for _ in 0..5 { rng.next(); }
            let size = 2 + rng.below(3);
            let mut program: Vec<(Json, DeductiveRule)> = Vec::new();
            let mut tries = 0;
            while program.len() < size && tries < 100 {
                tries += 1;
                let j = keyed_rule(&mut rng);
                if let Ok(r) = compile(j.clone()) && program.iter().all(|(_, h)| h.this() != r.this()) { program.push((j, r)); }
            }
            for turn in 0..program.len() {
                let b = seeded(&repo, &op, &format!("p{turn}")).await?;
                b.transaction()
                    .assert(the!("x/k").of("id:alice".parse::<Entity>()?).is("c".to_string()))
                    .assert(the!("x/k").of("id:bob".parse::<Entity>()?).is("d".to_string()))
                    .commit().publish().perform(&op).await?;
                let mut subs = Vec::new();
                for (rel, t) in [("x/v", ""), ("k.d/c", ""), ("x/v", "integer:")] {
                    let mut s = b.subscribe(q(rel, t));
                    let _ = s.poll(&op).await;
                    subs.push((rel, t, s));
                }
                for step in 0..program.len() {
                    plant(&b, &op, &[&program[(step + turn) % program.len()].1]).await?;
                    for (rel, t, s) in &mut subs {
                        let polled = s.poll(&op).await.map(drop).map_err(|e| format!("{e:?}"));
                        let select = b.select(q(rel, t)).perform(&op).try_vec().await.map(|r| rows(&r)).map_err(|e| format!("{e:?}"));
                        let same = match (&polled, &select) { (Ok(()), Ok(select)) => rows(s.results()) == *select, _ => false };
                        if !same {
                            println!("DIFF seed {seed} turn {turn} step {step} {rel} {t}: polled {polled:?} holds {:?} select {select:?}", rows(s.results()));
                            if bad.insert(seed) { for (at, (j, _)) in program.iter().enumerate() { println!("  rule {at}: {j}"); } }
                        }
                    }
                }
            }
        }
        assert!(bad.is_empty(), "seeds {bad:?}");
        Ok(())
    }
    