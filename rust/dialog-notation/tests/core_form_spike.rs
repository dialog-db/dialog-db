//! A measuring spike for `design/macros/core-form-spike.md`: can the
//! canonical core form of a rule, as a plain value, be what names a rule,
//! for every construct the engine has.
//!
//! - `core_form_spike/write.rs` writes the engine's canonical rule, as
//!   its stored body holds it, as the core form's value.
//! - `core_form_spike/read.rs` reads that value back to a body the
//!   engine decodes.
//! - The corpus is every rule the test suites of `dialog-query`,
//!   `dialog-notation` and `dialog-repository` named while they ran,
//!   harvested by `dialog-query`'s `spike-corpus` feature into
//!   `tests/fixtures/core-form-corpus/`, and every rule the notation's
//!   fixtures compile to here.
//!
//! Run: `cargo test -p dialog-notation --test core_form_spike -- --nocapture --test-threads=1`
//!
//! Native only: the corpus is read from files, and bytes and identities
//! do not differ in the browser. No test here covers the browser: they
//! measure a design, not what the crates do.
//!
//! `core_form_spike/primitive.rs` holds the notation's own corpus: the
//! primitive forms its tests compiled to rules, harvested by the
//! notation's `spike-corpus` feature
//! (`DIALOG_PRIMITIVE_CORPUS=… cargo test -p dialog-notation --features
//! spike-corpus`), under which this file is empty, so that a harvest
//! does not record the forms these tests compile.
#![cfg(all(not(target_arch = "wasm32"), not(feature = "spike-corpus")))]

#[path = "core_form_spike/bundle.rs"]
mod bundle;
#[path = "core_form_spike/constructs.rs"]
mod constructs;
#[path = "core_form_spike/label.rs"]
mod label;
#[path = "core_form_spike/number.rs"]
mod number;
#[path = "core_form_spike/pairs.rs"]
mod pairs;
#[path = "core_form_spike/primitive.rs"]
mod primitive;
#[path = "core_form_spike/read.rs"]
mod read;
#[path = "core_form_spike/scan.rs"]
mod scan;
#[path = "core_form_spike/value.rs"]
mod value;
#[path = "core_form_spike/version.rs"]
mod version;
#[path = "core_form_spike/write.rs"]
mod write;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Result, anyhow, bail};
use base58::ToBase58;
use dialog_corpus::Value;
use dialog_notation::{Analyzer, Step, check};
use dialog_query::{DeductiveRule, InductiveRule};
use ipld_core::ipld::Ipld;

use read::Reader;
use value::{Layout, bytes, shown, weight};
use write::Writer;

/// The entities of the corpus the engine gives several bodies: 3 for a
/// number written as two kinds, 1 for a conformed concept's layer.
const SEVERAL_BODIES: usize = 4;

/// The bodies read back as another rule that are the same value as the
/// body encoded, once both are named from their values alone.
const RENUMBERED: usize = 1323;

/// Rules, bytes of their stored bodies, bytes of their values with a
/// list and a tuple as two kinds, the same as modelled here, and bytes
/// under the design's mark of a call.
const BYTES: (usize, usize, usize, usize, usize) = (24896, 9056111, 6638223, 6682112, 7622961);

/// One rule of the corpus: what kind it is, the entity the engine names
/// it by today, and its stored body.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Stored {
    kind: String,
    entity: String,
    body: Vec<u8>,
}

fn unhex(hex: &str) -> Result<Vec<u8>> {
    (0..hex.len())
        .step_by(2)
        .map(|at| Ok(u8::from_str_radix(&hex[at..at + 2], 16)?))
        .collect()
}

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// The harvested rules, each once.
fn harvested() -> Result<BTreeSet<Stored>> {
    let mut rules = BTreeSet::new();
    let directory = fixtures().join("core-form-corpus");
    for entry in fs::read_dir(&directory)? {
        let path = entry?.path();
        for line in fs::read_to_string(&path)?.lines() {
            let mut parts = line.split(' ');
            let (Some(kind), Some(entity), Some(body)) = (parts.next(), parts.next(), parts.next())
            else {
                bail!("{}: a line that is no rule", path.display());
            };
            // A later harvest marks the kind with where the rule was
            // recorded, `deduce@this@compiled`: see `traced`.
            let kind = kind.split('@').next().unwrap_or(kind);
            rules.insert(Stored {
                kind: kind.to_string(),
                entity: entity.to_string(),
                body: unhex(body)?,
            });
        }
    }
    Ok(rules)
}

/// Where the engine was when each rule was recorded, for the library
/// tests of `dialog-query` and `dialog-repository` and nine of the
/// notation's test files (`chat`, `concept_layer`, `default_layer`,
/// `determined`, `election`, `gaps`, `keyed_chain_probes`, `levels`,
/// `shared_reads`), from a harvest that marks it: the entity, and each
/// `site@spelled` it was recorded at. `from_analysis` is where a rule is
/// built; `this` and `encode` are the engine asking for its entity or
/// its body. `deferred` is a rule the engine wrote for itself, which
/// holds no canonical spelling until asked.
fn traced() -> Result<BTreeMap<String, BTreeSet<String>>> {
    let mut traced = BTreeMap::new();
    for line in fs::read_to_string(fixtures().join("core-form-traced.txt"))?.lines() {
        let Some((entity, sites)) = line.split_once(' ') else {
            bail!("a line that is no trace");
        };
        traced.insert(
            entity.to_string(),
            sites.split(',').map(str::to_string).collect(),
        );
    }
    Ok(traced)
}

/// The rules the notation's fixtures compile to.
fn compiled() -> Result<BTreeSet<Stored>> {
    let mut rules = BTreeSet::new();
    for entry in fs::read_dir(fixtures())? {
        let path = entry?.path();
        if path.extension().is_none_or(|extension| extension != "clj") {
            continue;
        }
        let text = fs::read_to_string(&path)?;
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&mut analyzer, &text);
        for step in checked.steps() {
            match step {
                Step::Deduce(rule) => rules.insert(Stored {
                    kind: "deduce".into(),
                    entity: rule.this().to_string(),
                    body: rule.encode(),
                }),
                Step::Induce(rule) => rules.insert(Stored {
                    kind: "induce".into(),
                    entity: rule.this().to_string(),
                    body: rule.encode(),
                }),
                _ => false,
            };
        }
    }
    Ok(rules)
}

/// The rules built for the constructs the rest of the corpus does not
/// hold, as the engine encodes them, each with the construct it is for.
fn built() -> Result<Vec<(String, Stored)>> {
    let mut rules = Vec::new();
    let mut refused = Vec::new();
    for (construct, body) in constructs::built()? {
        match named("deduce", &body) {
            Ok((entity, body)) => rules.push((
                construct,
                Stored {
                    kind: "deduce".into(),
                    entity,
                    body,
                },
            )),
            Err(error) => refused.push(format!("`{construct}`: {error:#}")),
        }
    }
    if !refused.is_empty() {
        bail!(
            "rules built that the engine refuses:\n{}",
            refused.join("\n")
        );
    }
    Ok(rules)
}

/// A harvested rule as the engine reads its body back: the entity it
/// names the body by and the body it encodes it as. They are the
/// harvested ones for most rules. For some the engine reads its own
/// body as another rule (see
/// `bodies_the_engine_reads_back_as_another_rule`); what it reads is
/// then the rule the corpus holds, since the writer starts from the
/// engine's canonical rule. A body the engine does not read at all is
/// kept as harvested and reported by the round trip as unread.
fn settled(rule: Stored) -> Stored {
    match named(&rule.kind, &rule.body) {
        Ok((entity, body)) => Stored {
            kind: rule.kind,
            entity,
            body,
        },
        Err(_) => rule,
    }
}

fn corpus() -> Result<Vec<Stored>> {
    let mut rules: BTreeSet<Stored> = harvested()?.into_iter().map(settled).collect();
    rules.extend(compiled()?);
    rules.extend(built()?.into_iter().map(|(_, rule)| rule));
    Ok(rules.into_iter().collect())
}

/// What a body asserts by name in its premises: constraints, formulas
/// and resolvers.
fn asserted(body: &[u8]) -> BTreeSet<String> {
    fn walk(ipld: &Ipld, into: &mut BTreeSet<String>) {
        match ipld {
            Ipld::Map(held) => {
                if let Some(Ipld::String(name)) = held.get("assert") {
                    into.insert(name.clone());
                }
                held.values().for_each(|held| walk(held, into));
            }
            Ipld::List(held) => held.iter().for_each(|held| walk(held, into)),
            _ => {}
        }
    }
    let mut names = BTreeSet::new();
    if let Ok(ipld) = serde_ipld_dagcbor::from_slice::<Ipld>(body) {
        walk(&ipld, &mut names);
    }
    names
}

/// The entity the engine names the rule a body holds by, and the body
/// it encodes that rule as.
fn named(kind: &str, body: &[u8]) -> Result<(String, Vec<u8>)> {
    Ok(match kind {
        "deduce" => {
            let rule = DeductiveRule::decode(body).map_err(|error| anyhow!("{error}"))?;
            (rule.this().to_string(), rule.encode())
        }
        "induce" => {
            let rule = InductiveRule::decode(body).map_err(|error| anyhow!("{error}"))?;
            (rule.this().to_string(), rule.encode())
        }
        other => bail!("a rule of kind `{other}`"),
    })
}

/// The entity a rule would have were it named by its core form: `rule:`
/// and the merkle reference of the value.
fn entity_of(value: &Value) -> String {
    format!("rule:{}", value.reference().as_bytes().to_base58())
}

fn json(body: &[u8]) -> String {
    serde_ipld_dagcbor::from_slice::<Ipld>(body)
        .ok()
        .and_then(|ipld| serde_json::to_string(&ipld).ok())
        .unwrap_or_default()
}

/// The start of a message, for a table of what failed and how often.
fn cut(message: &str) -> String {
    message.chars().take(160).collect()
}

/// What became of one rule of the corpus.
enum Outcome {
    /// Written, read back, and the engine names the rule read as it
    /// named the rule written: the value's entity, the value, and
    /// whether the rule read encodes as the body written.
    Kept(String, Value, bool),
    /// The engine does not read the harvested body back to its entity:
    /// no fault of the core form.
    Unread(String),
    /// The writer has no spelling for something the body holds.
    Unwritten(String),
    /// The value did not read back to the same rule.
    Lost(String),
}

fn outcome(rule: &Stored, layout: Layout) -> Outcome {
    match named(&rule.kind, &rule.body) {
        Ok((entity, body)) if entity == rule.entity && body == rule.body => {}
        Ok((entity, _)) if entity != rule.entity => {
            return Outcome::Unread(format!("decoded, it is {entity}"));
        }
        Ok(_) => return Outcome::Unread("decoded, it encodes as another body".into()),
        Err(error) => return Outcome::Unread(cut(&format!("{error:#}"))),
    }
    let value = match (Writer { layout }).rule(&rule.body) {
        Ok(value) => value,
        Err(error) => return Outcome::Unwritten(cut(&format!("{error:#}"))),
    };
    let read = match Reader::new(layout).rule(&value) {
        Ok(read) => read,
        Err(error) => return Outcome::Lost(cut(&format!("unread: {error:#}"))),
    };
    if read.kind != rule.kind {
        return Outcome::Lost(format!("read as `{}`", read.kind));
    }
    match named(&read.kind, &read.body) {
        // Where the body that comes back is another body of the entity,
        // it is the same value: nothing the value holds was lost where
        // today's entity would not show it.
        Ok((entity, body)) if entity == rule.entity => {
            if body != rule.body && (Writer { layout }).rule(&body).ok().as_ref() != Some(&value) {
                return Outcome::Lost(format!("another value: {}", cut(&shown(&value))));
            }
            Outcome::Kept(entity_of(&value), value, body == rule.body)
        }
        Ok(_) => Outcome::Lost(format!("another rule: {}", cut(&shown(&value)))),
        Err(error) => Outcome::Lost(cut(&format!("undecoded: {error:#}"))),
    }
}

/// Every rule of the corpus is written as a value and read back to the
/// rule it was: the engine gives the rule read the entity and the body
/// of the rule written. Under both layouts of a call.
#[test]
fn every_rule_round_trips() -> Result<()> {
    let corpus = corpus()?;
    for layout in [Layout::Proposed, Layout::TwoKinds] {
        let mut kept = 0;
        let mut other_body = 0;
        let mut failed: BTreeMap<String, (usize, String)> = BTreeMap::new();
        for rule in &corpus {
            let (label, example) = match outcome(rule, layout) {
                Outcome::Kept(_, _, true) => {
                    kept += 1;
                    continue;
                }
                Outcome::Kept(_, value, false) => {
                    kept += 1;
                    other_body += 1;
                    if std::env::var("SPIKE_FULL").is_ok() {
                        println!(
                            "SPIKE   another body: {}\nSPIKE     {}",
                            json(&rule.body),
                            shown(&value)
                        );
                    }
                    continue;
                }
                Outcome::Unread(why) => (format!("UNREAD {why}"), json(&rule.body)),
                Outcome::Unwritten(why) => (format!("UNWRITTEN {why}"), json(&rule.body)),
                Outcome::Lost(why) => (format!("LOST {why}"), json(&rule.body)),
            };
            let entry = failed.entry(label).or_insert((0, example));
            entry.0 += 1;
        }
        println!(
            "SPIKE {layout:?}: {kept} of {} rules round trip to the entity they had, \
             {other_body} of them to another body of it",
            corpus.len()
        );
        for (label, (count, example)) in &failed {
            println!("SPIKE   {count} x {label}\nSPIKE     e.g. {}", cut(example));
            if std::env::var("SPIKE_FULL").is_ok() {
                println!("SPIKE     full {example}");
            }
        }
        assert!(
            failed.keys().all(|label| label.starts_with("UNREAD")),
            "{layout:?}: rules with no spelling, or not read back"
        );
    }
    Ok(())
}

/// Whether bodies differ only in the layer a concept reads in, where a
/// field `conforms` to that concept. Today's reference leaves that
/// layer out (a concept enters a rule by its own reference, which holds
/// no layer), so such rules are one entity today and as many values as
/// there are layers.
fn differ_in_a_conformed_layer(bodies: &BTreeSet<Vec<u8>>) -> bool {
    let blanked: BTreeSet<String> = bodies
        .iter()
        .map(|body| {
            let text = json(body);
            let mut out = String::new();
            let mut rest = text.as_str();
            let mark = r#""in":{"entity:":""#;
            while let Some(at) = rest.find(mark) {
                out.push_str(&rest[..at + mark.len()]);
                rest = &rest[at + mark.len()..];
                rest = &rest[rest.find('"').unwrap_or(0)..];
            }
            out.push_str(rest);
            out
        })
        .collect();
    blanked.len() == 1
        && bodies
            .iter()
            .all(|body| json(body).contains(r#""conforms""#))
}

/// Two rules have one entity by their core form exactly when the engine
/// names them one rule today, with one exception the corpus holds: the
/// rules [`differ_in_a_conformed_layer`] tells of, which are several
/// values and one entity today.
#[test]
fn one_value_exactly_where_one_rule() -> Result<()> {
    let corpus = corpus()?;
    for layout in [Layout::Proposed, Layout::TwoKinds] {
        let mut by_today: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut by_value: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut bodies: BTreeMap<String, BTreeSet<Vec<u8>>> = BTreeMap::new();
        let mut rules = 0;
        for rule in &corpus {
            let Outcome::Kept(entity, _, _) = outcome(rule, layout) else {
                continue;
            };
            rules += 1;
            bodies
                .entry(rule.entity.clone())
                .or_default()
                .insert(rule.body.clone());
            by_today
                .entry(rule.entity.clone())
                .or_default()
                .insert(entity.clone());
            by_value
                .entry(entity)
                .or_default()
                .insert(rule.entity.clone());
        }
        let split: Vec<_> = by_today
            .iter()
            .filter(|(_, values)| values.len() > 1)
            .collect();
        let merged: Vec<_> = by_value
            .iter()
            .filter(|(_, today)| today.len() > 1)
            .collect();
        println!(
            "SPIKE {layout:?}: {rules} bodies, {} entities today, {} by the value; \
             {} of today's are several values, {} values are several of today's",
            by_today.len(),
            by_value.len(),
            split.len(),
            merged.len()
        );
        for (entity, values) in &split {
            println!("SPIKE   one rule today, {} values: {entity}", values.len());
        }
        for (entity, today) in &merged {
            println!(
                "SPIKE   one value, {} rules today: {entity} {today:?}",
                today.len()
            );
        }
        assert!(merged.is_empty(), "two rules of one value");
        let several = bodies.values().filter(|bodies| bodies.len() > 1).count();
        println!(
            "SPIKE   {several} of today's entities have several bodies; {} of them several values",
            split.len()
        );
        assert_eq!((several, split.len()), (SEVERAL_BODIES, 1), "{layout:?}");
        for (entity, values) in &split {
            assert_eq!(values.len(), 5, "{entity}");
            assert!(differ_in_a_conformed_layer(&bodies[*entity]), "{entity}");
        }
    }
    Ok(())
}

/// The bytes of the value beside the stored body, and the time to write
/// and to read beside the engine's own encode and decode.
#[test]
fn bytes_and_times() -> Result<()> {
    let corpus = corpus()?;
    let mut kept = Vec::new();
    for rule in &corpus {
        if let Outcome::Kept(_, value, _) = outcome(rule, Layout::Proposed) {
            kept.push((rule, value));
        }
    }
    let mut stored = 0;
    let mut proposed = 0;
    let mut kinds = 0;
    let mut modelled = 0;
    let mut decided = Vec::new();
    for (rule, value) in &kept {
        stored += rule.body.len();
        proposed += bytes(value).len();
        let value = (Writer {
            layout: Layout::TwoKinds,
        })
        .rule(&rule.body)?;
        kinds += weight(Layout::TwoKinds, &value)?;
        modelled += bytes(&value).len();
        decided.push(value);
    }
    println!(
        "SPIKE bytes over {} rules: stored bodies {stored}; a list and a tuple as two kinds \
         {kinds} ({}%), {modelled} as modelled here with a tuple's stand-in; the design's mark \
         of a call {proposed} ({}%)",
        kept.len(),
        kinds * 100 / stored.max(1),
        proposed * 100 / stored.max(1),
    );
    assert_eq!((kept.len(), stored, kinds, modelled, proposed), BYTES);
    let rounds = 5;
    let time = |work: &dyn Fn() -> Result<()>| -> Result<u128> {
        let mut best = u128::MAX;
        for _ in 0..rounds {
            let started = Instant::now();
            work()?;
            best = best.min(started.elapsed().as_micros());
        }
        Ok(best)
    };
    let decoded: Vec<_> = kept
        .iter()
        .zip(&decided)
        .filter(|((rule, _), _)| rule.kind == "deduce")
        .map(|((rule, _), value)| {
            Ok((
                DeductiveRule::decode(&rule.body).map_err(|e| anyhow!(e))?,
                rule,
                value,
            ))
        })
        .collect::<Result<_>>()?;
    let count = decoded.len().max(1) as u128;
    let decode = time(&|| {
        for (_, rule, _) in &decoded {
            DeductiveRule::decode(&rule.body).map_err(|e| anyhow!(e))?;
        }
        Ok(())
    })?;
    let encode = time(&|| {
        for (rule, _, _) in &decoded {
            std::hint::black_box(rule.encode());
        }
        Ok(())
    })?;
    let write = time(&|| {
        for (_, rule, _) in &decoded {
            std::hint::black_box(
                (Writer {
                    layout: Layout::TwoKinds,
                })
                .rule(&rule.body)?,
            );
        }
        Ok(())
    })?;
    let value_bytes: Vec<Vec<u8>> = decoded.iter().map(|(_, _, value)| bytes(value)).collect();
    let read = time(&|| {
        for bytes in &value_bytes {
            let value = Value::from(
                dialog_corpus::Composite::from_bytes(bytes).map_err(|e| anyhow!("{e}"))?,
            );
            std::hint::black_box(Reader::new(Layout::TwoKinds).rule(&value)?);
        }
        Ok(())
    })?;
    let read_and_decode = time(&|| {
        for bytes in &value_bytes {
            let value = Value::from(
                dialog_corpus::Composite::from_bytes(bytes).map_err(|e| anyhow!("{e}"))?,
            );
            let read = Reader::new(Layout::TwoKinds).rule(&value)?;
            DeductiveRule::decode(&read.body).map_err(|e| anyhow!(e))?;
        }
        Ok(())
    })?;
    let hash = time(&|| {
        for (_, _, value) in &decoded {
            std::hint::black_box(value.reference());
        }
        Ok(())
    })?;
    // Today's `this()`, asked of a rule that was not asked before: the
    // rules are decoded afresh for each pass, outside the clock.
    let mut today = u128::MAX;
    for _ in 0..rounds {
        let fresh: Vec<DeductiveRule> = decoded
            .iter()
            .map(|(_, rule, _)| DeductiveRule::decode(&rule.body).map_err(|e| anyhow!(e)))
            .collect::<Result<_>>()?;
        let started = Instant::now();
        for rule in &fresh {
            std::hint::black_box(rule.this());
        }
        today = today.min(started.elapsed().as_micros());
    }
    println!(
        "SPIKE times over {} deductive rules, a rule, in microseconds (best of {rounds}): \
         engine decode {}, engine encode {}, write body to value {}, \
         read value to body {}, read value to rule {}, hash the value {}, today's this() {}",
        decoded.len(),
        decode / count,
        encode / count,
        write / count,
        read / count,
        read_and_decode / count,
        hash / count,
        today / count,
    );
    Ok(())
}

/// Every formula, resolver and constraint a rule can hold is in a rule
/// of the corpus that round trips, under both layouts.
#[test]
fn every_named_construct_is_in_a_rule_that_round_trips() -> Result<()> {
    let corpus = corpus()?;
    let mut wanted: BTreeSet<String> = constructs::formulas().into_iter().collect();
    assert_eq!(wanted.len(), 37, "the formulas a rule can hold");
    wanted.extend(constructs::CONSTRAINTS.map(String::from));
    wanted.extend(constructs::RESOLVERS.map(String::from));
    for layout in [Layout::Proposed, Layout::TwoKinds] {
        let mut found = BTreeSet::new();
        for rule in &corpus {
            if let Outcome::Kept(..) = outcome(rule, layout) {
                found.extend(asserted(&rule.body));
            }
        }
        let missing: Vec<_> = wanted.difference(&found).collect();
        let more: Vec<_> = found.difference(&wanted).collect();
        println!(
            "SPIKE {layout:?}: {} of {} named constructs round trip; missing {missing:?}; \
             others found {more:?}",
            wanted.intersection(&found).count(),
            wanted.len()
        );
        assert!(missing.is_empty(), "{layout:?}: {missing:?}");
        assert!(
            more.is_empty(),
            "{layout:?}: a name not in the lists: {more:?}"
        );
    }
    // Each built rule holds the construct it was built for, after the
    // engine's own canonical encoding.
    for (construct, rule) in built()? {
        assert!(asserted(&rule.body).contains(&construct), "{construct}");
    }
    Ok(())
}

/// A body as JSON with its premises in the order of their own text:
/// the value holds them as a set, and the order a body lists them in is
/// the engine's to give when it encodes.
fn unordered(body: &[u8]) -> Result<String> {
    let mut ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    if let Ipld::Map(held) = &mut ipld
        && let Some(Ipld::Map(rule)) = held.get_mut("rule")
    {
        for key in ["when", "unless"] {
            if let Some(Ipld::List(premises)) = rule.get_mut(key) {
                premises.sort_by_cached_key(|premise| {
                    serde_json::to_string(premise).unwrap_or_default()
                });
            }
        }
    }
    Ok(serde_json::to_string(&ipld)?)
}

/// A folding rule (a concept as its head and a `reduce`) is a body
/// `encode` gives and `DeductiveRule::decode` refuses, so the engine
/// cannot say whether the value read back is the same rule. The body
/// can: written and read, it is the same bytes.
#[test]
fn a_folding_rule_round_trips_to_its_body() -> Result<()> {
    let mut folding = 0;
    for rule in harvested()? {
        let Ok(Ipld::Map(body)) = serde_ipld_dagcbor::from_slice::<Ipld>(&rule.body) else {
            bail!("a body that is no map");
        };
        let Some(Ipld::Map(held)) = body.get("rule") else {
            bail!("a body with no rule");
        };
        if !held.contains_key("reduce") {
            continue;
        }
        folding += 1;
        assert!(
            named(&rule.kind, &rule.body).is_err() || rule.kind != "deduce",
            "the engine reads a folding rule back: check it with the others"
        );
        for layout in [Layout::Proposed, Layout::TwoKinds] {
            let value = Writer { layout }.rule(&rule.body)?;
            let read = Reader::new(layout).rule(&value)?;
            assert_eq!(
                unordered(&read.body)?,
                unordered(&rule.body)?,
                "{layout:?}: {}",
                shown(&value)
            );
        }
    }
    println!("SPIKE folding rules round trip to their bodies: {folding}");
    assert!(folding > 0);
    Ok(())
}

/// Whether naming needs the engine's body: the variables of each value
/// are named again from the value alone (the engine's search, given
/// atoms made of the value and spellings compared by the value's
/// bytes). Under any names the value comes out one value, and the
/// values so named part the corpus exactly as the engine does today.
#[test]
fn named_from_the_value_alone_the_corpus_parts_as_it_does_today() -> Result<()> {
    let corpus = corpus()?;
    for layout in [Layout::Proposed, Layout::TwoKinds] {
        let mut by_today: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut by_value: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let (mut rules, mut moved, mut refused) = (0, 0, 0);
        let mut unplaced: BTreeMap<String, usize> = BTreeMap::new();
        let started = Instant::now();
        for rule in &corpus {
            let Outcome::Kept(_, value, _) = outcome(rule, layout) else {
                continue;
            };
            let named = match label::canonical(layout, &value) {
                Ok(Some(named)) => named,
                Ok(None) => {
                    refused += 1;
                    continue;
                }
                Err(error) => {
                    *unplaced.entry(cut(&format!("{error:#}"))).or_default() += 1;
                    continue;
                }
            };
            rules += 1;
            if named != value {
                moved += 1;
            }
            for seed in 1..=3 {
                let other = label::scrambled(layout, &value, seed)?;
                assert_eq!(
                    label::canonical(layout, &other)?.as_ref(),
                    Some(&named),
                    "{layout:?}: other names, another value: {}",
                    shown(&value)
                );
            }
            let entity = entity_of(&named);
            by_today
                .entry(rule.entity.clone())
                .or_default()
                .insert(entity.clone());
            by_value
                .entry(entity)
                .or_default()
                .insert(rule.entity.clone());
        }
        let split = by_today.values().filter(|values| values.len() > 1).count();
        let merged = by_value.values().filter(|today| today.len() > 1).count();
        println!(
            "SPIKE {layout:?}: {rules} rules named from the value alone in {} ms (four namings each); \
             {moved} are numbered otherwise than the engine numbers them; {refused} refused for the \
             bound; {split} of today's are several values, {merged} values are several of today's; \
             not placed: {unplaced:?}",
            started.elapsed().as_millis()
        );
        // The one entity of several values is the one of
        // `one_value_exactly_where_one_rule`.
        assert_eq!((split, merged), (1, 0), "{layout:?}");
        assert_eq!(refused, 0, "{layout:?}");
        assert!(unplaced.is_empty(), "{layout:?}: {unplaced:?}");
    }
    Ok(())
}

/// What the harvest's own asking shows, which is not a fault in what
/// the engine stores. The hook records a rule where it is built and asks
/// it there for its entity and its body, whether or not the engine ever
/// does. Of the harvested rules some read back from that body as a rule
/// of another entity, and some do not read back. Every one of the first
/// kind that is traced ([`traced`]) is a rule the engine wrote for
/// itself (`deferred`) and never asked for an entity or a body: it was
/// recorded where it was built and nowhere else. Of the traced rules
/// that hold their spelling from their compiling one reads back as
/// another, recorded only where it was built too
/// ([`a_write_about_a_variable_compiles_to_the_entity_it_reads_back_as`]).
/// And every traced body that does not read back at all is of a rule
/// the engine built and never asked for an entity or a body: a rule
/// that folds, which `DeductiveRule::decode` refuses on purpose ("a
/// deductive rule an author writes admits no `reduce`"), and rules
/// rewritten for a layer.
///
/// So the corpus takes each rule as the engine reads its body back
/// ([`settled`]), which is the way a stored body is named, and read back
/// once every rule is stable. What is left is narrower: `this` and
/// `encode`, asked of a rule the engine wrote for itself, give an entity
/// its own body does not read back to, and the two bodies are one rule
/// with its variables numbered two ways.
#[test]
fn rules_only_the_harvest_named_read_back_as_another_rule() -> Result<()> {
    let traced = traced()?;
    let (mut same, mut moved, mut unread, mut renumbered) = (0, 0, 0, 0);
    let (mut moved_traced, mut compiled_traced, mut unread_traced) = (0, 0, 0);
    let mut compiled_moved = 0;
    for rule in harvested()? {
        let sites = traced.get(&rule.entity);
        let compiled =
            sites.is_some_and(|sites| sites.iter().any(|site| site.ends_with("@compiled")));
        let Ok((entity, body)) = named(&rule.kind, &rule.body) else {
            unread += 1;
            // A body that does not read back is one the engine never
            // made: where traced, the rule was built and never asked
            // for an entity or a body.
            if let Some(sites) = sites {
                unread_traced += 1;
                assert!(
                    sites.iter().all(|site| site.starts_with("from_analysis@")),
                    "{}: {sites:?}",
                    rule.entity
                );
            }
            continue;
        };
        if compiled {
            compiled_traced += 1;
            if entity != rule.entity {
                compiled_moved += 1;
                println!(
                    "SPIKE   compiled, and read back as another: {} {:?}\nSPIKE     encoded: {}\nSPIKE     read back: {}",
                    rule.entity,
                    sites,
                    json(&rule.body),
                    json(&body)
                );
            }
        }
        if entity == rule.entity {
            assert_eq!(body, rule.body, "one entity, one body read back");
            same += 1;
            continue;
        }
        moved += 1;
        if let Some(sites) = sites {
            moved_traced += 1;
            assert!(
                sites.iter().all(|site| site.starts_with("from_analysis@")),
                "{}: {sites:?}",
                rule.entity
            );
        }
        if moved <= 2 && std::env::var("SPIKE_FULL").is_ok() {
            println!(
                "SPIKE   encoded: {}\nSPIKE   read back: {}",
                json(&rule.body),
                json(&body)
            );
        }
        // Named again from their values alone, the body encoded and the
        // body read back are one value: the two are one rule under two
        // numberings of its variables.
        let layout = Layout::Proposed;
        let named_alone = |body: &[u8]| -> Result<Option<Value>> {
            label::canonical(layout, &Writer { layout }.rule(body)?)
        };
        match (named_alone(&rule.body), named_alone(&body)) {
            (Ok(Some(encoded)), Ok(Some(read))) if encoded == read => renumbered += 1,
            _ => {}
        }
        assert_eq!(
            named(&rule.kind, &body)?,
            (entity, body),
            "read back once, it is stable"
        );
    }
    println!(
        "SPIKE harvested: {same} read back as themselves, {moved} as another rule \
         ({renumbered} of them the same value once named from the value alone; {moved_traced} \
         traced, each built by the engine for itself and never named by it), {unread} not read; \
         {compiled_traced} traced rules hold their spelling from their compiling, {compiled_moved} of them read back as another; {unread_traced} of \
         those not read are traced, none ever named by the engine"
    );
    assert_eq!((same, moved, unread), (23438, 1412, 30));
    assert_eq!(renumbered, RENUMBERED);
    assert_eq!(
        (moved_traced, compiled_traced, unread_traced),
        (1268, 8966, 13)
    );
    assert_eq!(compiled_moved, 1);
    Ok(())
}

/// A rule written directly in the core form is not always its own
/// canonical form, and the reader does not make it so: the engine does.
/// Each value of the corpus, its variables named otherwise, is read,
/// decoded by the engine and written again, and comes back as the value
/// it was before the renaming, but for one rule. So the writer's values
/// are fixed points, a value that names its variables another way is a
/// spelling of the same rule and no fixed point, and whether a value is
/// canonical is found only by naming it again.
#[test]
fn a_value_named_otherwise_reads_back_as_the_canonical_value() -> Result<()> {
    let layout = Layout::TwoKinds;
    let (mut rules, mut renamed, mut astray) = (0, 0, 0);
    for rule in corpus()? {
        let Outcome::Kept(_, value, _) = outcome(&rule, layout) else {
            continue;
        };
        rules += 1;
        let other = label::scrambled(layout, &value, 1)?;
        if other == value {
            continue;
        }
        renamed += 1;
        let read = Reader::new(layout).rule(&other)?;
        let (entity, body) = named(&read.kind, &read.body)?;
        let back = (Writer { layout }).rule(&body)?;
        if entity != rule.entity || back != value {
            astray += 1;
            // The one rule that goes astray holds a variable inside the
            // concept a field conforms to (the layer that concept reads
            // in), where the engine's labelling does not reach: the
            // author's name for it stays in the body, and so in the
            // value. The entity is the same, since today's reference
            // leaves a conformed concept's layer out altogether.
            assert_eq!(entity, rule.entity);
            assert!(shown(&value).contains(":conforms"), "{}", shown(&value));
            if astray <= 3 {
                println!(
                    "SPIKE   astray ({}):\nSPIKE     was   {}\nSPIKE     given {}\nSPIKE     back  {}",
                    entity == rule.entity,
                    shown(&value),
                    shown(&other),
                    shown(&back)
                );
            }
        }
    }
    println!(
        "SPIKE fixed point: {renamed} of {rules} rules renamed, {astray} not read back as they were"
    );
    assert_eq!((rules, renamed, astray), (24896, 24895, 1));
    Ok(())
}

/// A second place today's entity leaves out what the body holds
/// (`engine-gaps.md` on `feat/syntax-rule-told-by-entity`, "Found, and
/// left"): a constant `deduced` on a read whose value is a pattern.
/// Three rules alike but for `deduced` left out, `true` and `false` are
/// one entity today and three values.
#[test]
fn a_constant_deduced_on_a_pattern_read_is_in_the_value_and_not_in_todays_entity() -> Result<()> {
    let layout = Layout::TwoKinds;
    let (mut entities, mut values) = (BTreeSet::new(), BTreeSet::new());
    for deduced in [None, Some(true), Some(false)] {
        let mut cells = serde_json::json!({
            "of": { "?": { "name": "this" } },
            "is": { "match": { "map": [[{ "text:": "v" }, { "?": { "name": "found" } }]] } }
        });
        if let Some(deduced) = deduced {
            cells["deduced"] = serde_json::json!({ "boolean:": deduced });
        }
        let body = version::body(serde_json::json!({
            "deduce": { "found": { "the": "x.doc/found" } },
            "when": [{
                "assert": { "the": { "symbol:": "x.doc/meta" }, "cardinality": "one" },
                "where": cells
            }]
        }))?;
        let (entity, body) = named("deduce", &body)?;
        let value = (Writer { layout }).rule(&body)?;
        let back = Reader::new(layout).rule(&value)?;
        assert_eq!(named(&back.kind, &back.body)?.1, body);
        entities.insert(entity);
        values.insert(entity_of(&value));
    }
    assert_eq!((entities.len(), values.len()), (1, 3));
    Ok(())
}

/// One compiled rule of the traced harvest does read back as another
/// entity (`rule:FUbAbeZe…`, recorded only where it was built, in
/// `dialog-query`'s `rule/write/tests.rs`): a deduction whose one write
/// is spelled about `~0` where the body read back names it `this`. An
/// author's spelling of that rule, about `this` or about a variable of
/// another name, compiles to the entity its body reads back as, and the
/// harvested body reads back as that entity too. So what the harvest
/// met is a spelling the engine held in passing (a head split from a
/// rule of several writes is the likely one; not traced), not a rule an
/// author can store under two entities.
#[test]
fn a_write_about_a_variable_compiles_to_the_entity_it_reads_back_as() -> Result<()> {
    let read = |the: &str, kind: &str, of: &str, is: &str| {
        serde_json::json!({
            "assert": { "with": { "value": { "the": the, "as": kind } } },
            "where": { "this": { "?": { "name": of } }, "value": { "?": { "name": is } } }
        })
    };
    let harvested = version::body(serde_json::json!({
        "deduce": [{
            "attribute": { "as": "text:", "the": "org/label" },
            "is": { "?": { "name": "~1" } },
            "of": { "?": { "name": "~0" } }
        }],
        "when": [
            { "assert": { "with": { "#0": { "as": "entity:", "the": "org/other" } } },
              "where": { "#0": { "?": {} }, "this": { "?": { "name": "~0" } } } },
            { "assert": { "with": { "#0": { "as": "text:", "the": "org/name" } } },
              "where": { "#0": { "?": { "name": "~1" } }, "this": { "?": { "name": "~0" } } } }
        ]
    }))?;
    let mut entities = BTreeSet::from([named("deduce", &harvested)?.0]);
    for of in ["this", "person"] {
        let rule: DeductiveRule = serde_json::from_value(serde_json::json!({
            "deduce": [{
                "attribute": { "the": "org/label", "as": "text:" },
                "of": { "?": { "name": of } },
                "is": { "?": { "name": "name" } }
            }],
            "when": [read("org/name", "text:", of, "name"), read("org/other", "entity:", of, "other")]
        }))?;
        let (entity, body) = (rule.this().to_string(), rule.encode());
        assert_eq!(named("deduce", &body)?, (entity.clone(), body));
        entities.insert(entity);
    }
    assert_eq!(entities.len(), 1);
    Ok(())
}

/// The same without the harvest: every rule the fixtures compile to in
/// this process, asked for its entity and its body, reads back from that
/// body as itself.
#[test]
fn a_rule_compiled_here_reads_back_as_itself() -> Result<()> {
    let (mut same, mut moved) = (0, 0);
    for rule in compiled()? {
        let (entity, _) = named(&rule.kind, &rule.body)?;
        if entity == rule.entity {
            same += 1;
        } else {
            moved += 1;
        }
    }
    println!("SPIKE compiled here: {same} read back as themselves, {moved} as another rule");
    assert_eq!((same, moved), (92, 0));
    Ok(())
}

/// The one entity of [`one_value_exactly_where_one_rule`] that is
/// several values, without the harvest: an inductive rule whose premise
/// takes a target that conforms to a concept, as `dialog-repository`'s
/// `conformed_rules` writes it, once for each of five layers that
/// concept reads in. The engine gives the five one entity and five
/// bodies, and reads each body back as that entity; the five are five
/// values.
#[test]
fn a_conformed_concepts_layer_is_in_the_value_and_not_in_todays_entity() -> Result<()> {
    let layout = Layout::Proposed;
    let (mut entities, mut bodies, mut values) =
        (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    for layer in [
        "memory:",
        "control:",
        "mail:box",
        "session:tab",
        "channel:mail",
    ] {
        let titled = serde_json::json!({
            "with": { "title": { "the": "doc/title", "as": "Text", "in": layer } }
        });
        let rule: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "titled": { "the": "log/titled", "as": "Entity" } } },
            "when": [{
                "assert": { "with": { "target": {
                    "the": "cmd.ping/target", "as": "Entity", "conforms": titled
                } } },
                "where": { "this": { "?": { "name": "this" } }, "target": { "?": { "name": "titled" } } }
            }]
        }))?;
        let body = rule.encode();
        let (entity, read) = named("induce", &body)?;
        assert_eq!((&entity, &read), (&rule.this().to_string(), &body));
        let value = Writer { layout }.rule(&body)?;
        let back = Reader::new(layout).rule(&value)?;
        assert_eq!(named(&back.kind, &back.body)?.1, body);
        entities.insert(entity);
        bodies.insert(body);
        values.insert(entity_of(&value));
    }
    assert_eq!((entities.len(), bodies.len(), values.len()), (1, 5, 5));
    assert!(differ_in_a_conformed_layer(&bodies));
    Ok(())
}

/// A rule's name is in its entity today and so in the value. Decided on
/// 2026-12-24 ("Outside identity"): a name is a fact about a rule and
/// no part of what identifies it. Here is what that moves: a named rule
/// and the same rule with no name are two entities today, and their
/// values differ by the entry `"name"` and by nothing else, so leaving
/// the entry out of the value is the whole of the change to it.
#[test]
fn a_name_is_one_entry_of_the_value_and_all_that_parts_the_two_rules() -> Result<()> {
    let mut named_rules = 0;
    for rule in corpus()? {
        let mut ipld: Ipld = serde_ipld_dagcbor::from_slice(&rule.body)?;
        let Ipld::Map(envelope) = &mut ipld else {
            bail!("a body that is no map");
        };
        let Some(Ipld::Map(held)) = envelope.get_mut("rule") else {
            bail!("a body with no rule");
        };
        if held.remove("name").is_none() {
            continue;
        }
        named_rules += 1;
        let (unnamed_entity, unnamed_body) =
            named(&rule.kind, &serde_ipld_dagcbor::to_vec(&ipld)?)?;
        assert_ne!(unnamed_entity, rule.entity, "two rules today");
        for layout in [Layout::Proposed, Layout::TwoKinds] {
            let with = Writer { layout }.rule(&rule.body)?;
            let without = Writer { layout }.rule(&unnamed_body)?;
            let value::Form::Call(parts) = value::form(layout, &with) else {
                bail!("a rule is a call");
            };
            let [word, held] = parts.as_slice() else {
                bail!("a rule is a word and a struct");
            };
            let value::Form::Map(entries) = value::form(layout, held) else {
                bail!("a rule holds a struct");
            };
            let kept: Vec<(Value, Value)> = entries
                .into_iter()
                .filter(|(key, _)| *key != value::text("name"))
                .collect();
            let stripped = value::call(layout, vec![word.clone(), value::map(kept)?])?;
            assert_ne!(with, without);
            assert_eq!(stripped, without, "{layout:?}");
        }
    }
    println!("SPIKE rules with a name: {named_rules}");
    assert!(named_rules > 0);
    Ok(())
}
