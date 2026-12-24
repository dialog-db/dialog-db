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
#![cfg(not(target_arch = "wasm32"))]

#[path = "core_form_spike/read.rs"]
mod read;
#[path = "core_form_spike/value.rs"]
mod value;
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
use value::{Layout, bytes, shown};
use write::Writer;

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
            rules.insert(Stored {
                kind: kind.to_string(),
                entity: entity.to_string(),
                body: unhex(body)?,
            });
        }
    }
    Ok(rules)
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

fn corpus() -> Result<Vec<Stored>> {
    let mut rules = harvested()?;
    rules.extend(compiled()?);
    Ok(rules.into_iter().collect())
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
        Ok((entity, body)) if entity == rule.entity => {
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
    for layout in [Layout::Proposed, Layout::CallIsList] {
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

/// Two rules have one entity by their core form exactly when the engine
/// names them one rule today.
#[test]
fn one_value_exactly_where_one_rule() -> Result<()> {
    let corpus = corpus()?;
    for layout in [Layout::Proposed, Layout::CallIsList] {
        let mut by_today: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut by_value: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut rules = 0;
        for rule in &corpus {
            let Outcome::Kept(entity, _, _) = outcome(rule, layout) else {
                continue;
            };
            rules += 1;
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
        assert!(split.is_empty(), "one rule of two values");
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
    let mut listed = 0;
    for (rule, value) in &kept {
        stored += rule.body.len();
        proposed += bytes(value).len();
        listed += bytes(
            &(Writer {
                layout: Layout::CallIsList,
            })
            .rule(&rule.body)?,
        )
        .len();
    }
    println!(
        "SPIKE bytes over {} rules: stored bodies {stored}, the value {proposed} ({}%), \
         with a call as the plain list {listed} ({}%)",
        kept.len(),
        proposed * 100 / stored.max(1),
        listed * 100 / stored.max(1),
    );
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
        .filter(|(rule, _)| rule.kind == "deduce")
        .map(|(rule, value)| {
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
                    layout: Layout::Proposed,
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
            std::hint::black_box(Reader::new(Layout::Proposed).rule(&value)?);
        }
        Ok(())
    })?;
    let read_and_decode = time(&|| {
        for bytes in &value_bytes {
            let value = Value::from(
                dialog_corpus::Composite::from_bytes(bytes).map_err(|e| anyhow!("{e}"))?,
            );
            let read = Reader::new(Layout::Proposed).rule(&value)?;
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
    println!(
        "SPIKE times over {} deductive rules, a rule, in microseconds (best of {rounds}): \
         engine decode {}, engine encode {}, write body to value {}, \
         read value to body {}, read value to rule {}, hash the value {}",
        decoded.len(),
        decode / count,
        encode / count,
        write / count,
        read / count,
        read_and_decode / count,
        hash / count,
    );
    assert!(proposed > 0 && stored > 0);
    Ok(())
}
