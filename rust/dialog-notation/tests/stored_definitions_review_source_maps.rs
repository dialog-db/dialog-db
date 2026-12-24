//! Experiments for the review of `design/macros/stored-definitions-design.md`
//! under the lens of source maps, names and versions
//! (`design/macros/stored-definitions/review-source-maps.md`).
//!
//! Each test prints lines that start `REVIEW`; the review cites them.
//! They run the engine as it is on this branch and change no crate.
//!
//! Run: `cargo test -p dialog-notation --test stored_definitions_review_source_maps -- --nocapture --test-threads=1`.
//!
//! Native only: the measurements are of bytes and of what the checker
//! gives, which do not differ in the browser.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Result, anyhow, bail};
use dialog_notation::{Analyzer, Step, check};
use dialog_query::DeductiveRule;
use ipld_core::ipld::Ipld;

const CLAIMS: &str = r#"
(claim (:todo/text text) :xyz.todo/text)
(claim (:todo/note text) :xyz.todo/note)
(claim (:todo/tag text) :xyz.todo/tag)
(claim (:todo/state [:open :done]) :xyz.todo/state)
(claim (:todo/both text) :xyz.todo/both)
"#;

/// The deductive rules `text` compiles to, after the claims.
fn rules(text: &str) -> Result<Vec<DeductiveRule>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{text}"));
    let mut rules = Vec::new();
    for step in checked.steps() {
        if let Step::Deduce(rule) = step {
            rules.push((**rule).clone());
        }
    }
    if rules.is_empty() {
        bail!("{text} compiles to no rule: {:?}", checked.diagnostics());
    }
    Ok(rules)
}

fn one(text: &str) -> Result<DeductiveRule> {
    let mut rules = rules(text)?;
    if rules.len() != 1 {
        bail!("{text} compiles to {} rules", rules.len());
    }
    Ok(rules.remove(0))
}

fn decoded(body: &[u8]) -> Result<Ipld> {
    Ok(serde_ipld_dagcbor::from_slice(body)?)
}

fn encoded(ipld: &Ipld) -> Result<Vec<u8>> {
    Ok(serde_ipld_dagcbor::to_vec(ipld)?)
}

/// `ipld` in the notation of the design document's bodies.
fn shown(ipld: &Ipld, out: &mut String) {
    match ipld {
        Ipld::Null => out.push_str("null"),
        Ipld::Bool(value) => out.push_str(&value.to_string()),
        Ipld::Integer(value) => out.push_str(&value.to_string()),
        Ipld::Float(value) => out.push_str(&value.to_string()),
        Ipld::String(value) => out.push_str(&format!("{value:?}")),
        Ipld::Bytes(value) => out.push_str(&format!("<{} bytes>", value.len())),
        Ipld::List(items) => {
            out.push('[');
            for (at, item) in items.iter().enumerate() {
                if at > 0 {
                    out.push_str(", ");
                }
                shown(item, out);
            }
            out.push(']');
        }
        Ipld::Map(entries) => {
            out.push('{');
            for (at, (key, value)) in entries.iter().enumerate() {
                if at > 0 {
                    out.push_str(", ");
                }
                out.push_str(&format!("{key:?}: "));
                shown(value, out);
            }
            out.push('}');
        }
        Ipld::Link(link) => out.push_str(&link.to_string()),
    }
}

fn show(ipld: &Ipld) -> String {
    let mut out = String::new();
    shown(ipld, &mut out);
    out
}

/// The node at `path`, a place as the design writes one: keys and
/// indexes from `rule`.
fn at<'a>(body: &'a Ipld, path: &str) -> Result<&'a Ipld> {
    let mut node = match body {
        Ipld::Map(entries) => entries.get("rule").ok_or_else(|| anyhow!("no rule"))?,
        _ => bail!("no envelope"),
    };
    for step in path.split('/') {
        node = match node {
            Ipld::Map(entries) => entries
                .get(step)
                .ok_or_else(|| anyhow!("no key {step} in {path}"))?,
            Ipld::List(items) => items
                .get(step.parse::<usize>()?)
                .ok_or_else(|| anyhow!("no index {step} in {path}"))?,
            _ => bail!("{step} of {path} is in no map or list"),
        };
    }
    Ok(node)
}

/// The relation the premise at `when/<index>` reads.
fn premise_reads(body: &Ipld, index: usize) -> Result<String> {
    Ok(show(at(body, &format!("when/{index}/assert/the"))?))
}

/// The relations of the premises whose value is the variable stored as
/// `name`.
fn read_by(body: &Ipld, name: &str) -> Result<Vec<String>> {
    let Ipld::List(premises) = at(body, "when")? else {
        bail!("when is no list");
    };
    let mut relations = Vec::new();
    for index in 0..premises.len() {
        let is = at(body, &format!("when/{index}/where/is"))?;
        if show(is).contains(&format!("\"name\": {name:?}")) {
            relations.push(premise_reads(body, index)?);
        }
    }
    Ok(relations)
}

/// One entity holds bodies that differ in their bytes: the same rule
/// with its premises in another order, and with its stored names
/// exchanged. A place (`when/0`) and a stored name (`~0`) then say
/// different things in each, under one entity.
#[test]
fn one_entity_holds_bodies_whose_places_and_names_differ() -> Result<()> {
    let rule =
        one("(deduce (?t :todo/both ?x) (?t :todo/text ?x) (?t :todo/note ?y) (?t :todo/tag ?y))")?;
    let entity = rule.this();
    let canonical = rule.encode();
    let canonical_tree = decoded(&canonical)?;
    println!(
        "REVIEW places canonical body ({} bytes) under {entity}: {}",
        canonical.len(),
        show(&canonical_tree)
    );

    // The premises in the opposite order.
    let mut reversed_tree = canonical_tree.clone();
    {
        let Ipld::Map(envelope) = &mut reversed_tree else {
            bail!("no envelope");
        };
        let Some(Ipld::Map(rule)) = envelope.get_mut("rule") else {
            bail!("no rule");
        };
        let Some(Ipld::List(when)) = rule.get_mut("when") else {
            bail!("no when");
        };
        when.reverse();
    }
    let reversed = encoded(&reversed_tree)?;
    assert_ne!(reversed, canonical, "another body, byte for byte");
    let read = DeductiveRule::decode(&reversed).map_err(|error| anyhow!("{error}"))?;
    println!(
        "REVIEW places premises reversed ({} bytes): decodes; its identity is the entity: {}; encodes again to the canonical bytes: {}",
        reversed.len(),
        read.stored_as(&entity),
        read.encode() == canonical
    );
    assert!(read.stored_as(&entity), "the same rule, the same entity");
    let (first, other) = (
        premise_reads(&canonical_tree, 0)?,
        premise_reads(&reversed_tree, 0)?,
    );
    println!("REVIEW places when/0 reads {first} in the canonical body and {other} in the other");
    assert_ne!(first, other, "one place, two premises, one entity");

    // The two stored names exchanged, byte for byte.
    let mut exchanged = canonical.clone();
    let mut changed = 0;
    for index in 0..exchanged.len() - 1 {
        match &canonical[index..index + 2] {
            b"~0" => {
                exchanged[index..index + 2].copy_from_slice(b"~1");
                changed += 1;
            }
            b"~1" => {
                exchanged[index..index + 2].copy_from_slice(b"~0");
                changed += 1;
            }
            _ => {}
        }
    }
    assert!(changed > 0, "the body names ~0 and ~1");
    let exchanged_tree = decoded(&exchanged)?;
    match DeductiveRule::decode(&exchanged) {
        Ok(read) => {
            println!(
                "REVIEW names ~0 and ~1 exchanged ({changed} names): decodes; its identity is the entity: {}; encodes again to the canonical bytes: {}",
                read.stored_as(&entity),
                read.encode() == canonical
            );
            let (canonical_reads, exchanged_reads) = (
                read_by(&canonical_tree, "~0")?,
                read_by(&exchanged_tree, "~0")?,
            );
            println!(
                "REVIEW names ~0 is the value of {canonical_reads:?} in the canonical body and of {exchanged_reads:?} in the other"
            );
            if read.stored_as(&entity) {
                assert_ne!(
                    canonical_reads, exchanged_reads,
                    "one stored name, two variables, one entity"
                );
            }
            // What the rule read from each body calls its variables,
            // before anything spells it canonically again.
            let held = DeductiveRule::decode(&canonical).map_err(|error| anyhow!("{error}"))?;
            let (canonical_names, exchanged_names) = (
                serde_json::to_string(&held.descriptor())?,
                serde_json::to_string(&read.descriptor())?,
            );
            println!(
                "REVIEW names the rule read from the exchanged body describes itself with the names of the canonical body: {}",
                canonical_names == exchanged_names
            );
        }
        Err(error) => println!("REVIEW names exchanged: refused when decoded: {error}"),
    }
    Ok(())
}

/// What the canonical body keeps of how an ordinary rule was written:
/// a variable written once, two premises that differ only in such
/// variables, and a blank in their place.
#[test]
fn what_a_canonical_body_forgets() -> Result<()> {
    let spellings = [
        (
            "named once",
            "(deduce (?t :todo/both ?x) (?t :todo/text ?x) (?t :todo/note ?unused))",
        ),
        (
            "blank",
            "(deduce (?t :todo/both ?x) (?t :todo/text ?x) (?t :todo/note _))",
        ),
        (
            "two premises, each a name written once",
            "(deduce (?t :todo/both ?x) (?t :todo/text ?x) (?t :todo/note ?a) (?t :todo/note ?b))",
        ),
        (
            "the same premise twice",
            "(deduce (?t :todo/both ?x) (?t :todo/text ?x) (?t :todo/text ?x))",
        ),
        (
            "two facts of one subject in one form",
            "(deduce (?t :todo/both ?x) (?t :todo/text ?x :todo/state :open))",
        ),
        (
            "the same two facts in two forms",
            "(deduce (?t :todo/both ?x) (?t :todo/text ?x) (?t :todo/state :open))",
        ),
    ];
    for (label, text) in spellings {
        match one(text) {
            Ok(rule) => {
                let body = rule.encode();
                let tree = decoded(&body)?;
                let premises = match at(&tree, "when")? {
                    Ipld::List(premises) => premises.len(),
                    _ => 0,
                };
                println!(
                    "REVIEW forgets {label}: {} with {premises} stored premises, body {} bytes: {}",
                    rule.this(),
                    body.len(),
                    show(at(&tree, "when")?)
                );
            }
            Err(error) => println!("REVIEW forgets {label}: {error}"),
        }
    }
    Ok(())
}

/// How many records one form gives: each would hold its own source map,
/// and under the design each map would hold the form it was expanded
/// from.
#[test]
fn records_one_form_gives() -> Result<()> {
    let forms = [
        (
            "concept",
            "(concept (?t :todo/pending {:text ?x})\n  (?t :todo/text ?x :todo/state :open))",
        ),
        (
            "concept of two fields",
            "(concept (?t :todo/card {:text ?x :note ?n})\n  (?t :todo/text ?x :todo/note ?n))",
        ),
        (
            "deduce with a fold",
            "(claim (:todo/label* text) :xyz.todo/label)\n(claim (:todo/labels natural) :xyz.todo/labels)\n(deduce (?t :todo/labels ?n) (?t :todo/label* (count ?n)))",
        ),
        (
            "effect",
            "(claim (:todo/status boolean) :xyz.todo/status)\n(claim (:todo/toggle {:item entity}) :xyz.todo/toggle)\n(effect (?c :todo/toggle! {:item ?todo}) :name :app.todo/flip\n  (?todo :todo/status ?s)\n  (?s boolean/not ?next)\n  (assert (?todo :todo/status ?next)))",
        ),
    ];
    for (label, text) in forms {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, &format!("{CLAIMS}\n{text}"));
        let mut kinds: Vec<&str> = Vec::new();
        // The five claims come first, one step each or none.
        for step in checked.steps() {
            kinds.push(match step {
                Step::Assert(_) => "assert",
                Step::Retract(_) => "retract",
                Step::Issue(_) => "issue",
                Step::Deduce(_) => "deduce",
                Step::Induce(_) => "induce",
                Step::Transient(_) => "transient",
                Step::Query(_) => "query",
                Step::Write(_) => "write",
                Step::Shaped(_) => "shaped",
                Step::Subscribed(_) => "subscribed",
                Step::Unrule(_) => "unrule",
                Step::Revoke { .. } => "revoke",
            });
        }
        println!(
            "REVIEW records {label} ({} bytes of text): {} steps: {kinds:?}; diagnostics: {:?}",
            text.len(),
            kinds.len(),
            checked.diagnostics()
        );
    }
    Ok(())
}

/// One span as the design's part 3 describes it: a place in the stored
/// body with a line and two columns.
fn span(place: &str, line: u64, start: u64, end: u64) -> serde_json::Value {
    serde_json::json!({ "at": place, "line": line, "start-column": start, "end-column": end })
}

/// The bytes of the map the design's part 3 describes, for rules (a) and
/// (c) of its part 2.7, built by hand from its table of keys: `names`,
/// `name`, `order`, `refers`, `spans` for the conclusion, each premise
/// and each variable and word of the pattern and the template (the nodes
/// specification 001 has the check refuse at), and no `expands`. The
/// design cites 234 and 268 bytes, which measure another map
/// (`tests/stored_definitions.rs`, `proposed_source_maps`).
#[test]
fn the_map_the_design_describes() -> Result<()> {
    use serde_json::json;
    let a = json!({
        "names": [{"stored": "~0", "written": "f"}, {"stored": "~1", "written": "t"}],
        "name": "app/overdue",
        "spans": [
            span("deduce/0", 1, 8, 54),
            span("deduce/0/of", 1, 9, 11),
            span("deduce/0/is/match/form/apply", 1, 32, 34),
            span("when/0", 2, 2, 38),
            span("when/0/where/of", 2, 3, 5),
            span("when/0/where/is/match/form/apply", 2, 20, 31),
            span("when/0/where/is/match/form/items/0", 2, 32, 34),
        ],
    });
    let c = json!({
        "names": [
            {"stored": "~0", "written": "premise"}, {"stored": "~1", "written": "f"},
            {"stored": "~2", "written": "value"}, {"stored": "~3", "written": "key"},
            {"stored": "~4", "written": "fact"},
        ],
        "name": "app/assert-each",
        // The template's struct is stored `when` before `effect`, and
        // was written `effect` before `when`.
        "order": [{"at": "deduce/0/is/match/form/items/0/struct", "written": [1, 0]}],
        "spans": [
            span("deduce/0", 1, 8, 112),
            span("deduce/0/of", 1, 9, 11),
            span("deduce/0/is/match/form/apply", 1, 32, 38),
            span("deduce/0/is/match/form/items/0/struct/1/1/set/0/.../apply", 1, 56, 62),
            span("deduce/0/is/match/form/items/0/struct/1/1/set/0/.../items/0", 1, 63, 68),
            span("deduce/0/is/match/form/items/0/struct/0/1/set/0/...", 1, 83, 91),
            span("deduce/0/is/match/form/items/0/.../struct/0/0", 1, 98, 102),
            span("deduce/0/is/match/form/items/0/.../struct/0/1", 1, 103, 109),
            span("when/0", 3, 2, 83),
            span("when/0/where/of", 3, 3, 5),
            span("when/0/where/is/match/form/apply", 3, 20, 35),
            span("when/0/where/is/match/form/items/0/set/0/...", 3, 42, 47),
            span("when/0/where/is/match/form/items/1/.../struct/0/0", 3, 54, 58),
            span("when/0/where/is/match/form/items/1/.../struct/0/1", 3, 59, 65),
            span("when/0/where/is/match/form/items/2/...", 3, 71, 79),
        ],
    });
    for (label, map, cited, body) in [("a", a, 234, 301), ("c", c, 268, 485)] {
        let bytes = serde_ipld_dagcbor::to_vec(&map)?;
        println!(
            "REVIEW map {label}: {} bytes as part 3 describes it, with no `expands`; the design cites {cited}; the body it describes is {body}",
            bytes.len()
        );
    }
    Ok(())
}

/// What a rule that uses a concept holds of it: the concept's name, as
/// the relation it concludes, or its hash.
#[test]
fn what_a_use_of_a_concept_holds() -> Result<()> {
    let text = "(concept (?t :todo/pending {:text ?x})\n  (?t :todo/text ?x :todo/state :open))\n(deduce (?t :todo/both ?x) (?t :todo/pending {:text ?x}))";
    for rule in rules(text)? {
        let body = rule.encode();
        let tree = decoded(&body)?;
        println!(
            "REVIEW use {} body {} bytes: {}",
            rule.this(),
            body.len(),
            show(&tree)
        );
    }
    Ok(())
}

/// A rule about syntax whose template has variables of its own, and one
/// use of it, written with `own` as the names of those variables.
fn use_of_a_rule_naming_its_own(subject: &str, value: &str) -> String {
    format!(
        "(deduce {{:when #{{(?f :syntax/form `(app/in-state ?state))}} \
                  :assert #{{(?f :syntax/expansion* `(deduce ({subject} :todo/both {value}) ({subject} :todo/text {value}) ({subject} :todo/state ?state)))}} \
                  :name :in-state}})\n(app/in-state :open)"
    )
}

/// What the name a use derives for a template's own variable reaches in
/// the rule the use gives: the same rule about syntax written with other
/// names for its own variables, used once.
#[test]
fn what_a_uses_own_variables_reach() -> Result<()> {
    let mut given = Vec::new();
    for (label, subject, value) in [("?t ?x", "?t", "?x"), ("?a ?b", "?a", "?b")] {
        let rules = rules(&use_of_a_rule_naming_its_own(subject, value))?;
        let rule = rules
            .last()
            .ok_or_else(|| anyhow!("the use gives no rule"))?;
        println!(
            "REVIEW own written {label}: {} rules; the use gives {} in {} bytes: {}",
            rules.len(),
            rule.this(),
            rule.encode().len(),
            show(&decoded(&rule.encode())?)
        );
        given.push((rule.this(), rule.encode()));
    }
    println!(
        "REVIEW own the rule a use gives under other names for the template's own variables: the same entity: {}; the same bytes: {}",
        given[0].0 == given[1].0,
        given[0].1 == given[1].1
    );
    Ok(())
}
