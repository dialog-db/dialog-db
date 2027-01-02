//! Order and naming never matter: every notation document the tests hold
//! reads alike in every order of its forms, of each rule's premises, of
//! each record's members and each set's members, and under every
//! consistent renaming of its variables.
//!
//! For each document, seeded variants are checked and applied beside the
//! document as written, and each must give the same:
//! - identity of every rule, and the bytes of its stored body;
//! - plan of every deductive rule, its cost and its steps;
//! - declarations and other staged steps;
//! - diagnostics, each as its kind and the form it is said of, with the
//!   variant's names given back and its sets, records and premises
//!   sorted (where a form is written moves with the order);
//! - answers, as a set, and what each form did;
//! - verdict of every rule the branch sets aside (`dialog.rule/quarantined`,
//!   `dialog.rule/invalid`).
//!
//! A failure names the document, the seed and the smallest change found
//! that still differs. The corpus is every fixture under
//! `tests/fixtures/` (listed at build time, so a new fixture is read with
//! no edit here), the prelude, and, natively, every document a test
//! source holds as a `const` raw string.
//!
//! Two hooks wait for work on `feat/macros`: the clauses of a rule about
//! syntax are not yet shuffled (#1127), and the expansion's fuel is not
//! yet compared (#1184). See [`MACRO_CLAUSES`] and [`fuel`].

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use dialog_notation::apply::Did;
use dialog_notation::{Analyzer, Step, Syntax, apply, check, check_trees, parse};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

include!(concat!(env!("OUT_DIR"), "/fixtures.rs"));

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The prelude every document is read beside.
const PRELUDE: &str = include_str!("../src/phase/prelude.clj");

/// How many variants of each document: few in a debug build, more in a
/// release one.
const VARIANTS: u64 = if cfg!(debug_assertions) { 2 } else { 8 };

/// The seed each document's variants start from, printed with a failure.
const SEED: u64 = 0x5eed_0a1d_e4ed_0001;

/// Whether the clauses of a rule about syntax are shuffled too. Off until
/// a rule about syntax concludes its clauses as a set (#1127): a form
/// that expands, `(deduce {:when #{(expand …)} …})`, is varied only by
/// its place among the forms and by its names until then.
const MACRO_CLAUSES: bool = false;

/// The forms whose items after the first are premises, in any order.
const PREMISED: [&str; 5] = ["select", "concept", "deduce", "view/html", "unless"];

/// A seeded generator: splitmix64, which needs no dependency and runs in
/// a browser as natively.
struct Mix(u64);

impl Mix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            let other = self.below(at + 1);
            items.swap(at, other);
        }
    }
}

/// Which changes a variant makes.
#[derive(Clone, Copy, Debug)]
struct Changes {
    forms: bool,
    inner: bool,
    names: bool,
}

const ALL: Changes = Changes {
    forms: true,
    inner: true,
    names: true,
};

/// The documents the tests hold: each fixture, the prelude, and natively
/// each `const` raw string of a test source that reads as forms.
fn corpus() -> Vec<(String, String)> {
    let mut documents: Vec<(String, String)> = FIXTURES
        .iter()
        .map(|(name, text)| (format!("fixtures/{name}"), text.to_string()))
        .collect();
    documents.push(("prelude.clj".into(), PRELUDE.into()));
    #[cfg(not(target_arch = "wasm32"))]
    documents.extend(held_by_sources());
    documents
}

/// Each `const NAME: &str = r#"…"#` of a test source under `tests/`,
/// that parses as one form or more, by its file and name.
#[cfg(not(target_arch = "wasm32"))]
fn held_by_sources() -> Vec<(String, String)> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let mut sources = Vec::new();
    let mut pending = vec![root.clone()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.filter_map(Result::ok) {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|extension| extension == "rs") {
                sources.push(path);
            }
        }
    }
    sources.sort();
    let mut held = Vec::new();
    for path in sources {
        let Ok(text) = std::fs::read_to_string(&path) else {
            continue;
        };
        let file = path
            .strip_prefix(&root)
            .map(|relative| relative.display().to_string())
            .unwrap_or_default();
        for (name, document) in raw_constants(&text) {
            if parse(&document).is_ok_and(|trees| !trees.is_empty()) {
                held.push((format!("{file}:{name}"), document));
            }
        }
    }
    held
}

/// The `const NAME: &str = r#"…"#;` and `r"…"` strings of `source`.
#[cfg(not(target_arch = "wasm32"))]
fn raw_constants(source: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    for (at, _) in source.match_indices("const ") {
        let rest = &source[at + "const ".len()..];
        let Some(colon) = rest.find(':') else {
            continue;
        };
        let name = rest[..colon].trim();
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_uppercase() || c == '_' || c.is_ascii_digit())
        {
            continue;
        }
        let after = rest[colon + 1..].trim_start();
        let Some(after) = after.strip_prefix("&str") else {
            continue;
        };
        let after = after.trim_start();
        let Some(after) = after.strip_prefix('=') else {
            continue;
        };
        let after = after.trim_start();
        let (open, close) = if after.starts_with("r#\"") {
            ("r#\"", "\"#")
        } else if after.starts_with("r\"") {
            ("r\"", "\"")
        } else {
            continue;
        };
        let body = &after[open.len()..];
        if let Some(end) = body.find(close) {
            found.push((name.to_string(), body[..end].to_string()));
        }
    }
    found
}

/// The forms of `trees` with the changes `changes` makes, seeded by
/// `seed`, and the renaming made, each variable to its new name.
fn vary(trees: &[Syntax], seed: u64, changes: Changes) -> (Vec<Syntax>, BTreeMap<String, String>) {
    let mut forms_rng = Mix(seed ^ 0x0f0f);
    let mut inner_rng = Mix(seed ^ 0xf0f0);
    let mut names_rng = Mix(seed ^ 0x5a5a);
    let mut varied: Vec<Syntax> = trees.to_vec();
    if changes.inner {
        varied = varied
            .into_iter()
            .map(|tree| match expands(&tree) && !MACRO_CLAUSES {
                true => tree,
                false => shuffled(&tree, &mut inner_rng),
            })
            .collect();
    }
    if changes.forms {
        forms_rng.shuffle(&mut varied);
    }
    let mut renamed = BTreeMap::new();
    if changes.names {
        let mut names = BTreeSet::new();
        for tree in trees {
            let mut found = Vec::new();
            tree.variables(&mut found);
            names.extend(found.into_iter().filter(|name| renamable(name)));
        }
        let mut order: Vec<usize> = (0..names.len()).collect();
        names_rng.shuffle(&mut order);
        renamed = names
            .into_iter()
            .zip(order)
            .map(|(name, at)| (name, format!("n{at}")))
            .collect();
        varied = varied
            .iter()
            .map(|tree| renamed_by(tree, &renamed))
            .collect();
    }
    (varied, renamed)
}

/// Whether a variable is the author's to rename: neither one the notation
/// names for itself (`?x[head]`) nor the entity slot, `this`.
fn renamable(name: &str) -> bool {
    !name.contains('[') && name != "this"
}

/// Whether `tree` is a rule about syntax: it reads `(expand …)`.
fn expands(tree: &Syntax) -> bool {
    match tree {
        Syntax::Application(operator, operand) => {
            matches!(&**operator, Syntax::Reference(word) if word == "expand")
                || expands(operator)
                || operand.items.iter().any(expands)
                || operand.terms.values().any(expands)
        }
        Syntax::Map(entries) => entries
            .iter()
            .any(|(key, value)| expands(key) || expands(value)),
        Syntax::Tuple(items) => items.iter().any(expands),
        _ => false,
    }
}

/// `tree` with each premised form's premises, each record's members and
/// each set's members in an order `rng` picks; a list keeps its order.
fn shuffled(tree: &Syntax, rng: &mut Mix) -> Syntax {
    match tree {
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            operand.items = operand
                .items
                .iter()
                .map(|item| shuffled(item, rng))
                .collect();
            for term in operand.terms.values_mut() {
                *term = shuffled(term, rng);
            }
            if premised(operator) && operand.items.len() > 2 {
                rng.shuffle(&mut operand.items[1..]);
            }
            Syntax::Application(Box::new(shuffled(operator, rng)), operand)
        }
        Syntax::Map(entries) => {
            let mut entries: Vec<(Syntax, Syntax)> = entries
                .iter()
                .map(|(key, value)| (shuffled(key, rng), shuffled(value, rng)))
                .collect();
            rng.shuffle(&mut entries);
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| shuffled(item, rng)).collect())
        }
        other => other.clone(),
    }
}

/// Whether `operator` names a form whose items after the first are
/// premises.
fn premised(operator: &Syntax) -> bool {
    matches!(operator, Syntax::Reference(word) if PREMISED.contains(&word.as_str()))
}

/// `tree` with each variable `names` holds renamed.
fn renamed_by(tree: &Syntax, names: &BTreeMap<String, String>) -> Syntax {
    match tree {
        Syntax::Variable(name) => {
            Syntax::Variable(names.get(name).cloned().unwrap_or_else(|| name.clone()))
        }
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            operand.items = operand
                .items
                .iter()
                .map(|item| renamed_by(item, names))
                .collect();
            for term in operand.terms.values_mut() {
                *term = renamed_by(term, names);
            }
            Syntax::Application(Box::new(renamed_by(operator, names)), operand)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (renamed_by(key, names), renamed_by(value, names)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| renamed_by(item, names)).collect())
        }
        other => other.clone(),
    }
}

/// `tree` as compared: the original names given back, and each record's
/// members, each set's members and each premised form's premises sorted
/// by their written form, which moves with the order.
fn canonical(tree: &Syntax, back: &BTreeMap<String, String>) -> String {
    sorted(&renamed_by(tree, back)).to_string()
}

fn sorted(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Application(operator, operand) => {
            let mut operand = operand.clone();
            operand.items = operand.items.iter().map(sorted).collect();
            for term in operand.terms.values_mut() {
                *term = sorted(term);
            }
            if premised(operator) && operand.items.len() > 2 {
                operand.items[1..].sort_by_key(ToString::to_string);
            }
            Syntax::Application(Box::new(sorted(operator)), operand)
        }
        Syntax::Map(entries) => {
            let mut entries: Vec<(Syntax, Syntax)> = entries
                .iter()
                .map(|(key, value)| (sorted(key), sorted(value)))
                .collect();
            entries.sort_by_key(|(key, value)| format!("{key} {value}"));
            Syntax::Map(entries)
        }
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(sorted).collect()),
        other => other.clone(),
    }
}

/// The expansion's fuel, compared exactly once it is counted (#1184,
/// from #1108's bound on a set pattern's backtracking). `None` until
/// then, so every variant matches here.
fn fuel(_checked: &dialog_notation::Checked) -> Option<u64> {
    None
}

/// What a document comes to, everything compared.
#[derive(Debug, PartialEq, Eq, Default)]
struct Observed {
    refusals: BTreeSet<(String, String)>,
    warnings: BTreeSet<(String, String)>,
    rules: BTreeMap<String, (String, Option<(usize, String)>)>,
    declarations: Vec<String>,
    staged: Vec<String>,
    fuel: Option<u64>,
    answers: Vec<String>,
    did: Vec<String>,
    set_aside: Vec<String>,
}

/// The kind of a refusal, as a word that does not move with the order.
fn kind(error: &dialog_notation::Error) -> String {
    let debug = format!("{error:?}");
    debug
        .split(['(', ' ', '{'])
        .next()
        .unwrap_or_default()
        .to_string()
}

/// What `trees` come to, checked and, if accepted, applied to a branch of
/// its own; `back` gives each variant name its original.
async fn observe(trees: &[Syntax], back: &BTreeMap<String, String>) -> Result<Observed> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check_trees(&mut analyzer, trees.to_vec());
    let mut observed = Observed {
        fuel: fuel(&checked),
        ..Observed::default()
    };
    for diagnostic in checked.diagnostics() {
        let form = diagnostic
            .form
            .as_ref()
            .map(|form| canonical(form, back))
            .unwrap_or_default();
        match &diagnostic.refusal {
            Some(error) => {
                observed.refusals.insert((kind(error), form));
            }
            None => {
                observed.warnings.insert(("warning".into(), form));
            }
        }
    }
    if !observed.refusals.is_empty() {
        return Ok(observed);
    }
    for step in checked.steps() {
        match step {
            Step::Deduce(rule) => {
                let plan = rule.plan(&dialog_query::Environment::new());
                observed.rules.insert(
                    rule.this().to_string(),
                    (
                        hex(&rule.encode()),
                        Some((plan.cost, format!("{:?}", plan.steps.len()))),
                    ),
                );
            }
            Step::Induce(rule) => {
                observed
                    .rules
                    .insert(rule.this().to_string(), (hex(&rule.encode()), None));
            }
            Step::Assert(statement) => observed.staged.push(format!("assert {statement:?}")),
            Step::Retract(statement) => observed.staged.push(format!("retract {statement:?}")),
            Step::Issue(statement) => observed.staged.push(format!("issue {statement:?}")),
            Step::Unrule(entity) => observed.staged.push(format!("unrule {entity}")),
            Step::Transient(entity) => observed.staged.push(format!("transient {entity}")),
            Step::Query(_) => observed.staged.push("query".into()),
            Step::Write(_) => observed.staged.push("write".into()),
            Step::Shaped(_) => observed.staged.push("shaped".into()),
            Step::Subscribed(_) => observed.staged.push("subscribed".into()),
            Step::Revoke { trigger, name } => {
                observed.staged.push(format!("revoke {trigger} {name:?}"))
            }
        }
    }
    observed.staged.sort();
    observed.declarations = checked
        .declarations()
        .iter()
        .map(|declaration| declared(declaration, back))
        .collect();
    observed.declarations.sort();
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let applied = match apply(&branch, &checked, &operator).await {
        Ok(applied) => applied,
        Err(error) => {
            observed
                .did
                .push(format!("apply refused: {}", error_kind(&error)));
            return Ok(observed);
        }
    };
    for form in &applied.answers.forms {
        match &form.answered {
            Ok(rows) => observed
                .answers
                .extend(rows.iter().map(|row| canonical(row, back))),
            Err(error) => observed
                .answers
                .push(format!("error {:?}", std::mem::discriminant(error))),
        }
    }
    observed.answers.sort();
    for form in &applied.report.forms {
        if let Some(refused) = &form.refused {
            observed.did.push(format!(
                "refused {}",
                refused.refusal.as_ref().map(kind).unwrap_or_default()
            ));
        }
        observed.did.extend(form.did.iter().map(did));
    }
    observed.did.sort();
    let mut reader = Analyzer::new()?;
    let asked = check(
        &mut reader,
        "(claim (:rule/quarantined entity) :dialog.rule/quarantined)
         (claim (:rule/invalid any) :dialog.rule/invalid)
         (select (?r :rule/quarantined ?c))
         (select (?r :rule/invalid ?c))",
    );
    if let Ok(read) = apply(&branch, &asked, &operator).await {
        for form in &read.answers.forms {
            if let Ok(rows) = &form.answered {
                observed
                    .set_aside
                    .extend(rows.iter().map(ToString::to_string));
            }
        }
    }
    observed.set_aside.sort();
    Ok(observed)
}

/// A declaration as compared: where it is written left out, its forms
/// with the original names given back and sorted, and its fields, lines
/// and descriptors, which a concept lists in the order written, sorted.
fn declared(declaration: &dialog_notation::Declaration, back: &BTreeMap<String, String>) -> String {
    let unplaced = dialog_notation::DeclarationSource {
        index: 0,
        span: None,
    };
    match declaration.clone() {
        dialog_notation::Declaration::Claim(mut claim) => {
            claim.source = unplaced;
            claim.claim.form = sorted(&renamed_by(&claim.claim.form, back));
            named_back(&format!("{claim:?}"), back)
        }
        dialog_notation::Declaration::Concept(concept) => {
            let mut fields: Vec<String> = concept
                .fields
                .iter()
                .map(|(name, value)| format!("{name} {}", canonical(value, back)))
                .collect();
            fields.sort();
            let mut lines: Vec<String> = concept
                .lines
                .iter()
                .map(|line| {
                    let mut line = line.clone();
                    line.of = sorted(&renamed_by(&line.of, back));
                    line.is = sorted(&renamed_by(&line.is, back));
                    line.kind = line.kind.map(|kind| sorted(&renamed_by(&kind, back)));
                    named_back(&format!("{line:?}"), back)
                })
                .collect();
            lines.sort();
            let mut descriptors: Vec<String> = concept
                .descriptors
                .iter()
                .map(|descriptor| named_back(&format!("{descriptor:?}"), back))
                .collect();
            descriptors.sort();
            let entity = concept
                .entity
                .map(|entity| back.get(&entity).cloned().unwrap_or(entity));
            format!(
                "concept {} {:?} {entity:?} {fields:?} {lines:?} {descriptors:?}",
                concept.name, concept.description
            )
        }
    }
}

/// `text`, a value's debug text, with each variant name a renaming gave
/// back as the original: variant names are `n0`, `n1`, …, given back
/// longest first, so `?n1` is never read in `?n12`.
fn named_back(text: &str, back: &BTreeMap<String, String>) -> String {
    let mut names: Vec<(&String, &String)> = back.iter().collect();
    names.sort_by_key(|(variant, _)| std::cmp::Reverse(variant.len()));
    let mut text = text.to_string();
    for (variant, original) in names {
        text = text
            .replace(&format!("\"{variant}\""), &format!("\"{original}\""))
            .replace(&format!("?{variant}"), &format!("?{original}"));
    }
    text
}

/// What a form did, as a word that does not move with the order: a
/// repeat names the form it repeats by its place, which moves.
fn did(did: &Did) -> String {
    match did {
        Did::Repeats(_) => "repeats".into(),
        other => format!("{other:?}"),
    }
}

fn error_kind(error: &dialog_notation::ApplyError) -> String {
    match error {
        dialog_notation::ApplyError::Refused(diagnostic) => {
            diagnostic.refusal.as_ref().map(kind).unwrap_or_default()
        }
        other => format!("{:?}", std::mem::discriminant(other)),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Whether the variant of `trees` that `changes` make with `seed` comes
/// to `expected`.
async fn alike(trees: &[Syntax], seed: u64, changes: Changes, expected: &Observed) -> Result<bool> {
    let (varied, renamed) = vary(trees, seed, changes);
    let back: BTreeMap<String, String> = renamed.into_iter().map(|(from, to)| (to, from)).collect();
    Ok(observe(&varied, &back).await? == *expected)
}

/// The smallest change found that still differs, said for a person.
async fn shrink(trees: &[Syntax], seed: u64, expected: &Observed) -> Result<String> {
    let only = |forms, inner, names| Changes {
        forms,
        inner,
        names,
    };
    for (said, changes) in [
        ("forms reordered", only(true, false, false)),
        (
            "premises, members and sets reordered",
            only(false, true, false),
        ),
        ("variables renamed", only(false, false, true)),
    ] {
        if alike(trees, seed, changes, expected).await? {
            continue;
        }
        if changes.forms {
            for first in 0..trees.len() {
                for second in first + 1..trees.len() {
                    let mut swapped = trees.to_vec();
                    swapped.swap(first, second);
                    if observe(&swapped, &BTreeMap::new()).await? != *expected {
                        return Ok(format!(
                            "{said}: forms {first} and {second} swapped:\n  {}\n  {}",
                            trees[first], trees[second]
                        ));
                    }
                }
            }
        }
        if changes.inner {
            for (at, tree) in trees.iter().enumerate() {
                let mut one = trees.to_vec();
                one[at] = shuffled(tree, &mut Mix(seed ^ at as u64));
                if observe(&one, &BTreeMap::new()).await? != *expected {
                    return Ok(format!(
                        "{said}: in form {at} alone:\n  {tree}\n  {}",
                        one[at]
                    ));
                }
            }
        }
        if changes.names {
            let (_, renamed) = vary(trees, seed, changes);
            return Ok(format!("{said}: {renamed:?}"));
        }
        return Ok(said.to_string());
    }
    Ok("only the three changes together".into())
}

/// Every document the tests hold reads alike in every order of its forms,
/// premises, members and set members, and under every consistent renaming
/// of its variables: the same identities, stored bodies, plans,
/// declarations, diagnostics, answers, verdicts and fuel. A failure names
/// the document, the seed and the smallest change found that differs.
#[dialog_common::test]
async fn it_reads_every_document_alike_in_every_order_and_naming() -> Result<()> {
    let mut failures = Vec::new();
    let documents = corpus();
    anyhow::ensure!(!documents.is_empty(), "no document to read");
    for (name, text) in &documents {
        let Ok(trees) = parse(text) else {
            continue;
        };
        let expected = observe(&trees, &BTreeMap::new()).await?;
        for variant in 0..VARIANTS {
            let seed = SEED ^ fnv(name) ^ variant;
            if alike(&trees, seed, ALL, &expected).await? {
                continue;
            }
            let (varied, renamed) = vary(&trees, seed, ALL);
            let back: BTreeMap<String, String> =
                renamed.into_iter().map(|(from, to)| (to, from)).collect();
            let found = observe(&varied, &back).await?;
            let smallest = shrink(&trees, seed, &expected).await?;
            failures.push(format!(
                "{name}, seed {seed:#x}: {smallest}\n  as written: {}\n  varied:     {}",
                first_difference(&expected, &found).0,
                first_difference(&expected, &found).1,
            ));
            break;
        }
    }
    anyhow::ensure!(
        failures.is_empty(),
        "{} of {} documents read differently in another order or naming:\n{}",
        failures.len(),
        documents.len(),
        failures.join("\n")
    );
    Ok(())
}

/// The first field `expected` and `found` differ in, each as text.
fn first_difference(expected: &Observed, found: &Observed) -> (String, String) {
    macro_rules! field {
        ($name:ident) => {
            if expected.$name != found.$name {
                return (
                    format!("{}: {:?}", stringify!($name), expected.$name),
                    format!("{}: {:?}", stringify!($name), found.$name),
                );
            }
        };
    }
    field!(refusals);
    field!(warnings);
    if expected.rules != found.rules {
        let mut said = (String::from("rules:"), String::from("rules:"));
        for (rule, (body, plan)) in &expected.rules {
            match found.rules.get(rule) {
                None => said.0.push_str(&format!(" {rule} only here;")),
                Some((other_body, other_plan)) => {
                    if body != other_body {
                        let at = body
                            .bytes()
                            .zip(other_body.bytes())
                            .position(|(one, other)| one != other)
                            .unwrap_or(0);
                        said.0.push_str(&format!(
                            " {rule} body from {}: {};",
                            at / 2,
                            &body[at.saturating_sub(40)..(at + 80).min(body.len())]
                        ));
                        said.1.push_str(&format!(
                            " {rule} body from {}: {};",
                            at / 2,
                            &other_body[at.saturating_sub(40)..(at + 80).min(other_body.len())]
                        ));
                    }
                    if plan != other_plan {
                        said.0.push_str(&format!(" {rule} plan {plan:?};"));
                        said.1.push_str(&format!(" {rule} plan {other_plan:?};"));
                    }
                }
            }
        }
        for rule in found
            .rules
            .keys()
            .filter(|rule| !expected.rules.contains_key(*rule))
        {
            said.1.push_str(&format!(" {rule} only here;"));
        }
        return said;
    }
    field!(declarations);
    field!(staged);
    field!(fuel);
    field!(answers);
    field!(did);
    field!(set_aside);
    (String::new(), String::new())
}

/// A name's hash, so each document has seeds of its own.
fn fnv(name: &str) -> u64 {
    name.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}
