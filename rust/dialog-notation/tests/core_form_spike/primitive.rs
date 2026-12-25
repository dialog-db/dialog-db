//! The notation's primitive forms (`phase/primitive.rs`) as the value
//! that names a rule, over a corpus that is the notation's alone: every
//! primitive form its own tests compiled to rules, recorded where the
//! compile hands them over (`phase/harvest.rs`), with the entity of each
//! rule. No rule here was built through the Rust interface.
//!
//! Nothing of the spike's own writer and reader is used. The form is
//! read by `Definition::read`, compiled by `phase::compile`, and a
//! stored rule is shown back by `phase::engine::shown`. The spike's part
//! is the value: the form as a plain value, a variable named once made
//! `_`, and the variables numbered by `number.rs`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::time::{Duration, Instant};

use anyhow::{Result, anyhow, bail};
use base58::ToBase58;
use dialog_corpus::Value;
use dialog_notation::phase::{self, Definition, Fact, Kind, Premise, The, engine};
use dialog_notation::{Step, Syntax};
use dialog_query::{DeductiveRule, InductiveRule};

use super::number::{Clock, Hash, Plan, numbered};
use super::value::{Layout, call, map, set, sym, text, tuple};
use super::{fixtures, unhex};

const LAYOUT: Layout = Layout::TwoKinds;

const PLAN: Plan = Plan {
    hash: Hash::Reference,
    refine: true,
    mirrors: true,
    bound: 1024,
};

/// A form the notation compiled, and the rules it compiled to: the kind
/// and the entity of each.
struct Written {
    text: String,
    rules: Vec<(String, String)>,
}

fn corpus() -> Result<Vec<Written>> {
    let held = fs::read_to_string(fixtures().join("core-form-primitive/forms.txt"))?;
    let mut written = Vec::new();
    for line in held.lines() {
        let mut parts = line.split(' ');
        let text = readable(&String::from_utf8(unhex(
            parts.next().ok_or_else(|| anyhow!("a form"))?,
        )?)?);
        // A step that is no rule is recorded as `other:-`.
        let rules = parts
            .filter(|rule| !rule.starts_with("other:"))
            .map(|rule| {
                rule.split_once(':')
                    .map(|(kind, entity)| (kind.to_string(), entity.to_string()))
                    .ok_or_else(|| anyhow!("a kind and an entity"))
            })
            .collect::<Result<_>>()?;
        written.push(Written { text, rules });
    }
    Ok(written)
}

/// `text` with each variable the compile made, printed `?name[mark]`,
/// which no text can say, as a name a text can: `?name--mark`. A text
/// constant is left as it is.
fn readable(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    let mut quoted = false;
    let mut name = false;
    while let Some(next) = chars.next() {
        if quoted {
            out.push(next);
            match next {
                '\\' => out.extend(chars.next()),
                '"' => quoted = false,
                _ => {}
            }
            continue;
        }
        match next {
            '"' => {
                quoted = true;
                name = false;
                out.push(next);
            }
            '?' => {
                name = true;
                out.push(next);
            }
            '[' if name => {
                out.push_str("--");
                for marked in chars.by_ref() {
                    match marked {
                        ']' => break,
                        ' ' => out.push('-'),
                        other => out.push(other),
                    }
                }
                name = false;
            }
            next if next.is_whitespace() || "(){}]".contains(next) => {
                name = false;
                out.push(next);
            }
            other => out.push(other),
        }
    }
    out
}

/// `tree` with its variables named `?v0`, `?v1`, by where each is first
/// met: the engine's own names (`?~0`) are ones no text can say.
fn sayable(tree: &Syntax, names: &mut BTreeMap<String, usize>) -> Syntax {
    match tree {
        Syntax::Variable(name) => {
            let next = names.len();
            Syntax::Variable(format!("v{}", names.entry(name.clone()).or_insert(next)))
        }
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(sayable(operator, names)),
            dialog_notation::Parameters {
                items: operand
                    .items
                    .iter()
                    .map(|item| sayable(item, names))
                    .collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| (name.clone(), sayable(term, names)))
                    .collect(),
            },
        ),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (sayable(key, names), sayable(value, names)))
                .collect(),
        ),
        Syntax::Tuple(items) => {
            Syntax::Tuple(items.iter().map(|item| sayable(item, names)).collect())
        }
        other => other.clone(),
    }
}

/// The text of `definition`, its variables under names a text can say.
fn said(definition: &Definition) -> String {
    sayable(&definition.form(), &mut BTreeMap::new()).to_string()
}

fn read(text: &str) -> Result<Definition> {
    let forms = dialog_notation::parse(text).map_err(|error| anyhow!("{error}"))?;
    let [form] = forms.as_slice() else {
        bail!("{} forms", forms.len());
    };
    Definition::read(form).map_err(|(_, error)| anyhow!("{error}"))
}

/// The rules among what `definition` compiles to.
fn rules(definition: &Definition) -> Result<Vec<Step>> {
    Ok(phase::compile(definition)
        .map_err(|error| anyhow!("{error}"))?
        .steps
        .into_iter()
        .filter(|step| matches!(step, Step::Deduce(_) | Step::Induce(_)))
        .collect())
}

fn entity(step: &Step) -> Result<(String, String)> {
    match step {
        Step::Deduce(rule) => Ok(("deduce".into(), rule.this().to_string())),
        Step::Induce(rule) => Ok(("induce".into(), rule.this().to_string())),
        other => bail!("{other:?} is no rule"),
    }
}

/// The stored body of `rule`, read back and shown as a primitive form,
/// as `tests/round_trip.rs` does it.
fn shown(rule: &Step) -> Result<Definition> {
    match rule {
        Step::Deduce(rule) => {
            let back = DeductiveRule::read(&rule.encode())?;
            let deduce = back
                .definition()
                .ok_or_else(|| anyhow!("a rule of writes"))?
                .deduce;
            engine::shown(
                Kind::Deduce,
                &deduce.when,
                &deduce.unless,
                &deduce.assert,
                &[],
            )
            .map_err(|error| anyhow!("{error}"))
        }
        Step::Induce(rule) => {
            let back = InductiveRule::read(&rule.encode())?;
            let induce = back.descriptor().induce;
            let mut shown = engine::shown(
                Kind::Induce,
                &induce.when,
                &induce.unless,
                &induce.assert,
                &induce.retract,
            )
            .map_err(|error| anyhow!("{error}"))?;
            let label = back.label();
            for (key, value) in [("on", &label.trigger), ("name", &label.name)] {
                if let Some(value) = value {
                    let [keyword] = dialog_notation::parse(&format!(":{value}"))
                        .map_err(|error| anyhow!("{error}"))?
                        .try_into()
                        .map_err(|_| anyhow!("one keyword"))?;
                    shown.keys.push((key.into(), keyword));
                }
            }
            Ok(shown)
        }
        other => bail!("{other:?} is no rule"),
    }
}

/// `tree` with every record in it open: `... _` where it names no rest.
fn open(tree: &Syntax) -> Syntax {
    match tree {
        Syntax::Map(entries) if !is_set(entries) => {
            let mut opened: Vec<(Syntax, Syntax)> = entries
                .iter()
                .map(|(key, value)| (key.clone(), open(value)))
                .collect();
            if !rest(entries) {
                opened.push((Syntax::Reference("...".into()), Syntax::Blank));
            }
            Syntax::Map(opened)
        }
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (key.clone(), open(value)))
                .collect(),
        ),
        Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(open).collect()),
        Syntax::Application(operator, operand) => Syntax::Application(
            operator.clone(),
            dialog_notation::Parameters {
                items: operand.items.iter().map(open).collect(),
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| (name.clone(), open(term)))
                    .collect(),
            },
        ),
        other => other.clone(),
    }
}

/// The definition with the keys that are part of what a rule is and no
/// other: `:on` and `:name` of an effect, an `induce` written with `:on`
/// (`phase/compile.rs`, `label`). A record a fact reads is open whether
/// `... _` is written or not (decided 2026-12-07, `tests/round_trip.rs`),
/// so each is made open, as the show-back gives it.
fn kept(definition: &Definition) -> Definition {
    let effect = definition.key("on").is_some();
    let read = |premise: &Premise| match premise {
        Premise::Fact(fact) => Premise::Fact(Box::new(Fact {
            is: open(&fact.is),
            ..(**fact).clone()
        })),
        other => other.clone(),
    };
    Definition {
        when: definition.when.iter().map(read).collect(),
        unless: definition.unless.iter().map(read).collect(),
        keys: definition
            .keys
            .iter()
            .filter(|(key, _)| effect && matches!(key.as_str(), "on" | "name"))
            .cloned()
            .collect(),
        ..definition.clone()
    }
}

fn count(tree: &Syntax, into: &mut BTreeMap<String, usize>) {
    match tree {
        Syntax::Variable(name) => *into.entry(name.clone()).or_default() += 1,
        Syntax::Application(operator, operand) => {
            count(operator, into);
            operand.items.iter().for_each(|item| count(item, into));
            operand.terms.values().for_each(|term| count(term, into));
        }
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            count(key, into);
            count(value, into);
        }),
        Syntax::Tuple(items) => items.iter().for_each(|item| count(item, into)),
        Syntax::Blank | Syntax::Constant(_) | Syntax::Reference(_) => {}
    }
}

fn is_set(entries: &[(Syntax, Syntax)]) -> bool {
    !entries.is_empty()
        && entries
            .iter()
            .all(|(key, _)| matches!(key, Syntax::Reference(name) if name.is_empty()))
}

/// The plain value a form is: a word a symbol, a call a list, `[…]` a
/// tuple, `#{…}` a set, a constant itself. A variable named once in the
/// whole form is `_`, as the engine stores it; the others are named by
/// where they are first met, names the numbering then replaces.
struct Plain {
    once: BTreeSet<String>,
    names: BTreeMap<String, usize>,
}

impl Plain {
    fn of(form: &Syntax) -> Result<Value> {
        let mut counted = BTreeMap::new();
        count(form, &mut counted);
        let mut plain = Plain {
            once: counted
                .into_iter()
                .filter_map(|(name, times)| (times == 1).then_some(name))
                .collect(),
            names: BTreeMap::new(),
        };
        plain.value(form)
    }

    fn word(name: &str) -> Result<Value> {
        sym(name).or_else(|_| call(LAYOUT, vec![sym("word")?, text(name)]))
    }

    fn value(&mut self, tree: &Syntax) -> Result<Value> {
        Ok(match tree {
            Syntax::Blank => sym("_")?,
            Syntax::Variable(name) if self.once.contains(name) => sym("_")?,
            Syntax::Variable(name) => {
                let next = self.names.len();
                let at = *self.names.entry(name.clone()).or_insert(next);
                sym(&format!("?v{at}"))?
            }
            Syntax::Constant(value) => value.clone(),
            Syntax::Reference(name) => Plain::word(name)?,
            Syntax::Tuple(items) => {
                let items = items
                    .iter()
                    .map(|item| self.value(item))
                    .collect::<Result<_>>()?;
                tuple(LAYOUT, items)?
            }
            Syntax::Map(entries) if is_set(entries) => {
                let mut members = Vec::new();
                for (_, member) in entries {
                    // The empty set is written as a set of one blank.
                    if entries.len() == 1 && matches!(member, Syntax::Blank) {
                        continue;
                    }
                    let member = self.value(member)?;
                    // Two premises alike but for variables named once are
                    // one member.
                    if !members.contains(&member) {
                        members.push(member);
                    }
                }
                set(members)?
            }
            Syntax::Map(entries) => {
                let mut held = Vec::new();
                for (key, value) in entries {
                    held.push((self.value(key)?, self.value(value)?));
                }
                map(held)?
            }
            Syntax::Application(operator, operand) => {
                let mut parts = vec![self.value(operator)?];
                for item in &operand.items {
                    parts.push(self.value(item)?);
                }
                if !operand.terms.is_empty() {
                    let mut named = Vec::new();
                    for (name, term) in &operand.terms {
                        named.push((text(name), self.value(term)?));
                    }
                    parts.push(map(named)?);
                }
                call(LAYOUT, parts)?
            }
        })
    }
}

/// What the numbering met in one form.
#[derive(Default, Clone, Copy)]
struct Met {
    variables: usize,
    alike: usize,
    tried: usize,
}

/// The base58 reference of the canonical value of `definition`: its
/// kept keys, a variable named once a blank, the rest numbered. `None`
/// where the numbering is refused for its bound.
fn named(definition: &Definition, clock: &mut Clock) -> Result<Option<(String, Met)>> {
    let value = Plain::of(&kept(definition).form())?;
    let Some(numbered) = numbered(LAYOUT, &value, PLAN, clock)? else {
        return Ok(None);
    };
    Ok(Some((
        numbered.value.reference().as_bytes().to_base58(),
        Met {
            variables: numbered.variables,
            alike: numbered.alike,
            tried: numbered.tried,
        },
    )))
}

/// What became of one form of the corpus.
struct Outcome {
    text: String,
    /// The form as read; `None` where the recorded text is not read.
    definition: Option<Definition>,
    /// Whether it compiles again to the rules recorded.
    again: bool,
    /// The value that names the form as written.
    written: Option<String>,
    met: Met,
    /// For each rule: its kind and entity, the value that names the form
    /// it is shown back as, and whether that form compiles to the rule.
    rules: Vec<Rule>,
    /// Why a step failed, the first.
    failed: Option<String>,
}

struct Rule {
    entity: (String, String),
    /// The value of the form the stored rule is shown back as.
    value: Option<String>,
    /// Whether that form, read from its text, compiles to one rule, of
    /// the same entity.
    back: bool,
    /// The text of the form shown.
    shown: String,
    /// Why it does not come back.
    why: Option<String>,
}

#[derive(Default)]
struct Times {
    read: Duration,
    compile: Duration,
    this: Duration,
    shown: Duration,
    value: Duration,
    clock: Clock,
}

fn cut(message: &str) -> String {
    message.chars().take(60).collect()
}

fn outcome(written: &Written, times: &mut Times) -> Outcome {
    let mut outcome = Outcome {
        text: written.text.clone(),
        definition: None,
        again: false,
        written: None,
        met: Met::default(),
        rules: Vec::new(),
        failed: None,
    };
    let began = Instant::now();
    let definition = match read(&written.text) {
        Ok(definition) => definition,
        Err(error) => {
            outcome.failed = Some(format!("read: {}", cut(&error.to_string())));
            return outcome;
        }
    };
    times.read += began.elapsed();
    outcome.definition = Some(definition.clone());
    let began = Instant::now();
    let steps = match rules(&definition) {
        Ok(steps) => steps,
        Err(error) => {
            outcome.failed = Some(format!("compile: {}", cut(&error.to_string())));
            return outcome;
        }
    };
    times.compile += began.elapsed();
    let began = Instant::now();
    let entities: Vec<(String, String)> =
        steps.iter().filter_map(|step| entity(step).ok()).collect();
    times.this += began.elapsed();
    outcome.again = entities == written.rules;
    let began = Instant::now();
    match named(&definition, &mut times.clock) {
        Ok(Some((value, met))) => {
            outcome.written = Some(value);
            outcome.met = met;
        }
        Ok(None) => outcome.failed = Some("numbering: past its bound".into()),
        Err(error) => outcome.failed = Some(format!("value: {}", cut(&error.to_string()))),
    }
    times.value += began.elapsed();
    for (step, entity) in steps.iter().zip(entities) {
        let began = Instant::now();
        let back = shown(step);
        times.shown += began.elapsed();
        let mut rule = Rule {
            entity,
            value: None,
            back: false,
            shown: String::new(),
            why: None,
        };
        match back {
            Ok(back) => {
                match named(&back, &mut Clock::default()) {
                    Ok(Some((value, _))) => rule.value = Some(value),
                    Ok(None) => {}
                    Err(error) => {
                        outcome
                            .failed
                            .get_or_insert(format!("shown value: {}", cut(&error.to_string())));
                    }
                }
                rule.shown = said(&back);
                match read(&rule.shown).and_then(|read| rules(&read)) {
                    Ok(again) => {
                        rule.back = matches!(again.as_slice(), [one]
                            if entity_of(one).as_ref() == Some(&rule.entity));
                        if !rule.back {
                            let why =
                                format!("shown compiles to {} rules, another entity", again.len());
                            rule.why = Some(why.clone());
                            outcome.failed.get_or_insert(why);
                        }
                    }
                    Err(error) => {
                        let why = format!("shown compile: {}", cut(&error.to_string()));
                        rule.why = Some(why.clone());
                        outcome.failed.get_or_insert(why);
                    }
                }
            }
            Err(error) => {
                let why = format!("shown: {}", cut(&error.to_string()));
                rule.why = Some(why.clone());
                outcome.failed.get_or_insert(why);
            }
        }
        outcome.rules.push(rule);
    }
    outcome
}

fn entity_of(step: &Step) -> Option<(String, String)> {
    entity(step).ok()
}

fn outcomes(times: &mut Times) -> Result<Vec<Outcome>> {
    Ok(corpus()?
        .iter()
        .map(|written| outcome(written, times))
        .collect())
}

/// Forms, rules they compiled to, distinct rules; forms not read again,
/// forms that compile again to other rules than recorded.
const AGAIN: (usize, usize, usize, usize, usize) = (7072, 7072, 6675, 0, 0);

/// Each recorded form is read again by the notation and compiles again
/// to the rules it compiled to when it was recorded.
#[test]
fn the_notations_forms_compile_again_to_the_rules_recorded() -> Result<()> {
    let outcomes = outcomes(&mut Times::default())?;
    let rules: usize = outcomes.iter().map(|outcome| outcome.rules.len()).sum();
    let distinct: BTreeSet<_> = outcomes
        .iter()
        .flat_map(|outcome| outcome.rules.iter().map(|rule| rule.entity.clone()))
        .collect();
    let unread = outcomes
        .iter()
        .filter(|outcome| outcome.definition.is_none())
        .count();
    let other = outcomes
        .iter()
        .filter(|outcome| outcome.definition.is_some() && !outcome.again)
        .count();
    let mut why: BTreeMap<String, (usize, String)> = BTreeMap::new();
    for outcome in &outcomes {
        if let Some(failed) = &outcome.failed {
            let entry = why
                .entry(failed.clone())
                .or_insert((0, outcome.text.clone()));
            entry.0 += 1;
        }
    }
    for (failed, (times, text)) in &why {
        println!("WHY\t{times}\t{failed}\t{text}");
    }
    let found = (outcomes.len(), rules, distinct.len(), unread, other);
    println!("again: {found:?}");
    assert_eq!(found, AGAIN);
    Ok(())
}

/// Rules; rules shown back; of those, shown forms that compile to one
/// rule of the same entity; single-rule forms; of those, forms whose
/// value as written is the value of the form its rule is shown back as.
const BACK: (usize, usize, usize, usize, usize) = (7072, 7072, 6608, 7072, 6575);

/// A stored rule, read back and shown as a primitive form by the
/// notation's own `engine::shown`, compiles to the rule it was; and the
/// value that names the form written is the value that names the form
/// shown.
#[test]
fn a_stored_rule_is_shown_as_a_form_that_compiles_to_it_and_has_its_value() -> Result<()> {
    let outcomes = outcomes(&mut Times::default())?;
    let total: usize = outcomes.iter().map(|outcome| outcome.rules.len()).sum();
    let valued = outcomes
        .iter()
        .flat_map(|outcome| &outcome.rules)
        .filter(|rule| rule.value.is_some())
        .count();
    let back = outcomes
        .iter()
        .flat_map(|outcome| &outcome.rules)
        .filter(|rule| rule.back)
        .count();
    let single: Vec<&Outcome> = outcomes
        .iter()
        .filter(|outcome| outcome.rules.len() == 1 && outcome.written.is_some())
        .collect();
    let mut same = 0;
    for outcome in &single {
        if outcome.rules[0].value == outcome.written {
            same += 1;
        } else {
            println!("DIFF\t{}\t{}", outcome.text, outcome.rules[0].shown);
        }
    }
    for outcome in &outcomes {
        for rule in outcome.rules.iter().filter(|rule| !rule.back) {
            println!(
                "NOTBACK\t{}\t{}\t{}",
                rule.why.as_deref().unwrap_or(""),
                outcome.text,
                rule.shown
            );
        }
    }
    let found = (total, valued, back, single.len(), same);
    println!("back: {found:?}");
    assert_eq!(found, BACK);
    Ok(())
}

/// Distinct rules by today's entity; distinct values of the forms they
/// are shown back as; entities whose rules were shown as more than one
/// value; values that name rules of more than one entity, the entities
/// they name, and those of them whose forms are one value once a term
/// of a sized number type, `(natural8 ?x)`, is written as the term alone,
/// which is how `engine::shown` shows it; rules not shown or not numbered.
const PARTS: (usize, usize, usize, usize, usize, usize, usize) = (6675, 6644, 0, 6, 37, 5, 0);

/// `text` with each term of a sized number type as the term alone:
/// `(natural8 ?x)` as `?x`, which is how `engine::shown` shows it.
fn unsized_(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    'scan: while !rest.is_empty() {
        for word in ["(natural", "(integer", "(float"] {
            let Some(after) = rest.strip_prefix(word) else {
                continue;
            };
            let term = after.trim_start_matches(|next: char| next.is_ascii_digit());
            let Some(term) = term.strip_prefix(' ').filter(|_| term.len() < after.len()) else {
                continue;
            };
            let mut depth = 0usize;
            for (at, next) in term.char_indices() {
                match next {
                    '(' | '[' | '{' => depth += 1,
                    ')' if depth == 0 => {
                        out.push_str(&term[..at]);
                        rest = &term[at + 1..];
                        continue 'scan;
                    }
                    ')' | ']' | '}' => depth -= 1,
                    _ => {}
                }
            }
        }
        let next = rest.chars().next().map_or(0, char::len_utf8);
        out.push_str(&rest[..next]);
        rest = &rest[next..];
    }
    out
}

/// The value of the form a stored rule is shown back as names the rule:
/// one value exactly where one entity, over every rule the notation
/// compiled.
#[test]
fn one_value_exactly_where_one_rule_of_the_notations() -> Result<()> {
    let outcomes = outcomes(&mut Times::default())?;
    let mut values_of: BTreeMap<(String, String), BTreeSet<String>> = BTreeMap::new();
    let mut entities_of: BTreeMap<String, BTreeSet<(String, String)>> = BTreeMap::new();
    let mut example: BTreeMap<String, String> = BTreeMap::new();
    let mut unnamed = 0;
    for outcome in &outcomes {
        for rule in &outcome.rules {
            let Some(value) = &rule.value else {
                unnamed += 1;
                continue;
            };
            values_of
                .entry(rule.entity.clone())
                .or_default()
                .insert(value.clone());
            entities_of
                .entry(value.clone())
                .or_default()
                .insert(rule.entity.clone());
            example
                .entry(format!("{}:{}", rule.entity.1, value))
                .or_insert_with(|| outcome.text.clone());
        }
    }
    let several_values = values_of.values().filter(|values| values.len() > 1).count();
    let several_entities = entities_of
        .values()
        .filter(|entities| entities.len() > 1)
        .count();
    for (entity, values) in values_of.iter().filter(|(_, values)| values.len() > 1) {
        for value in values {
            println!(
                "RULE\t{}\t{value}\t{}",
                entity.1,
                example[&format!("{}:{}", entity.1, value)]
            );
        }
    }
    for (value, entities) in entities_of
        .iter()
        .filter(|(_, entities)| entities.len() > 1)
    {
        for entity in entities {
            println!(
                "VALUE\t{value}\t{}\t{}",
                entity.1,
                example[&format!("{}:{}", entity.1, value)]
            );
        }
    }
    let several: Vec<(&String, &BTreeSet<(String, String)>)> = entities_of
        .iter()
        .filter(|(_, entities)| entities.len() > 1)
        .collect();
    let named_together: usize = several.iter().map(|(_, entities)| entities.len()).sum();
    // The forms of such a value differ in their sized number types alone
    // where, written without them, they are one value.
    let all_sized = several
        .iter()
        .filter(|(value, entities)| {
            let without: BTreeSet<Option<String>> = entities
                .iter()
                .map(|entity| {
                    let text = unsized_(&example[&format!("{}:{}", entity.1, value)]);
                    read(&text)
                        .and_then(|definition| named(&definition, &mut Clock::default()))
                        .ok()
                        .flatten()
                        .map(|(value, _)| value)
                })
                .collect();
            without.len() == 1 && !without.contains(&None)
        })
        .count();
    let found = (
        values_of.len(),
        entities_of.len(),
        several_values,
        several_entities,
        named_together,
        all_sized,
        unnamed,
    );
    println!("parts: {found:?}");
    assert_eq!(found, PARTS);
    Ok(())
}

/// Forms numbered; variables in them; forms with variables still alike
/// after refinement; the most wholes tried for one form; forms read and
/// not numbered.
const TIES: (usize, usize, usize, usize, usize) = (7072, 15509, 0, 1, 0);

/// What the numbering of part 12 meets in the notation's own forms.
#[test]
fn the_numbering_over_the_notations_forms() -> Result<()> {
    let mut times = Times::default();
    let outcomes = outcomes(&mut times)?;
    let numbered: Vec<&Outcome> = outcomes
        .iter()
        .filter(|outcome| outcome.written.is_some())
        .collect();
    let past = outcomes
        .iter()
        .filter(|outcome| outcome.definition.is_some() && outcome.written.is_none())
        .count();
    let found = (
        numbered.len(),
        numbered.iter().map(|outcome| outcome.met.variables).sum(),
        numbered
            .iter()
            .filter(|outcome| outcome.met.alike > 0)
            .count(),
        numbered
            .iter()
            .map(|outcome| outcome.met.tried)
            .max()
            .unwrap_or(0),
        past,
    );
    let each = |spent: Duration| spent.as_micros() / outcomes.len().max(1) as u128;
    println!(
        "ties: {found:?}; µs a form: read {}, compile {}, this {}, shown {}, value {} \
         (places {}, colours {}, search {}, naming {})",
        each(times.read),
        each(times.compile),
        each(times.this),
        each(times.shown),
        each(times.value),
        each(times.clock.places),
        each(times.clock.colours),
        each(times.clock.search),
        each(times.clock.naming),
    );
    assert_eq!(found, TIES);
    Ok(())
}

fn terms<'a>(tree: &'a Syntax, into: &mut Vec<&'a Syntax>) {
    into.push(tree);
    match tree {
        Syntax::Application(operator, operand) => {
            terms(operator, into);
            operand.items.iter().for_each(|item| terms(item, into));
            operand.terms.values().for_each(|term| terms(term, into));
        }
        Syntax::Map(entries) => entries.iter().for_each(|(key, value)| {
            terms(key, into);
            terms(value, into);
        }),
        Syntax::Tuple(items) => items.iter().for_each(|item| terms(item, into)),
        _ => {}
    }
}

fn applies<'a>(tree: &'a Syntax, word: &str) -> Option<&'a [Syntax]> {
    match tree {
        Syntax::Application(operator, operand) if matches!(&**operator, Syntax::Reference(name) if name == word) => {
            Some(&operand.items)
        }
        _ => None,
    }
}

fn typed(tree: &Syntax) -> Option<&Syntax> {
    match tree {
        Syntax::Application(operator, operand) => match (&**operator, operand.items.as_slice()) {
            (Syntax::Reference(word), [inner])
                if operand.terms.is_empty() && phase::is_type_word(word) =>
            {
                Some(inner)
            }
            _ => None,
        },
        _ => None,
    }
}

fn rest(entries: &[(Syntax, Syntax)]) -> bool {
    entries
        .iter()
        .any(|(key, _)| matches!(key, Syntax::Reference(name) if name == "..."))
}

/// The productions of the primitive grammar `definition` holds.
fn held(definition: &Definition) -> BTreeSet<String> {
    let mut held = BTreeSet::new();
    let mut hold = |name: &str| {
        held.insert(name.to_string());
    };
    hold(match definition.kind {
        Kind::Deduce => "rule: deduce",
        Kind::Induce => "rule: induce",
        Kind::Assert => "rule: assert",
        Kind::Retract => "rule: retract",
    });
    for (name, set) in [("when", &definition.when), ("unless", &definition.unless)] {
        if !set.is_empty() {
            hold(&format!("set: :{name}"));
        }
    }
    for (name, set) in [
        ("assert", &definition.assert),
        ("retract", &definition.retract),
    ] {
        if !set.is_empty() {
            hold(&format!("set: :{name}"));
        }
    }
    for (key, _) in &definition.keys {
        hold(&format!("key: :{key}"));
    }
    let mut fact = |fact: &Fact, place: &str| {
        let mut hold = |name: String| {
            held.insert(name);
        };
        hold(format!("fact: a {place}"));
        hold(format!(
            "layer of a {place}: {}",
            match &fact.layer {
                Syntax::Blank => "_",
                Syntax::Variable(_) => "?name",
                _ => "an entity",
            }
        ));
        hold(format!("selector of a {place}: {}", fact.selector.name()));
        hold(format!(
            "relation: {}",
            match &fact.the {
                The::Attribute(_) => "an attribute",
                The::Entry {
                    key: Syntax::Variable(_),
                    ..
                } => "{:domain :name ?k}",
                The::Entry { .. } => "{:domain :name constant}",
                The::Variable(_) => "?name",
            }
        ));
        if fact.deduced.is_some() {
            hold(":deduced".into());
        }
        hold(format!(
            ":of: {}",
            match &fact.of {
                Syntax::Variable(_) => "?name",
                Syntax::Blank => "_",
                Syntax::Constant(_) => "a constant",
                _ => "another form",
            }
        ));
        hold(format!(
            "value: {}",
            match &fact.is {
                is if applies(is, "option").is_some() => "(option term)",
                is if typed(is).is_some() => "a term",
                Syntax::Application(operator, _) if matches!(&**operator, Syntax::Reference(_)) => {
                    "an aggregate, `(count ?x)`"
                }
                Syntax::Map(entries) if rest(entries) => "a record with `... term`",
                Syntax::Map(_) => "a record",
                Syntax::Tuple(_) => "a list",
                _ => "a term",
            }
        ));
        let mut within = Vec::new();
        terms(&fact.is, &mut within);
        terms(&fact.of, &mut within);
        for term in within {
            match term {
                Syntax::Variable(_) => hold("term: ?name".into()),
                Syntax::Blank => hold("term: _".into()),
                Syntax::Constant(_) => hold("term: a constant".into()),
                other => match typed(other) {
                    Some(Syntax::Variable(_)) => hold("term: (type ?name)".into()),
                    Some(Syntax::Blank) => hold("term: (type _)".into()),
                    Some(Syntax::Constant(_)) => hold("term: (type constant)".into()),
                    _ => {}
                },
            }
        }
    };
    for premise in definition.when.iter().chain(&definition.unless) {
        if let Premise::Fact(read) = premise {
            fact(read, "read");
        }
    }
    for write in definition.assert.iter().chain(&definition.retract) {
        fact(write, "write");
    }
    for premise in definition.when.iter().chain(&definition.unless) {
        match premise {
            Premise::Fact(_) => {}
            Premise::Formula { input, name, .. } => {
                held.insert("formula".to_string());
                held.insert(format!(
                    "formula: {}",
                    match input {
                        Syntax::Map(_) => "its input a record",
                        _ => "its input bare",
                    }
                ));
                held.insert(format!("formula {name}"));
            }
            Premise::Constraint { name, .. } => {
                held.insert(format!("constraint: {name}"));
            }
            Premise::Type { .. } => {
                held.insert("constraint: (type term)".to_string());
            }
            Premise::Resolver { .. } => {
                held.insert("resolver".to_string());
            }
        }
    }
    held
}

/// For each production of the primitive grammar: the forms of the
/// corpus that hold it; of those, the forms every rule of which is shown
/// back as a form that compiles to it; and of the forms of one rule
/// among them, those whose value as written is the value shown.
const GRAMMAR: &[(&str, usize, usize, usize)] = &[
    (":deduced", 3, 2, 2),
    (":of: ?name", 7040, 6577, 6544),
    (":of: _", 188, 178, 177),
    (":of: a constant", 99, 84, 83),
    ("constraint: (type term)", 1, 0, 0),
    ("constraint: <", 34, 30, 30),
    ("constraint: <=", 17, 11, 11),
    ("constraint: =", 339, 152, 150),
    ("constraint: >", 11, 10, 10),
    ("constraint: >=", 9, 4, 4),
    ("constraint: coalesce", 55, 34, 34),
    ("fact: a read", 7072, 6608, 6575),
    ("fact: a write", 7072, 6608, 6575),
    ("formula", 387, 231, 221),
    ("formula boolean/not", 17, 16, 16),
    ("formula collection/apart", 31, 0, 0),
    ("formula collection/member", 2, 2, 2),
    ("formula dialog/position", 37, 33, 32),
    ("formula entity/from", 136, 126, 122),
    ("formula layer/memory", 1, 1, 0),
    ("formula math/difference", 20, 9, 9),
    ("formula math/floor", 6, 5, 0),
    ("formula math/modulo", 2, 1, 1),
    ("formula math/product", 13, 4, 4),
    ("formula math/quotient", 42, 0, 0),
    ("formula math/sum", 86, 37, 37),
    ("formula text/upper-case", 1, 1, 1),
    ("formula: its input a record", 337, 213, 203),
    ("formula: its input bare", 52, 19, 19),
    ("key: :description", 115, 110, 109),
    ("key: :name", 2812, 2732, 2730),
    ("key: :on", 73, 73, 72),
    ("layer of a read: ?name", 37, 1, 1),
    ("layer of a read: _", 6654, 6264, 6248),
    ("layer of a read: an entity", 473, 391, 374),
    ("layer of a write: ?name", 9, 0, 0),
    ("layer of a write: _", 6686, 6283, 6255),
    ("layer of a write: an entity", 377, 325, 320),
    ("relation: an attribute", 6748, 6284, 6251),
    ("relation: {:domain :name ?k}", 282, 282, 282),
    ("relation: {:domain :name constant}", 286, 279, 277),
    ("rule: deduce", 6686, 6283, 6255),
    ("rule: induce", 386, 325, 320),
    ("selector of a read: claim/many", 2982, 2950, 2929),
    ("selector of a read: claim/max", 25, 24, 24),
    ("selector of a read: claim/min", 11, 11, 11),
    ("selector of a read: claim/one", 4196, 3741, 3729),
    ("selector of a write: claim/many", 5473, 5268, 5266),
    ("selector of a write: claim/one", 1612, 1351, 1319),
    ("set: :assert", 7016, 6562, 6530),
    ("set: :retract", 66, 56, 55),
    ("set: :unless", 388, 341, 339),
    ("set: :when", 7072, 6608, 6575),
    ("term: (type ?name)", 4576, 4303, 4285),
    ("term: (type _)", 883, 879, 878),
    ("term: (type constant)", 23, 0, 0),
    ("term: ?name", 7066, 6602, 6569),
    ("term: _", 2932, 2856, 2853),
    ("term: a constant", 3053, 2827, 2821),
    ("value: (option term)", 280, 255, 255),
    ("value: a list", 6, 4, 3),
    ("value: a record", 4171, 3905, 3904),
    ("value: a record with `... term`", 2598, 2576, 2575),
    ("value: a term", 4936, 4475, 4442),
    ("value: an aggregate, `(count ?x)`", 33, 33, 13),
];

/// Every production of the primitive grammar that a form of the corpus
/// holds, and whether the rules of those forms come back.
#[test]
fn each_primitive_form_the_notation_compiles_comes_back() -> Result<()> {
    let outcomes = outcomes(&mut Times::default())?;
    let mut table: BTreeMap<String, (usize, usize, usize)> = BTreeMap::new();
    for outcome in &outcomes {
        let Some(definition) = &outcome.definition else {
            continue;
        };
        let back = !outcome.rules.is_empty() && outcome.rules.iter().all(|rule| rule.back);
        let value = back
            && outcome.rules.len() == 1
            && outcome.written.is_some()
            && outcome.rules[0].value == outcome.written;
        for production in held(definition) {
            let entry = table.entry(production).or_default();
            entry.0 += 1;
            entry.1 += usize::from(back);
            entry.2 += usize::from(value);
        }
    }
    let found: Vec<(&str, usize, usize, usize)> = table
        .iter()
        .map(|(name, (held, back, value))| (name.as_str(), *held, *back, *value))
        .collect();
    for (name, held, back, value) in &found {
        println!("    ({name:?}, {held}, {back}, {value}),");
    }
    assert_eq!(found, GRAMMAR);
    Ok(())
}
