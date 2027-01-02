//! Where a form's keyword pairs are, read once from the form, beside
//! where a pattern's `... {?key ?value}` reads them.
//!
//! The engine-alone way keeps a form with its keyword pairs read out
//! ([`keyed`]): from the first part that is a keyword, two parts at a
//! time while the first of the two is a keyword and a part follows it.
//! The notation's matcher reads them from where the pattern says
//! `... {?key ?value}`, after the parts the pattern names before it, and
//! leaves as many parts as the pattern names after.
//!
//! This counts, over every form of `tests/fixtures/*.clj`, how many have
//! pairs under the form's rule, and over every pattern and form
//! `tests/syntax_rules_engine.rs` gives the driver (the port of the core
//! form among them) where the two readings differ. Lines that start
//! with `KEYED ` say the counts:
//!
//! ```text
//! CARGO_INCREMENTAL=0 cargo test -p dialog-notation --test syntax_keyed -- --nocapture
//! ```

use anyhow::Result;
use dialog_notation::syntax_rules::lower::whole::keyed;
use dialog_notation::{Syntax, read};
use serde::Deserialize;

/// A text of rules and forms expanded by it, as
/// `fixtures/syntax-differential.json` holds them.
#[derive(Clone, Debug, Deserialize)]
struct Case {
    name: String,
    rules: String,
    forms: Vec<String>,
}

/// The fixtures whose forms are counted.
const FIXTURES: &[(&str, &str)] = &[
    ("chat-list.clj", include_str!("fixtures/chat-list.clj")),
    ("chat.clj", include_str!("fixtures/chat.clj")),
    (
        "core-form-keys.clj",
        include_str!("fixtures/core-form-keys.clj"),
    ),
    ("core-form.clj", include_str!("fixtures/core-form.clj")),
    ("core.clj", include_str!("fixtures/core.clj")),
    ("done.clj", include_str!("fixtures/done.clj")),
    ("grocery.clj", include_str!("fixtures/grocery.clj")),
    ("haiku-list.clj", include_str!("fixtures/haiku-list.clj")),
    ("haiku-todo.clj", include_str!("fixtures/haiku-todo.clj")),
    (
        "layered-todo.clj",
        include_str!("fixtures/layered-todo.clj"),
    ),
    (
        "notebook-views.clj",
        include_str!("fixtures/notebook-views.clj"),
    ),
    ("notebook.clj", include_str!("fixtures/notebook.clj")),
    (
        "paged-query-lists.clj",
        include_str!("fixtures/paged-query-lists.clj"),
    ),
    ("paged-query.clj", include_str!("fixtures/paged-query.clj")),
    ("table-views.clj", include_str!("fixtures/table-views.clj")),
    ("table.clj", include_str!("fixtures/table.clj")),
    ("todo.clj", include_str!("fixtures/todo.clj")),
];

/// The forms of `text`, as trees.
fn trees(text: &str) -> Result<Vec<Syntax>> {
    read(text)?
        .iter()
        .map(|form| {
            // What is said of a form, `@name`, is no part of it.
            Ok(match Syntax::try_from(form)? {
                Syntax::Said(form, _) => *form,
                form => form,
            })
        })
        .collect()
}

/// Every call in `tree`, the tree itself first.
fn calls<'a>(tree: &'a Syntax, out: &mut Vec<&'a Syntax>) {
    match tree {
        Syntax::Application(operator, operand) => {
            out.push(tree);
            calls(operator, out);
            for part in operand.items.iter().chain(operand.terms.values()) {
                calls(part, out);
            }
        }
        Syntax::Map(entries) => {
            for (key, value) in entries {
                calls(key, out);
                calls(value, out);
            }
        }
        Syntax::Tuple(items) => {
            for item in items {
                calls(item, out);
            }
        }
        _ => {}
    }
}

/// How many keyword pairs the form's rule reads out of `form`; `None`
/// where it reads none because a keyword stands twice.
fn pairs(form: &Syntax) -> Option<usize> {
    keyed(form).map(|(named, ..)| named.operand().map_or(0, |operand| operand.terms.len()))
}

/// Where the pairs of `form` are by the form's rule: the first part
/// that is a keyword, and the part after the last pair.
fn by_form(items: &[Syntax]) -> (usize, usize) {
    let from = items
        .iter()
        .position(|item| item.as_label().is_some())
        .unwrap_or(items.len());
    let mut at = from;
    while at + 1 < items.len() && items[at].as_label().is_some() {
        at += 2;
    }
    (from, at)
}

/// Where a pattern that names `before` parts, then `... {?key ?value}`,
/// then `needed` parts that are no rest, reads the pairs of `items`, as
/// the matcher does.
fn by_pattern(items: &[Syntax], before: usize, needed: usize) -> Option<(usize, usize)> {
    if items.len() < before {
        return None;
    }
    let mut at = before;
    while at + 1 < items.len() && items[at].as_label().is_some() && items.len() - (at + 2) >= needed
    {
        at += 2;
    }
    Some((before, at))
}

/// Whether `part` is `... form`, and the form.
fn rest_of(part: &Syntax) -> Option<&Syntax> {
    match (part.applies(), part.operand()) {
        (Some("..."), Some(operand)) if operand.terms.is_empty() => {
            match operand.items.as_slice() {
                [form] => Some(form),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The patterns of `rules` that say `... {?key ?value}` among the parts
/// of a call: the word, how many parts stand before it, and how many
/// that are no rest after it.
fn patterns(rules: &[Syntax]) -> Vec<(String, usize, usize, String)> {
    let mut found = Vec::new();
    for rule in rules {
        let mut all = Vec::new();
        calls(rule, &mut all);
        for call in all {
            let (Some(word), Some(operand)) = (call.applies(), call.operand()) else {
                continue;
            };
            let place = operand.items.iter().position(|item| {
                matches!(
                    rest_of(item),
                    Some(Syntax::Map(entries))
                        if matches!(
                            entries.as_slice(),
                            [(Syntax::Variable(_), Syntax::Variable(_))]
                        )
                )
            });
            if let Some(place) = place {
                let needed = operand.items[place + 1..]
                    .iter()
                    .filter(|item| rest_of(item).is_none())
                    .count();
                found.push((word.to_string(), place, needed, call.to_string()));
            }
        }
    }
    found
}

/// How many forms of the fixtures have keyword pairs under the form's
/// rule.
#[test]
fn it_counts_the_forms_that_have_keyword_pairs() -> Result<()> {
    let (mut tops, mut top_paired, mut all, mut paired, mut worded, mut twice) = (0, 0, 0, 0, 0, 0);
    for (name, text) in FIXTURES {
        let trees = trees(text)?;
        let mut file = (0, 0, 0, 0);
        for tree in &trees {
            file.0 += 1;
            if pairs(tree).is_some_and(|pairs| pairs > 0) {
                file.1 += 1;
            }
            let mut inside = Vec::new();
            calls(tree, &mut inside);
            for call in inside {
                file.2 += 1;
                match pairs(call) {
                    Some(0) => {}
                    Some(_) => {
                        file.3 += 1;
                        if call.applies().is_some() {
                            worded += 1;
                        }
                    }
                    None => twice += 1,
                }
            }
        }
        println!(
            "KEYED fixture {name}: forms={} with_pairs={} calls_inside={} with_pairs={}",
            file.0, file.1, file.2, file.3
        );
        tops += file.0;
        top_paired += file.1;
        all += file.2;
        paired += file.3;
    }
    println!(
        "KEYED fixtures: forms={tops} with_pairs={top_paired} calls={all} with_pairs={paired} \
         of_those_apply_a_word={worded} a_keyword_twice={twice}"
    );
    // The calls with pairs that apply a word are the claims, one a form:
    // `(concept :name :the domain/name :as type)`. Every other is a fact,
    // `(?e :name ?n)`: a keyword and its value after a subject that is no
    // word. What is said of a form,
    // `@name :app/flip`, is no part of the call, and not counted. The `(option …)` around
    // a key a form may leave out is a call too, and so is the type
    // `#[:open :done]`, whose cases read as a pair: four of the fixtures', and
    // `(list ?x :by ?at)` and `(max ?x :by ?at)`: fourteen.
    assert_eq!(
        (tops, top_paired, all, paired, worded, twice),
        (411, 200, 1490, 753, 216, 0)
    );
    Ok(())
}

/// Where the form's rule and a pattern's `... {?key ?value}` read the
/// pairs of a form differently, over what the driver's tests give it.
#[test]
fn it_lists_where_a_pattern_reads_the_pairs_otherwise() -> Result<()> {
    let cases: Vec<Case> = serde_json::from_str(include_str!("fixtures/syntax-differential.json"))?;
    let (mut read, mut same, mut none_taken, mut earlier, mut held_back) = (0, 0, 0, 0, 0);
    let mut seen = std::collections::BTreeSet::new();
    let mut differing = Vec::new();
    for case in &cases {
        let Ok(rules) = trees(&case.rules) else {
            continue;
        };
        let patterns = patterns(&rules);
        for form in &case.forms {
            let Ok(form) = trees(form) else {
                continue;
            };
            for form in &form {
                let (Some(word), Some(operand)) = (form.applies(), form.operand()) else {
                    continue;
                };
                for (applies, before, needed, pattern) in &patterns {
                    if applies != word || !seen.insert((pattern.clone(), form.to_string())) {
                        continue;
                    }
                    let Some(matcher) = by_pattern(&operand.items, *before, *needed) else {
                        continue;
                    };
                    read += 1;
                    let rule = by_form(&operand.items);
                    if rule == matcher {
                        same += 1;
                    } else if matcher.0 == matcher.1 && rule.0 > *before {
                        // More parts before the pairs than the pattern
                        // names: it takes no pair, and the engine-alone
                        // way says so by a rule of its own.
                        none_taken += 1;
                    } else if rule.0 < *before {
                        earlier += 1;
                        differing.push(format!(
                            "{}: {pattern} names a keyword's place in order in {form}",
                            case.name
                        ));
                    } else {
                        held_back += 1;
                        differing.push(format!(
                            "{}: {pattern} leaves a pair of {form} to the parts it names after",
                            case.name
                        ));
                    }
                }
            }
        }
    }
    println!(
        "KEYED patterns: pattern_and_form={read} same={same} no_pair_taken={none_taken} \
         keyword_named_in_order={earlier} pair_left_to_later_parts={held_back}"
    );
    for line in &differing {
        println!("KEYED differs {line}");
    }
    // No pattern of those tests names a keyword's place in order, and
    // none names parts after the pairs that a pair would fill: the
    // cases that do are in `tests/syntax_differential.rs`, under
    // `own/keys/`.
    assert_eq!(
        (read, same, none_taken, earlier, held_back),
        (13, 9, 4, 0, 0)
    );
    Ok(())
}
