//! The round trip of a primitive form through the engine: each `deduce`
//! and `induce` a fixture resolves to compiles to one engine rule, whose
//! stored body, read back and shown as a primitive form
//! (`phase::engine::shown`), holds what the form holds member for
//! member: a fact an attribute premise of its relation, cardinality,
//! layer, entity and value, a formula a formula premise of its name, a
//! constraint a constraint, and each asserted or retracted fact a write
//! of its relation, cardinality, layer and value.
//!
//! Nothing is added and nothing is folded away: a record in a fact's
//! value, in `entity/from`'s input or in a write's value is the pattern
//! in that cell, with no `==` beside it; a constraint building a record
//! only a write holds, `(?view = [:li …])`, is the constraint it was; and
//! a retraction of a value no premise binds is a write of a blank, with
//! no read of the cell beside it. The proof counts each of the three and
//! holds each count at zero.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Result, anyhow, bail, ensure};
use dialog_notation::Step;
use dialog_notation::Syntax;
use dialog_notation::phase::{self, Definition, Fact, Kind, Premise, Relations, engine};
use dialog_query::{DeductiveRule, InductiveRule, Proposition};

/// Bob's grocery list.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// The todo list.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// The haiku todo list's view of a list: a deduction folding its rows by
/// position, the view reading them, and a removal.
const LISTED: &str = include_str!("fixtures/haiku-list.clj");

/// The toggle written with its retraction.
const TOGGLE: &str =
    "(claim (entity :grocery/name text) {:the :demo.grocery/name :cardinality :one})
(claim (entity :grocery/done boolean) {:the :demo.grocery/done :cardinality :many})
(command (:grocery/toggle {:item entity}) {:the :demo.grocery/toggle})
(induce {:when    #{(_ :grocery/toggle {:item ?item})
                    (?item :grocery/done ?done)
                    (?done boolean/not ?flipped)}
         :retract #{(?item :grocery/done ?done)}
         :assert  #{(?item :grocery/done ?flipped)}})";

/// A rule writing two entities from one match.
const PAIR: &str = r#"(claim (entity :pair/left text) {:the :demo.pair/left :cardinality :many})
(claim (entity :pair/right text) {:the :demo.pair/right :cardinality :many})
(claim (entity :pair/with entity) {:the :demo.pair/with :cardinality :many})
(assert* [(?a :pair/right "seen") (?b :pair/left "seen")]
  (?a :pair/with ?b))"#;

/// A retraction of whatever a cell holds.
const CLEAR: &str =
    "(claim (entity :grocery/done boolean) {:the :demo.grocery/done :cardinality :many})
(command (:grocery/clear {:item entity}) {:the :demo.grocery/clear})
(induce {:when    #{(_ :grocery/clear {:item ?item})}
         :retract #{(?item :grocery/done _)}})";

/// A read of a keyed collection's entries, each by its key.
const KEYED: &str =
    "(claim (entity :list/item {text entity}) {:the :app.list/item :cardinality :one})
(claim (entity :todo/listed text) {:the :app.todo/listed :cardinality :many})
(assert (?todo :todo/listed ?position) (?list :list/item {?position ?todo}))";

/// A deduction folding its writes' values over each list's entries: the
/// titles in the order of their positions, and how many there are.
const FOLDED: &str =
    "(claim (entity :list/item {text entity}) {:the :app.list/item :cardinality :one})
(claim (entity :todo/title text) {:the :app.todo/title :cardinality :one})
(claim (entity :list/titles any) {:the :app.list/titles :cardinality :one})
(claim (entity :list/size natural) {:the :app.list/size :cardinality :one})
(deduce {:when   #{(?list :list/item {?position ?todo}) (?todo :todo/title ?title)}
         :assert #{(?list :list/titles (list ?title by: ?position))
                   (?list :list/size (count ?todo))}})";

/// A command declared, sent from a rule, received, and sent from a
/// handler.
const PING: &str = r#"(command (:demo/ping {:n text}) {:the :demo.test/ping})
(claim (entity :demo/heard text) {:the :demo.test/heard :cardinality :many})
(claim (entity :demo/go text) {:the :demo.test/go :cardinality :many})
(claim (entity :demo/button {:html any}) {:the :demo.test/button :cardinality :many})
(assert (?task :demo/heard ?n) (?task :demo/ping {:n ?n}))
(assert (:demo/ping {:n ?n}) (?x :demo/go ?n))
(view (?x :demo/button {:html ?view})
  (?x :demo/go ?n)
  (?view = [:button {:onclick (:demo/ping {:n ?n})}]))"#;

/// A command whose payload holds a member that may be missing, sent from
/// a rule and received under its invocation.
const SCHEDULE: &str = r#"(claim (entity :todo/due text) {:the :app.todo/due :cardinality :one})
(command (:todo/plan {:todo entity}) {:the :app.todo/plan})
(command (:todo/schedule {:todo entity :due (option text)})
  {:the :app.todo/schedule})
(claim (entity :todo/scheduled entity) {:the :app.todo/scheduled :cardinality :many})
(assert (:todo/schedule {:todo ?todo :due (option ?due)})
  (_ :todo/plan {:todo ?todo})
  (?todo :todo/due (option ?due)))
(assert (?todo :todo/scheduled ?task)
  (?task :todo/schedule {:todo ?todo}))"#;

/// What the round trip found of one fixture: for each rule, a line
/// naming what it holds.
fn round_trip(text: &str) -> Result<Vec<String>> {
    let trees = phase::read(text)?;
    let mut relations = Relations::new();
    let refused = phase::declare(&trees, &mut relations);
    ensure!(refused.is_empty(), "{refused:?}");
    let mut found = Vec::new();
    for tree in &trees {
        let Ok(Some(core)) = phase::expand(tree) else {
            continue;
        };
        let Ok(resolved) = phase::resolve(&core, &relations) else {
            continue;
        };
        let definition = resolved.primitive;
        let compiled = phase::compile(&definition).map_err(|error| anyhow!("{tree}: {error}"))?;
        let rules: Vec<&Step> = compiled
            .steps
            .iter()
            .filter(|step| matches!(step, Step::Deduce(_) | Step::Induce(_)))
            .collect();
        match rules.as_slice() {
            // A form with no fact premise is data, written once.
            [] => continue,
            [rule] => found.push(compare(&definition, rule)?),
            more => bail!("{tree} compiles to {} rules", more.len()),
        }
    }
    Ok(found)
}

/// The stored body of `rule`, read back and shown as a primitive form,
/// beside what it reads back as: its premises, and its writes.
fn stored(rule: &Step) -> Result<(Definition, Vec<Proposition>, Vec<Proposition>)> {
    match rule {
        Step::Deduce(rule) => {
            let back = DeductiveRule::read(&rule.encode())?;
            let descriptor = back
                .definition()
                .ok_or_else(|| anyhow!("a rule of writes"))?;
            let deduce = descriptor.deduce;
            Ok((
                engine::shown(
                    Kind::Deduce,
                    &deduce.when,
                    &deduce.unless,
                    &deduce.assert,
                    &[],
                )?,
                deduce.when,
                deduce.unless,
            ))
        }
        Step::Induce(rule) => {
            let back = InductiveRule::read(&rule.encode())?;
            let induce = back.descriptor().induce;
            Ok((
                engine::shown(
                    Kind::Induce,
                    &induce.when,
                    &induce.unless,
                    &induce.assert,
                    &induce.retract,
                )?,
                induce.when,
                induce.unless,
            ))
        }
        other => bail!("{other:?} is no rule"),
    }
}

/// The variables `trees` name.
fn variables<'a>(trees: impl IntoIterator<Item = &'a Syntax>) -> BTreeSet<String> {
    let mut names = Vec::new();
    for tree in trees {
        tree.variables(&mut names);
    }
    names.into_iter().collect()
}

/// `is` with `(option …)` taken off.
fn bare(is: &Syntax) -> &Syntax {
    match is.applies() {
        Some("option") => is
            .operand()
            .and_then(|operand| operand.items.first())
            .unwrap_or(is),
        _ => is,
    }
}

/// What identifies a fact as a member: its relation, selector, layer,
/// entity, whether it may be missing and whether it asks `deduced`, and
/// its value where the value is no record.
fn identity(fact: &Fact) -> String {
    let layer = match &fact.layer {
        Syntax::Blank => "_".to_string(),
        layer => match layer.as_label() {
            Some(label) if !label.ends_with(':') => format!("{label}:"),
            _ => layer.to_string(),
        },
    };
    let value = match bare(&fact.is) {
        Syntax::Map(_) | Syntax::Tuple(_) => "record".to_string(),
        value => value.to_string(),
    };
    format!(
        "{layer} {:?} {} of {} is {value} optional {} deduced {:?}",
        fact.selector,
        fact.the.form(),
        fact.of,
        fact.is.applies() == Some("option"),
        fact.deduced.as_ref().map(ToString::to_string)
    )
}

/// `text` with every variable's name taken off, a blank a variable: the
/// stored rule names its variables its own way, and one it uses once is
/// blank.
fn anonymous(text: &str) -> String {
    let boundary = |character: Option<char>| {
        character.is_none_or(|character| {
            character.is_whitespace() || matches!(character, '(' | ')' | '[' | ']' | '{' | '}')
        })
    };
    let characters: Vec<char> = text.chars().collect();
    let text: String = characters
        .iter()
        .enumerate()
        .map(|(at, character)| {
            let before = at.checked_sub(1).map(|at| characters[at]);
            let after = characters.get(at + 1).copied();
            match *character == '_' && boundary(before) && boundary(after) {
                true => '?',
                false => *character,
            }
        })
        .collect();
    let mut out = String::new();
    // A name may hold an index, `?invocation[0]`.
    let mut naming = false;
    let mut indexing = false;
    for character in text.chars() {
        if naming {
            match character {
                '[' => indexing = true,
                ']' if indexing => indexing = false,
                ')' | ']' | '}' | '(' | '"' => naming = false,
                character if character.is_whitespace() => naming = false,
                _ => {}
            }
            if naming {
                continue;
            }
        }
        out.push(character);
        if character == '?' {
            naming = true;
        }
    }
    out
}

/// The identities of `facts`, sorted, their variables unnamed.
fn identities<'a>(facts: impl IntoIterator<Item = &'a Fact>) -> Vec<String> {
    let mut all: Vec<String> = facts
        .into_iter()
        .map(|fact| anonymous(&identity(fact)))
        .collect();
    all.sort();
    all
}

/// The facts among `premises`.
fn facts(premises: &[Premise]) -> Vec<&Fact> {
    premises
        .iter()
        .filter_map(|premise| match premise {
            Premise::Fact(fact) => Some(&**fact),
            _ => None,
        })
        .collect()
}

/// The names of the formulas among `premises`, sorted.
fn formulas(premises: &[Premise]) -> Vec<String> {
    let mut names: Vec<String> = premises
        .iter()
        .filter_map(|premise| match premise {
            Premise::Formula { name, .. } => Some(name.clone()),
            _ => None,
        })
        .collect();
    names.sort();
    names
}

/// How many constraints and types are among `premises`.
fn constraints(premises: &[Premise]) -> usize {
    premises
        .iter()
        .filter(|premise| matches!(premise, Premise::Constraint { .. } | Premise::Type { .. }))
        .count()
}

/// How many of `premises` are equalities, `(?a = ?b)`.
fn equalities(premises: &[Premise]) -> usize {
    premises
        .iter()
        .filter(|premise| matches!(premise, Premise::Constraint { name, .. } if name == "="))
        .count()
}

/// Hold the rule `rule` that `definition` compiles to to it, member for
/// member, and name what it holds.
fn compare(definition: &Definition, rule: &Step) -> Result<String> {
    let (back, when, unless) = stored(rule)?;
    let form = definition.bare().form();

    // What must hold: each fact an attribute premise, each formula one of
    // its name, each constraint one, `!=` the absence of `==`.
    let unequal =
        |premise: &&Premise| matches!(premise, Premise::Constraint { name, .. } if name == "!=");
    let kept: Vec<Premise> = definition
        .when
        .iter()
        .filter(|premise| !unequal(premise))
        .cloned()
        .collect();

    // The three ways a rule could hold other than what it says, each
    // counted: an `==` beside a record, a constraint folded into a
    // write, a read of a cell a retraction takes back.
    let stored_equalities = equalities(&back.when);
    let written_equalities = equalities(&kept);
    let added = stored_equalities.saturating_sub(written_equalities);
    let folded = written_equalities.saturating_sub(stored_equalities);
    let wanted = identities(facts(&kept));
    let held = identities(facts(&back.when));
    let mut unread = held.clone();
    for wanted in &wanted {
        if let Some(at) = unread.iter().position(|held| held == wanted) {
            unread.remove(at);
        }
    }
    let reads = unread
        .iter()
        .filter(|identity| identity.contains("optional true"))
        .count();
    ensure!(
        (added, folded, reads) == (0, 0, 0),
        "{form}: +{added} record ==, -{folded} built, +{reads} retraction reads: {}",
        back.form()
    );

    // Each fact it says is one it reads, its value as written, and none
    // is left over.
    ensure!(
        held == wanted,
        "{form}: reads\n  {held:#?}\nwhere it says\n  {wanted:#?}"
    );
    ensure!(
        formulas(&back.when) == formulas(&kept),
        "{form}: its formulas {:?} where it says {:?}",
        formulas(&back.when),
        formulas(&kept)
    );
    ensure!(
        constraints(&back.when) == constraints(&kept),
        "{form}: {} constraints where it says {}: {}",
        constraints(&back.when),
        constraints(&kept),
        back.form()
    );
    ensure!(
        when.len() == kept.len(),
        "{form}: {} premises where it says {}",
        when.len(),
        kept.len()
    );

    // What must not hold.
    let negated = definition.unless.len() + definition.when.iter().filter(unequal).count();
    ensure!(
        unless.len() == negated,
        "{form}: {} negated premises where it says {negated}",
        unless.len()
    );
    ensure!(
        identities(facts(&back.unless)) == identities(facts(&definition.unless)),
        "{form}: the facts it must not read"
    );

    // What it writes: each fact a write of its relation, cardinality,
    // layer and value, a value no premise binds a blank.
    let bound = variables(kept.iter().map(Premise::form).collect::<Vec<_>>().iter());
    let writes = |facts: &[Fact], retract: bool| {
        let mut writes: Vec<String> = facts
            .iter()
            .map(|fact| {
                let layer = match &fact.layer {
                    Syntax::Blank => "_".to_string(),
                    layer => match layer.as_label() {
                        Some(label) if !label.ends_with(':') => format!("{label}:"),
                        _ => layer.to_string(),
                    },
                };
                let value = match bare(&fact.is) {
                    Syntax::Map(_) | Syntax::Tuple(_) => "record".to_string(),
                    Syntax::Variable(name) if retract && !bound.contains(name) => "_".into(),
                    value => value.to_string(),
                };
                anonymous(&format!(
                    "{layer} {:?} {} of {} is {value}",
                    fact.selector,
                    fact.the.form(),
                    fact.of
                ))
            })
            .collect();
        writes.sort();
        writes
    };
    ensure!(
        writes(&back.assert, false) == writes(&definition.assert, false),
        "{form}: it asserts {:?} where it says {:?}",
        writes(&back.assert, false),
        writes(&definition.assert, false)
    );
    ensure!(
        writes(&back.retract, true) == writes(&definition.retract, true),
        "{form}: it retracts {:?} where it says {:?}",
        writes(&back.retract, true),
        writes(&definition.retract, true)
    );
    Ok(format!(
        "{:?}: {} facts, {} formulas, {} constraints, {} unless; {} asserted, {} retracted; \
         +{added} record ==, +{reads} retraction reads, -{folded} built",
        definition.kind,
        facts(&kept).len(),
        formulas(&kept).len(),
        constraints(&kept),
        negated,
        definition.assert.len(),
        definition.retract.len(),
    ))
}

/// Every fixture's rules round trip, member for member; each line says
/// what one rule holds.
#[dialog_common::test]
fn it_reads_back_each_fixtures_rules_as_the_primitive_forms_they_were() -> Result<()> {
    for (name, text, rules) in [
        ("grocery", GROCERY, 3),
        ("haiku-todo", TODO, 3),
        ("toggle", TOGGLE, 1),
        ("pair", PAIR, 1),
        ("ping", PING, 3),
        ("schedule", SCHEDULE, 2),
        ("clear", CLEAR, 1),
        ("keyed", KEYED, 1),
        ("folded", FOLDED, 1),
        ("haiku-list", &format!("{TODO}\n{LISTED}"), 6),
    ] {
        let found = round_trip(text).map_err(|error| anyhow!("{name}: {error}"))?;
        println!("{name}:");
        for line in &found {
            println!("  {line}");
        }
        assert_eq!(found.len(), rules, "{name}: {found:#?}");
    }
    Ok(())
}

/// The facts `form`, a primitive form with no fact premise, writes, and
/// the facts the statements it compiles to show back
/// (`phase::engine::stated`), each sorted by its form.
fn written_and_stated(form: &str) -> Result<(Vec<String>, Vec<String>, Vec<Step>)> {
    let trees = phase::read(form)?;
    let [tree] = trees.as_slice() else {
        bail!("{form} is one form");
    };
    let definition = Definition::read(tree).map_err(|(_, error)| error)?;
    let compiled = phase::compile(&definition)?;
    let sorted = |facts: Vec<&Fact>| {
        let mut forms: Vec<String> = facts.iter().map(|fact| fact.form().to_string()).collect();
        forms.sort();
        forms
    };
    let written = sorted(
        definition
            .assert
            .iter()
            .chain(&definition.retract)
            .collect(),
    );
    let shown: Vec<Fact> = compiled.steps.iter().flat_map(engine::stated).collect();
    Ok((written, sorted(shown.iter().collect()), compiled.steps))
}

/// A form with no fact premise is written once, as data, not stored as
/// a rule: a rule with nothing to read is never woken. What is stored
/// is the statement of each fact it asserts, retracts or issues; shown
/// back, each is the fact that was written (a record's keys in order of
/// their written form, a map having no order of its own). A send as data has its
/// entity worked out from the constants it is sent with, so it is shown
/// about that entity, the same however often it is sent.
#[dialog_common::test]
fn it_shows_a_form_with_no_fact_premise_back_as_it_was_written() -> Result<()> {
    for form in [
        r#"(induce {:assert #{(:memory claim/one {:the :demo.grocery/name :of item:1 :is "milk"})
                             (:memory claim/many {:the :demo.grocery/done :of item:1 :is false})}})"#,
        r#"(induce {:retract #{(:memory claim/many {:the :demo.grocery/done :of item:1 :is false})}})"#,
        r#"(induce {:assert #{(:memory claim/one {:the :demo.grocery/item :of item:1
                                                  :is {:done false :name "milk"}})}})"#,
    ] {
        let (written, shown, steps) = written_and_stated(form)?;
        ensure!(
            steps
                .iter()
                .all(|step| matches!(step, Step::Assert(_) | Step::Retract(_) | Step::Issue(_))),
            "{form}: {steps:?}"
        );
        assert_eq!(shown, written, "{form}");
    }
    let send = r#"(induce {:when   #{({:relation :demo.test/ping :payload {:n "1"}} entity/from ?invocation)}
                          :assert #{(:control claim/many {:the :demo.test/ping :of ?invocation :is {:n "1"}})}})"#;
    let (written, shown, steps) = written_and_stated(send)?;
    let [Step::Issue(statement)] = steps.as_slice() else {
        bail!("{send}: {steps:?}");
    };
    let entity = format!("{}", statement.this);
    assert_eq!(
        shown,
        written
            .iter()
            .map(|fact| fact.replace("?invocation", &entity))
            .collect::<Vec<_>>(),
        "{send}"
    );
    let (_, again, _) = written_and_stated(send)?;
    assert_eq!(again, shown, "{send}: one entity however often it is sent");
    Ok(())
}
