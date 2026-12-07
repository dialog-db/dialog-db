//! The round trip of a primitive form through the engine: each `deduce`
//! and `induce` a fixture resolves to compiles to one engine rule, whose
//! stored body, read back and shown as a primitive form
//! (`phase::engine::shown`), holds what the form holds member for
//! member: a fact an attribute premise of its relation, cardinality,
//! layer, entity and value, a formula a formula premise of its name, a
//! constraint a constraint, and each asserted or retracted fact a write
//! of its relation, cardinality and layer.
//!
//! Where the engine cannot say a member as one premise, the compiled
//! rule holds what the engine says it with instead, and the proof counts
//! it as that, so a member gained or lost elsewhere fails it:
//!
//! - a record where an attribute premise's value or `entity/from`'s
//!   input stands is a variable there, and an `==` of the variable with
//!   the record's pattern beside it: a premise's term is no pattern;
//! - a retraction of a value no premise binds reads the claims it takes
//!   back, optionally: a write retracts a value, not every value;
//! - a record a constraint builds and only a write holds, `(?view =
//!   [:li …])`, is built in the write and is no premise: the engine
//!   refuses a write of a variable only an equality binds.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Result, anyhow, bail, ensure};
use dialog_notation::Step;
use dialog_notation::Syntax;
use dialog_notation::phase::{self, Definition, Fact, Kind, Premise, Relations, engine};
use dialog_query::constraint::Constraint;
use dialog_query::{DeductiveRule, InductiveRule, Proposition};

/// Bob's grocery list.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// The todo list.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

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

/// `identity` with its value said as a record's.
fn unvalued(identity: &str) -> String {
    let (head, tail) = identity.split_once(" is ").unwrap_or((identity, ""));
    let tail = tail.split_once(" optional ").map_or("", |(_, tail)| tail);
    format!("{head} is record optional {tail}")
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

/// Whether `premise` is a constraint building a record only a write
/// holds, which compiles into the write.
fn built(definition: &Definition, at: usize) -> bool {
    let Premise::Constraint {
        left: Syntax::Variable(name),
        name: equal,
        right: Syntax::Map(_) | Syntax::Tuple(_),
    } = &definition.when[at]
    else {
        return false;
    };
    let elsewhere = definition
        .when
        .iter()
        .enumerate()
        .filter(|(other, _)| *other != at)
        .map(|(_, premise)| premise.form())
        .chain(definition.unless.iter().map(Premise::form))
        .any(|form| variables([&form]).contains(name));
    let written = definition
        .assert
        .iter()
        .any(|fact| variables([&fact.form()]).contains(name));
    equal == "=" && !elsewhere && written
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
        .enumerate()
        .filter(|(at, premise)| !built(definition, *at) && !unequal(premise))
        .map(|(_, premise)| premise.clone())
        .collect();
    let folded = definition.when.len()
        - kept.len()
        - definition
            .when
            .iter()
            .filter(|premise| unequal(premise))
            .count();
    let records = facts(&kept)
        .into_iter()
        .chain(&definition.assert)
        .chain(&definition.retract)
        .filter(|fact| matches!(bare(&fact.is), Syntax::Map(_) | Syntax::Tuple(_)))
        .count()
        + kept
            .iter()
            .filter(|premise| {
                matches!(premise, Premise::Formula { name, input: Syntax::Map(_), .. }
                    if name == "entity/from")
            })
            .count();
    let bound = variables(kept.iter().map(Premise::form).collect::<Vec<_>>().iter());
    let unbound: Vec<&Fact> = definition
        .retract
        .iter()
        .filter(|fact| match bare(&fact.is) {
            Syntax::Blank => true,
            Syntax::Variable(name) => !bound.contains(name),
            _ => false,
        })
        .collect();

    let shown_facts = facts(&back.when);
    let wanted = identities(facts(&kept));
    let mut held = identities(shown_facts.iter().copied());
    // A retraction's read of what it takes back is a fact of the
    // retracted relation, optional.
    for fact in &unbound {
        let read = held
            .iter()
            .position(|identity| {
                identity.contains(&anonymous(&fact.the.form().to_string()))
                    && identity.contains("optional true")
            })
            .ok_or_else(|| anyhow!("{form}: no read of what {} retracts", fact.form()))?;
        held.remove(read);
    }
    // Each fact it says is one it reads, a record value a variable in
    // its place, and none is left over.
    let mut unmatched = held.clone();
    for wanted in &wanted {
        let at = unmatched
            .iter()
            .position(|held| {
                held == wanted || (wanted.contains(" is record ") && &unvalued(held) == wanted)
            })
            .ok_or_else(|| anyhow!("{form}: reads no\n  {wanted}\namong\n  {held:#?}"))?;
        unmatched.remove(at);
    }
    ensure!(
        unmatched.is_empty(),
        "{form}: reads facts it does not say: {unmatched:#?}"
    );
    ensure!(
        formulas(&back.when) == formulas(&kept),
        "{form}: its formulas {:?} where it says {:?}",
        formulas(&back.when),
        formulas(&kept)
    );
    let equalities = when
        .iter()
        .filter(|proposition| {
            matches!(
                proposition,
                Proposition::Constraint(Constraint::Equality(_))
            )
        })
        .count();
    ensure!(
        constraints(&back.when) == constraints(&kept) + records,
        "{form}: {} constraints where it says {} and holds {records} records ({equalities} ==): {}",
        constraints(&back.when),
        constraints(&kept),
        back.form()
    );
    ensure!(
        when.len() == kept.len() + records + unbound.len(),
        "{form}: {} premises where it says {}, with {records} records and {} retractions",
        when.len(),
        kept.len(),
        unbound.len()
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

    // What it writes: each fact a write of its relation, cardinality and
    // layer.
    let writes = |facts: &[Fact]| {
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
                anonymous(&format!(
                    "{layer} {:?} {} of {}",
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
        writes(&back.assert) == writes(&definition.assert),
        "{form}: it asserts {:?} where it says {:?}",
        writes(&back.assert),
        writes(&definition.assert)
    );
    ensure!(
        writes(&back.retract) == writes(&definition.retract),
        "{form}: it retracts {:?} where it says {:?}",
        writes(&back.retract),
        writes(&definition.retract)
    );
    Ok(format!(
        "{:?}: {} facts, {} formulas, {} constraints, {} unless; {} asserted, {} retracted; \
         +{records} record ==, +{} retraction reads, -{folded} built",
        definition.kind,
        facts(&kept).len(),
        formulas(&kept).len(),
        constraints(&kept),
        negated,
        definition.assert.len(),
        definition.retract.len(),
        unbound.len(),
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
