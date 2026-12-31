//! The round trip of a primitive form through the engine: each `deduce`
//! and `induce` a fixture resolves to compiles to one engine rule, whose
//! stored body, read back and shown as a primitive form
//! (`phase::engine::shown`), is the form written, compared whole: every
//! member, and in each every cell, record, type, `... _`, layer and
//! `:deduced`. A form that stands for several rules, a view whose markup
//! repeats a part, resolves to a primitive form for each, and each is
//! compared once.
//!
//! What may differ is what the engine does not keep: the names of
//! variables (the comparison pairs each variable written with one shown,
//! one for one), a variable a premise names once, which binds nothing
//! and is stored as `_`, and the order of what has none (the members of
//! a set, the entries of a record). One normalisation is applied, by the
//! maintainer's decision of 2026-12-07: a record a fact reads is open
//! whether `... _` is written or not ([`open_reads`]).
//!
//! A claim declares and is stored as no rule, so no claim is among what
//! the rules are compared with. Each claim a fixture writes is shown back
//! too, and compared whole with what was written, with one normalisation
//! of its own, also the maintainer's of 2026-12-07: a head written in the
//! older spelling, `(entity :grocery/done boolean)`, is shown in the new
//! one, `(:grocery/done boolean)` ([`in_new_head`]). A claim written in
//! the new head shows back as written, and nothing else of a claim is
//! normalised.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use anyhow::{Result, anyhow, bail, ensure};
use dialog_notation::Step;
use dialog_notation::Syntax;
use dialog_notation::phase::{self, Definition, Fact, Kind, Relations, engine};
use dialog_query::{DeductiveRule, InductiveRule};

/// Bob's grocery list.
const GROCERY: &str = include_str!("fixtures/grocery.clj");

/// The todo list.
const TODO: &str = include_str!("fixtures/haiku-todo.clj");

/// The haiku todo list's view of a list, whose markup repeats a row for
/// each task: two rules of one form, the deduction folding the rows by
/// position and the one drawing the list around them; and a removal and
/// a move.
const LISTED: &str = include_str!("fixtures/haiku-list.clj");

/// The toggle written with its retraction.
const TOGGLE: &str = "(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(induce {:when    #{(_ :grocery/toggle! {:item ?item})
                    (?item :grocery/done* ?done)
                    (?done boolean-not ?flipped)}
         :retract #{(?item :grocery/done* ?done)}
         :assert  #{(?item :grocery/done* ?flipped)}})";

/// A node's entries and the parts of their keys, read of the tree, and a node
/// that must not be of a kind.
const TREE: &str = "(concept :look/open :the demo.look/open :as entity)
(concept :entry/part :the demo.entry/part :as text)
(deduce {:when   #{(_ :look/open* ?node)
                   (?node tree-entry {:entry ?entry :key ?key})
                   (?key key-part {:kind \"attribute\" :text ?text})
                   (unless (?node tree-node {:kind \"index\"}))}
         :assert #{(?entry :entry/part* ?text)}})";

/// A rule writing two entities from one match.
const PAIR: &str = r#"(concept :pair/left :the demo.pair/left :as text)
(concept :pair/right :the demo.pair/right :as text)
(concept :pair/with :the demo.pair/with :as entity)
(induce {:when   #{(?a :pair/with* ?b)}
         :assert #{(?a :pair/right* "seen") (?b :pair/left* "seen")}})"#;

/// A retraction of whatever a cell holds, in the layer it names.
const CLEAR: &str = "(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/clear :the demo.grocery/clear :as {:item entity})
(induce {:when    #{(_ :grocery/clear! {:item ?item})}
         :retract #{(:memory claim-many {:the :demo.grocery/done :of ?item :is _})}})";

/// A read of a keyed collection's entries, each by its key.
const KEYED: &str = "(concept :list/item :the app.list.item :as {text entity})
(concept :todo/listed :the app.todo/listed :as text)
(induce {:when   #{(?list :list/item {?position ?todo})}
         :assert #{(?todo :todo/listed* ?position)}})";

/// A deduction folding its writes' values over each list's entries: the
/// titles in the order of their positions, and how many there are.
const FOLDED: &str = "(concept :list/item :the app.list.item :as {text entity})
(concept :todo/title :the app.todo/title :as text)
(concept :list/titles :the app.list/titles :as any)
(concept :list/size :the app.list/size :as natural)
(deduce {:when   #{(?list :list/item {?position ?todo}) (?todo :todo/title ?title)}
         :assert #{(?list :list/titles (list ?title :by ?position))
                   (?list :list/size (count ?todo))}})";

/// A record read with no `...`, a typed member among them, which is
/// stored open ([`open_reads`]); and one with `... _`, a member typed and
/// blank.
const RECORDS: &str = r#"(induce {:when   #{(_ claim-many {:the :demo.grocery/item :of ?item
                                         :is {:title (text ?title) :done true}})}
         :assert #{(:memory claim-many {:the :demo.grocery/title :of ?item :is ?title})}})
(induce {:when   #{(_ claim-many {:the :demo.grocery/item :of ?item
                                         :is {:title (text ?title) :done (boolean _) ... _}})}
         :assert #{(:memory claim-many {:the :demo.grocery/name :of ?item :is ?title})}})"#;

/// A sized number type wherever a premise says one: a member of a record,
/// one that may be missing, and a type alone, which must hold or must not.
const SIZED: &str = r#"(induce {:when   #{(_ claim-many {:the :demo.grocery/item :of ?item
                                         :is {:count (natural8 ?count)
                                              :rest (option (integer16 ?rest))}})}
         :assert #{(:memory claim-many {:the :demo.grocery/pair :of ?item
                                       :is {:count ?count :rest (option ?rest)}})}})
(induce {:when   #{(_ claim-many {:the :demo.grocery/count :of ?item :is ?count})
                   (_ claim-many {:the :demo.grocery/price :of ?item :is ?price})
                   (natural8 ?count)
                   (unless (integer8 ?price))}
         :assert #{(:memory claim-many {:the :demo.grocery/sum :of ?item :is [?count ?price]})}})"#;

/// A command declared, sent from a rule, received, and sent from a
/// handler.
const PING: &str = r#"(concept :demo/ping :the demo.test/ping :as {:n text})
(concept :demo/heard :the demo.test/heard :as text)
(concept :demo/go :the demo.test/go :as text)
(concept :demo/button :the demo.test/button :as {:html any})
(induce {:when   #{(?task :demo/ping! {:n ?n})}
         :assert #{(?task :demo/heard* ?n)}})
(induce {:when   #{(?x :demo/go ?n)}
         :assert #{(:demo/ping! {:n ?n})}})
(view/html (?x :demo/button ?view)
  (?x :demo/go ?n)
  (?view = [:button {:onclick (:demo/ping! {:n ?n})}]))"#;

/// A command whose payload holds a member that may be missing, sent from
/// a rule and received under its invocation.
const SCHEDULE: &str = r#"(concept :todo/due :the app.todo/due :as text)
(concept :todo/plan :the app.todo/plan :as {:todo entity})
(concept :todo/schedule :the app.todo/schedule
  :as {:todo entity :due (option text)})
(concept :todo/scheduled :the app.todo/scheduled :as entity)
(induce {:when   #{(_ :todo/plan! {:todo ?todo})
                   (?todo :todo/due (option ?due))}
         :assert #{(:todo/schedule! {:todo ?todo :due (option ?due)})}})
(induce {:when   #{(?task :todo/schedule! {:todo ?todo})}
         :assert #{(?todo :todo/scheduled* ?task)}})"#;

/// What the round trip found of one fixture: for each rule, a line
/// naming what it holds.
fn round_trip(text: &str) -> Result<Vec<Result<String>>> {
    let trees = phase::read(text)?;
    let mut relations = Relations::new();
    let refused = phase::declare(&trees, &mut relations);
    ensure!(refused.is_empty(), "{refused:?}");
    let mut found = Vec::new();
    for tree in &trees {
        // What is said of a form is no part of what it expands to.
        let tree = match tree {
            Syntax::Said(form, _) => form,
            tree => tree,
        };
        // A form may stand for several rules, a view that repeats a part
        // of its markup for two: each is compared with the primitive
        // form it was, once.
        let Ok(cores) = phase::expand_all(tree) else {
            continue;
        };
        for core in cores {
            let Ok(resolved) = phase::resolve(&core, &relations) else {
                continue;
            };
            let definition = resolved.primitive;
            let compiled =
                phase::compile(&definition).map_err(|error| anyhow!("{tree}: {error}"))?;
            let rules: Vec<&Step> = compiled
                .steps
                .iter()
                .filter(|step| matches!(step, Step::Deduce(_) | Step::Induce(_)))
                .collect();
            match rules.as_slice() {
                // A form with no fact premise is data, written once.
                [] => continue,
                [rule] => found.push(compare(&definition, rule)),
                more => bail!("{tree} compiles to {} rules", more.len()),
            }
        }
    }
    Ok(found)
}

/// `shown` with the attribute `rule` fires on, as an effect writes it:
/// `:on`, part of what the rule is, which its body holds beside what it
/// reads and writes.
fn labeled(mut shown: Definition, rule: &InductiveRule) -> Result<Definition> {
    if let Some(trigger) = &rule.label().trigger {
        let relations: Vec<String> = (trigger.relations())
            .map(|relation| format!(":{relation}"))
            .collect();
        let on = match relations.as_slice() {
            [one] => one.clone(),
            several => format!("#{{{}}}", several.join(" ")),
        };
        let [keyword] = dialog_notation::parse(&on)?
            .try_into()
            .map_err(|_| anyhow!("one form"))?;
        shown.keys.push(("on".into(), keyword));
    }
    Ok(shown)
}

/// The stored body of `rule`, read back and shown as a primitive form,
/// beside what it reads back as: its premises, and its writes.
fn stored(rule: &Step) -> Result<Definition> {
    match rule {
        Step::Deduce(rule) => {
            let back = DeductiveRule::read(&rule.encode())?;
            let descriptor = back
                .definition()
                .ok_or_else(|| anyhow!("a rule of writes"))?;
            let deduce = descriptor.deduce;
            Ok(engine::shown(
                Kind::Deduce,
                &deduce.when,
                &deduce.unless,
                &deduce.assert,
                &[],
            )?)
        }
        Step::Induce(rule) => {
            let back = InductiveRule::read(&rule.encode())?;
            let induce = back.descriptor().induce;
            labeled(
                engine::shown(
                    Kind::Induce,
                    &induce.when,
                    &induce.unless,
                    &induce.assert,
                    &induce.retract,
                )?,
                &back,
            )
        }
        other => bail!("{other:?} is no rule"),
    }
}

/// A pairing of the variables of the form written with those of the form
/// shown back, one for one: a name the engine gives a variable is its
/// own, so two forms are the same where one is the other with each
/// variable renamed and no two renamed to one.
#[derive(Clone, Default)]
struct Renaming {
    written: BTreeMap<String, String>,
    shown: BTreeMap<String, String>,
}

impl Renaming {
    /// Pair `written` with `shown`, where neither is paired with another.
    fn pair(&mut self, written: &str, shown: &str) -> bool {
        match (self.written.get(written), self.shown.get(shown)) {
            (None, None) => {
                self.written.insert(written.into(), shown.into());
                self.shown.insert(shown.into(), written.into());
                true
            }
            (Some(paired), Some(back)) => paired == shown && back == written,
            _ => false,
        }
    }
}

/// The renamings under which `written` is `shown`: every node the same,
/// a variable the variable it is renamed to, `_` only `_`. What has no
/// order (the entries of a map, a record's and a set's among them, and an
/// application's named parts) is matched in any order; what has one (a
/// list, an application's items) in its order.
fn same(written: &Syntax, shown: &Syntax, renaming: Renaming) -> Vec<Renaming> {
    match (written, shown) {
        (Syntax::Variable(left), Syntax::Variable(right)) => {
            let mut renaming = renaming;
            match renaming.pair(left, right) {
                true => vec![renaming],
                false => Vec::new(),
            }
        }
        (Syntax::Blank, Syntax::Blank) => vec![renaming],
        (Syntax::Constant(left), Syntax::Constant(right)) if left == right => vec![renaming],
        (Syntax::Reference(left), Syntax::Reference(right)) if left == right => vec![renaming],
        // A list written with no variable in it, `[]` among them, is
        // stored as the constant it builds and shown back as that
        // constant, which prints as what was written.
        (Syntax::Tuple(_), Syntax::Constant(_)) | (Syntax::Constant(_), Syntax::Tuple(_))
            if written.to_string() == shown.to_string() =>
        {
            vec![renaming]
        }
        (Syntax::Tuple(left), Syntax::Tuple(right)) => in_order(left, right, renaming),
        (Syntax::Map(left), Syntax::Map(right)) => {
            let entry =
                |(key, value): &(Syntax, Syntax)| Syntax::Tuple(vec![key.clone(), value.clone()]);
            let left: Vec<Syntax> = left.iter().map(entry).collect();
            let right: Vec<Syntax> = right.iter().map(entry).collect();
            in_any_order(&left, &right, renaming)
        }
        (Syntax::Application(left, written), Syntax::Application(right, shown))
            if written.terms.keys().eq(shown.terms.keys()) =>
        {
            let named = |parameters: &dialog_notation::Parameters| -> Vec<Syntax> {
                parameters.terms.values().cloned().collect()
            };
            same(left, right, renaming)
                .into_iter()
                .flat_map(|renaming| in_order(&written.items, &shown.items, renaming))
                .flat_map(|renaming| in_order(&named(written), &named(shown), renaming))
                .collect()
        }
        _ => Vec::new(),
    }
}

/// The renamings under which each of `written` is the one of `shown` in
/// its place.
fn in_order(written: &[Syntax], shown: &[Syntax], renaming: Renaming) -> Vec<Renaming> {
    if written.len() != shown.len() {
        return Vec::new();
    }
    let mut found = vec![renaming];
    for (left, right) in written.iter().zip(shown) {
        found = found
            .into_iter()
            .flat_map(|renaming| same(left, right, renaming))
            .collect();
    }
    found
}

/// A renaming under which each of `written` is one of `shown` and each
/// of `shown` one of `written`: the same members, in any order.
fn in_any_order(written: &[Syntax], shown: &[Syntax], renaming: Renaming) -> Vec<Renaming> {
    if written.len() != shown.len() {
        return Vec::new();
    }
    let Some((first, rest)) = written.split_first() else {
        return vec![renaming];
    };
    for at in 0..shown.len() {
        for paired in same(first, &shown[at], renaming.clone()) {
            let mut others = shown.to_vec();
            others.remove(at);
            let found = in_any_order(rest, &others, paired);
            if !found.is_empty() {
                return found;
            }
        }
    }
    Vec::new()
}

/// `form` with each variable of `once` a blank. A variable a rule names
/// once binds nothing anything else reads, so it matches what `_`
/// matches, and the engine stores it as `_` (`rule::canonical`, "a body
/// variable used once"): a name, not a member, and names are not kept.
fn blanked(form: &Syntax, once: &[String]) -> Syntax {
    let all = |forms: &[Syntax]| forms.iter().map(|form| blanked(form, once)).collect();
    match form {
        Syntax::Variable(name) if once.contains(name) => Syntax::Blank,
        Syntax::Tuple(items) => Syntax::Tuple(all(items)),
        Syntax::Map(entries) => Syntax::Map(
            entries
                .iter()
                .map(|(key, value)| (blanked(key, once), blanked(value, once)))
                .collect(),
        ),
        Syntax::Application(operator, operand) => Syntax::Application(
            Box::new(blanked(operator, once)),
            dialog_notation::Parameters {
                items: all(&operand.items),
                terms: operand
                    .terms
                    .iter()
                    .map(|(name, term)| (name.clone(), blanked(term, once)))
                    .collect(),
            },
        ),
        other => other.clone(),
    }
}

/// The one normalisation of what was written, "open, marker written or
/// not": a record a fact reads, in a premise's `:is`, is open, taking
/// members it does not name, whether the author wrote `... _` or not.
/// The maintainer decided so on 2026-12-07: a record in a fact pattern is
/// open by default and needs no marker. So `definition` is compared with
/// `... _` added to every such record that has no `...`, and to nothing
/// else (a record built, in a write, `entity-from` or `==`, is closed and
/// compared as written).
fn open_reads(definition: &Definition) -> Definition {
    fn opened(value: &Syntax) -> Syntax {
        match value {
            Syntax::Map(entries) => {
                let rest = |key: &Syntax| matches!(key, Syntax::Reference(name) if name == "...");
                let mut entries: Vec<(Syntax, Syntax)> = entries
                    .iter()
                    .map(|(key, value)| match rest(key) {
                        true => (key.clone(), value.clone()),
                        false => (key.clone(), opened(value)),
                    })
                    .collect();
                if !entries.iter().any(|(key, _)| rest(key)) {
                    entries.push((Syntax::Reference("...".into()), Syntax::Blank));
                }
                Syntax::Map(entries)
            }
            Syntax::Tuple(items) => Syntax::Tuple(items.iter().map(opened).collect()),
            other => other.clone(),
        }
    }
    let open = |premises: &[phase::Premise]| -> Vec<phase::Premise> {
        premises
            .iter()
            .map(|premise| match premise {
                phase::Premise::Fact(fact) => phase::Premise::Fact(Box::new(Fact {
                    is: opened(&fact.is),
                    ..(**fact).clone()
                })),
                other => other.clone(),
            })
            .collect()
    };
    Definition {
        when: open(&definition.when),
        unless: definition.unless.iter().map(|fact| open(fact)).collect(),
        ..definition.clone()
    }
}

/// Every member of `definition`, as one set: its kind, each premise,
/// each premise of an `unless`, each fact asserted and each retracted, under
/// the name of the part it stands in.
fn members(definition: &Definition) -> Vec<Syntax> {
    let under =
        |part: &str, form: Syntax| Syntax::Tuple(vec![Syntax::Reference(part.into()), form]);
    let mut all = vec![under(
        "kind",
        Syntax::Reference(format!("{:?}", definition.kind)),
    )];
    all.extend(
        definition
            .when
            .iter()
            .map(|premise| under("when", premise.form())),
    );
    all.extend(definition.unless.iter().map(|fact| {
        // A fact of several relations is one premise, whatever order
        // its relations stand in.
        let mut forms: Vec<Syntax> = fact.iter().map(phase::Premise::form).collect();
        forms.sort_by_cached_key(ToString::to_string);
        under("unless", Syntax::Tuple(forms))
    }));
    all.extend(
        definition
            .assert
            .iter()
            .map(|fact| under("assert", fact.form())),
    );
    all.extend(
        definition
            .retract
            .iter()
            .map(|fact| under("retract", fact.form())),
    );
    all
}

/// Hold the rule `rule` that `definition` compiles to to it: the stored
/// rule, shown back as a primitive form, is the form written, member for
/// member and cell for cell (every fact's layer, selector, relation,
/// entity, value and `:deduced`, every record's members, types and
/// whether it is open, every formula and constraint with its terms), but
/// for the names of its variables and the order of what has none.
fn compare(definition: &Definition, rule: &Step) -> Result<String> {
    let back = stored(rule)?;
    let written = open_reads(&definition.bare());
    let members_written = members(&written);
    let mut named = Vec::new();
    for member in &members_written {
        member.variables(&mut named);
    }
    let once: Vec<String> = named
        .iter()
        .filter(|name| named.iter().filter(|other| other == name).count() == 1)
        .cloned()
        .collect();
    // Only in a premise: a write's value no premise binds names nothing,
    // and is `_` where the author means whatever the cell holds.
    let premise = |member: &Syntax| {
        matches!(member, Syntax::Tuple(parts)
            if matches!(parts.first(), Some(Syntax::Reference(part)) if part == "when" || part == "unless"))
    };
    let members_written: Vec<Syntax> = members_written
        .iter()
        .map(|member| match premise(member) {
            true => blanked(member, &once),
            false => member.clone(),
        })
        .collect();
    ensure!(
        !in_any_order(&members_written, &members(&back), Renaming::default()).is_empty(),
        "the stored rule is not the form written:\n    written {}\n    shown   {}",
        written.form(),
        back.form()
    );
    Ok(back.form().to_string())
}

/// Every fixture's rules round trip, member for member; each line says
/// what one rule holds.
#[dialog_common::test]
fn it_reads_back_each_fixtures_rules_as_the_primitive_forms_they_were() -> Result<()> {
    let mut differ = Vec::new();
    for (name, text, rules) in [
        // Its view is kept as a shape: no rule of it is stored.
        ("grocery", GROCERY, 2),
        ("haiku-todo", TODO, 5),
        ("toggle", TOGGLE, 1),
        ("tree", TREE, 1),
        ("pair", PAIR, 1),
        ("ping", PING, 2),
        ("schedule", SCHEDULE, 2),
        ("clear", CLEAR, 1),
        ("keyed", KEYED, 1),
        ("folded", FOLDED, 1),
        ("sized", SIZED, 2),
        // Its view repeats, and is kept as a shape: no rule of it is stored.
        ("haiku-list", &format!("{TODO}\n{LISTED}"), 7),
        ("records", RECORDS, 2),
    ] {
        let found = round_trip(text).map_err(|error| anyhow!("{name}: {error}"))?;
        println!("{name}:");
        for line in &found {
            match line {
                Ok(form) => println!("  same: {form}"),
                Err(error) => {
                    println!("  DIFFERS: {error}");
                    differ.push(format!("{name}: {error}"));
                }
            }
        }
        assert_eq!(found.len(), rules, "{name}: {found:#?}");
    }
    ensure!(differ.is_empty(), "{}", differ.join("\n"));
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
        r#"(induce {:assert #{(:memory claim-one {:the :demo.grocery/name :of item:1 :is "milk"})
                             (:memory claim-many {:the :demo.grocery/done :of item:1 :is false})}})"#,
        r#"(induce {:retract #{(:memory claim-many {:the :demo.grocery/done :of item:1 :is false})}})"#,
        r#"(induce {:assert #{(:memory claim-one {:the :demo.grocery/item :of item:1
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
    let send = r#"(induce {:when   #{({:relation :demo.test/ping :payload {:n "1"}} entity-from ?invocation)}
                          :assert #{(:channel claim-many {:the :demo.test/ping :of ?invocation :is {:n "1"}})}})"#;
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

/// A retraction of a variable no premise binds is refused, naming `_`:
/// the variable names nothing, so the rule would store a blank and show
/// back other than written. `_` says it, and shows back as written
/// (the `clear` fixture).
#[dialog_common::test]
fn it_refuses_a_retraction_of_a_variable_no_premise_binds() -> Result<()> {
    let form = r#"(induce {:when    #{(:channel claim-many {:the :demo.grocery/clear :of _
                                                       :is {:item (entity ?item) ... _}})}
                          :retract #{(:memory claim-many {:the :demo.grocery/done :of ?item
                                                          :is ?gone})}})"#;
    let trees = phase::read(form)?;
    let [tree] = trees.as_slice() else {
        bail!("{form} is one form");
    };
    let definition = Definition::read(tree).map_err(|(_, error)| error)?;
    let refused = phase::compile(&definition);
    assert!(
        matches!(&refused, Err(dialog_notation::Error::Refused(message))
            if message.contains("?gone") && message.contains("write `_`")),
        "{refused:?}"
    );
    Ok(())
}

/// A write builds the record it writes, so it has no member to leave
/// open: a write of `{:title ?title ... _}` is refused. Only a record a
/// fact reads is open.
#[dialog_common::test]
fn it_refuses_a_write_of_an_open_record() -> Result<()> {
    let form = r#"(induce {:when   #{(_ claim-many {:the :demo.grocery/entry :of ?item
                                                    :is {:title ?title}})}
                          :assert #{(:memory claim-many {:the :demo.grocery/copy :of ?item
                                                         :is {:title ?title ... _}})}})"#;
    let trees = phase::read(form)?;
    let [tree] = trees.as_slice() else {
        bail!("{form} is one form");
    };
    let definition = Definition::read(tree).map_err(|(_, error)| error)?;
    let refused = phase::compile(&definition);
    assert!(
        matches!(&refused, Err(dialog_notation::Error::Refused(message))
            if message.contains("demo.grocery/copy")
                && message.contains("a pattern with no blank, which a write builds")),
        "{refused:?}"
    );
    Ok(())
}

/// Every claim a fixture writes, read and shown back
/// ([`phase::Claim::spelled`]), is the form written, compared whole: its
/// name, type, attribute and description. The form it is known by
/// ([`phase::Claim::form`]) reads as the same claim.
#[dialog_common::test]
fn it_shows_each_fixtures_claims_back_as_they_were_written() -> Result<()> {
    for (name, text, claims) in [
        ("grocery", GROCERY, 6),
        ("haiku-todo", TODO, 18),
        ("toggle", TOGGLE, 3),
        ("pair", PAIR, 3),
        ("keyed", KEYED, 2),
        ("ping", PING, 4),
        ("schedule", SCHEDULE, 4),
    ] {
        let mut shown = 0;
        for tree in phase::read(text)?
            .iter()
            .filter(|tree| tree.applies() == Some("concept"))
        {
            let claim =
                phase::Claim::read(tree).map_err(|(_, error)| anyhow!("{name}: {error}"))?;
            let back = claim.spelled().to_string();
            ensure!(!back.contains("(entity"), "{name}: {back}");
            let reparsed = |form: &Syntax| -> Result<Syntax> {
                let text = form.to_string();
                dialog_notation::parse(&text)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| anyhow!("{text} is no form"))
            };
            let written = reparsed(tree)?;
            ensure!(
                !same(&written, &reparsed(&claim.spelled())?, Renaming::default()).is_empty(),
                "{name}: the claim is not shown as written:\n    written {written}\n    shown   {back}"
            );
            let again = phase::Claim::read(&reparsed(&claim.spelled())?)
                .map_err(|(_, error)| anyhow!("{name}: {error}"))?;
            assert_eq!(again, claim, "{name}");
            shown += 1;
        }
        assert_eq!(shown, claims, "{name}");
    }
    Ok(())
}
