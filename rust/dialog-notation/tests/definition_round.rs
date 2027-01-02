//! Every rule goes to its canonical value and back: the definition the engine
//! runs it by, written as a value, read and lowered to a rule, is the
//! definition of that rule (#1663). The definition the notation makes of what was
//! written is read back as it is, and lowers (#1664).

use std::collections::BTreeMap;

use dialog_notation::{Analyzer, Checked, Step, compiler::check};
use dialog_query::Value;
use dialog_query::definition::{BuildError, Definition, Lowered, Unsayable};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What a rule came to: back as it was, or without a definition because it
/// holds a pattern only a rule about syntax has words for.
#[derive(PartialEq)]
enum Came {
    Back,
    Pattern,
}

fn definition(step: &Step) -> Option<Result<Definition, BuildError>> {
    match step {
        Step::Deduce(rule) => Some(Definition::try_from(&rule.rule)),
        Step::Induce(rule) => Some(Definition::try_from(&rule.rule)),
        _ => None,
    }
}

/// The definitions the notation made of the rules `step` installs, of what was
/// written, the levels of a shaped rule too.
fn written(step: &Step) -> Vec<&Option<Definition>> {
    match step {
        Step::Deduce(rule) => vec![&rule.definition],
        Step::Induce(rule) => vec![&rule.definition],
        Step::Shaped(shaped) => shaped.stored.iter().map(|rule| &rule.definition).collect(),
        _ => Vec::new(),
    }
}

/// Takes `definition` to its canonical value and back.
fn goes_round(definition: &Definition) -> Result<(), String> {
    let value = definition
        .canonical()
        .map_err(|error| format!("no canonical value: {error}: {definition:?}"))?;
    let read = Definition::read(&value).map_err(|error| format!("unread: {error}"))?;
    let lowered = read
        .lower()
        .map_err(|error| format!("not lowered: {error}: {value:?}"))?;
    let again = match lowered {
        Lowered::Deduce(rule) => Definition::try_from(rule.as_ref()),
        Lowered::Induce(rule) => Definition::try_from(rule.as_ref()),
    }
    .map_err(|error| format!("no definition once lowered: {error}: {value:?}"))?;
    let back = again
        .canonical()
        .map_err(|error| format!("no canonical value once lowered: {error}: {again:?}"))?;
    if back != value {
        return Err(format!("another value: {value:?}\n is now {back:?}"));
    }
    Ok(())
}

/// Reads `definition` back from its canonical value, and lowers it. The rule it
/// comes to may say more than was written, a variable the engine ties to a
/// result for one, so its own definition is not compared.
fn stands(definition: &Definition) -> Result<(), String> {
    let value = definition
        .canonical()
        .map_err(|error| format!("no canonical value: {error}: {definition:?}"))?;
    let read = Definition::read(&value).map_err(|error| format!("unread: {error}"))?;
    let again = read
        .canonical()
        .map_err(|error| format!("no canonical value once read: {error}: {read:?}"))?;
    if again != value {
        return Err(format!("another value: {value:?}\n is now {again:?}"));
    }
    read.lower()
        .map_err(|error| format!("not lowered: {error}: {value:?}"))?;
    Ok(())
}

/// Takes the definition of each rule of `checked` round, or says what went wrong
/// with it. The one the notation made of what was written is read and lowered.
fn round(checked: &Checked) -> Result<Vec<Came>, String> {
    for made in checked.steps().iter().flat_map(written) {
        let made = made.as_ref().ok_or("no definition of what was written")?;
        stands(made).map_err(|why| format!("as it was written: {why}"))?;
    }
    let mut came = Vec::new();
    for built in checked.steps().iter().filter_map(definition) {
        let definition = match built {
            Ok(definition) => definition,
            Err(
                BuildError::Premise {
                    why: Unsayable::Pattern(_),
                    ..
                }
                | BuildError::Write {
                    why: Unsayable::Pattern(_),
                    ..
                },
            ) => {
                came.push(Came::Pattern);
                continue;
            }
            Err(error) => return Err(format!("no definition: {error}")),
        };
        goes_round(&definition)?;
        came.push(Came::Back);
    }
    Ok(came)
}

const CLAIMS: &str = "
    (concept :c/n :the xyz.c/n :as natural) (concept :c/i :the xyz.c/i :as integer)
    (concept :c/f :the xyz.c/f :as float) (concept :c/t :the xyz.c/t :as text)
    (concept :c/n8 :the xyz.c/n8 :as natural8) (concept :c/ok :the xyz.c/ok :as boolean)
    (concept :c/a :the xyz.c/a :as any) (concept :c/at :the xyz.c/at :as entity)
    (concept :c/ns :the xyz.c/ns :as natural)
    (concept :c/r :the xyz.c/r :as {:k text :m (option natural)})
    (concept :c/l :the xyz.c/l :as any)
    (concept :c/e :the xyz.c.e :as {keyword any})
    (concept :c/p :the xyz.c.p :as {position entity})
    (concept :out/a :the xyz.out/a :as any) (concept :out/n :the xyz.out/n :as natural)
    (concept :out/ns :the xyz.out/ns :as natural)
    (concept :c/w :the xyz.c/w :as {:l #[:a :b] :t text :a any :m (option natural)})
    (concept :out/w :the xyz.out/w :as {:l #[:a :b] :t text :a any :m (option natural)})
    (concept :out/r :the xyz.out/r :as any) (concept :out/go :the xyz.out/go :as text)";

/// Premises of each kind. Every one stands in a rule of `(?p :c/n ?n)`.
const PREMISES: &[&str] = &[
    "(?p :c/i ?n)",
    "(?p :c/f ?f)",
    "(?p :c/n8 ?n)",
    "(?p :c/a ?a)",
    "(?p :c/a 1.5)",
    "(?p :c/a (text ?t))",
    "(?p :c/ok true)",
    "(?p :c/at ?q)",
    "(?p :c/t (option ?t))",
    "(?p :c/ns* ?m)",
    "(?p :c/ns* ?m-each) (?m = (max ?m-each))",
    "(?p :c/ns* ?m-each) (?m = (min ?m-each))",
    "(?p :c/r {:k ?t})",
    "(?p :c/r {:k ?t :m (option ?m)})",
    "(?p :c/r ?r)",
    "(?p :c/w ?o)",
    "(?p :c/w {:l ?l :t ?t})",
    "(?p :c/a ({:k text} ?r))",
    "(?p :c/a (#[:a :b] ?l))",
    "(unless (?p :c/w _))",
    "(?p :c/l [?a ?b])",
    "(?p :c/l [?a ...?b])",
    "(?p :c/e* {:d ?a})",
    "(?p :c/e* {?k ?a})",
    "(?p :c/e* {_ 3})",
    "(?p :c/p* {_ ?q})",
    "(?p :c/a ?a :in :session)",
    "(?p :c/a ?a :in ?l)",
    "(?n = 4)",
    "(?n > 3)",
    "(?n <= 3)",
    "(?s = {:n ?n})",
    "(?s = [?n 1])",
    "({:of ?n :with 1} math-sum ?m)",
    "({:of ?n :subtract 1} math-difference ?m)",
    "({:of ?n :by 2} math-quotient ?m)",
    "({:of 6 :by ?n} math-quotient ?m)",
    "({:source ?n :fallback 4} coalesce ?m)",
    "(unless (?p :c/i 3))",
    "(unless (?p :c/t _))",
    "(unless (?n = 4))",
    "(unless (?p :c/a (text _)))",
    "(unless (?p :c/e* {:d 3}))",
    "(unless (?p :c/e* {_ 3}))",
    "(unless ({:source ?n :fallback 3} coalesce 4))",
];

/// Rules with each kind of head, `%` standing for their premises.
const RULES: &[&str] = &[
    "(rule (deduce (?p :out/n ?n)) (?p :c/n ?n) %)",
    "(rule (deduce (?p :out/ns* (count ?n))) (?p :c/n _) (?p :c/n* ?n) %)",
    "(rule (deduce (?p :out/n (max ?n))) (?p :c/n* ?n) %)",
    "(rule (deduce (?p :out/a (min ?n))) (?p :c/n* ?n) %)",
    "(rule (deduce (?p :out/a (max ?w :by ?n))) (?p :c/n* ?n) (?p :c/i* ?w) %)",
    "(rule (deduce (?p :out/n ?n :in :session)) (?p :c/n ?n) %)",
    "(rule (deduce (?p :out/ns* (count ?n) :in :session)) (?p :c/n _) (?p :c/n* ?n) %)",
    "(rule (deduce (?p :out/n (max ?n) :in ?l)) (?p :c/n* ?n :in ?l) %)",
    "(rule (deduce (?p :out/r {:n ?n :l [?n 1]})) (?p :c/n ?n) %)",
    "(rule (deduce (?p :out/w ?v)) (?p :c/n ?n) (?p :c/w ?v) %)",
    "(rule (deduce (?p :out/w ?v)) (?p :c/n ?n) (?p :c/a ?v) %)",
    "(rule (deduce (?p :c/e* {:d ?n})) (?p :c/n ?n) %)",
    "(rule (deduce (?p :c/e* {:q ?n})) (?p :c/n ?n) %)",
    "(rule (?p :out/go! _) (?p :c/n ?n) % (assert (?p :out/n ?n)))",
];

/// `text`, one of `rule` with its premises: where it gathers, what it gathers is
/// read by names with a star, since there is one of it alone by the others.
fn of_each(rule: &str, text: &str) -> String {
    let gathers = ["(count ", "(max ", "(min "];
    if !gathers.iter().any(|word| rule.contains(word)) {
        return text.to_string();
    }
    let text = text.replace("(?p :c/i ?n)", "(?p :c/i* ?n)");
    text.replace("(?p :c/n8 ?n)", "(?p :c/n8* ?n)")
}

/// Each premise in each rule, alone and beside each other one.
#[dialog_common::test]
fn it_takes_a_rule_of_every_premise_round() {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    let claimed = check(&analyzer, CLAIMS);
    assert_eq!(claimed.refusals().count(), 0, "{:?}", claimed.diagnostics());
    analyzer.applied(&claimed);
    let mut wrong = BTreeMap::new();
    let mut back = 0;
    for rule in RULES {
        for (at, one) in PREMISES.iter().enumerate() {
            let alone = std::iter::once(one.to_string());
            let beside = PREMISES[..at].iter().map(|other| format!("{one} {other}"));
            for (pair, body) in alone.chain(beside).enumerate() {
                // Every pair in the first rule, and each premise in the rest.
                if pair > 0 && *rule != RULES[0] {
                    break;
                }
                let text = of_each(rule, &rule.replace('%', &body));
                let checked = check(&analyzer, &text);
                if let Some(refused) = checked.refusals().next() {
                    if pair == 0 {
                        wrong.insert(text, format!("refused: {}", refused.message));
                    }
                    continue;
                }
                match round(&checked) {
                    Ok(came) => back += came.iter().filter(|came| **came == Came::Back).count(),
                    Err(why) => drop(wrong.insert(text, why)),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    // Most pairs are taken by the check, so there is something to go round.
    assert!(back > PREMISES.len() * PREMISES.len() / 4, "{back}");
}

/// `text` with each variable called otherwise, by names that sort the other way.
fn renamed(text: &str) -> String {
    let named = |c: char| c.is_ascii_alphanumeric();
    let mut parts = text.split('?');
    let mut written = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let end = part.find(|c| !named(c)).unwrap_or(part.len());
        let (name, rest) = part.split_at(end);
        written.push('?');
        written.extend(name.chars().map(|c| match c {
            'a'..='z' => char::from(b'a' + b'z' - c as u8),
            other => other,
        }));
        written.push_str(rest);
    }
    written
}

/// The canonical value of the one rule of `checked`, none where it is refused.
fn value(checked: &Checked) -> Option<Value> {
    if checked.refusals().next().is_some() {
        return None;
    }
    let rule = checked.steps().iter().find_map(definition)?;
    Some(rule.ok()?.canonical().expect("a canonical value"))
}

/// What a rule is stored as says nothing of what its author called its
/// variables, nor of the order its premises are written in: each premise in
/// each rule, alone and beside each other one, has one canonical value however
/// it is written (#1614).
#[dialog_common::test]
fn it_gives_a_rule_one_value_under_other_names_and_in_another_order() {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    let claimed = check(&analyzer, CLAIMS);
    assert_eq!(claimed.refusals().count(), 0, "{:?}", claimed.diagnostics());
    analyzer.applied(&claimed);
    let mut wrong = Vec::new();
    let mut same = 0;
    for rule in RULES {
        // Where the premises every rule has begin: the others go before them.
        let first = rule.find("(?p :c/n").expect("a premise");
        for (at, one) in PREMISES.iter().enumerate() {
            let alone = std::iter::once((one.to_string(), one.to_string()));
            let beside = PREMISES[..at]
                .iter()
                .map(|other| (format!("{one} {other}"), format!("{other} {one}")));
            for (pair, (body, exchanged)) in alone.chain(beside).enumerate() {
                // Every pair in the first rule, and each premise in the rest.
                if pair > 0 && *rule != RULES[0] {
                    break;
                }
                let text = of_each(rule, &rule.replace('%', &body));
                let Some(written) = value(&check(&analyzer, &text)) else {
                    continue;
                };
                let (head, rest) = rule.split_at(first);
                let moved = format!("{head}{exchanged} {}", rest.replace('%', ""));
                let moved = of_each(rule, &moved);
                for other in [moved.clone(), renamed(&text), renamed(&moved)] {
                    match value(&check(&analyzer, &other)) {
                        Some(again) if again == written => same += 1,
                        again => wrong.push(format!("{text}\n{other}\n{written:?}\n{again:?}")),
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {}", wrong.len(), wrong.join("\n\n"));
    assert!(same > PREMISES.len() * PREMISES.len(), "{same}");
}

/// A fact that says no layer is of `:memory`, and one of the channel is of
/// `:channel`, so each has the value of the rule that says so. One of any
/// layer, `_`, is another rule.
#[dialog_common::test]
fn it_gives_a_layer_that_is_not_said_the_value_of_the_one_it_is() {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    let claimed = check(&analyzer, CLAIMS);
    analyzer.applied(&claimed);
    let of = |premise: &str| {
        let text = format!("(rule (?p :out/go! _) {premise} (assert (?p :out/n 1)))");
        let checked = check(&analyzer, &text);
        value(&checked).unwrap_or_else(|| panic!("{premise}: {:?}", checked.diagnostics()))
    };
    let unsaid = of("(?p :c/n ?n) (?n > 3)");
    assert_eq!(of("(?p :c/n ?n :in :memory) (?n > 3)"), unsaid);
    assert_ne!(of("(?p :c/n ?n :in _) (?n > 3)"), unsaid);
    let sent = |premise: &str| {
        let text = format!("(rule {premise} (assert (?p :out/n 1)))");
        let checked = check(&analyzer, &text);
        value(&checked).unwrap_or_else(|| panic!("{premise}: {:?}", checked.diagnostics()))
    };
    assert_eq!(
        sent("(?p :out/go ?x :in :channel)"),
        sent("(?p :out/go! ?x)")
    );
}

/// The rules of the notebooks the other tests run that stand on their own.
#[dialog_common::test]
fn it_takes_the_rules_of_whole_notebooks_round() {
    for (name, text) in [
        ("table", include_str!("fixtures/table.clj")),
        ("todo", include_str!("fixtures/todo.clj")),
    ] {
        let checked = check(&Analyzer::new().expect("an analyzer"), text);
        assert_eq!(checked.refusals().count(), 0, "{name}");
        let came = round(&checked).unwrap_or_else(|why| panic!("{name}: {why}"));
        assert!(!came.is_empty(), "{name}");
        assert!(came.iter().all(|came| *came == Came::Back), "{name}");
    }
}

/// A rule that lists rows is one definition, which reads back as it was
/// written and lowers. The rule it lowers to reads what the engine's own steps
/// give, so it is asked for no definition of its own.
#[dialog_common::test]
fn it_takes_a_shaped_rule_round() {
    let text = "(concept :list/title :the xyz.list/title :as text)
        (concept :list/item :the xyz.list.item :as {position entity})
        (concept :item/name :the xyz.item/name :as text)
        (concept :list/shown :the xyz.list/shown :as any)
        (rule (deduce (?l :list/shown {:title ?title :items (list {:name ?name} :by ?at)}))
          (?l :list/title ?title) (?l :list/item* {?at ?i}) (?i :item/name ?name))";
    let checked = check(&Analyzer::new().expect("an analyzer"), text);
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    let made: Vec<_> = checked.steps().iter().flat_map(written).collect();
    assert_eq!(made.len(), 1, "{:?}", checked.steps());
    round(&checked).unwrap_or_else(|why| panic!("{why}"));
}

/// What a `coalesce` falls back on is of any type, and the claim of what the
/// rule concludes says which of its values answer. So two rules that differ in
/// that claim alone answer differently, and are two definitions.
#[dialog_common::test]
fn it_tells_apart_two_rules_by_the_type_a_coalesce_gives() {
    let mut named = Vec::new();
    for kind in ["any", "natural", "text"] {
        let text = format!(
            "(concept :c/a :the xyz.c/a :as any) (concept :c/b :the xyz.c/b :as any)
             (concept :out/v :the xyz.out/v :as {kind})
             (rule (deduce (?t :out/v ?v))
               (?t :c/a (option ?u)) (?t :c/b ?x) ({{:source ?u :fallback ?x}} coalesce ?v))"
        );
        let checked = check(&Analyzer::new().expect("an analyzer"), &text);
        assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
        let came = round(&checked).unwrap_or_else(|why| panic!("{kind}: {why}"));
        assert!(came == [Came::Back], "{kind}");
        let rule = checked.steps().iter().find_map(definition);
        let rule = rule.expect("a rule").expect("a definition");
        named.push(rule.canonical().expect("a canonical value"));
    }
    let [any, natural, text] = named.as_slice() else {
        panic!("three rules");
    };
    assert!(
        any != natural && any != text && natural != text,
        "{named:?}"
    );
}
