//! A rule of several facts is one rule: where every premise of its body holds,
//! each of them is deduced, and otherwise none. A variable has one type in the
//! whole rule, taken from every use of it, and no fact accepts or refuses a
//! match by itself.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The types a conclusion takes a value as, each by the name of its concept.
const TYPES: [(&str, &str); 9] = [
    ("a", "natural8"),
    ("b", "natural"),
    ("c", "integer"),
    ("d", "float"),
    ("text", "text"),
    ("ent", "entity"),
    ("any", "any"),
    ("state", "#[:done :todo]"),
    ("pair", "{:x natural8 :y any}"),
];

/// What the bodies read: `:n/any` holds a value of each kind.
const READ: &str = "(concept :n/any :the z.n/any :as any)
    (concept :n/nat :the z.n/nat :as natural)
    (concept :n/float :the z.n/float :as float)
    (concept :k/any :the z.k/any :as any)
    (assert (p:1 :n/any* 4.3)) (assert (p:2 :n/any* 300)) (assert (p:3 :n/any* -4))
    (assert (p:4 :n/any* \"x\")) (assert (p:5 :n/any* e:1)) (assert (p:6 :n/any* :done))
    (assert (p:7 :n/any* 4)) (assert (p:8 :n/any* {:x 4.3}))
    (assert (p:1 :n/nat* 7)) (assert (p:2 :n/nat* 300))
    (assert (p:1 :n/float* 4.3)) (assert (p:2 :n/float* -1.5)) (assert (p:3 :n/float* 300.0))
    (assert (q:1 :k/any* 4)) (assert (q:2 :k/any* \"x\")) (assert (q:3 :k/any* 300))";

/// The bodies a value is concluded of, that use it as well as read it.
const BODIES: [&str; 19] = [
    "(?p :n/any* ?n)",
    "(?p :n/any* ?m) (?m = ?n)",
    "(?m = ?n) (?p :n/any* ?m)",
    "(?p :n/any* ?n) (?n > 4)",
    "(?p :n/any* ?n) (?n < 5)",
    "(?p :n/any* ?n) (?n = 4)",
    "(?p :n/any* ?n) (?q :k/any* ?n)",
    "(?p :n/any* ?n) (unless (?n = 4))",
    "(?p :n/any* ?n) (unless (?n > 4))",
    "(?p :n/any* ?n) (unless (_ :k/any* ?n))",
    "(?p :n/any* ?n) (unless (?p :n/any* ?n :n/nat* 7))",
    "(?p :n/any* ?n) (unless (?p :n/float* ?n :n/nat* _))",
    "(?p :n/any* {:x ?n})",
    "(?p :n/any* ?n) (?p :n/any* ?m) (?m > 4)",
    "(?p :n/nat* ?n)",
    "(?p :n/nat* ?n) (?n > 7)",
    "(?p :n/float* ?n)",
    "(?p :n/float* ?n) (?n > 4)",
    "(?p :n/float* ?m) ({:of ?m :with 1} math-sum ?n)",
];

/// The conclusion of `?n` into the concept `name` of `domain`.
fn conclusion(domain: &str, name: &str) -> String {
    let value = match name {
        "pair" => "{:x ?n :y 1}",
        "one" => "1",
        _ => "?n",
    };
    format!("(?p :{domain}/{name}* {value})")
}

/// The concepts concluded into, one of each type in `domain`.
fn concluded(domain: &str) -> String {
    let concept = |(name, kind): &(&str, &str)| {
        format!("(concept :{domain}/{name} :the z.{domain}/{name} :as {kind})\n")
    };
    let typed = TYPES.iter().map(concept);
    typed.chain([concept(&("one", "any"))]).collect()
}

fn deduce(when: &str, conclusions: &[String]) -> String {
    let conclusions = conclusions.join(" ");
    format!("(deduce {{:when #{{{when}}} :assert #{{{conclusions}}}}})")
}

fn refusals(rule: &str) -> Result<Vec<Error>> {
    let (w, o) = (concluded("w"), concluded("o"));
    let checked = check(&Analyzer::new()?, &format!("{READ} {w} {o} {rule}"));
    let refused = checked.refusals();
    Ok(refused.filter_map(|said| said.refusal.clone()).collect())
}

/// The rules `rule` is stored as.
fn stored(rule: &str) -> Result<Vec<String>> {
    let checked = check(
        &Analyzer::new()?,
        &format!("{READ} {} {rule}", concluded("w")),
    );
    let refused = checked.refusals().next();
    assert!(refused.is_none(), "{rule}: {refused:?}");
    let named = checked.steps().iter().filter_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this().to_string()),
        _ => None,
    });
    Ok(named.collect())
}

/// The subjects `read` answers of the relation `name` of `domain`.
async fn subjects(notebook: &mut Notebook, domain: &str, name: &str) -> Result<BTreeSet<String>> {
    let select = format!("(select (?p :{domain}/{name}* ?v))");
    let (rows, _) = notebook.submit(&select).await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.split(' ').next())
        .map(str::to_string)
        .collect())
}

/// Every fact of a rule is deduced of the matches its body holds for, or none
/// is: whatever two of them take one value as, in either order, and whatever the
/// body does with it.
#[dialog_common::test]
async fn it_deduces_every_fact_or_none() -> Result<()> {
    let names = || TYPES.iter().map(|(name, _)| *name).chain(["one"]);
    let mut answered = 0;
    for when in BODIES {
        let mut taken: Vec<&str> = Vec::new();
        for name in names() {
            if refusals(&deduce(when, &[conclusion("o", name)]))?.is_empty() {
                taken.push(name);
            }
        }
        let pairs = (taken.iter()).flat_map(|one| taken.iter().map(move |other| (one, other)));
        for (one, other) in pairs.filter(|(one, other)| one != other) {
            let both = deduce(when, &[conclusion("w", one), conclusion("w", other)]);
            let refused = refusals(&both)?;
            if !refused.is_empty() {
                continue;
            }
            let mut notebook = Notebook::open().await?;
            let concepts = format!("{READ} {}", concluded("w"));
            notebook.submit(&concepts).await?;
            notebook.submit(&both).await?;
            let first = subjects(&mut notebook, "w", one).await?;
            let second = subjects(&mut notebook, "w", other).await?;
            assert_eq!(first, second, "{both}");
            answered += first.len();
        }
    }
    assert!(answered > 500, "{answered} subjects");
    Ok(())
}

/// A variable is of one type in the whole rule: what is read as `any` and
/// deduced as a `natural8` and as a `natural` is a `natural8`, so of 300 the
/// body doesn't hold. Two rules are each of their own.
#[dialog_common::test]
async fn it_reads_a_value_as_every_fact_takes_it() -> Result<()> {
    let any = "(?p :n/any* ?n)";
    let read = "(select (?p :w/a* ?v)) (select (?p :w/b* ?v))";
    let small = [
        "(p:1 :w/a* 4)",
        "(p:1 :w/b* 4)",
        "(p:7 :w/a* 4)",
        "(p:7 :w/b* 4)",
    ];
    let each = [&small[..], &["(p:2 :w/b* 300)"]].concat();
    let [a, b] = ["a", "b"].map(|name| conclusion("w", name));
    for (rules, expected) in [
        (deduce(any, &[a.clone(), b.clone()]), small.to_vec()),
        (deduce(any, &[b.clone(), a.clone()]), small.to_vec()),
        (deduce(any, &[a]) + &deduce(any, &[b]), each),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{READ} {} {rules}", concluded("w")))
            .await?;
        let (mut rows, _) = notebook.submit(read).await?;
        rows.sort();
        let mut expected = expected;
        expected.sort();
        assert_eq!(rows, expected, "{rules}");
    }
    Ok(())
}

/// A rule is stored as one, whatever its facts take a value as, and one the
/// author typed as the check would is that rule.
#[dialog_common::test]
async fn it_stores_a_rule_as_one() -> Result<()> {
    let of = |when: &str, names: &[&str]| {
        let conclusions: Vec<_> = names.iter().map(|name| conclusion("w", name)).collect();
        stored(&deduce(when, &conclusions))
    };
    let any = "(?p :n/any* ?n)";
    let typed = of("(?p :n/any* (natural8 ?n))", &["a", "b", "one"])?;
    assert_eq!(typed.len(), 1);
    assert_eq!(of(any, &["a", "b", "one"])?, typed);
    assert_eq!(of(any, &["one", "b", "a"])?, typed);
    // What two reads meet in.
    let met = "(?p :n/any* ?n) (?q :k/any* ?n)";
    assert_eq!(of(met, &["a", "b"])?.len(), 1);
    Ok(())
}

/// Facts that take one value as types no value is of both are refused where the
/// rule is written, naming both.
#[dialog_common::test]
fn it_refuses_facts_no_value_fits() -> Result<()> {
    for (one, other) in [("text", "b"), ("ent", "text"), ("b", "d")] {
        for both in [[one, other], [other, one]] {
            let both = both.map(|name| conclusion("w", name));
            let refused = refusals(&deduce("(?p :n/any* ?n)", &both))?;
            assert!(
                matches!(refused.as_slice(), [Error::Mistyped(said)] if said.variable == "?n"),
                "{both:?}: {refused:?}"
            );
        }
    }
    Ok(())
}

/// What is wrong with one fact is said once, and of that fact.
#[dialog_common::test]
fn it_refuses_a_fact_for_itself() -> Result<()> {
    let fine = conclusion("w", "a");
    for wrong in ["(?p :w/b* \"x\")", "(?p :w/none* ?n)"] {
        let alone = refusals(&deduce("(?p :n/any* ?n)", &[wrong.into()]))?;
        assert_eq!(alone.len(), 1, "{wrong}: {alone:?}");
        for both in [[wrong.into(), fine.clone()], [fine.clone(), wrong.into()]] {
            assert_eq!(refusals(&deduce("(?p :n/any* ?n)", &both))?, alone);
        }
    }
    Ok(())
}

/// A fact that gathers, picks or lists gives beside another what it gives in a
/// rule of its own: what it gathers is told by the rest of that fact alone.
#[dialog_common::test]
async fn it_gathers_each_fact_by_itself() -> Result<()> {
    const HELD: &str = "(concept :s/item :the a.s/item :as entity)
        (concept :s/tag :the a.s/tag :as text) (concept :s/size :the a.s/size :as natural)
        (assert (s:1 :s/item* i:1)) (assert (s:1 :s/item* i:2)) (assert (s:1 :s/item* i:3))
        (assert (s:2 :s/item* i:3))
        (assert (i:1 :s/tag \"a\")) (assert (i:2 :s/tag \"b\")) (assert (i:3 :s/tag \"b\"))
        (assert (i:1 :s/size 3)) (assert (i:2 :s/size 5)) (assert (i:3 :s/size 4))";
    const WHEN: &str = "(?s :s/item* _) (?s :s/item* ?i) (?i :s/tag ?t) (?i :s/size ?z)";
    let facts = [
        ("tag*", "text", "?t"),
        ("big*", "natural", "?z"),
        ("one", "natural", "1"),
        ("n", "natural", "(count ?i)"),
        ("max", "natural", "(max ?z)"),
        ("min", "natural", "(min ?z)"),
        ("set", "any", "(distinct ?t)"),
        ("list", "any", "(list ?t :by ?z)"),
        ("pick", "{:z natural :t text}", "{:z (max ?z) :t ?t}"),
    ];
    let concepts = |domain: &str| -> String {
        let concept = |(name, kind, _): &(&str, &str, &str)| {
            let name = name.trim_end_matches('*');
            format!("(concept :{domain}/{name} :the a.{domain}/{name} :as {kind})\n")
        };
        facts.iter().map(concept).collect()
    };
    let rule = |domain: &str, facts: &[(&str, &str, &str)]| {
        let fact = |(name, _, value): &(&str, &str, &str)| {
            format!("(deduce (?s :{domain}/{name} {value})) ")
        };
        let facts: String = facts.iter().map(fact).collect();
        format!("(rule {facts}{WHEN})")
    };
    for one in facts {
        for other in facts.into_iter().filter(|other| *other != one) {
            let mut notebook = Notebook::open().await?;
            let concepts = format!("{HELD} {} {}", concepts("w"), concepts("o"));
            notebook.submit(&concepts).await?;
            notebook.submit(&rule("w", &[one, other])).await?;
            notebook.submit(&rule("o", &[one])).await?;
            notebook.submit(&rule("o", &[other])).await?;
            for (name, ..) in [one, other] {
                let mut rows = Vec::new();
                for domain in ["w", "o"] {
                    let select = format!("(select (?s :{domain}/{name} ?v))");
                    let (mut found, _) = notebook.submit(&select).await?;
                    found.sort();
                    let plain = found.iter();
                    let plain = plain.map(|row| row.replace(&format!(":{domain}/"), ":"));
                    rows.push(plain.collect::<Vec<_>>());
                }
                assert!(!rows[1].is_empty(), "{name}");
                assert_eq!(rows[0], rows[1], "{name} of {one:?} beside {other:?}");
            }
        }
    }
    Ok(())
}
