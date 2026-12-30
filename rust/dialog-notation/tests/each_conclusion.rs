//! A `deduce` with several conclusions gives each of them what a rule of that
//! conclusion alone gives, whatever types they take one value as (#2365). It
//! is stored as one rule for each group of them that is concluded of one body.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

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
    ("state", "[:done :todo]"),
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

/// Each conclusion of a `deduce` answers what a rule of it alone does,
/// whatever the others take the same value as, in either order, and whatever
/// the body does with the value beside reading it.
#[dialog_common::test]
async fn it_gives_each_conclusion_what_a_rule_of_its_own_gives() -> Result<()> {
    let names = || TYPES.iter().map(|(name, _)| *name).chain(["one"]);
    let mut answered = 0;
    for when in BODIES {
        let mut taken: Vec<&str> = Vec::new();
        for name in names() {
            if refusals(&deduce(when, &[conclusion("o", name)]))?.is_empty() {
                taken.push(name);
            }
        }
        for reversed in [false, true] {
            let mut notebook = Notebook::open().await?;
            let concepts = format!("{READ} {} {}", concluded("w"), concluded("o"));
            notebook.submit(&concepts).await?;
            let mut together: Vec<_> = taken.iter().map(|name| conclusion("w", name)).collect();
            if reversed {
                together.reverse();
            }
            notebook.submit(&deduce(when, &together)).await?;
            for name in &taken {
                let alone = deduce(when, &[conclusion("o", name)]);
                notebook.submit(&alone).await?;
                let mut rows = Vec::new();
                for domain in ["w", "o"] {
                    let select = format!("(select (?p :{domain}/{name}* ?v))");
                    let (mut found, _) = notebook.submit(&select).await?;
                    found.sort();
                    let plain = found
                        .iter()
                        .map(|row| row.replace(&format!(":{domain}/"), ":"));
                    rows.push(plain.collect::<Vec<_>>());
                }
                assert_eq!(rows[0], rows[1], "{when}: {name}, reversed {reversed}");
                answered += rows[0].len();
            }
        }
    }
    assert!(answered > 500, "{answered} rows");
    Ok(())
}

/// Any two conclusions of one value read of an `any`, by themselves.
#[dialog_common::test]
async fn it_gives_each_of_any_two_its_own_rows() -> Result<()> {
    let rows = |name: &str| match name {
        "a" => vec!["(p:1 :w/a* 4)", "(p:7 :w/a* 4)"],
        "b" => vec!["(p:1 :w/b* 4)", "(p:2 :w/b* 300)", "(p:7 :w/b* 4)"],
        "text" => vec![r#"(p:4 :w/text* "x")"#],
        _ => vec!["(p:6 :w/state* :done)"],
    };
    let names = ["a", "b", "text", "state"];
    for one in names {
        for other in names.into_iter().filter(|other| *other != one) {
            let mut notebook = Notebook::open().await?;
            notebook
                .submit(&format!("{READ} {}", concluded("w")))
                .await?;
            let both = [conclusion("w", one), conclusion("w", other)];
            notebook.submit(&deduce("(?p :n/any* ?n)", &both)).await?;
            for name in [one, other] {
                let (mut found, _) = notebook
                    .submit(&format!("(select (?p :w/{name}* ?v))"))
                    .await?;
                found.sort();
                assert_eq!(found, rows(name), "{both:?}");
            }
        }
    }
    Ok(())
}

/// A rule an older release stored from the same text, one with the read typed
/// by the narrowest conclusion, stands beside the new ones, and they answer
/// together what the new ones do.
#[dialog_common::test]
async fn it_answers_beside_the_rule_an_older_release_stored() -> Result<()> {
    let both = [conclusion("w", "a"), conclusion("w", "b")];
    let older = deduce("(?p :n/any* (natural8 ?n))", &both);
    let text = deduce("(?p :n/any* ?n)", &both);
    assert_eq!(stored(&older)?.len(), 1);
    let mut answered = Vec::new();
    for rules in [text.clone(), format!("{older} {text}")] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{READ} {} {rules}", concluded("w")))
            .await?;
        let selects = "(select (?p :w/a* ?v)) (select (?p :w/b* ?v))";
        let (mut rows, _) = notebook.submit(selects).await?;
        rows.sort();
        answered.push(rows);
    }
    assert_eq!(answered[0].len(), 5);
    assert_eq!(answered[0], answered[1]);
    Ok(())
}

/// A `deduce` whose conclusions agree on the body is the one rule it was, with
/// the read typed for all of them, and one whose conclusions do not is the
/// rules they are alone, no other.
#[dialog_common::test]
async fn it_stores_a_rule_for_each_body_and_no_new_kind() -> Result<()> {
    let of = |when: &str, names: &[&str]| {
        let conclusions: Vec<_> = names.iter().map(|name| conclusion("w", name)).collect();
        stored(&deduce(when, &conclusions))
    };
    let any = "(?p :n/any* ?n)";
    // A type the read has, or that every value it has is one of, is no
    // narrowing.
    let nat = "(?p :n/nat* ?n)";
    let agree = of(nat, &["b", "c", "any", "one"])?;
    assert_eq!(agree.len(), 1);
    // One given the type by the author is the rule it is given by the check.
    let typed = of("(?p :n/any* (natural8 ?n))", &["a", "one"])?;
    assert_eq!(typed.len(), 1);

    let mut alone = [of(any, &["a"])?, of(any, &["b"])?, of(any, &["text"])?].concat();
    let mut together = of(any, &["a", "b", "text"])?;
    alone.sort();
    together.sort();
    assert_eq!(together, alone);
    // A number met in by two reads is typed where it is concluded, not where
    // it is read (#1807).
    let met = "(?p :n/any* ?n) (?q :k/any* ?n)";
    assert_eq!(of(met, &["a", "b"])?.len(), 2);
    assert_eq!(of(met, &["any", "one"])?.len(), 1);
    // One conclusion is one rule, whatever its members take a value as.
    let record = deduce(any, &["(?p :w/pair* {:x ?n :y ?n})".into()]);
    assert_eq!(stored(&record)?.len(), 1);
    // Two that agree beside one that does not.
    let grouped = of(any, &["any", "a", "one"])?;
    assert_eq!(
        grouped,
        [of(any, &["any", "one"])?, of(any, &["a"])?].concat()
    );
    Ok(())
}

/// A conclusion refused alone is refused beside another for the same reason,
/// said once, and not for what the other takes the value as.
#[dialog_common::test]
fn it_refuses_a_conclusion_for_itself() -> Result<()> {
    let text = conclusion("w", "text");
    for wrong in ["(?p :w/b* \"x\")", "(?p :w/none* ?n)", "(?r :w/b* ?n)"] {
        let alone = refusals(&deduce("(?p :n/any* ?n)", &[wrong.into()]))?;
        assert_eq!(alone.len(), 1, "{wrong}: {alone:?}");
        for both in [[wrong.into(), text.clone()], [text.clone(), wrong.into()]] {
            assert_eq!(refusals(&deduce("(?p :n/any* ?n)", &both))?, alone);
        }
    }
    // A text is never greater than 4, so the rule of it alone concludes nothing.
    let greater = "(?p :n/any* ?n) (?n > 4)";
    let alone = refusals(&deduce(greater, std::slice::from_ref(&text)))?;
    assert!(
        matches!(alone.as_slice(), [Error::Refused(why)] if why.contains("?n has conflicting")),
        "{alone:?}"
    );
    let both = [conclusion("w", "b"), text.clone()];
    assert_eq!(refusals(&deduce(greater, &both))?, alone);

    let premise = "(?p :n/none* ?n)";
    let both = [conclusion("w", "a"), text];
    let alone = refusals(&deduce(premise, &both[..1]))?;
    assert_eq!(refusals(&deduce(premise, &both))?, alone);
    Ok(())
}
