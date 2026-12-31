//! What a rule is depends on its own text and on the claims written, never
//! on a definition of a concept it reads or on which came first (#1295).

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Checked, Error, Step};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const BASE: &str = r#"
    (concept :c/any :the xyz.c/any :as any)
    (concept :c/n :the xyz.c/n :as natural)
    (concept :c/i :the xyz.c/i :as integer)
    (concept :c/k :the xyz.c/k :as keyword)
    (concept :c/t :the xyz.c/t :as text)
    (concept :c/e :the xyz.c/e :as entity)
    (concept :c/go :the xyz.c/go :as entity)
    (concept :c/r :the xyz.c/r :as {:m [:done :todo]})
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)
    (concept :out/a :the xyz.out/a :as any)
    (concept :out/f :the xyz.out/f :as any)
    (concept :out/t :the xyz.out/t :as text)
    (assert (c:1 :c/any 7.5))
    (assert (c:2 :c/any 7))
    (assert (c:4 :c/any "text"))
    (assert (c:1 :c/i 1))
    (assert (c:2 :c/k :kk))
    (assert (c:5 :c/n 5))
    (assert (c:6 :c/t "tt"))
    (assert (c:3 :c/e c:2))"#;

const FIRES: &str = "(assert (c:9 :c/go c:1)) (assert (c:8 :c/go c:2)) (assert (c:7 :c/go c:4))";

/// The claims of the concepts that hold many values: a name with a `*` is
/// never one written in full, so a claim declares it. Each is of `any`,
/// which every record and value fits.
const MANY: &str = "(concept :app-k/b :the app.k/b :as any) (concept :app-k/r :the app.k/r :as any)
    (concept :app-k/p :the app.k/p :as any) (concept :app-k/m :the app.k/m :as any)";

/// Sets of definitions, and of concepts that read them.
const CONCEPTS: [&[&str]; 9] = [
    // A definition that reads its own concept, beside one that does not.
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/e ?y) (?y :app-k/b* {:m ?v}))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :app-k/b* {:m ?v}))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :app-k/b* {:m ?v}) (?x :c/k ?v))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/r {:m ?v}))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/r* {:m ?v}) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :app-k/r* {:m ?v}))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* ?v)) (?x :c/e ?y) (?y :app-k/b* ?v))",
        "(rule (deduce (?x :app-k/b* ?v)) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* ?v))",
    ],
    // Two definitions of two types, read by a concept.
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/i ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/t ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* ?v)) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* ?v)) (?x :c/i ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* ?v))",
    ],
];

/// Sets of definitions, and of rules and effects that read them, or that
/// write a type or an option on what they read.
const READERS: [&[&str]; 4] = [
    // By a rule, by an effect, and with a type or an option written.
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v))",
        "(rule (deduce (?x :out/a* ?v)) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(induce {:on :c/go :when #{(_ :c/go ?y) (?y :app-k/b* {:m ?v})}
                  :assert #{(?y :out/f* ?v)}} @name :app.k/fires)",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/r* {:m (option ?v)})) (?x :app-k/b* {:m (option ?v)}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m (natural ?v)}))",
    ],
];

/// Sets with a definition that reads its member as two number types, or
/// through an option.
const MEMBERS: [&[&str]; 7] = [
    // A definition that may miss the member of its own concept it reads,
    // beside one that may not.
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :app-k/b* {:m ?v}) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m (option ?v)})) (?x :app-k/b* {:m (option ?v)}))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
    ],
    // A definition that reads its member as two number types.
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v) (?x :c/i ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :out/a* 1)) (?x :app-k/b* {:m 7}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v) (?x :c/i ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/t ?v))",
        "(rule (deduce (?x :out/t* ?v)) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v) (?x :c/i ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/e ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :c/e ?v) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :app-k/b* {:m ?v}) (?x :c/n ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/e ?v) (?x :app-k/b* {:m ?v}))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/e ?v))",
    ],
    // A definition that reads its own member, which is there, and another
    // through an option.
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :app-k/b* {:m ?v}) (?x :c/r {:m (option ?v)}))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :app-k/b* {:m ?v}) (?x :app-k/r* {:m (option ?v)}))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :c/k ?v))",
    ],
];

/// Sets with a definition whose member is a constant.
const CONSTANTS: [&[&str]; 8] = [
    // A definition whose member is a constant, in its head or by an equality.
    &[
        r#"(rule (deduce (?x :app-k/b* {:m :open})) (?x :c/k _))"#,
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        r#"(rule (deduce (?x :app-k/b* {:m "t"})) (?x :c/k _))"#,
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        r#"(rule (deduce (?x :app-k/b* {:m true})) (?x :c/k _))"#,
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        r#"(rule (deduce (?x :app-k/b* {:m 1})) (?x :c/k _))"#,
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        r#"(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k _) (?v = "t"))"#,
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* :open)) (?x :c/k _))",
        "(rule (deduce (?x :app-k/b* ?v)) (?x :c/n ?v))",
        "(rule (deduce (?x :app-k/r* ?v)) (?x :app-k/b* ?v))",
    ],
    &[
        r#"(rule (deduce (?x :app-k/b* {:m :open})) (?x :c/k _))"#,
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/n ?v))",
        "(rule (deduce (?x :out/a* ?v)) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        r#"(rule (deduce (?x :app-k/b* {:m 1})) (?x :c/k _))"#,
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :out/a* ?v)) (?x :app-k/b* {:m (natural ?v)}))",
    ],
];

/// Check `text` and tell `analyzer` it is on the branch, as a host does once
/// it is applied: a later document is read beside what it defines.
fn landed(analyzer: &mut Analyzer, text: &str) -> Checked {
    let checked = check(analyzer, text);
    analyzer.applied(&checked);
    checked
}

/// The identity of each rule `checked` installs, in the order written.
fn identities(checked: &Checked) -> Vec<String> {
    checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect()
}

/// Every order of `0..count`.
fn orders(count: usize) -> Vec<Vec<usize>> {
    (0..count).fold(vec![Vec::new()], |orders, next| {
        orders
            .into_iter()
            .flat_map(|order| {
                (0..=order.len()).map(move |at| {
                    let mut order = order.clone();
                    order.insert(at, next);
                    order
                })
            })
            .collect()
    })
}

/// Every way to give `count` definitions: each order, and each split of it
/// into documents.
fn arrivals(count: usize) -> Vec<Vec<Vec<usize>>> {
    let mut arrivals = Vec::new();
    for order in orders(count) {
        for split in 0..(1_usize << (count - 1)) {
            let mut documents: Vec<Vec<usize>> = Vec::new();
            for (at, definition) in order.iter().enumerate() {
                match documents.last_mut() {
                    Some(document) if split & (1 << (at - 1)) == 0 => document.push(*definition),
                    _ => documents.push(vec![*definition]),
                }
            }
            arrivals.push(documents);
        }
    }
    arrivals
}

/// What the definitions of `set` come to where they arrive as `documents`,
/// after `claims`:
/// the identity of each, which is also the one it has when written again,
/// and what is answered. `None` where a rule arrives in a document before
/// any that defines what it reads, which is refused, `Error::Undeclared`.
async fn outcome(
    claims: &str,
    set: &[String],
    documents: &[Vec<usize>],
) -> Result<Option<(Vec<String>, Vec<String>)>> {
    let mut analyzer = Analyzer::new()?;
    let base = format!("{BASE} {claims}");
    assert_eq!(landed(&mut analyzer, &base).refusals().count(), 0);
    let mut notebook = Notebook::open().await?;
    notebook.submit(&base).await?;
    // A number two types read.
    notebook
        .submit("(assert (c:7 :c/n 7)) (assert (c:7 :c/i 7))")
        .await?;
    let mut held = vec![String::new(); set.len()];
    for document in documents {
        let written: Vec<&str> = document.iter().map(|at| set[*at].as_str()).collect();
        let text = written.join("\n");
        let checked = landed(&mut analyzer, &text);
        if let Some(refused) = checked.refusals().next() {
            let refused = &refused.refusal;
            assert!(
                // Nothing defines the concept, or the member, it reads yet.
                matches!(refused, Some(Error::Undeclared(..)))
                    || matches!(refused, Some(Error::Refused(said)) if said.contains("and the record has")),
                "{refused:?}"
            );
            return Ok(None);
        }
        let found = identities(&checked);
        assert_eq!(found.len(), document.len(), "{documents:?}: {text}");
        for (at, identity) in document.iter().zip(found) {
            held[*at] = identity;
        }
        notebook.submit(&text).await?;
    }
    for (definition, identity) in set.iter().zip(&held) {
        let again = identities(&check(&analyzer, definition));
        assert_eq!(&again, std::slice::from_ref(identity), "{definition}");
    }
    notebook.submit(FIRES).await?;
    let mut answers = Vec::new();
    for relation in [
        ":app.k/b",
        ":app-k/b*",
        ":app.k/r",
        ":app-k/r*",
        ":k/b",
        ":k/b*",
        ":k/r",
        ":k/r*",
        ":out/a*",
        ":out/f*",
    ] {
        if !set
            .iter()
            .any(|text| text.contains(&format!("{relation} ")))
        {
            continue;
        }
        let member = set
            .iter()
            .any(|text| text.starts_with(&format!("(rule (deduce (?x {relation} {{")));
        let value = if member { "{:m ?v}" } else { "?v" };
        let select = format!("(select (?t {relation} {value}))");
        answers.extend(notebook.submit(&select).await?.0);
    }
    // Dialog-DB sets aside a rule that decides on a value of the cycle it is
    // on, and reports it: the same rule in every arrival. Two concepts that
    // only pass a value to each other keep both rules (#1448).
    let aside = "(select (?r :rule/quarantined* ?v))";
    let aside = notebook.submit(aside).await?.0;
    let mutual = set
        .iter()
        .any(|text| text.starts_with("(rule (deduce (?x :app.k/b {:m ?v})) (?x :app.k/r "));
    if mutual {
        assert!(aside.is_empty(), "{set:?}: {aside:?}");
    }
    answers.extend(aside);
    Ok(Some((held, answers)))
}

/// The relation a rule of `text` concludes, where it is a rule that deduces.
fn concluded(text: &str) -> Option<&str> {
    let head = text.strip_prefix("(rule (deduce (?x ")?;
    head.split_whitespace().next()
}

/// Which of the definitions of `set` that conclude one relation arrive
/// before, with or after each other in `documents`. Where the relation holds
/// one value and two of its rules conclude from facts of one commit, the
/// rule stored later gives the value, and of two stored together the one
/// whose entity sorts later (#2149): so the answers follow this, and nothing
/// else of how the definitions arrive.
fn stored_in_order(set: &[String], documents: &[Vec<usize>]) -> Vec<std::cmp::Ordering> {
    let document = |definition: usize| {
        documents
            .iter()
            .position(|document| document.contains(&definition))
    };
    let mut order = Vec::new();
    for (one, text) in set.iter().enumerate() {
        for (other, against) in set.iter().enumerate().skip(one + 1) {
            if concluded(text).is_some() && concluded(text) == concluded(against) {
                order.push(document(one).cmp(&document(other)));
            }
        }
    }
    order
}

/// That every arrival of `outcomes` gave each definition the one identity,
/// and that those which stored the rules of one relation in the same order
/// answer alike: every arrival, where the relations hold many values.
fn assert_one_outcome(
    set: &[String],
    one: bool,
    outcomes: &BTreeSet<(Vec<std::cmp::Ordering>, Vec<String>, Vec<String>)>,
) {
    let identities: BTreeSet<_> = outcomes.iter().map(|(_, held, _)| held).collect();
    assert_eq!(identities.len(), 1, "{set:?}: {outcomes:#?}");
    let answers: BTreeSet<_> = outcomes
        .iter()
        .map(|(stored, _, answers)| (one.then_some(stored), answers))
        .collect();
    let orders: BTreeSet<_> = answers.iter().map(|(stored, _)| stored).collect();
    assert_eq!(answers.len(), orders.len(), "{set:?}: {outcomes:#?}");
}

/// Every order and every split into documents of a set of definitions gives
/// each one identity, the same when it is written again, and the same
/// answers where the concepts hold many values. Where they hold one, the
/// answers are the same for every arrival that stores the rules of one
/// relation in the same order ([`stored_in_order`]).
async fn one_outcome_in_every_arrival(sets: &[&[&str]]) -> Result<()> {
    for set in sets {
        for one in [false, true] {
            let set: Vec<String> = set
                .iter()
                .map(|text| match one {
                    true => text
                        .replace(":app-k/b* ", ":app.k/b ")
                        .replace(":app-k/r* ", ":app.k/r "),
                    false => text.to_string(),
                })
                .collect();
            // An unstarred name is written in full, and needs no claim.
            let claims = if one { "" } else { MANY };
            let mut outcomes = BTreeSet::new();
            for documents in arrivals(set.len()) {
                let stored = stored_in_order(&set, &documents);
                let outcome = outcome(claims, &set, &documents).await?;
                outcomes.extend(outcome.map(|(held, answers)| (stored, held, answers)));
            }
            assert_one_outcome(&set, one, &outcomes);
        }
    }
    Ok(())
}

/// The same of definitions that conclude a relation a claim declares, for
/// every set of [`CONCEPTS`] and [`READERS`] whose concepts conclude a
/// record of the one member: the claim says what a reader reads, so a
/// reader that arrives before any definition is accepted, and is the same
/// rule.
#[dialog_common::test]
async fn it_reads_a_claimed_concept_alike_in_every_arrival() -> Result<()> {
    const CLAIMS: &str =
        "(concept :k/b :the app.k/b :as {:m any}) (concept :k/r :the app.k/r :as {:m any})";
    let records = |set: &&&[&str]| {
        set.iter()
            .all(|text| !text.contains("* ?v)") || !text.contains(":app-k/b* ?v"))
            && !set.iter().any(|text| text.contains("(option ?v)"))
    };
    let claimed = |text: &str, one: bool| {
        let text = text.replace(":app-k/", ":k/").replace(":app.k/", ":k/");
        match one {
            true => text.replace(":k/b* ", ":k/b ").replace(":k/r* ", ":k/r "),
            false => text,
        }
    };
    let mut compared = 0;
    for set in CONCEPTS.iter().chain(&READERS).filter(records) {
        for one in [false, true] {
            let set: Vec<String> = set.iter().map(|text| claimed(text, one)).collect();
            let claims = claimed(CLAIMS, one);
            let mut outcomes = BTreeSet::new();
            for documents in arrivals(set.len()) {
                let stored = stored_in_order(&set, &documents);
                let outcome = outcome(&claims, &set, &documents).await?;
                assert!(outcome.is_some(), "{set:?}: {documents:?} is refused");
                outcomes.extend(outcome.map(|(held, answers)| (stored, held, answers)));
            }
            assert_one_outcome(&set, one, &outcomes);
            compared += 1;
        }
    }
    assert!(compared > 10, "{compared}");
    Ok(())
}

/// [`CONCEPTS`] come to one outcome.
#[dialog_common::test]
async fn it_gives_a_concept_one_identity_and_one_answer_in_every_arrival() -> Result<()> {
    one_outcome_in_every_arrival(&CONCEPTS).await
}

/// [`READERS`] come to one outcome.
#[dialog_common::test]
async fn it_gives_a_reader_one_identity_and_one_answer_in_every_arrival() -> Result<()> {
    one_outcome_in_every_arrival(&READERS).await
}

/// [`MEMBERS`] come to one outcome.
#[dialog_common::test]
async fn it_reads_a_member_of_several_reads_alike_in_every_arrival() -> Result<()> {
    one_outcome_in_every_arrival(&MEMBERS).await
}

/// [`CONSTANTS`] come to one outcome.
#[dialog_common::test]
async fn it_reads_a_constant_member_alike_in_every_arrival() -> Result<()> {
    one_outcome_in_every_arrival(&CONSTANTS).await
}

/// Sets whose definitions of one concept give records of other members, or
/// a record and a plain value.
const SHAPES: [&[&str]; 7] = [
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v :n ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v :n ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/i ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m _ :n ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v :n ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/i ?v))",
        "(rule (deduce (?x :app-k/r* {:m (option ?v)})) (?x :app-k/b* {:m _ :n (option ?v)}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* ?v)) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* ?v)) (?x :c/k ?v))",
        "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* ?v))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v :n ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(rule (deduce (?x :out/a* ?v)) (?x :app-k/b* {:n ?v}))",
    ],
    &[
        "(rule (deduce (?x :app-k/b* {:m ?v :n ?v})) (?x :c/any ?v))",
        "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/k ?v))",
        "(induce {:on :c/go :when #{(_ :c/go ?y) (?y :app-k/b* {:n ?v})}
                  :assert #{(?y :out/f* ?v)}} @name :app.k/fires)",
    ],
];

/// [`SHAPES`] come to one outcome: of a concept that holds one value a
/// subject, one record is elected whole.
#[dialog_common::test]
async fn it_reads_records_of_other_members_alike_in_every_arrival() -> Result<()> {
    one_outcome_in_every_arrival(&SHAPES).await
}

/// Two replicas that write a reader of a concept nobody claims, one after
/// both definitions of what it reads and one between them, wrote one rule:
/// the reader says no type found of the definitions held, which another
/// order of arrival gives another of. Synced both ways, each writes it again
/// as the rule it has, and both answer alike.
#[dialog_common::test]
async fn it_writes_one_reader_on_two_replicas_in_two_orders() -> Result<()> {
    let wide = "(rule (deduce (?x :app.k/b {:m ?v :n ?v})) (?x :c/any ?v))";
    let one = "(rule (deduce (?x :app.k/b {:m ?v})) (?x :c/k ?v))";
    for reader in [
        "(rule (deduce (?x :app.k/r {:m ?v})) (?x :app.k/b ?v))",
        "(rule (deduce (?x :out/a* 1)) (?x :c/any _) (unless (?x :app.k/b _)))",
        "(induce {:on :c/go :when #{(_ :c/go ?y) (?y :app.k/b ?v)} :assert #{(?y :out/f* ?v)}} @name :app.k/fires)",
    ] {
        let (mut here, mut there) = Notebook::open_two().await?;
        let mut written = BTreeSet::new();
        for (notebook, order) in [
            (&mut here, [wide, one, reader]),
            (&mut there, [one, reader, wide]),
        ] {
            notebook.submit(BASE).await?;
            for text in order {
                let checked = notebook.check(text);
                if text == reader {
                    written.extend(identities(&checked));
                }
                notebook.submit(text).await?;
            }
        }
        assert_eq!(written.len(), 1, "{reader}: {written:?}");
        for (into, from) in [(&here, &there), (&there, &here)] {
            (into.branch.set_upstream(&from.branch))
                .perform(&into.operator)
                .await?;
            (into.branch.pull(dialog_repository::Download::MinimalRanges))
                .perform(&into.operator)
                .await?;
            into.branch.refresh(&into.operator).await?;
        }
        let mut answers = Vec::new();
        for notebook in [&mut here, &mut there] {
            written.extend(identities(&notebook.check(reader)));
            let mut rows = Vec::new();
            for read in ["(?x :app.k/b ?v)", "(?x :out/a* ?v)", "(?x :out/f* ?v)"] {
                rows.extend(notebook.submit(&asking(&read)).await?.0);
            }
            rows.sort();
            answers.push(rows);
        }
        assert_eq!(written.len(), 1, "{reader}: {written:?}");
        assert!(!answers[0].is_empty());
        assert_eq!(answers[0], answers[1], "{reader}");
    }
    Ok(())
}

/// Two definitions of one concept that give it other members are both
/// taken, and the author of each is told of the other and how to retract
/// it, in either order and in one text or two. Two of the same members are
/// alternatives, and nothing is said.
#[dialog_common::test]
fn it_warns_of_a_definition_of_other_members() -> Result<()> {
    let wide = "(rule (deduce (?x :app.k/b {:m ?v :n ?v})) (?x :c/any ?v))";
    let one = "(rule (deduce (?x :app.k/b {:m ?v})) (?x :c/i ?v))";
    let plain = "(rule (deduce (?x :app.k/b ?v)) (?x :c/i ?v))";
    let same = "(rule (deduce (?x :app.k/b {:m ?v})) (?x :c/k ?v))";
    type Check = fn(&Analyzer, &str) -> Checked;
    for run in [check as Check, dialog_notation::compiler::check_forms] {
        let told = |analyzer: &mut Analyzer, text: &str| -> Vec<String> {
            let checked = run(analyzer, text);
            analyzer.applied(&checked);
            assert_eq!(checked.refusals().count(), 0, "{text}");
            let said = checked.diagnostics().iter();
            said.map(|said| said.message.clone()).collect()
        };
        let base = {
            let mut analyzer = Analyzer::new()?;
            told(&mut analyzer, BASE);
            analyzer
        };
        let rule = |text: &str| identities(&check(&base, text)).remove(0);
        for (first, second) in [(wide, one), (one, wide), (plain, one), (one, plain)] {
            let mut analyzer = base.clone();
            assert!(told(&mut analyzer, first).is_empty());
            let said = told(&mut analyzer, second);
            assert_eq!(said.len(), 1, "{said:?}");
            let retract = format!("(uninstall {})", rule(first));
            assert!(said[0].contains(&retract), "{said:?}");
            let both = told(&mut base.clone(), &format!("{first} {second}"));
            assert_eq!(both.len(), 2, "{both:?}");
            assert_eq!(both[1], said[0]);
            // Retracted in the text that gives the other: nothing is left to say.
            let mut analyzer = base.clone();
            told(&mut analyzer, first);
            assert!(told(&mut analyzer, &format!("{retract} {second}")).is_empty());
        }
        assert!(told(&mut base.clone(), &format!("{one} {same}")).is_empty());
    }
    Ok(())
}

/// Once a definition is retracted, a session holds the concept as a new
/// one does that is given the others alone: in a document of its own, or
/// in the one that defines the concept anew.
#[dialog_common::test]
async fn it_forgets_the_record_of_a_retracted_definition() -> Result<()> {
    for (first, second, refused) in [
        (
            "(rule (deduce (?x :app.k/b {:m ?v :n ?v})) (?x :c/any ?v))",
            "(rule (deduce (?x :app.k/b {:m ?v})) (?x :c/i ?v))",
            "(select (?x :app.k/b {:n ?v}))",
        ),
        (
            "(rule (deduce (?x :app.k/b ?v)) (?x :c/i ?v))",
            "(rule (deduce (?x :app.k/b {:m ?v})) (?x :c/i ?v))",
            "(select (?x :app.k/b {:n ?v}))",
        ),
    ] {
        for together in [false, true] {
            let mut analyzer = Analyzer::new()?;
            assert_eq!(landed(&mut analyzer, BASE).refusals().count(), 0);
            let mut fresh = analyzer.clone();
            let rule = identities(&landed(&mut analyzer, first)).remove(0);
            let retract = format!("(uninstall {rule})");
            let documents = match together {
                true => vec![format!("{retract} {second}")],
                false => vec![retract, second.to_string()],
            };
            for document in &documents {
                let said: Vec<_> = landed(&mut analyzer, document)
                    .refusals()
                    .map(|said| said.refusal.clone())
                    .collect();
                assert!(said.is_empty(), "{document}: {said:?}");
            }
            assert_eq!(landed(&mut fresh, second).refusals().count(), 0);
            for read in [
                refused,
                "(select (?x :app.k/b {:m ?v}))",
                "(select (?x :app.k/b ?v))",
            ] {
                let verdict = |analyzer: &Analyzer| -> Vec<String> {
                    check(analyzer, read)
                        .refusals()
                        .map(|said| format!("{:?}", said.refusal))
                        .collect()
                };
                let said = verdict(&analyzer);
                assert_eq!(said, verdict(&fresh), "{documents:?} {read}");
                assert_eq!(said.is_empty(), read != refused, "{read}: {said:?}");
            }
        }
    }
    Ok(())
}

/// A concept named in full keeps its attribute however many definitions it
/// has: given one by one or in one document, each answers, to an analyzer
/// that opens the branch again too, and so does the one left once the other
/// is retracted.
#[dialog_common::test]
async fn it_reads_a_concept_named_in_full_by_every_definition() -> Result<()> {
    let first = "(rule (deduce (?x :demo.k/entry {:m ?v})) (?x :c/i ?v))";
    let second = "(rule (deduce (?x :demo.k/entry {:m ?v :n ?v})) (?x :c/k ?v))";
    let read = "(select (?x :demo.k/entry {:m ?v}))";
    let both = [
        "(c:1 :demo.k/entry {:m 1})",
        "(c:2 :demo.k/entry {:m :kk :n :kk})",
    ];
    for together in [false, true] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(BASE).await?;
        if together {
            notebook.submit(&format!("{first} {second}")).await?;
        } else {
            notebook.submit(first).await?;
            assert_eq!(notebook.submit(read).await?.0, both[..1]);
            notebook.submit(second).await?;
        }
        assert_eq!(notebook.submit(read).await?.0, both, "{together}");
        notebook.reopen(&[BASE, first, second])?;
        assert_eq!(notebook.submit(read).await?.0, both, "{together}, reopened");
        let mut base = Analyzer::new()?;
        landed(&mut base, BASE);
        let rule = identities(&check(&base, second)).remove(0);
        notebook.submit(&format!("(uninstall {rule})")).await?;
        assert_eq!(notebook.submit(read).await?.0, both[..1], "{together}");
    }
    Ok(())
}

/// A value of `any` read through a concept is answered as it is stored,
/// whatever number type another definition of the concept reads.
#[dialog_common::test]
async fn it_answers_a_stored_number_as_it_is_beside_a_definition_of_integers() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(BASE).await?;
    notebook.submit(MANY).await?;
    for definition in CONCEPTS[5] {
        let definition = definition.replace(":c/k", ":c/i");
        notebook.submit(&definition).await?;
    }
    assert_eq!(
        notebook.submit("(select (?t :app-k/r* {:m ?v}))").await?.0,
        [
            "(c:1 :app-k/r* {:m 1})",
            "(c:1 :app-k/r* {:m 7.5})",
            "(c:2 :app-k/r* {:m 7})",
            r#"(c:4 :app-k/r* {:m "text"})"#,
        ]
    );
    Ok(())
}

const TYPES: [&str; 11] = [
    "any",
    "text",
    "keyword",
    "entity",
    "natural",
    "natural16",
    "integer",
    "integer8",
    "float",
    "[:done :todo]",
    "[:done]",
];

/// What `text` comes to after `before`: its identities, or its refusals'
/// kinds.
fn verdict(before: &Analyzer, text: &str) -> Vec<String> {
    let checked = check(before, text);
    let mut refused: Vec<String> = checked
        .refusals()
        .map(|diagnostic| match &diagnostic.refusal {
            Some(Error::Mistyped(_)) => "mistyped".to_string(),
            Some(Error::Unlisted(_)) => "unlisted".to_string(),
            Some(Error::Refused(_)) => "refused".to_string(),
            other => format!("{other:?}"),
        })
        .collect();
    if refused.is_empty() {
        refused = identities(&checked);
    }
    refused
}

/// Two premises that read one variable give the concept over them one
/// identity or one refusal in either order: of any two types, read whole,
/// as a member or as an optional one. Each of the two tests that call this takes the claims
/// `declared`, so neither outlasts a test's time in a browser.
fn types_a_member_alike_in_either_order_of_its_premises(declared: &[&str]) -> Result<()> {
    let mut base = Analyzer::new()?;
    let claims: String = TYPES
        .iter()
        .enumerate()
        .map(|(at, kind)| {
            format!(
                "(concept :c/t{at} :the xyz.c/t{at} :as {kind})
                 (concept :c/r{at} :the xyz.c/r{at} :as {{:m {kind}}})
                 (concept :c/p{at} :the xyz.c/p{at} :as {{:m (option {kind})}})
                 (concept :c/o{at} :the xyz.c/o{at} :as {{:n natural :m (option {kind})}})\n"
            )
        })
        .collect();
    let concepts = "(concept :k/g :the xyz.k/g :as {:m any}) (rule (deduce (?x :k/g* {:m ?v})) (?x :c/t1* ?v))";
    assert!(!verdict(&base, &format!("{claims}{concepts}")).contains(&"refused".to_string()));
    landed(&mut base, &format!("{claims}{concepts}"));

    type Read = fn(usize) -> String;
    let whole: Read = |at| format!("(?x :c/t{at}* ?v)");
    let member: Read = |at| format!("(?x :c/r{at}* {{:m ?v}})");
    let optional: Read = |at| format!("(?x :c/o{at}* {{:m (option ?v)}})");
    let record: Read = |at| format!("(?x :c/r{at}* ?v)");
    let partial: Read = |at| format!("(?x :c/p{at}* ?v)");
    let generic: Read = |_| "(?x :k/g* {:m ?v})".to_string();
    let absent: Read = |_| "(?x :k/g* {:m (option ?v)})".to_string();
    let reads = [
        (whole, whole),
        (optional, whole),
        (optional, member),
        (optional, optional),
        (optional, generic),
        (absent, whole),
        (absent, optional),
        (record, record),
        (record, partial),
    ];
    for kind in declared {
        let mut analyzer = base.clone();
        let claim = format!("(concept :k/p :the xyz.k/p :as {{:m {kind}}})");
        assert_eq!(landed(&mut analyzer, &claim).refusals().count(), 0);
        for (first, second) in reads {
            for left in 0..TYPES.len() {
                for right in 0..TYPES.len() {
                    let (left, right) = (first(left), second(right));
                    let head = "(rule (deduce (?x :k/p* {:m ?v}))";
                    assert_eq!(
                        verdict(&analyzer, &format!("{head} {left} {right})")),
                        verdict(&analyzer, &format!("{head} {right} {left})")),
                        "claimed {kind:?}: {left} {right}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
fn it_types_a_member_alike_in_either_order_of_its_premises() -> Result<()> {
    types_a_member_alike_in_either_order_of_its_premises(&["any", "(option any)", "text"])
}

#[dialog_common::test]
fn it_types_a_member_alike_under_a_narrower_claim() -> Result<()> {
    let declared = &["natural", "keyword", "[:done :todo]", "[:done]"];
    types_a_member_alike_in_either_order_of_its_premises(declared)
}

/// A peer's rule reads a member that no definition this replica holds has.
/// It is held and answers nothing, sets nothing aside, and answers once a
/// definition with the member arrives, from the peer or written here. The
/// definition may come first, and the rule is the same one either way.
async fn answers_a_peers_reader_once_its_member_is_defined<E: Writer>(
    mut notebooks: Vec<Notebook<E>>,
) -> Result<()> {
    const HELD: &str = "(rule (deduce (?x :app.k/b {:m ?v})) (?x :c/i ?v))";
    const WIDE: &str = "(rule (deduce (?x :app.k/b {:m ?v :n ?v})) (?x :c/k ?v))";
    const READER: &str = "(rule (deduce (?x :out/a* ?v)) (?x :app.k/b {:n ?v}))";
    const SELECT: &str = "(select (?t :out/a* ?v))";
    let rules = |analyzer: &mut Analyzer, text: &str| -> (Vec<String>, Changes) {
        let checked = landed(analyzer, text);
        let said: Vec<_> = checked.refusals().map(|said| &said.refusal).collect();
        assert!(said.is_empty(), "{text}: {said:?}");
        let mut changes = Changes::new();
        for step in checked.steps() {
            if let Step::Deduce(rule) = step {
                (**rule).clone().assert(&mut changes);
            }
        }
        (identities(&checked), changes)
    };
    let mut read = BTreeSet::new();
    for (first, second) in [
        ("reader", "wide"),
        ("wide", "reader"),
        ("reader", "written"),
    ] {
        let mut notebook = notebooks.pop().expect("a notebook for each order");
        notebook.submit(BASE).await?;
        notebook.submit(HELD).await?;
        let mut answers = Vec::new();
        for arrives in [first, second] {
            // The peer holds the wide definition alone, or both.
            let mut theirs = Analyzer::new()?;
            rules(&mut theirs, BASE);
            if first == "reader" {
                rules(&mut theirs, HELD);
            }
            let (_, wide) = rules(&mut theirs, WIDE);
            let (identity, reader) = rules(&mut theirs, READER);
            read.extend(identity);
            match arrives {
                "written" => {
                    notebook.submit(WIDE).await?;
                }
                arrives => {
                    let changes = if arrives == "wide" { wide } else { reader };
                    dialog_repository::helpers::arrive(
                        &notebook.branch,
                        &notebook.operator,
                        changes,
                    )
                    .await?;
                    notebook.branch.refresh(&notebook.operator).await?;
                }
            }
            answers.push(notebook.submit(SELECT).await?.0);
        }
        assert!(answers[0].is_empty(), "{first}: {answers:?}");
        assert_eq!(answers[1], ["(c:2 :out/a* :kk)"], "{first}, {second}");
        assert_eq!(
            notebook.submit("(select (?t :app.k/b {:m ?v}))").await?.0,
            ["(c:1 :app.k/b {:m 1})", "(c:2 :app.k/b {:m :kk :n :kk})"],
            "{first}, {second}"
        );
        let aside = "(select (?r :rule/quarantined* ?why))";
        assert_eq!(notebook.submit(aside).await?.0, Vec::<String>::new());
    }
    assert_eq!(read.len(), 1, "{read:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_peers_reader_once_its_member_is_defined_on_a_volatile_branch() -> Result<()> {
    let mut notebooks = Vec::new();
    for _ in 0..3 {
        notebooks.push(Notebook::open().await?);
    }
    answers_a_peers_reader_once_its_member_is_defined(notebooks).await
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_a_peers_reader_once_its_member_is_defined_on_a_filesystem_branch() -> Result<()>
{
    let mut roots = Vec::new();
    let mut notebooks = Vec::new();
    for _ in 0..3 {
        let root = tempfile::tempdir()?;
        let (operator, branch) = filesystem::branch(root.path()).await?;
        notebooks.push(Notebook::on(operator, branch)?);
        roots.push(root);
    }
    answers_a_peers_reader_once_its_member_is_defined(notebooks).await
}

/// A rule of an earlier build, which typed what it reads of a concept by
/// one definition, arrives from a peer beside the rule this one writes. A
/// type written in the read gives the same rule, `(text ?v)`. Both are
/// held, both answer, and a read of anything else answers as before.
async fn reads_beside_a_typed_rule_of_a_peer<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    const DEFINED: &str = "(rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/t ?v))
        (rule (deduce (?x :app-k/b* {:m ?v})) (?x :c/i ?v))";
    const NEW: &str = "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m ?v}))";
    const OLD: &str = "(rule (deduce (?x :app-k/r* {:m ?v})) (?x :app-k/b* {:m (text ?v)}))";
    notebook.submit(BASE).await?;
    notebook.submit(MANY).await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(NEW).await?;
    let rows = [r#"(c:1 :app-k/r* {:m 1})"#, r#"(c:6 :app-k/r* {:m "tt"})"#];
    let select = "(select (?t :app-k/r* {:m ?v}))";
    assert_eq!(notebook.submit(select).await?.0, rows);

    let mut theirs = Analyzer::new()?;
    landed(&mut theirs, BASE);
    landed(&mut theirs, MANY);
    landed(&mut theirs, DEFINED);
    let new = identities(&check(&theirs, NEW));
    let checked = landed(&mut theirs, OLD);
    assert_eq!(checked.refusals().count(), 0);
    assert_ne!(identities(&checked), new, "two rules");
    let mut changes = Changes::new();
    for step in checked.steps() {
        if let Step::Deduce(rule) = step {
            (**rule).clone().assert(&mut changes);
        }
    }
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;

    assert_eq!(notebook.submit(select).await?.0, rows);
    notebook.submit("(assert (c:8 :c/i 8))").await?;
    assert_eq!(notebook.submit(select).await?.0.len(), 3);
    assert_eq!(
        notebook.submit("(select (?t :c/n ?v))").await?.0,
        ["(c:5 :c/n 5)"]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_beside_a_typed_rule_of_a_peer_on_a_volatile_branch() -> Result<()> {
    reads_beside_a_typed_rule_of_a_peer(Notebook::open().await?).await
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_beside_a_typed_rule_of_a_peer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    reads_beside_a_typed_rule_of_a_peer(Notebook::on(operator, branch)?).await
}

/// A value computed by `coalesce` is asked of its source as the type it is
/// written into: a value of another type is not stored, whether the source
/// is read through a claim of `any`, a concept, or a member of one.
#[dialog_common::test]
async fn it_stores_only_values_of_the_type_through_a_coalesce() -> Result<()> {
    for read in [
        "(?x :c/any ?u)",
        "(?x :app-k/p* ?u)",
        "(?x :app-k/m* {:m ?u})",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(BASE).await?;
        notebook.submit(MANY).await?;
        notebook
            .submit(&format!(
                r#"(concept :out/w :the xyz.out/w :as text)
                   (concept :raw/w :the xyz.out/w :as any)
                   (rule (deduce (?x :app-k/p* ?v)) (?x :c/any ?v))
                   (rule (deduce (?x :app-k/m* {{:m ?v}})) (?x :c/any ?v))
                   (rule (deduce (?x :out/w* ?v)) {read}
                     ({{:source ?u :fallback "none"}} coalesce ?v))"#
            ))
            .await?;
        assert_eq!(
            notebook.submit("(select (?x :raw/w* ?v))").await?.0,
            [r#"(c:4 :raw/w* "text")"#],
            "{read}"
        );
    }
    Ok(())
}

/// A concept whose claim is written takes the claim's type for what its
/// body leaves generic, as a `deduce` does, and where two claims of the
/// name would fit it is refused.
#[dialog_common::test]
fn it_types_a_generic_member_by_the_claim_written() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    landed(&mut analyzer, BASE);
    landed(
        &mut analyzer,
        "(rule (deduce (?x :app.k/b {:m ?v})) (?x :c/t ?v)) (concept :k/w :the app.k/w :as {:m text})",
    );
    let concept = "(rule (deduce (?x :k/w* {:m ?v})) (?x :app.k/b {:m ?v}))";
    assert_eq!(check(&analyzer, concept).refusals().count(), 0);
    let second = landed(
        &mut analyzer,
        "(concept :k/w :the app.k/other :as {:m natural})",
    );
    assert_eq!(second.refusals().count(), 0);
    let checked = landed(&mut analyzer, concept);
    let refused: Vec<_> = checked.refusals().collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(checked.steps().is_empty());
    Ok(())
}

/// A type a rule writes on what it reads is held against the claim it
/// writes into, wherever it is written: over a concept no claim is written
/// for the verdict is the one over a claim of `any` members, whole, as a
/// member or in a record within.
#[dialog_common::test]
fn it_holds_a_type_written_on_a_member_against_the_claim_written_into() -> Result<()> {
    const WORDS: [&str; 9] = [
        "text", "natural", "integer", "float", "natural8", "boolean", "entity", "bytes", "any",
    ];
    let mut refusals = 0;
    for written in WORDS.iter().filter(|word| **word != "any") {
        for into in WORDS {
            for (head, read) in [
                ("{:m ?v}", format!("{{:m ({written} ?v)}}")),
                ("{:m ?v}", format!("{{:m {{:n ({written} ?v)}}}}")),
                ("?v", format!("({written} ?v)")),
            ] {
                let mut verdicts = Vec::new();
                for (name, claim) in [
                    (":xyz.k/b", ""),
                    (":k/b*", "(concept :k/b :the xyz.k/b :as VALUE)"),
                ] {
                    let claim = claim.replace("VALUE", &head.replace("?v", "any"));
                    let mut analyzer = Analyzer::new()?;
                    assert_eq!(landed(&mut analyzer, BASE).refusals().count(), 0);
                    let program = format!(
                        "(concept :out/w :the xyz.out/w :as {into}) {claim}
                         (rule (deduce (?x {name} {head})) (?x :c/any ?v))
                         (rule (deduce (?x :out/w* ?v)) (?x {name} {read}))"
                    );
                    let checked = landed(&mut analyzer, &program);
                    let refused: Vec<_> = checked
                        .refusals()
                        .map(|refused| match &refused.refusal {
                            Some(Error::Mistyped(misfit)) => {
                                (misfit.declared.clone(), misfit.bound.clone())
                            }
                            other => panic!("{program}: {other:?}"),
                        })
                        .collect();
                    verdicts.push(refused);
                }
                assert_eq!(verdicts[0], verdicts[1], "{read} into {into}");
                if *written == into || into == "any" {
                    assert!(verdicts[0].is_empty(), "{read} into {into}: {verdicts:?}");
                }
                refusals += verdicts[0].len();
            }
        }
    }
    assert!(refusals > 100, "{refusals}");
    Ok(())
}
