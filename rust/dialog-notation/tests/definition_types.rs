//! What a rule is depends on its own text and on the claims written, never
//! on a definition of a concept it reads or on which came first (#1295).

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Checked, Error, Step, check};
use dialog_query::attribute::AttributeDescriptor;
use dialog_query::definition::{BuildError, Definition, Unsayable};
use dialog_query::types::Any;
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Premise, Proposition, Term, Value,
    Write,
};
use serde_json::json;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const BASE: &str = r#"
    (claim (:c/any any) :xyz.c/any)
    (claim (:c/n natural) :xyz.c/n)
    (claim (:c/i integer) :xyz.c/i)
    (claim (:c/k keyword) :xyz.c/k)
    (claim (:c/t text) :xyz.c/t)
    (claim (:c/e entity) :xyz.c/e)
    (claim (:c/go entity) :xyz.c/go)
    (claim (:c/r {:m [:done :todo]}) :xyz.c/r)
    (claim (:rule/quarantined* entity) :dialog.rule/quarantined)
    (claim (:out/a* any) :xyz.out/a)
    (claim (:out/f* any) :xyz.out/f)
    (claim (:out/t* text) :xyz.out/t)
    (assert (c:1 :c/any 7.5))
    (assert (c:2 :c/any 7))
    (assert (c:4 :c/any "text"))
    (assert (c:1 :c/i 1))
    (assert (c:2 :c/k :kk))
    (assert (c:5 :c/n 5))
    (assert (c:6 :c/t "tt"))
    (assert (c:3 :c/e c:2))"#;

const FIRES: &str = "(assert (c:9 :c/go c:1)) (assert (c:8 :c/go c:2)) (assert (c:7 :c/go c:4))";

/// Sets of definitions, and of concepts that read them.
const CONCEPTS: [&[&str]; 9] = [
    // A definition that reads its own concept, beside one that does not.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/e ?y) (?y :k/b* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}) (?x :c/k ?v))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/r {:m ?v}))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/r* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
    ],
    &[
        "(concept (?x :k/b* ?v) (?x :c/e ?y) (?y :k/b* ?v))",
        "(concept (?x :k/b* ?v) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* ?v))",
    ],
    // Two definitions of two types, read by a concept.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/i ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/t ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* ?v) (?x :c/any ?v))",
        "(concept (?x :k/b* ?v) (?x :c/i ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* ?v))",
    ],
];

/// Sets of definitions, and of rules and effects that read them, or that
/// write a type or an option on what they read.
const READERS: [&[&str]; 4] = [
    // By a rule, by an effect, and with a type or an option written.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(deduce (?x :out/a* ?v) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(effect (_ :c/go ?y) @name :app.k/fires
           (?y :k/b* {:m ?v})
           (assert (?y :out/f* ?v)))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m (option ?v)}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m (natural ?v)}))",
    ],
];

/// Sets with a definition that reads its member as two number types, or
/// through an option.
const MEMBERS: [&[&str]; 7] = [
    // A definition that may miss the member of its own concept it reads,
    // beside one that may not.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m (option ?v)}))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
    ],
    // A definition that reads its member as two number types.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v) (?x :c/i ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(deduce (?x :out/a* 1) (?x :k/b* {:m 7}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v) (?x :c/i ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/t ?v))",
        "(deduce (?x :out/t* ?v) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v) (?x :c/i ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/e ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :c/e ?v) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/e ?v) (?x :k/b* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/e ?v))",
    ],
    // A definition that reads its own member, which is there, and another
    // through an option.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}) (?x :c/r {:m (option ?v)}))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}) (?x :k/r* {:m (option ?v)}))",
        "(concept (?x :k/r* {:m ?v}) (?x :c/k ?v))",
    ],
];

/// Sets with a definition whose member is a constant.
const CONSTANTS: [&[&str]; 8] = [
    // A definition whose member is a constant, in its head or by an equality.
    &[
        r#"(concept (?x :k/b* {:m :open}) (?x :c/k _))"#,
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        r#"(concept (?x :k/b* {:m "t"}) (?x :c/k _))"#,
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        r#"(concept (?x :k/b* {:m true}) (?x :c/k _))"#,
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        r#"(concept (?x :k/b* {:m 1}) (?x :c/k _))"#,
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        r#"(concept (?x :k/b* {:m ?v}) (?x :c/k _) (?v = "t"))"#,
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* :open) (?x :c/k _))",
        "(concept (?x :k/b* ?v) (?x :c/n ?v))",
        "(concept (?x :k/r* ?v) (?x :k/b* ?v))",
    ],
    &[
        r#"(concept (?x :k/b* {:m :open}) (?x :c/k _))"#,
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(deduce (?x :out/a* ?v) (?x :k/b* {:m ?v}))",
    ],
    &[
        r#"(concept (?x :k/b* {:m 1}) (?x :c/k _))"#,
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(deduce (?x :out/a* ?v) (?x :k/b* {:m (natural ?v)}))",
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

/// What the definitions of `set` come to where they arrive as `documents`:
/// the identity of each, which is also the one it has when written again,
/// and what is answered. `None` where a rule arrives in a document before
/// any that defines what it reads, which is refused, `Error::Undeclared`.
async fn outcome(
    set: &[String],
    documents: &[Vec<usize>],
) -> Result<Option<(Vec<String>, Vec<String>)>> {
    let mut analyzer = Analyzer::new()?;
    assert_eq!(landed(&mut analyzer, BASE).refusals().count(), 0);
    let mut notebook = Notebook::open().await?;
    notebook.submit(BASE).await?;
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
    for relation in [":k/b", ":k/b*", ":k/r", ":k/r*", ":out/a*", ":out/f*"] {
        if !set
            .iter()
            .any(|text| text.contains(&format!("{relation} ")))
        {
            continue;
        }
        let member = set
            .iter()
            .any(|text| text.starts_with(&format!("(concept (?x {relation} {{")));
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
        .any(|text| text.starts_with("(concept (?x :k/b {:m ?v}) (?x :k/r "));
    if mutual {
        assert!(aside.is_empty(), "{set:?}: {aside:?}");
    }
    answers.extend(aside);
    Ok(Some((held, answers)))
}

/// Every order and every split into documents of a set of definitions gives
/// each one identity, the same when it is written again, and the same
/// answers, whether the concepts hold many values or one.
async fn one_outcome_in_every_arrival(sets: &[&[&str]]) -> Result<()> {
    for set in sets {
        for one in [false, true] {
            let set: Vec<String> = set
                .iter()
                .map(|text| match one {
                    true => text.replace(":k/b* ", ":k/b ").replace(":k/r* ", ":k/r "),
                    false => text.to_string(),
                })
                .collect();
            let mut outcomes = BTreeSet::new();
            for documents in arrivals(set.len()) {
                outcomes.extend(outcome(&set, &documents).await?);
            }
            assert_eq!(outcomes.len(), 1, "{set:?}: {outcomes:#?}");
        }
    }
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
        "(concept (?x :k/b* {:m ?v :n ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v :n ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/i ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m _ :n ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v :n ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/i ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m _ :n (option ?v)}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* ?v) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* ?v) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* ?v))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v :n ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(deduce (?x :out/a* ?v) (?x :k/b* {:n ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v :n ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(effect (_ :c/go ?y) @name :app.k/fires (?y :k/b* {:n ?v}) (assert (?y :out/f* ?v)))",
    ],
];

/// [`SHAPES`] come to one outcome: of a concept that holds one value a
/// subject, one record is elected whole.
#[dialog_common::test]
async fn it_reads_records_of_other_members_alike_in_every_arrival() -> Result<()> {
    one_outcome_in_every_arrival(&SHAPES).await
}

/// Two definitions of one concept that give it other members are both
/// taken, and the author of each is told of the other and how to retract
/// it, in either order and in one text or two. Two of the same members are
/// alternatives, and nothing is said.
#[dialog_common::test]
fn it_warns_of_a_definition_of_other_members() -> Result<()> {
    let wide = "(concept (?x :k/b {:m ?v :n ?v}) (?x :c/any ?v))";
    let one = "(concept (?x :k/b {:m ?v}) (?x :c/i ?v))";
    let plain = "(concept (?x :k/b ?v) (?x :c/i ?v))";
    let same = "(concept (?x :k/b {:m ?v}) (?x :c/k ?v))";
    type Check = fn(&Analyzer, &str) -> Checked;
    for run in [check as Check, dialog_notation::check_forms] {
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
            let retract = format!("(retract {})", rule(first));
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
            "(concept (?x :k/b {:m ?v :n ?v}) (?x :c/any ?v))",
            "(concept (?x :k/b {:m ?v}) (?x :c/i ?v))",
            "(select (?x :k/b {:n ?v}))",
        ),
        (
            "(concept (?x :k/b ?v) (?x :c/i ?v))",
            "(concept (?x :k/b {:m ?v}) (?x :c/i ?v))",
            "(select (?x :k/b {:n ?v}))",
        ),
    ] {
        for together in [false, true] {
            let mut analyzer = Analyzer::new()?;
            assert_eq!(landed(&mut analyzer, BASE).refusals().count(), 0);
            let mut fresh = analyzer.clone();
            let rule = identities(&landed(&mut analyzer, first)).remove(0);
            let retract = format!("(retract {rule})");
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
                "(select (?x :k/b {:m ?v}))",
                "(select (?x :k/b ?v))",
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
    let first = "(concept (?x :demo.k/entry {:m ?v}) (?x :c/i ?v))";
    let second = "(concept (?x :demo.k/entry {:m ?v :n ?v}) (?x :c/k ?v))";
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
        notebook.submit(&format!("(retract {rule})")).await?;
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
    for definition in CONCEPTS[5] {
        let definition = definition.replace(":c/k", ":c/i");
        notebook.submit(&definition).await?;
    }
    assert_eq!(
        notebook.submit("(select (?t :k/r* {:m ?v}))").await?.0,
        [
            "(c:1 :k/r* {:m 1})",
            "(c:1 :k/r* {:m 7.5})",
            "(c:2 :k/r* {:m 7})",
            r#"(c:4 :k/r* {:m "text"})"#,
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
/// as a member or as an optional one, with a claim of the concept written
/// or none. Each of the two tests that call this takes the claims
/// `declared`, so neither outlasts a test's time in a browser.
fn types_a_member_alike_in_either_order_of_its_premises(declared: [&str; 4]) -> Result<()> {
    let mut base = Analyzer::new()?;
    let claims: String = TYPES
        .iter()
        .enumerate()
        .map(|(at, kind)| {
            format!(
                "(claim (:c/t{at}* {kind}) :xyz.c/t{at})
                 (claim (:c/r{at}* {{:m {kind}}}) :xyz.c/r{at})
                 (claim (:c/p{at}* {{:m (option {kind})}}) :xyz.c/p{at})
                 (claim (:c/o{at}* {{:n natural :m (option {kind})}}) :xyz.c/o{at})\n"
            )
        })
        .collect();
    let concepts = "(concept (?x :k/g* {:m ?v}) (?x :c/t1* ?v))";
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
        if !kind.is_empty() {
            let claim = format!("(claim (:k/p* {{:m {kind}}}) :xyz.k/p)");
            assert_eq!(landed(&mut analyzer, &claim).refusals().count(), 0);
        }
        for (first, second) in reads {
            for left in 0..TYPES.len() {
                for right in 0..TYPES.len() {
                    let (left, right) = (first(left), second(right));
                    let head = "(concept (?x :k/p* {:m ?v})";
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
    types_a_member_alike_in_either_order_of_its_premises(["", "any", "(option any)", "text"])
}

#[dialog_common::test]
fn it_types_a_member_alike_under_a_narrower_claim() -> Result<()> {
    let declared = ["natural", "keyword", "[:done :todo]", "[:done]"];
    types_a_member_alike_in_either_order_of_its_premises(declared)
}

/// A peer's rule reads a member that no definition this replica holds has.
/// It is held and answers nothing, sets nothing aside, and answers once a
/// definition with the member arrives, from the peer or written here. The
/// definition may come first, and the rule is the same one either way.
async fn answers_a_peers_reader_once_its_member_is_defined<E: Writer>(
    mut notebooks: Vec<Notebook<E>>,
) -> Result<()> {
    const HELD: &str = "(concept (?x :k/b {:m ?v}) (?x :c/i ?v))";
    const WIDE: &str = "(concept (?x :k/b {:m ?v :n ?v}) (?x :c/k ?v))";
    const READER: &str = "(deduce (?x :out/a* ?v) (?x :k/b {:n ?v}))";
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
            notebook.submit("(select (?t :k/b {:m ?v}))").await?.0,
            ["(c:1 :k/b {:m 1})", "(c:2 :k/b {:m :kk :n :kk})"],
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
    const DEFINED: &str = "(concept (?x :k/b* {:m ?v}) (?x :c/t ?v))
        (concept (?x :k/b* {:m ?v}) (?x :c/i ?v))";
    const NEW: &str = "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))";
    const OLD: &str = "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m (text ?v)}))";
    notebook.submit(BASE).await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(NEW).await?;
    let rows = [r#"(c:1 :k/r* {:m 1})"#, r#"(c:6 :k/r* {:m "tt"})"#];
    let select = "(select (?t :k/r* {:m ?v}))";
    assert_eq!(notebook.submit(select).await?.0, rows);

    let mut theirs = Analyzer::new()?;
    landed(&mut theirs, BASE);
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

/// A rule built in Rust that holds `constant` in a field declared a natural:
/// one that reads it, or one that writes it.
fn mistyped(constant: Value, written: bool) -> Result<DeductiveRule> {
    let attribute = |the: &str, kind: Option<&str>| {
        let mut said = json!({ "the": the });
        if let Some(kind) = kind {
            said["as"] = json!(kind);
        }
        serde_json::from_value::<AttributeDescriptor>(said)
    };
    let read = |the: &str, kind, is: Term<Any>| -> Result<Premise> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("is".into(), is);
        let fields = [("is", attribute(the, kind)?)];
        let predicate = ConceptDescriptor::try_from(fields.to_vec())?;
        let query = ConceptQuery { terms, predicate };
        Ok(Premise::Assert(Proposition::Concept(query)))
    };
    let this = Term::<Any>::var("this");
    let constant = Term::Constant(constant);
    let every = read("xyz.c/n", None, Term::var("any"))?;
    Ok(match written {
        true => {
            let write = Write::new(attribute("xyz.out/n", Some("natural:"))?, this, constant);
            DeductiveRule::deduce(vec![write], vec![every])?
        }
        false => {
            let write = Write::new(attribute("xyz.out/f", None)?, this, Term::var("any"));
            let typed = read("xyz.c/n", Some("natural:"), constant)?;
            DeductiveRule::deduce(vec![write], vec![typed, every])?
        }
    })
}

/// A rule that holds a constant its relation's type does not have has no
/// primitive form. One that a peer stored is held and run all the same: the
/// replica opens and syncs, and a read of anything else answers as before.
async fn reads_beside_a_mistyped_rule_of_a_peer<E: Writer>(
    mut notebook: Notebook<E>,
) -> Result<()> {
    notebook.submit(BASE).await?;
    let others = [
        "(select (?x :c/n ?v))",
        "(select (?x :c/t ?v))",
        "(select (?x :c/any ?v))",
    ];
    let mut before = Vec::new();
    for select in others {
        before.push(notebook.submit(select).await?.0);
    }

    let mut changes = Changes::new();
    for constant in [Value::from("four".to_string()), Value::SignedInt(-4)] {
        for written in [false, true] {
            let rule = mistyped(constant.clone(), written)?;
            let why = match Definition::try_from(&rule) {
                Err(BuildError::Premise { why, .. } | BuildError::Write { why, .. }) => why,
                other => panic!("no form: {other:?}"),
            };
            assert!(matches!(why, Unsayable::NotOfType(..)), "{why}");
            rule.assert(&mut changes);
        }
    }
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;

    for (select, rows) in others.iter().zip(&before) {
        assert_eq!(&notebook.submit(select).await?.0, rows, "{select}");
    }
    let none: [&str; 0] = [];
    let found = notebook.submit("(select (?x :out/f* ?v))").await?.0;
    assert_eq!(found, none, "no natural is a text or below zero");
    notebook.submit("(claim (:out/n any) :xyz.out/n)").await?;
    let written = notebook.submit("(select (?x :out/n ?v))").await?.0;
    assert_eq!(written.len(), 1, "the rules that write run: {written:?}");
    let aside = "(select (?r :rule/quarantined* ?v))";
    assert_eq!(notebook.submit(aside).await?.0, none);
    notebook.submit("(assert (c:8 :c/n 8))").await?;
    assert_eq!(
        notebook.submit(others[0]).await?.0.len(),
        before[0].len() + 1
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_beside_a_mistyped_rule_of_a_peer_on_a_volatile_branch() -> Result<()> {
    reads_beside_a_mistyped_rule_of_a_peer(Notebook::open().await?).await
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_beside_a_mistyped_rule_of_a_peer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    reads_beside_a_mistyped_rule_of_a_peer(Notebook::on(operator, branch)?).await
}

/// A value computed by `coalesce` is asked of its source as the type it is
/// written into: a value of another type is not stored, whether the source
/// is read through a claim of `any`, a concept, or a member of one.
#[dialog_common::test]
async fn it_stores_only_values_of_the_type_through_a_coalesce() -> Result<()> {
    for read in ["(?x :c/any ?u)", "(?x :k/p* ?u)", "(?x :k/m* {:m ?u})"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(BASE).await?;
        notebook
            .submit(&format!(
                r#"(claim (:out/w* text) :xyz.out/w)
                   (claim (:raw/w* any) :xyz.out/w)
                   (concept (?x :k/p* ?v) (?x :c/any ?v))
                   (concept (?x :k/m* {{:m ?v}}) (?x :c/any ?v))
                   (deduce (?x :out/w* ?v) {read}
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
        "(concept (?x :k/b* {:m ?v}) (?x :c/t ?v)) (claim (:k/w* {:m text}) :app.k/w)",
    );
    let concept = "(concept (?x :k/w* {:m ?v}) (?x :k/b* {:m ?v}))";
    assert_eq!(check(&analyzer, concept).refusals().count(), 0);
    let second = landed(&mut analyzer, "(claim (:k/w* {:m natural}) :app.k/other)");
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
                for claim in ["", "(claim (:k/b* VALUE) :xyz.k/b)"] {
                    let claim = claim.replace("VALUE", &head.replace("?v", "any"));
                    let mut analyzer = Analyzer::new()?;
                    assert_eq!(landed(&mut analyzer, BASE).refusals().count(), 0);
                    let program = format!(
                        "(claim (:out/w* {into}) :xyz.out/w) {claim}
                         (concept (?x :k/b* {head}) (?x :c/any ?v))
                         (deduce (?x :out/w* ?v) (?x :k/b* {read}))"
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
