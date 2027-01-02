//! A rule that picks by one field of a record, `(min {:rank ?r :state ?c} :by ?r)`,
//! beside a field that lists its cases (#2096). It picks among what its premise
//! finds, and a premise finds none of another case than its concept lists.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Composite, Entity, Relation, Update as _, Value};
use dialog_notation::live::Live;
use dialog_repository::{Download, arrive};
use std::collections::BTreeMap;

#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = "(concept :s/case :the xyz.s/case :as {:rank natural :state #[:a :b]})
    (concept :s/wide :the xyz.s/case :as {:rank natural :state any})
    (concept :s/less :the xyz.s/less :as {:rank natural :state #[:a]})
    (concept :s/any :the xyz.s/any :as {:rank natural :state any})
    (concept :s/pick :the xyz.s/pick :as {:rank natural :state #[:a :b]})
    (concept :s/keyed :the xyz.s.keyed :as {text #[:a :b]})
    (concept :s/set :the xyz.s/set :as #[:a :b])";

const FACTS: &str =
    "(assert (s:1 :s/case* {:rank 2 :state :b})) (assert (s:1 :s/case* {:rank 1 :state :a}))
    (assert (s:2 :s/case* {:rank 3 :state :b})) (assert (s:1 :s/less* {:rank 4 :state :a}))";

const PICK: &str = "(?s :s/pick ?v)";

/// The rule is taken as written, whichever elector picks and however the
/// listed field is read, and answers the same whatever is written first.
#[dialog_common::test]
async fn it_takes_a_listed_field_from_one_that_lists_the_same() -> Result<()> {
    let least = [
        "(s:1 :s/pick {:rank 1 :state :a})",
        "(s:2 :s/pick {:rank 3 :state :b})",
    ];
    let last = [
        "(s:1 :s/pick {:rank 2 :state :b})",
        "(s:2 :s/pick {:rank 3 :state :b})",
    ];
    for (head, relation, state, rows) in [
        (
            "(min {:rank ?r :state ?c} :by ?r)",
            ":s/case*",
            "?c",
            &least[..],
        ),
        (
            "(min {:rank ?r :state ?c} :by ?r)",
            ":s/case*",
            "(#[:a :b] ?c)",
            &least,
        ),
        ("(max {:rank ?r :state ?c} :by ?r)", ":s/case*", "?c", &last),
        (
            "(min {:rank ?r :state ?c} :by ?r)",
            ":s/less*",
            "?c",
            &["(s:1 :s/pick {:rank 4 :state :a})"],
        ),
    ] {
        let rule = format!(
            "(rule (deduce (?s :s/pick {head})) (?s {relation} {{:rank ?r :state {state}}}))"
        );
        for order in orders(&[FACTS, &rule]) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            for document in &order {
                notebook.submitted(document).await?;
            }
            assert_eq!(notebook.submitted(PICK).await?.0, rows, "{order:?}");
        }
    }
    Ok(())
}

/// A rule that writes the listed field of each into a collection or a set is
/// taken as well: neither elects.
#[dialog_common::test]
async fn it_takes_one_into_a_collection_and_a_set() -> Result<()> {
    for (head, read, rows) in [
        (
            ":s/keyed* {\"x\" ?c}",
            "(s:1 :s/keyed* {?k ?v})",
            ["(s:1 :s/keyed* {\"x\" :a})", "(s:1 :s/keyed* {\"x\" :b})"],
        ),
        (
            ":s/set* ?c",
            "(s:1 :s/set* ?v)",
            ["(s:1 :s/set* :a)", "(s:1 :s/set* :b)"],
        ),
    ] {
        for state in ["?c", "(#[:a :b] ?c)"] {
            let rule =
                format!("(rule (deduce (?s {head})) (?s :s/case* {{:rank ?r :state {state}}}))");
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook.submit(FACTS).await?;
            notebook.submitted(&rule).await?;
            assert_eq!(notebook.submitted(read).await?.0, rows, "{rule}");
        }
    }
    Ok(())
}

/// A field of `any` read by the cases is picked among those alone: one of
/// another case that ranks first or last is not found, so it is not picked.
#[dialog_common::test]
async fn it_picks_among_the_cases_a_field_of_any_is_read_by() -> Result<()> {
    for head in [
        "(min {:rank ?r :state ?c} :by ?r)",
        "(max {:rank ?r :state ?c} :by ?r)",
    ] {
        let rule = format!(
            "(rule (deduce (?s :s/pick {head})) (?s :s/any* {{:rank ?r :state (#[:a :b] ?c)}}))"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook.submitted(&rule).await?;
        for fact in [
            "{:rank 0 :state :a-0}",
            "{:rank 1 :state :a}",
            "{:rank 9 :state :a-0}",
        ] {
            let fact = format!("(assert (s:1 :s/any* {fact}))");
            notebook.submitted(&fact).await?;
        }
        let rows = notebook.submitted(PICK).await?.0;
        assert_eq!(rows, ["(s:1 :s/pick {:rank 1 :state :a})"], "{rule}");
    }
    Ok(())
}

/// The record `{:rank rank :state :z}` under what `:s/case` is stored by, as
/// a peer's data holds it: no concept has judged it.
fn unlisted(changes: &mut Changes, of: &str, rank: u128) -> Result<()> {
    let record = Composite::map([
        (Value::String("rank".into()), Value::UnsignedInt(rank)),
        (Value::String("state".into()), Value::Entity("z:".parse()?)),
    ])?;
    changes.associate(
        "xyz.s/case".parse::<Relation>()?,
        of.parse::<Entity>()?,
        Value::Composite(record),
        Cardinality::Many,
    );
    Ok(())
}

/// As a peer: a case the concept does not list, landed on the peer's branch
/// with no check and pulled before the rule or after it, is neither concluded
/// nor picked over one that is listed.
#[dialog_common::test]
async fn it_elects_no_case_a_peer_writes_that_is_not_listed() -> Result<()> {
    for (head, elected) in [
        ("(min {:rank ?r :state ?c} :by ?r)", "{:rank 1 :state :a}"),
        ("(max {:rank ?r :state ?c} :by ?r)", "{:rank 2 :state :b}"),
    ] {
        let rule =
            format!("(rule (deduce (?s :s/pick {head})) (?s :s/case* {{:rank ?r :state ?c}}))");
        for first in [true, false] {
            let (mut here, mut peer) = Notebook::open_two().await?;
            here.submit(CLAIMS).await?;
            peer.submit(CLAIMS).await?;
            peer.submit(FACTS).await?;
            let mut changes = Changes::new();
            unlisted(&mut changes, "s:1", 0)?;
            unlisted(&mut changes, "s:1", 9)?;
            unlisted(&mut changes, "s:3", 0)?;
            arrive(&peer.branch, &peer.operator, changes).await?;
            if first {
                here.submit(&rule).await?;
            }
            here.branch
                .set_upstream(&peer.branch)
                .perform(&here.operator)
                .await?;
            here.branch
                .pull(Download::MinimalRanges)
                .perform(&here.operator)
                .await?;
            if !first {
                here.submit(&rule).await?;
            }
            assert_eq!(
                here.submitted("(s:3 :s/wide* ?v)").await?.0,
                ["(s:3 :s/wide* {:rank 0 :state :z})"],
                "it is there, for a concept that takes any case"
            );
            assert_eq!(
                here.submitted(PICK).await?.0,
                [
                    format!("(s:1 :s/pick {elected})"),
                    "(s:2 :s/pick {:rank 3 :state :b})".to_string()
                ],
                "{rule}, the rule first: {first}"
            );
        }
    }
    Ok(())
}

/// Kept standing over writes and retractions, of cases listed and not, and by
/// either elector, the rule answers what a new read does and what a model
/// says: of the listed records of each subject, the one of the least or of
/// the greatest rank.
#[dialog_common::test]
async fn it_answers_live_as_it_does_anew() -> Result<()> {
    for word in ["min", "max"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submitted(&format!(
                "(rule (deduce (?s :s/pick ({word} {{:rank ?r :state ?c}} :by ?r))) (?s :s/case* {{:rank ?r :state ?c}}))"
            ))
            .await?;
        let live = Live::new(notebook.branch.clone());
        let mut standing = live.standing(notebook.select(PICK)?)?;
        let operator = notebook.operator.clone();
        let mut answers = standing.poll(&operator).await?.unwrap_or_default();
        let mut stored: BTreeMap<(u32, u32), &str> = BTreeMap::new();
        for step in 0..40_u32 {
            // Each record of three subjects and seven ranks comes in an order
            // of its own, and goes the second time it is met.
            let at = (step * 11 + step / 21) % 21;
            let (subject, rank) = (at % 3, at / 3);
            let state = [":a", ":z", ":b"][(at % 5 % 3) as usize];
            let write = match stored.remove(&(subject, rank)) {
                Some(_) => "retract",
                None => {
                    stored.insert((subject, rank), state);
                    "assert"
                }
            };
            let record = format!("(s:{subject} :s/wide* {{:rank {rank} :state {state}}})");
            notebook.submitted(&format!("({write} {record})")).await?;
            if let Some(now) = standing.poll(&operator).await? {
                answers = now;
            }
            let mut held: Vec<String> = answers.iter().map(ToString::to_string).collect();
            held.sort();
            let model: Vec<String> = (0..3)
                .filter_map(|subject| {
                    let mut listed = stored
                        .iter()
                        .filter(|((of, _), state)| *of == subject && **state != ":z");
                    let (key, state) = match word {
                        "min" => listed.next(),
                        _ => listed.next_back(),
                    }?;
                    Some(format!(
                        "(s:{subject} :s/pick {{:rank {} :state {state}}})",
                        key.1
                    ))
                })
                .collect();
            assert_eq!(
                notebook.submitted(PICK).await?.0,
                model,
                "{word} {step} anew"
            );
            assert_eq!(held, model, "{word} {step} live");
        }
    }
    Ok(())
}
