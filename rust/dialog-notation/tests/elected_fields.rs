//! A rule whose head elects a field, `{:rank (min ?r) :state ?c}`, is judged
//! by the claim of what it concludes, as one that elects none is (#2096): a
//! field that lists its cases takes one that lists the same, a candidate it
//! does not list is not elected, and what can never fit is refused.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Error};
use std::collections::BTreeMap;

#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = "(concept :s/case :the xyz.s/case :as {:rank natural :state [:a :b]})
    (concept :s/wide :the xyz.s/case :as {:rank natural :state any})
    (concept :s/less :the xyz.s/less :as {:rank natural :state [:a]})
    (concept :s/more :the xyz.s/more :as {:rank natural :state [:a :b :c]})
    (concept :s/any :the xyz.s/any :as {:rank natural :state any})
    (concept :s/text :the xyz.s/text :as {:rank text :state [:a :b]})
    (concept :s/pick :the xyz.s/pick :as {:rank natural :state [:a :b]})
    (concept :s/keyed :the xyz.s.keyed :as {text [:a :b]})
    (concept :s/set :the xyz.s/set :as [:a :b])
    (concept :s/one :the xyz.s/one :as [:a :b])
    (concept :s/open :the xyz.s/open :as {:rank natural :state entity})";

const FACTS: &str =
    "(assert (s:1 :s/case* {:rank 2 :state :b})) (assert (s:1 :s/case* {:rank 1 :state :a}))
    (assert (s:2 :s/case* {:rank 3 :state :b})) (assert (s:1 :s/less* {:rank 4 :state :a}))";

const PICK: &str = "(select (?s :s/pick ?v))";

/// What `rule` is refused with beside [`CLAIMS`].
fn refused(rule: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    let checked = check(&analyzer, rule);
    Ok(checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect())
}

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
        ("{:rank (min ?r) :state ?c}", ":s/case*", "?c", &least[..]),
        (
            "{:rank (min ?r) :state ?c}",
            ":s/case*",
            "([:a :b] ?c)",
            &least,
        ),
        ("{:rank (max ?r) :state ?c}", ":s/case*", "?c", &last),
        (
            "{:rank (min ?r) :state ?c}",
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
            "(select (s:1 :s/keyed* {?k ?v}))",
            ["(s:1 :s/keyed* {\"x\" :a})", "(s:1 :s/keyed* {\"x\" :b})"],
        ),
        (
            ":s/set* ?c",
            "(select (s:1 :s/set* ?v))",
            ["(s:1 :s/set* :a)", "(s:1 :s/set* :b)"],
        ),
    ] {
        for state in ["?c", "([:a :b] ?c)"] {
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

/// A field that lists a case the claim does not and one of another type are
/// refused, by what is wrong and in the author's words.
#[dialog_common::test]
fn it_refuses_a_field_that_does_not_fit() -> Result<()> {
    for head in ["{:rank (min ?r) :state ?c}", "{:rank (max ?r) :state ?c}"] {
        let rule =
            format!("(rule (deduce (?s :s/pick {head})) (?s :s/more* {{:rank ?r :state ?c}}))");
        let said = refused(&rule)?;
        let [Error::Unlisted(unlisted)] = said.as_slice() else {
            panic!("{rule}: {said:#?}");
        };
        assert_eq!(unlisted.variable, "?c", "{rule}");
        assert_eq!(unlisted.bound, "[:a :b :c]", "{rule}");
        assert_eq!(unlisted.listing, "[:a :b]", "{rule}");
        assert_eq!(
            unlisted.write, "(?s :s/pick {:rank ?r :state ?c})",
            "{rule}"
        );
        let rule =
            format!("(rule (deduce (?s :s/pick {head})) (?s :s/text* {{:rank ?r :state ?c}}))");
        let said = refused(&rule)?;
        let [Error::Mistyped(mistyped)] = said.as_slice() else {
            panic!("{rule}: {said:#?}");
        };
        assert_eq!(mistyped.variable, "?r", "{rule}");
    }
    Ok(())
}

/// A field read as `entity` may be of a case that is not listed, so it is
/// refused where a field elects or a whole value is picked by a number, as it
/// is where nothing elects. Read by the cases, each is taken.
#[dialog_common::test]
fn it_refuses_an_entity_as_a_head_that_elects_nothing_does() -> Result<()> {
    for (head, open) in [
        ("(?s :s/pick {:rank ?r :state ?c})", ":s/open"),
        ("(?s :s/pick {:rank (min ?r) :state ?c})", ":s/open*"),
        ("(?s :s/pick {:rank (max ?r) :state ?c})", ":s/open*"),
        ("(?s :s/one ?c)", ":s/open"),
        ("(?s :s/one (min ?c :by ?r))", ":s/open*"),
        ("(?s :s/one (max ?c :by ?r))", ":s/open*"),
    ] {
        let rule = format!("(rule (deduce {head}) (?s {open} {{:rank ?r :state ?c}}))");
        let said = refused(&rule)?;
        let [Error::Unlisted(unlisted)] = said.as_slice() else {
            panic!("{rule}: {said:#?}");
        };
        assert_eq!(unlisted.variable, "?c", "{rule}");
        assert_eq!(unlisted.bound, "entity", "{rule}");
        assert_eq!(unlisted.listing, "[:a :b]", "{rule}");
        let rule = format!("(rule (deduce {head}) (?s {open} {{:rank ?r :state ([:a :b] ?c)}}))");
        assert_eq!(refused(&rule)?, [], "{rule}");
    }
    Ok(())
}

/// One read as `any` is read by the listed cases, as by a head that elects
/// nothing, whether or not its author says so: a candidate of another is not
/// elected.
#[dialog_common::test]
async fn it_elects_among_the_listed_cases_of_any() -> Result<()> {
    for head in ["{:rank (min ?r) :state ?c}", "{:rank (max ?r) :state ?c}"] {
        for state in ["?c", "([:a :b] ?c)"] {
            let rule = format!(
                "(rule (deduce (?s :s/pick {head})) (?s :s/any* {{:rank ?r :state {state}}}))"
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
    }
    Ok(())
}

/// As a peer: a case the claim does not list, written through a wider claim
/// of what is read and synced before the rule or after it, is neither
/// concluded nor elected over one that is.
#[dialog_common::test]
async fn it_elects_no_case_a_peer_writes_that_is_not_listed() -> Result<()> {
    for (head, elected) in [
        ("{:rank (min ?r) :state ?c}", "{:rank 1 :state :a}"),
        ("{:rank (max ?r) :state ?c}", "{:rank 2 :state :b}"),
    ] {
        let rule =
            format!("(rule (deduce (?s :s/pick {head})) (?s :s/case* {{:rank ?r :state ?c}}))");
        for first in [true, false] {
            let (mut here, mut peer) = Notebook::open_two().await?;
            here.submit(CLAIMS).await?;
            peer.submit(CLAIMS).await?;
            peer.submit(FACTS).await?;
            peer.submit("(assert (s:1 :s/wide* {:rank 0 :state :a-0})) (assert (s:1 :s/wide* {:rank 9 :state :a-0})) (assert (s:3 :s/wide* {:rank 0 :state :a-0}))")
                .await?;
            if first {
                here.submit(&rule).await?;
            }
            here.branch
                .set_upstream(&peer.branch)
                .perform(&here.operator)
                .await?;
            here.branch
                .pull(dialog_repository::Download::MinimalRanges)
                .perform(&here.operator)
                .await?;
            if !first {
                here.submit(&rule).await?;
            }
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
                "(rule (deduce (?s :s/pick {{:rank ({word} ?r) :state ?c}})) (?s :s/case* {{:rank ?r :state ?c}}))"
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
