//! A premise that needs a value and holds a blank, `(?a > _)`, is refused in
//! every form (#1903). A blank has no value, so the premise failed every read
//! of what the rule holding it concludes, the stored facts included.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::syntax_rules::{self, StoredRules};
use dialog_notation::{Analyzer, Error, Segment};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::rule::DeduceDescriptor;
use dialog_repository::CommitError;
use serde_json::json;

#[path = "support/session.rs"]
mod session;

use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(concept :c/v :the xyz.c/v :as natural) (concept :o/r :the xyz.o/r :as any) \
    (concept :c/m :the xyz.c/m :as natural) (concept :c/l :the xyz.c/l :as any) \
    (concept :k/r :the xyz.k/r :as any)";

/// Each form that holds premises, one of them at the `%`.
const FORMS: [&str; 5] = [
    "(select (?e :c/v ?a) %)",
    "(rule (deduce (?e :k/r* ?a)) (?e :c/v ?a) %)",
    "(rule (deduce (?e :o/r* 1)) (?e :c/v ?a) %)",
    "(induce {:when #{(?e :c/v ?a) %} :assert #{(?e :o/r* 1)}})",
    "(rule (?e :c/v ?a) @name :xyz.e/f % (assert (?e :o/r* 1)))",
];

/// Premises that need a value where a blank stands, and the part it is.
const BLANK: [(&str, &str); 18] = [
    ("(?a > _)", "its right side"),
    ("(_ < ?a)", "its left side"),
    ("(_ >= 3)", "its left side"),
    ("(3 <= _)", "its right side"),
    ("(_ <= _)", "its left side"),
    ("(_ = _)", "one of its sides"),
    ("(natural _)", "what it types"),
    ("({:source _ :fallback 1} coalesce _)", "`:source`"),
    ("({:source ?a :fallback _} coalesce _)", "`:fallback`"),
    ("({:source ?a :fallback _} coalesce 3)", "`:fallback`"),
    ("({:source _ :fallback _} coalesce _)", "`:fallback`"),
    ("({:of _ :with 1} math-sum _)", "`:of`"),
    ("({:of 1 :with _} math-sum _)", "`:with`"),
    ("({:of _ :with _} math-sum _)", "`:of`"),
    ("({:of _ :by 2} math-quotient 1)", "`:of`"),
    ("(_ math-floor _)", "its input"),
    ("(_ boolean-not _)", "its input"),
    (
        "({:of _ :by [1 _]} collection-partition {:match _ :rest _})",
        "`:of`",
    ),
];

/// An `=` neither side of which is ever a value: each holds a blank, at some
/// depth. `?a` has a value and `?m` may have none.
const PATTERNS: [&str; 18] = [
    "([_ _] = _)",
    "(_ = [_ _])",
    "([_ _] = [_ _])",
    "([_] = [_])",
    "([[_]] = _)",
    "([?a _] = _)",
    "(_ = [?a _])",
    "([?a _] = [?a _])",
    "([1 _] = [_ 2])",
    "([_ ... _] = _)",
    "([?a ... _] = _)",
    "([?a ...] = _)",
    "({:k _} = _)",
    "(_ = {:k _})",
    "({:k _} = {:k _})",
    "({:k _ ...} = _)",
    "({:k 1 ...} = _)",
    "({:k 1 ... _} = _)",
];

/// Records whose every member has a value, or may have none, are values: an `=`
/// of one and a blank is taken under `unless` as it is where it must hold.
const CLOSED: [&str; 4] = [
    "({:k ?a} = _)",
    "({:k ?a} = {:k _})",
    "({:k (some ?m)} = _)",
    "({:k (option ?m)} = _)",
];

/// What `text` is refused for, each with the text it is placed at.
fn refusals(text: &str) -> Result<Vec<(Error, String)>> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    assert_eq!(claims.refusals().next(), None);
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    let refusals = checked.refusals().filter_map(|diagnostic| {
        let span = diagnostic.span?;
        let at = text.get(span.start.column as usize..span.end.column as usize)?;
        Some((diagnostic.refusal.clone()?, at.to_string()))
    });
    Ok(refusals.collect())
}

/// Whether `found` is the refusal of `premise` alone, as it is written and
/// where it is, for a blank that `part` of it holds. A form is shown with what
/// a bare `...` stands for, `... _`.
fn names(found: &[(Error, String)], premise: &str, part: &str) -> bool {
    let shown = premise.replace("...]", "... _]").replace("...}", "... _}");
    matches!(found, [(Error::BlankInput(said, blank), at)]
        if *said == shown && at == premise && blank == part)
}

#[dialog_common::test]
fn it_refuses_a_blank_where_a_value_is_needed() -> Result<()> {
    let mut wrong = Vec::new();
    for form in FORMS {
        for (premise, part) in BLANK {
            for written in [premise.to_string(), format!("(unless {premise})")] {
                let text = form.replace('%', &written);
                let found = refusals(&text)?;
                if !names(&found, premise, part) {
                    wrong.push(format!("{text}: {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
fn it_refuses_an_equality_with_a_blank_in_both_sides() -> Result<()> {
    let asserted = PATTERNS.iter().map(|premise| (*premise, false));
    let unless = PATTERNS.iter().map(|premise| (*premise, true));
    let mut wrong = Vec::new();
    for (premise, negated) in asserted.chain(unless) {
        for form in FORMS {
            let written = match negated {
                true => format!("(unless {premise})"),
                false => premise.to_string(),
            };
            // `?m` is read as a value that may be missing.
            let written = match premise.contains("?m") {
                true => format!("(?e :c/m (option ?m)) {written}"),
                false => written,
            };
            let text = form.replace('%', &written);
            let found = refusals(&text)?;
            if !names(&found, premise, "one of its sides") {
                wrong.push(format!("{text}: {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
fn it_takes_an_equality_of_a_record_that_is_a_value_and_a_blank() -> Result<()> {
    for premise in CLOSED {
        for premise in [premise.to_string(), format!("(unless {premise})")] {
            for form in FORMS {
                let read = format!("(?e :c/m (option ?m)) {premise}");
                let text = form.replace('%', &read);
                assert_eq!(refusals(&text)?, Vec::new(), "{text}");
            }
        }
    }
    Ok(())
}

/// Each premise that is refused is said, whichever is written first, and
/// also where another part of the form is refused as well.
#[dialog_common::test]
fn it_says_each_blank_whatever_order_they_are_written_in() -> Result<()> {
    let said = |premises: &str| -> Result<Vec<String>> {
        let found = refusals(&format!(
            "(rule (deduce (?e :o/r* 1)) (?e :c/v ?a) {premises})"
        ))?;
        let mut said: Vec<String> = found.iter().map(|(error, _)| error.to_string()).collect();
        assert_eq!(said.len(), 2, "{premises}: {found:?}");
        said.sort();
        Ok(said)
    };
    let one = said("(?a > _) (unless (natural _))")?;
    assert_eq!(one, said("(unless (natural _)) (?a > _)")?);
    assert_eq!(one, said("(?a < ?nothing) (unless (natural _)) (?a > _)")?);
    Ok(())
}

/// A premise that a rule about syntax makes is written nowhere: it is shown
/// as it was made, and the form is where it is said.
#[dialog_common::test]
async fn it_says_a_premise_a_syntax_rule_made_of_the_form() -> Result<()> {
    let (session, _) = test_session_with_peer().await;
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    analyzer.applied(&claims);
    let rule = "(rule (deduce (?f :syntax-expansion* `(?x > _))) @name :app/above \
        (?f :syntax-form `(app/above ?x)))";
    let used = "(rule (deduce (?e :o/r* 1)) (?e :c/v ?a) (app/above ?a))";
    let text = format!("{rule} {used}");
    let checked = syntax_rules::check(&analyzer, StoredRules::None, &text, &session).await?;
    let refused: Vec<_> = checked.refusals().collect();
    assert!(
        matches!(refused.as_slice(), [said]
            if matches!(&said.refusal, Some(Error::BlankInput(premise, _)) if premise == "(?a > _)")
                && said.path.first() == Some(&Segment::Item(1))),
        "{refused:?}"
    );
    Ok(())
}

/// The refused document writes nothing, and the relation it would have
/// concluded into answers what is stored.
#[dialog_common::test]
async fn it_writes_nothing_of_a_document_with_one() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (c:1 :c/v 3)) (assert (c:2 :o/r* 9))")
        .await?;
    let submitted = notebook
        .submit("(assert (c:3 :o/r* 8)) (rule (deduce (?e :o/r* 1)) (?e :c/v ?a) (?a > _))")
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(&submitted, Err(Ok(Error::BlankInput(..)))),
        "{submitted:?}"
    );
    let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
    assert_eq!(answered.0, ["(c:2 :o/r* 9)"]);
    Ok(())
}

/// One blank side of an equality takes the value of the other.
#[dialog_common::test]
async fn it_runs_a_blank_that_needs_no_value() -> Result<()> {
    for premise in [
        "(?a = _)",
        "(_ = ?a)",
        "({:source ?a :fallback 1} coalesce _)",
        "(?e :c/l ?l) (?l = [_ _])",
        "(?e :c/l ?l) ([_ _] = ?l)",
        "(?e :c/l ?l) (?l = [_ ...])",
        "([1 2] = [_ 2])",
        "([_ 2] = [1 2])",
        "([?a 2] = _)",
        "({:k ?a} = _)",
        "(unless ([?a 2] = [_ 3]))",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit("(assert (c:1 :c/v 3)) (assert (c:1 :c/l [1 2]))")
            .await?;
        notebook
            .submit(&format!(
                "(rule (deduce (?e :o/r* 1)) (?e :c/v ?a) {premise})"
            ))
            .await?;
        let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
        assert_eq!(answered.0, ["(c:1 :o/r* 1)"], "{premise}");
        // A select answers by the same premises as the rule.
        let answered = notebook
            .submit(&format!("(select (?e :c/v ?a) {premise})"))
            .await?;
        assert_eq!(answered.0, ["(c:1 :c/v 3)"], "{premise}");
    }
    Ok(())
}

/// Dialog-DB takes a `coalesce` with a blank fallback, which drops a row whose
/// source has no value: a rule with one that a peer or an older release stored
/// answers as before, though a check refuses to write it.
#[dialog_common::test]
async fn it_answers_a_stored_rule_with_a_blank_fallback() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [
            {
                "assert": { "with": {
                    "m": { "the": "xyz.c/m" },
                    "v": { "the": "xyz.c/v", "optional": true }
                } },
                "where": { "this": var("this"), "m": var("m"), "v": var("a") }
            },
            { "assert": "coalesce", "where": { "source": var("a"), "fallback": { "?": {} }, "is": var("b") } },
        ],
        "deduce": [{
            "attribute": { "the": "xyz.o/r", "cardinality": "many" },
            "of": var("this"),
            "is": var("b"),
        }],
    }))?;
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (c:1 :c/m 1 :c/v 3)) (assert (c:2 :c/m 2))")
        .await?;
    let rule = descriptor.compile()?;
    notebook
        .branch
        .transact(|transaction| {
            let rule = rule.clone();
            async move { Ok::<_, CommitError>(transaction.assert(rule)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
    assert_eq!(answered.0, ["(c:1 :o/r* 3)"]);
    Ok(())
}
