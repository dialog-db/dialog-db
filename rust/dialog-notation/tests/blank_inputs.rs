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
use serde_json::{Value, json};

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
const PATTERNS: [&str; 19] = [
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
    "([?a ...] = [3 ...])",
    "({:k _} = _)",
    "(_ = {:k _})",
    "({:k _} = {:k _})",
    "({:k _ ...} = _)",
    "({:k 1 ...} = _)",
    "({:k 1 ... _} = _)",
];

/// An `=` that runs asserted and is refused under `unless`, where a map is
/// open: it stands for every map that holds its entries. Each with what the
/// refusal says to write, under `?mm` where `?m` is used. `?m` may have no
/// value.
const OPEN: [(&str, &str); 8] = [
    (
        "({:k 3} = {:k ?a})",
        "(?m = {:k 3}) (unless (?m = {:k ?a}))",
    ),
    (
        "({:k ?a} = {:k 3})",
        "(?m = {:k ?a}) (unless (?m = {:k 3}))",
    ),
    (
        "({:k ?a} = {:k _})",
        "(?m = {:k ?a}) (unless (?m = {:k _}))",
    ),
    (
        "({:k _} = {:k ?a})",
        "(?m = {:k ?a}) (unless (?m = {:k _}))",
    ),
    (
        "([{:k 3}] = [{:k ?a}])",
        "(?m = [{:k 3}]) (unless (?m = [{:k ?a}]))",
    ),
    ("({:k ?a} = _)", ""),
    ("(_ = {:k ?a})", ""),
    ("({:k (option ?m)} = _)", ""),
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

/// A map under `unless` is no blank its author wrote, so the refusal says what
/// the map stands for there, and what it says to write is accepted.
#[dialog_common::test]
fn it_says_that_a_map_under_unless_is_open() -> Result<()> {
    let mut wrong = Vec::new();
    for (premise, instead) in OPEN {
        for form in FORMS {
            let beside = match premise.contains("?m") {
                true => "(?e :c/m (option ?m)) ",
                false => "",
            };
            let text = form.replace('%', &format!("{beside}(unless {premise})"));
            let found = refusals(&text)?;
            let any = instead.is_empty();
            if !matches!(&found[..], [(error @ Error::OpenMap(said, _), at)]
                if said == premise
                    && at == premise
                    && error.to_string().contains("stands for every map that holds its entries")
                    && error.to_string().contains("and `_` for every value") == any
                    && error.to_string().contains(instead))
            {
                wrong.push(format!("{text}: {found:?}"));
            }
            let written = match any {
                true => format!("{beside}(unless {})", premise.replace('_', "?a")),
                false => instead.to_string(),
            };
            let text = form.replace('%', &written);
            let found = refusals(&text)?;
            if !found.is_empty() {
                wrong.push(format!("instead, {text}: {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What a refusal says to write takes a name the form does not have, whichever
/// premise has it, and says the side whose variables have a value: written so,
/// the form answers.
#[dialog_common::test]
async fn it_says_to_write_a_name_the_form_does_not_have() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (c:1 :c/v 3 :c/m 7)) (assert (c:4 :c/v 6 :c/m 8))")
        .await?;
    for (beside, premise, instead) in [
        (
            "(?e :c/v ?b) (?e :c/m ?m)",
            "({:k 3} = {:k ?b})",
            "(?mm = {:k 3}) (unless (?mm = {:k ?b}))",
        ),
        (
            "(?e :c/v ?b) (?e :c/m ?mm) (?e :c/m ?m)",
            "({:k 3} = {:k ?b})",
            "(?mmm = {:k 3}) (unless (?mmm = {:k ?b}))",
        ),
        (
            "(?e :c/v ?b) (?e :c/m ?m) (?x = 3)",
            "({:k ?x} = {:k ?b})",
            "(?mm = {:k ?x}) (unless (?mm = {:k ?b}))",
        ),
    ] {
        let text = format!("(select {beside} (unless {premise}))");
        let found = refusals(&text)?;
        assert!(
            matches!(&found[..], [(Error::OpenMap(said, Some(write)), _)]
                if said == premise && write == instead),
            "{text}: {found:?}"
        );
        let rows = notebook
            .submit(&format!("(select {beside} {instead})"))
            .await?
            .0;
        assert_eq!(rows.len(), 1, "{instead}: {rows:?}");
        assert!(rows[0].starts_with("(c:4 "), "{instead}: {rows:?}");
    }
    // The side of a variable nothing binds has no value to bind outside.
    let found = refusals("(select (?e :c/v ?b) (unless ({:k ?x} = {:k ?b})))")?;
    assert!(
        matches!(&found[..], [(Error::OpenMap(_, Some(write)), _)]
            if write == "(?m = {:k ?b}) (unless (?m = {:k ?x}))"),
        "{found:?}"
    );
    Ok(())
}

/// A list, a map or a set built of what may have no value is not there where
/// it has none, and the row was dropped with nothing said, or the map given
/// without its entry: it is refused as the source and as the fallback, in
/// every form and order, asserted and under `unless`, and named as written.
#[dialog_common::test]
fn it_refuses_to_build_of_what_may_have_no_value() -> Result<()> {
    let mut wrong = Vec::new();
    let read = "(?e :c/m (option ?m))";
    for composite in [
        "[?x 1]",
        "#{?x}",
        "{:k ?x}",
        "[1 {:k [?x]}]",
        "[1 ... ?x]",
        "[(option ?x) 1]",
        "#{(option ?x)}",
    ] {
        for (cell, other) in [
            ("source", ":fallback 0"),
            ("fallback", ":source ?m"),
            ("fallback", ":source ?a"),
        ] {
            for (missing, ties) in [("m", ""), ("f", "(?f = ?m)"), ("f", "(?m = ?g) (?g = ?f)")] {
                let composite = composite.replace("?x", &format!("?{missing}"));
                let premise = format!("({{:{cell} {composite} {other}}} coalesce ?b)");
                for premises in [
                    format!("{read} {ties} {premise}"),
                    format!("{premise} {ties} {read}"),
                    format!("(?e :c/v ?b) (unless {premise}) {ties} {read}"),
                ] {
                    for form in FORMS {
                        let text = form.replace('%', &premises);
                        let found = refusals(&text)?;
                        if !matches!(&found[..], [(Error::BuiltOfOptional(said, at_cell, of), at)]
                            if *said == premise && *at == premise && at_cell == cell && of == missing)
                        {
                            wrong.push(format!("{text}: {found:?}"));
                        }
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What the refusal says to write is taken: a value given first, which keeps
/// the row, or a premise that keeps only the rows that have one.
#[dialog_common::test]
async fn it_builds_of_what_is_given_a_value_first() -> Result<()> {
    let read = "(?e :c/v ?a) (?e :c/m (option ?m))";
    for (premises, expected) in [
        (
            "({:source ?m :fallback 0} coalesce ?n) ({:source ?m :fallback [?n 1]} coalesce ?b)",
            &["(c:1 :o/r* 7)", "(c:2 :o/r* [0 1])"][..],
        ),
        (
            "({:source ?m :fallback 0} coalesce ?n) ({:source [?n 1] :fallback 0} coalesce ?b)",
            &["(c:1 :o/r* [7 1])", "(c:2 :o/r* [0 1])"],
        ),
        (
            "(natural ?m) ({:source [?m 1] :fallback 0} coalesce ?b)",
            &["(c:1 :o/r* [7 1])"],
        ),
        (
            "(?m > 1) ({:source {:k ?m} :fallback 0} coalesce ?b)",
            &["(c:1 :o/r* {:k 7})"],
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit("(assert (c:1 :c/v 3 :c/m 7)) (assert (c:2 :c/v 4))")
            .await?;
        let selected = notebook
            .submit(&format!("(select {read} {premises})"))
            .await?;
        assert_eq!(selected.0.len(), expected.len(), "{premises}");
        notebook
            .submit(&format!("(rule (deduce (?e :o/r* ?b)) {read} {premises})"))
            .await?;
        let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
        assert_eq!(answered.0, expected, "{premises}");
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

/// A fallback that is the source itself gives nothing where the source has no
/// value, and the row was dropped with nothing said (#2046): it is refused in
/// every form, and named as what it is.
#[dialog_common::test]
fn it_refuses_a_fallback_that_is_its_own_source() -> Result<()> {
    let mut wrong = Vec::new();
    for premise in [
        "({:source ?m :fallback ?m} coalesce ?b)",
        "({:fallback ?m :source ?m} coalesce ?b)",
        "({:source ?m :fallback ?m} coalesce _)",
        "({:source ?a :fallback ?a} coalesce ?b)",
    ] {
        for written in [
            premise.to_string(),
            format!("(?e :c/v ?b) (unless {premise})"),
        ] {
            for form in FORMS {
                let text = form.replace('%', &format!("(?e :c/m (option ?m)) {written}"));
                let found = refusals(&text)?;
                // No row need be dropped by it: the source may always have a
                // value, and under `unless` the row is kept.
                if !matches!(&found[..], [(error @ Error::OwnFallback(said, _), at)]
                    if said == premise && at == premise && !error.to_string().contains("dropped"))
                {
                    wrong.push(format!("{text}: {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// One an `=` makes equal to the source is refused too, in every form and
/// order, and said of the premise as it is written: Dialog-DB reads both by
/// one name.
#[dialog_common::test]
fn it_refuses_a_fallback_tied_to_its_source() -> Result<()> {
    let premise = "({:source ?m :fallback ?f} coalesce ?b)";
    let mut wrong = Vec::new();
    for ties in [
        "(?f = ?m)",
        "(?m = ?f)",
        "(?f = ?g) (?m = ?g)",
        "(?g = ?m) (?f = ?g)",
    ] {
        for form in FORMS {
            for premises in [
                format!("(?e :c/m (option ?m)) {ties} {premise}"),
                format!("{premise} {ties} (?e :c/m (option ?m))"),
                format!("(?e :c/v ?b) (?e :c/m (option ?m)) {ties} (unless {premise})"),
                format!("(unless {premise}) {ties} (?e :c/m (option ?m)) (?e :c/v ?b)"),
            ] {
                let text = form.replace('%', &premises);
                let found = refusals(&text)?;
                if !matches!(&found[..], [(Error::OwnFallback(said, source), at)]
                    if said == premise && at == premise && source == "m")
                {
                    wrong.push(format!("{text}: {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Another variable is let through, one tied by an `=` to anything but the
/// source too, and gives a row where the source has no value.
#[dialog_common::test]
async fn it_answers_a_fallback_that_is_another_variable() -> Result<()> {
    for (fallback, given) in [
        ("({:source ?m :fallback ?a} coalesce ?b)", "4"),
        ("(?f = ?a) ({:source ?m :fallback ?f} coalesce ?b)", "4"),
        ("({:source ?m :fallback ?f} coalesce ?b) (?a = ?f)", "4"),
        (
            "(?f = ?g) (?g = ?a) ({:source ?m :fallback ?f} coalesce ?b)",
            "4",
        ),
        ("(?f = 9) ({:source ?m :fallback ?f} coalesce ?b)", "9"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        notebook
            .submit("(assert (c:1 :c/v 3 :c/m 7)) (assert (c:2 :c/v 4))")
            .await?;
        let premises = format!("(?e :c/v ?a) (?e :c/m (option ?m)) {fallback}");
        let selected = notebook.submit(&format!("(select {premises})")).await?;
        assert_eq!(selected.0.len(), 2, "{premises}");
        notebook
            .submit(&format!("(rule (deduce (?e :o/r* ?b)) {premises})"))
            .await?;
        let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
        let expected = ["(c:1 :o/r* 7)".to_string(), format!("(c:2 :o/r* {given})")];
        assert_eq!(answered.0, expected, "{premises}");
    }
    Ok(())
}

/// Dialog-DB takes a `coalesce` with a blank fallback, or with its source as
/// the fallback, which drops a row whose source has no value: a rule with one
/// that a peer or an older release stored answers as before, though a check
/// refuses to write it.
#[dialog_common::test]
async fn it_answers_a_stored_rule_with_a_fallback_of_no_value() -> Result<()> {
    let blank = json!({ "?": {} });
    let own = json!({ "?": { "name": "a" } });
    for fallback in [blank, own] {
        answers_with_fallback(fallback).await?;
    }
    Ok(())
}

async fn answers_with_fallback(fallback: Value) -> Result<()> {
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
            { "assert": "coalesce", "where": { "source": var("a"), "fallback": fallback, "is": var("b") } },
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

/// A source or a fallback written as a list, a map or a set is built of what
/// the premises bind, and a select has the rows a rule concludes (#2047).
#[dialog_common::test]
async fn it_builds_a_source_or_a_fallback() -> Result<()> {
    let given = |cells: &str| format!("({{{cells}}} coalesce ?b)");
    for (premise, first, second) in [
        (given(":source ?m :fallback [1 1]"), "7", "[1 1]"),
        (given(":source ?m :fallback [?a 1]"), "7", "[4 1]"),
        (given(":source ?m :fallback []"), "7", "[]"),
        (given(":source ?m :fallback {}"), "7", "{}"),
        (given(":source ?m :fallback {:k 1}"), "7", "{:k 1}"),
        (given(":source ?m :fallback {:k ?a}"), "7", "{:k 4}"),
        // The mark says that the entry may be missing.
        (given(":source ?m :fallback {:k (option ?m)}"), "7", "{}"),
        (
            given(":source {:k (option ?m)} :fallback 1"),
            "{:k 7}",
            "{}",
        ),
        (given(":source ?m :fallback #{1 2}"), "7", "#{1 2}"),
        (given(":source ?m :fallback #{?a}"), "7", "#{4}"),
        (
            given(":source ?m :fallback [[1] {:k [?a]}]"),
            "7",
            "[[1] {:k [4]}]",
        ),
        (given(":source [1 ?a] :fallback 1"), "[1 3]", "[1 4]"),
        (given(":source {:k ?a} :fallback 1"), "{:k 3}", "{:k 4}"),
        (
            format!(
                "{} {}",
                given(":source ?m :fallback [1 1]"),
                "({:source ?m :fallback {:k ?a}} coalesce ?c)"
            ),
            "7",
            "[1 1]",
        ),
    ] {
        let premises = format!("(?e :c/v ?a) (?e :c/m (option ?m)) {premise}");
        for form in [
            format!("(rule (deduce (?e :o/r* ?b)) {premises})"),
            format!("(deduce {{:when #{{{premises}}} :assert #{{(?e :o/r* ?b)}}}})"),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            notebook
                .submit("(assert (c:1 :c/v 3 :c/m 7)) (assert (c:2 :c/v 4))")
                .await?;
            // What a select gives under `?b`, by asking for the value.
            for (of, is) in [("c:1", first), ("c:2", second)] {
                let asked = format!("(select {premises} (?b = {is}))");
                let rows = notebook.submit(&asked).await?.0;
                assert_eq!(rows.len(), 1, "{asked}: {rows:?}");
                assert!(rows[0].starts_with(&format!("({of} ")), "{asked}: {rows:?}");
            }
            notebook.submit(&form).await?;
            let answered = notebook.submit("(select (?e :o/r* ?x))").await?;
            let expected = [
                format!("(c:1 :o/r* {first})"),
                format!("(c:2 :o/r* {second})"),
            ];
            assert_eq!(answered.0, expected, "{form}");
        }
    }
    Ok(())
}

/// One that holds a `_`, or a `...` with no variable, has no value to build,
/// and is refused as a blank there is, in every form that holds premises.
#[dialog_common::test]
fn it_refuses_a_source_or_a_fallback_that_holds_a_blank() -> Result<()> {
    for composite in ["[_ 1]", "[1 [_]]", "{:k _}", "[1 ...]", "{:k 1 ... _}"] {
        for cell in ["source", "fallback"] {
            let other = match cell {
                "source" => ":fallback 1",
                _ => ":source ?a",
            };
            let premise = format!("({{:{cell} {composite} {other}}} coalesce ?b)");
            for form in FORMS {
                let checked = check(
                    &Analyzer::new()?,
                    &format!("{CLAIMS} {}", form.replace('%', &premise)),
                );
                let refused: Vec<_> = checked
                    .refusals()
                    .filter_map(|said| said.refusal.as_ref())
                    .collect();
                assert!(
                    matches!(refused.as_slice(), [Error::BlankInput(_, part)]
                        if *part == format!("`:{cell}`")),
                    "{form} {premise}: {refused:?}"
                );
            }
        }
    }
    Ok(())
}

/// Under `unless` Dialog-DB negates one proposition, and the building of a
/// list is another: it is refused there, and what the refusal says to write is
/// taken.
#[dialog_common::test]
async fn it_refuses_to_build_a_fallback_under_unless() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook
        .submit("(assert (c:1 :c/v 3 :c/m 7 :c/l [1 1])) (assert (c:2 :c/v 4 :c/l [1 1]))")
        .await?;
    let read = "(?e :c/v ?a) (?e :c/l ?l) (?e :c/m (option ?m))";
    let refused = format!("(select {read} (unless ({{:source ?m :fallback [1 1]}} coalesce ?l)))");
    let checked = check(&Analyzer::new()?, &format!("{CLAIMS} {refused}"));
    let said: Vec<_> = checked
        .refusals()
        .filter_map(|said| said.refusal.as_ref())
        .collect();
    assert!(
        matches!(said.as_slice(), [Error::Unsupported(why)] if why.contains("(?value = [1 1])")),
        "{said:?}"
    );
    let taken = format!(
        "(select {read} (?value = [1 1]) (unless ({{:source ?m :fallback ?value}} coalesce ?l)))"
    );
    let rows = notebook.submit(&taken).await?.0;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(rows[0].starts_with("(c:1 "), "{rows:?}");
    Ok(())
}
