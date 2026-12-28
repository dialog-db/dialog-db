//! What the comments right above a form say, as its description: kept
//! as written, as rustdoc keeps a `///` comment (the maintainer,
//! 2026-11-30, reversing the joining rule of the same day: "Yes follow
//! rust"). Each comment line gives one line of the description: its `;`
//! marker and at most one space after it are taken off, and the rest is
//! kept exactly, further indentation included. The lines are joined by
//! line breaks; an empty comment line is an empty line; empty lines
//! before the first line and after the last are dropped. The text is
//! Markdown where it is shown. A concept's description, a line's, and a
//! rule's are each made so.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Checked, Declaration};

/// `comment`, the lines above a concept and above its one line, checked.
fn checked(comment: &str) -> Checked {
    let text = format!(
        "(concept :todo/title :the xyz.todo/title :as text)
         (concept :todo/item :the xyz.todo/item :as {{:title text}})\n{comment}(rule (deduce (?t :todo/item {{:title ?title}}))\n{line}  (?t :todo/title ?title))\n",
        line = comment
            .lines()
            .map(|line| format!("  {line}\n"))
            .collect::<String>(),
    );
    let checked = check(
        &Analyzer::new()
            .expect("the prelude")
            .with_policies(dialog_html::policies()),
        &text,
    );
    assert!(
        checked.refusals().next().is_none(),
        "{text}\n{:?}",
        checked.diagnostics()
    );
    checked
}

/// The concept's description and its line's, as `comment` gives them.
fn described(comment: &str) -> (Option<String>, Option<String>) {
    let checked = checked(comment);
    let Some(Declaration::Concept(concept)) = checked
        .declarations()
        .iter()
        .find(|d| matches!(d, Declaration::Concept(_)))
    else {
        panic!("a concept: {:?}", checked.declarations());
    };
    (
        concept.description.clone(),
        concept
            .lines
            .first()
            .and_then(|line| line.description.clone()),
    )
}

/// Both descriptions are `expected`.
fn says(comment: &str, expected: &str) {
    let (concept, line) = described(comment);
    assert_eq!(
        concept.as_deref(),
        Some(expected),
        "the concept's, of {comment:?}"
    );
    assert_eq!(
        line.as_deref(),
        Some(expected),
        "the line's, of {comment:?}"
    );
}

#[dialog_common::test]
fn it_keeps_each_comment_line_as_a_line() {
    says(
        "; Something to do,\n; on a list.\n",
        "Something to do,\non a list.",
    );
}

#[dialog_common::test]
fn it_keeps_an_empty_comment_line_as_an_empty_line() {
    says(
        "; Something to do.\n;\n; On a list.\n",
        "Something to do.\n\nOn a list.",
    );
}

#[dialog_common::test]
fn it_keeps_two_empty_comment_lines_as_two_empty_lines() {
    says(
        "; Something to do.\n;\n;\n; On a list.\n",
        "Something to do.\n\n\nOn a list.",
    );
}

#[dialog_common::test]
fn it_drops_empty_comment_lines_before_and_after_what_is_said() {
    says(";\n; Something to do.\n;\n", "Something to do.");
}

/// A bulleted list, an item continued on an indented line, survives byte
/// for byte.
#[dialog_common::test]
fn it_keeps_a_bulleted_list_as_written() {
    says(
        "; Steps:\n;\n; - one\n; - two,\n;   continued\n",
        "Steps:\n\n- one\n- two,\n  continued",
    );
}

/// An indented code block, four spaces past the marker's one, survives
/// byte for byte.
#[dialog_common::test]
fn it_keeps_an_indented_code_block_as_written() {
    says(
        "; For example:\n;\n;     (?t :todo/item {:title ?title})\n;       ; a comment in it\n",
        "For example:\n\n    (?t :todo/item {:title ?title})\n      ; a comment in it",
    );
}

/// Only one space after the marker is taken off: a line written with two
/// keeps one.
#[dialog_common::test]
fn it_takes_off_one_space_after_the_marker_and_no_more() {
    says(";  Indented once.\n", " Indented once.");
}

/// A comment that ends the form's line is said after the block above
/// it, as one more line.
#[dialog_common::test]
fn it_keeps_the_comment_that_ends_the_line_as_a_line_after_the_block() {
    let text = "(concept :todo/title :the xyz.todo/title :as text)
     (concept :todo/item :the xyz.todo/item :as {:title text})\n; Something to do,\n; on a list.\n(rule (deduce (?t :todo/item {:title ?title}))\n  (?t :todo/title ?title)) ; kept\n";
    let checked = check(
        &Analyzer::new()
            .expect("the prelude")
            .with_policies(dialog_html::policies()),
        text,
    );
    let Some(Declaration::Concept(concept)) = checked
        .declarations()
        .iter()
        .find(|d| matches!(d, Declaration::Concept(_)))
    else {
        panic!("a concept: {:?}", checked.declarations());
    };
    assert_eq!(
        concept.description.as_deref(),
        Some("Something to do,\non a list.\nkept")
    );
}

/// A comment wrapped at another column is another description, and
/// the same concept: a description is a claim of its own, outside what
/// identifies the concept.
#[dialog_common::test]
fn it_keeps_a_concepts_identity_whatever_its_description_says() {
    let narrow = "; Something to do,\n; on a list.\n";
    let wide = "; Something to do, on a list.\n";
    assert_ne!(described(narrow), described(wide));
    let identities = |comment: &str| {
        let checked = checked(comment);
        let Some(Declaration::Concept(concept)) = checked
            .declarations()
            .iter()
            .find(|d| matches!(d, Declaration::Concept(_)))
        else {
            panic!("a concept: {:?}", checked.declarations());
        };
        concept
            .descriptors
            .iter()
            .map(|descriptor| descriptor.this())
            .collect::<Vec<_>>()
    };
    assert_eq!(identities(narrow), identities(wide));
}

/// Macro definitions declare no relation. Each claim produced by a call keeps
/// the call's index and, for documents read from text, its original spelling.
#[dialog_common::test]
async fn expanded_claims_keep_their_written_form() -> anyhow::Result<()> {
    use dialog_notation::StoredRules::None as NoRules;
    use dialog_notation::{check, check_forms, check_trees};
    let (operator, _profile) = dialog_peer::helpers::test_session_with_peer().await;
    let analyzer = Analyzer::new()?;
    use dialog_notation::parse;
    let forms = [
        "(deduce {:when #{(?f :syntax-form `(app/declare-text ?r ?a))} :assert #{(?f :syntax-expansion* `(concept ?r :the ?a :as text))}} @name :declare-text)",
        "(deduce {:when #{(?f :syntax-form `(app/declare-pair ?r ?s))} :assert #{(?f :syntax-expansion* `(concept ?r :the app.test/id :as entity)) (?f :syntax-expansion* `(concept ?s :the app.test/title :as text))}} @name :declare-pair)",
        "(concept :test/send :the app.test/send :as {:text text})",
        "(app/declare-text  :test/text app.test/text)",
        "(app/declare-pair :test/id\n              :test/title)",
        "(concept :test/count :the app.test/count :as natural)",
    ];
    let text = forms.join("\n");
    let trees = parse(&text)?;
    let expected = [
        ("test/send", 2),
        ("test/text", 3),
        ("test/id", 4),
        ("test/title", 4),
        ("test/count", 5),
    ];
    for (checked, from_trees) in [
        (check(&analyzer, NoRules, &text, &operator).await?, false),
        (
            check_forms(&analyzer, NoRules, &text, &operator).await?,
            false,
        ),
        (
            check_trees(&analyzer, NoRules, trees.clone(), &operator).await?,
            true,
        ),
    ] {
        assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
        let mut actual = Vec::new();
        for declaration in checked.declarations() {
            let Declaration::Claim(claim) = declaration else {
                panic!("{declaration:?}")
            };
            let index = claim.source.index;
            actual.push((claim.claim.name.as_str(), index));
            if from_trees {
                assert_eq!(claim.source.span, None);
                assert_eq!(
                    trees[index].to_string(),
                    parse(forms[index])?[0].to_string()
                );
            } else {
                assert_eq!(
                    claim.source.span.and_then(|span| span.text(&text)),
                    Some(forms[index])
                );
            }
        }
        assert_eq!(actual, expected);
    }
    Ok(())
}
