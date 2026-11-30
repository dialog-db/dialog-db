//! What the comments right above a form say, as its description: the
//! maintainer's rule of 2026-11-30, "I would join single line break but
//! retain second and all subsequent line breaks". Consecutive comment
//! lines join with one space; an empty comment line, `;` alone, between
//! two of them is a line break, so N breaks in a row in the source give
//! N - 1 in the description. A concept's description, a line's, and a
//! rule's are each made so.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_notation::{Analyzer, Checked, Declaration, Syntax, check};

/// `comment`, the lines above a concept and above its one line, checked.
fn checked(comment: &str) -> Checked {
    let text = format!(
        "{comment}(concept (todo ?t title: ?title)\n{line}  (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))\n",
        line = comment
            .lines()
            .map(|line| format!("  {line}\n"))
            .collect::<String>(),
    );
    let checked = check(&mut Analyzer::new().expect("the prelude"), &text);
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
    let Some(Declaration::Concept(concept)) = checked.declarations().first() else {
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
fn it_joins_two_comment_lines_with_one_space() {
    says(
        "; Something to do,\n; on a list.\n",
        "Something to do, on a list.",
    );
}

#[dialog_common::test]
fn it_keeps_one_line_break_for_one_empty_comment_line() {
    says(
        "; Something to do.\n;\n; On a list.\n",
        "Something to do.\nOn a list.",
    );
}

#[dialog_common::test]
fn it_keeps_two_line_breaks_for_two_empty_comment_lines() {
    says(
        "; Something to do.\n;\n;\n; On a list.\n",
        "Something to do.\n\nOn a list.",
    );
}

#[dialog_common::test]
fn it_drops_empty_comment_lines_before_and_after_what_is_said() {
    says(";\n; Something to do.\n;\n", "Something to do.");
}

/// A comment that ends the form's line is said after the block above
/// it, joined as a line of it is: one space between.
#[dialog_common::test]
fn it_joins_the_comment_that_ends_the_line_after_the_block() {
    let text = "; Something to do,\n; on a list.\n(concept (todo ?t title: ?title)\n  (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one)) ; kept\n";
    let checked = check(&mut Analyzer::new().expect("the prelude"), text);
    let Some(Declaration::Concept(concept)) = checked.declarations().first() else {
        panic!("a concept: {:?}", checked.declarations());
    };
    assert_eq!(
        concept.description.as_deref(),
        Some("Something to do, on a list. kept")
    );
}

/// A comment wrapped at another column is the same description, and so
/// the same concept and the same rule, stored as the same claim.
#[dialog_common::test]
fn it_says_a_comment_rewrapped_at_another_column_alike() {
    let narrow = "; Something to do,\n; on a list,\n; for today.\n;\n; Kept.\n";
    let wide = "; Something to do, on a list, for today.\n;\n; Kept.\n";
    assert_eq!(described(narrow), described(wide));
    assert_eq!(
        described(wide).0.as_deref(),
        Some("Something to do, on a list, for today.\nKept.")
    );
    let analyzed = |comment: &str| -> Vec<Syntax> { checked(comment).analyzed().to_vec() };
    assert_eq!(analyzed(narrow), analyzed(wide));
}
