//! `collection-member`, the engine's formula from a list or a set held
//! as one value to its members, named by a rule over data: one row for
//! each member, and a test of membership where the member is given.

use anyhow::{Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Posts that hold their tags as one list, and a rule that says each
/// tag of a post on its own.
const POSTS: &str = r#"
(concept :post/tags :the app.post/tags :as any)
(concept :post/tag :the app.post/tag :as text)
(concept :post/pinned :the app.post/pinned :as boolean)
(assert (post:1 :post/tags ["rust" "datalog" "rust"]))
(assert (post:2 :post/tags ["notes"]))
(assert (post:3 :post/tags []))
(rule (deduce (?p :post/tag* ?tag))
  (?p :post/tags ?tags)
  (?tags collection-member ?tag))
(rule (deduce (?p :post/pinned true))
  (?p :post/tags ?tags)
  (?tags collection-member "datalog"))"#;

/// The rows `select` answers over [`POSTS`], sorted.
async fn rows(select: &str) -> Result<Vec<String>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let mut rows = Vec::new();
    for text in [POSTS, select] {
        let checked = check(&analyzer, text);
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
        rows = Vec::new();
        for form in applied.answers.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// A rule over data gives one fact for each member of a list a fact
/// holds: an item written twice once, and none for the empty list.
#[dialog_common::test]
async fn a_rule_says_each_member_of_a_list_a_fact_holds() -> Result<()> {
    assert_eq!(
        rows("(select (?p :post/tag* ?tag))").await?,
        [
            r#"(post:1 :post/tag* "datalog")"#,
            r#"(post:1 :post/tag* "rust")"#,
            r#"(post:2 :post/tag* "notes")"#,
        ]
    );
    Ok(())
}

/// With the member given, the formula tests whether the list holds it.
#[dialog_common::test]
async fn a_rule_tests_whether_a_list_holds_a_value() -> Result<()> {
    assert_eq!(
        rows("(select (?p :post/pinned ?pinned))").await?,
        ["(post:1 :post/pinned true)"]
    );
    Ok(())
}
