//! A rule that asks `(keyword _)` is accepted and stored, and then a check of
//! any text that uses its form fails as a whole.
use dialog_notation::syntax_rules::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

#[tokio::test]
async fn a_blank_kind_test_breaks_every_use() -> anyhow::Result<()> {
    for premise in ["(keyword _)", "(unless (keyword _))"] {
        let (op, profile) = test_session_with_peer().await;
        let repo = test_repo(&op, &profile).await;
        let branch = repo.branch("main").open().perform(&op).await?;
        let mut analyzer = Analyzer::new()?;
        let rule = format!(
            "(deduce (?f :syntax/warning* \"w\") (?f :syntax/form `(app/a ?x)) {premise})"
        );
        let checked = check(&analyzer, &branch, &rule, &op).await?;
        assert!(checked.refusals().next().is_none(), "accepted");
        apply(&mut analyzer, &branch, &checked, &op).await?;
        // Unbound variable "of", an `Err` of the check and no refusal.
        println!("{:?}", check(&analyzer, &branch, "(app/a k)", &op).await.err());
    }
    Ok(())
}
