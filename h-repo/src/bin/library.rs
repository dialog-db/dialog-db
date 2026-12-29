//! Review of #2465: submits each file given, a form a time where the whole is
//! refused, to one branch and prints the rule bodies the branch then holds.
use futures_util::StreamExt as _;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let mut html = dialog_html::Html::default();
    for line in std::fs::read_to_string("/home/user/port/listed.txt")?.lines() {
        let mut words = line.split_whitespace();
        if let Some(element) = words.next() { html = html.listing(element, words)?; }
    }
    let policies = dialog_notation::view::policy::Policies::new().with(dialog_notation::view::policy::UI, html);
    // Each argument is a list of files, by commas, that go to a branch of their own.
    for (at, group) in std::env::args().skip(1).enumerate() {
    let branch = repo.branch(format!("b{at}")).open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?.with_policies(policies.clone());
    for file in group.split(',') {
        let (mut taken, mut refused) = (0, 0);
        for text in std::fs::read_to_string(file)?.lines() {
            let checked = dialog_notation::check(&analyzer, &branch, text, &operator).await?;
            match apply(&mut analyzer, &branch, &checked, &operator).await {
                Ok(_) => taken += 1,
                Err(error) => { refused += 1; eprintln!("{file}: {}: {}", error.to_string().chars().take(160).collect::<String>(), text.chars().take(90).collect::<String>()) }
            }
        }
        eprintln!("{file}: {taken} taken, {refused} refused");
    }
    let facts: Vec<_> = dialog_repository::Branch::claims(&branch)
        .select(dialog_corpus::Selector::new().the("dialog.rule/source".parse()?)).perform(&operator).await?.collect().await;
    for fact in facts {
        if let dialog_corpus::Value::Bytes(body) = fact?.value()? {
            println!("{}", body.iter().map(|it| format!("{it:02x}")).collect::<String>());
        }
    }
    }
    Ok(())
}
