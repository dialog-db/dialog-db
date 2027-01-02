//! A space that holds the router's document, and its pages drawn as an
//! embedder draws them.

use anyhow::Result;
use dialog_notation::live::Live;
use dialog_notation::{Analyzer, Step, Syntax, apply, check_on};
use dialog_router::{DOCUMENT, Paths};

use crate::session::Notebook;

/// A space with the router's document and then `documents`, each applied
/// apart.
pub async fn holding(documents: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(DOCUMENT).await?;
    for document in documents {
        notebook.submit(document).await?;
    }
    Ok(notebook)
}

/// The page `address` opens on `tab`, as an embedder draws it: the path is
/// put on the tab, then the page is drawn for that tab from what the branch
/// holds.
pub async fn drawn(notebook: &mut Notebook, address: &str, tab: &str) -> Result<String> {
    let paths = Paths::of(&notebook.branch, &notebook.operator).await?;
    let opened = paths.open(address).expect(address);
    assert!(opened.page.view, "{address}");
    let at = Syntax::try_from(&opened.at)?;
    let at = format!("(assert ({tab} :route/at '{at} :in :session))");
    // By the names the branch holds: a replica that pulled them was never
    // given the documents.
    let mut analyzer = Analyzer::new()?;
    let checked = check_on(&analyzer, &notebook.branch, &at, &notebook.operator).await?;
    apply(
        &mut analyzer,
        &notebook.branch,
        &checked,
        &notebook.operator,
    )
    .await?;
    let page = opened.page.name.as_str().trim_end_matches(':').to_owned();
    draw(notebook, &page, tab).await
}

/// What the view `page` draws for `tab`.
pub async fn draw(notebook: &Notebook, page: &str, tab: &str) -> Result<String> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let select = format!("(select ({tab} :{page} {{:html ?view}}))");
    let checked = check_on(&analyzer, &notebook.branch, &select, &notebook.operator).await?;
    let refused = checked.refusals().next().map(|why| why.message.clone());
    assert_eq!(refused, None, "{select}");
    let subscription = checked.steps().iter().find_map(|step| match step {
        Step::Subscribed(subscription) => Some(subscription),
        _ => None,
    });
    let subscription = subscription.expect("a view");
    let live = Live::new(notebook.branch.clone());
    let policies = dialog_html::policies();
    let frame = live.once(subscription, &policies, &notebook.operator);
    let (places, frame) = frame.await?;
    Ok(dialog_html::render(places, frame)?)
}
