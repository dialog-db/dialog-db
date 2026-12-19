//! `!` is shorthand for the channel (R46, milestone 1.2 C1): a claim
//! declared in no layer, `(claim (:demo/ping {:n text}) :demo.ping/ping)`, is
//! sent and read as `(:demo/ping! {…})`, which is `(:demo/ping {…} :in
//! :channel)`. A `!` fact names no other layer, `Error::Sent`; a send
//! into a named channel is written without `!`, `:in channel:outbox`.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A ping, a claim in no layer, and a rule hearing it through `!`.
const PING: &str = r#"(claim (:demo/ping {:n text}) :demo.ping/ping)
(claim (:demo/heard* text) :demo.heard/heard)
(assert (?task :demo/heard* ?n) (?task :demo/ping! {:n ?n}))"#;

/// The rows `select` answers.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// A send of a claim declared with no `command` and no layer, written
/// `!`, is a channel fact: a rule reading it `!` hears it, and nothing of
/// it is kept, in the memory or in the channel, after the commit.
#[dialog_common::test]
async fn it_sends_and_hears_a_claim_through_its_bang_name() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(PING).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook.submit(r#"(:demo/ping! {:n "a"})"#).await?;
    let heard = rows(&mut notebook, "(select (?task :demo/heard* ?n))").await?;
    assert!(
        matches!(heard.as_slice(), [one] if one.ends_with(r#":demo/heard* "a")"#)),
        "{heard:?}"
    );
    assert!(
        rows(&mut notebook, "(select (?i :demo/ping {:n ?n}))")
            .await?
            .is_empty(),
        "the send is kept in no layer a read of the claim sees"
    );
    Ok(())
}

/// A rule writing the claim `:in :channel` writes the fact a `!` read
/// hears: `!` is that layer.
#[dialog_common::test]
async fn it_reads_bang_as_the_channel() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(PING).await?;
    notebook
        .submit(
            "(claim (:demo/go text) :demo.go/go)
             (assert (?i :demo/ping {:n ?n} :in :channel) (?i :demo/go ?n))",
        )
        .await?;
    notebook.submit(r#"(x:1 :demo/go "b")"#).await?;
    let heard = rows(&mut notebook, "(select (?task :demo/heard* ?n))").await?;
    assert!(
        matches!(heard.as_slice(), [one] if one.ends_with(r#":demo/heard* "b")"#)),
        "{heard:?}"
    );
    Ok(())
}

/// A `!` fact that names a layer too is refused at the check,
/// `Error::Sent`, a channel's as any other, in a read and in a write; and
/// a document refused so writes nothing, the fact beside it included.
#[dialog_common::test]
async fn it_refuses_a_bang_fact_naming_a_layer() -> Result<()> {
    for text in [
        r#"(assert (?t :demo/ping! {:n ?n} :in :memory) (?t :demo/heard* ?n))"#,
        r#"(assert (?t :demo/ping! {:n ?n} :in channel:outbox) (?t :demo/heard* ?n))"#,
        r#"(assert (?t :demo/heard* ?n) (?t :demo/ping! {:n ?n} :in :channel))"#,
    ] {
        let mut analyzer = Analyzer::new()?;
        let checked = check(&mut analyzer, &format!("{PING}\n{text}"));
        let errors: Vec<Error> = checked
            .refusals()
            .filter_map(|said| said.refusal.clone())
            .collect();
        assert!(
            matches!(errors.as_slice(), [Error::Sent(_)]),
            "{text}: {errors:?}"
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(PING).await?;
        let refused = notebook
            .submit(&format!(r#"(assert (t:1 :demo/heard* "beside")) {text}"#))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refused, Err(Ok(Error::Sent(_)))),
            "{text}: {refused:?}"
        );
        assert!(
            rows(&mut notebook, "(select (?t :demo/heard* ?n))")
                .await?
                .is_empty(),
            "{text}: nothing is written"
        );
    }
    Ok(())
}

/// A send into a named channel is written without `!`, `:in
/// channel:outbox`, of a claim declared in no layer: accepted at the
/// check, as `!` with the layer would not be.
#[dialog_common::test]
async fn it_sends_into_a_named_channel_without_bang() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(
        &mut analyzer,
        &format!(
            "{PING}\n(assert (?t :demo/ping {{:n ?n}} :in channel:outbox) (?t :demo/heard* ?n))"
        ),
    );
    let refused: Vec<String> = checked.refusals().map(|r| r.message.clone()).collect();
    assert!(refused.is_empty(), "{refused:?}");
    Ok(())
}

/// A claim declared under the `!` name itself, a `command`'s, is the
/// one a `!` names: the shorthand reads only a name nothing declares.
/// A concept's relation has no `!`: a deduced fact is in no layer.
#[dialog_common::test]
fn it_reads_bang_only_where_nothing_declares_it() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(
        &mut analyzer,
        "(command (:demo/go! {:n text}) :demo.go/go)
         (claim (:demo/go {:n text}) :demo.go/plain)
         (claim (:demo/seen* text) :demo.seen/seen)
         (assert (?t :demo/seen* ?n) (?t :demo/go! {:n ?n} :in channel:outbox))",
    );
    let refused: Vec<String> = checked.refusals().map(|r| r.message.clone()).collect();
    assert!(
        refused.is_empty(),
        "the command's own claim takes a named channel: {refused:?}"
    );
    let checked = check(
        &mut Analyzer::new()?,
        "(claim (:demo/n text) :demo.n/n)
         (concept (?t :demo/named {:n ?n}) (?t :demo/n ?n))
         (claim (:demo/seen* text) :demo.seen/seen)
         (assert (?t :demo/seen* ?n) (?t :demo/named! {:n ?n}))",
    );
    let errors: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(
            errors.as_slice(),
            [Error::Misnamed(..) | Error::Undeclared(_)]
        ),
        "{errors:?}"
    );
    Ok(())
}

/// A page's handler posts a claim declared in no layer through its `!`
/// name: what it posts is the channel fact, and the rule reading it `!`
/// hears the click.
#[dialog_common::test]
async fn it_posts_a_bang_send_from_a_handler() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(PING).await?;
    let (_, said) = notebook
        .submit(
            r#"(claim (:demo/button {:html any}) :demo.button/button)
               (view/html (?x :demo/button [:button {:onclick (:demo/ping! {:n "a"})} "go"])
                 (?x :demo/heard* _))
               (assert (x:1 :demo/heard* "seed"))"#,
        )
        .await?;
    assert!(said.is_empty(), "{said:?}");
    let mut page = notebook
        .page(
            "(select (x:1 :demo/button {:html ?h}))",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    let sent = page
        .html
        .fired(&dialog_html::Fired {
            binding: 0,
            data: Vec::new(),
        })?
        .text()?;
    assert_eq!(sent, r#"(:demo/ping! {:n "a"})"#);
    notebook.submit(&sent).await?;
    let heard = rows(&mut notebook, "(select (?task :demo/heard* \"a\"))").await?;
    assert_eq!(heard.len(), 1, "{heard:?}");
    Ok(())
}
