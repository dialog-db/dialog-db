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
(induce {:when   #{(?task :demo/ping! {:n ?n})}
         :assert #{(?task :demo/heard* ?n)}})"#;

/// The rows `select` answers.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// A send of a claim declared in no layer, written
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
             (induce {:when   #{(?i :demo/go ?n)}
                      :assert #{(?i :demo/ping {:n ?n} :in :channel)}})",
        )
        .await?;
    notebook.submit(r#"(assert (x:1 :demo/go "b"))"#).await?;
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
        r#"(induce {:when   #{(?t :demo/heard* ?n)}
                    :assert #{(?t :demo/ping! {:n ?n} :in :memory)}})"#,
        r#"(induce {:when   #{(?t :demo/heard* ?n)}
                    :assert #{(?t :demo/ping! {:n ?n} :in channel:outbox)}})"#,
        r#"(induce {:when   #{(?t :demo/ping! {:n ?n} :in :channel)}
                    :assert #{(?t :demo/heard* ?n)}})"#,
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
            "{PING}\n(induce {{:when #{{(?t :demo/heard* ?n)}} \
             :assert #{{(?t :demo/ping {{:n ?n}} :in channel:outbox)}}}})"
        ),
    );
    let refused: Vec<String> = checked.refusals().map(|r| r.message.clone()).collect();
    assert!(refused.is_empty(), "{refused:?}");
    Ok(())
}

/// A claim is declared by its plain name: one declared under a `!`
/// name, `(claim (:demo/go! …) …)`, is refused at the check,
/// `Error::BangClaim`, naming the plain name to declare and the `!` send,
/// and nothing of the document is written (taken by agents 2026-12-20, to
/// confirm). It was accepted, as the claim a `!` names, kept in the
/// channel by `:in :channel`; with claims saying no layer it would keep
/// its facts in the primary, committed and synced. A `!` read naming
/// another channel of a claim declared plainly is still `Error::Sent`.
#[dialog_common::test]
async fn it_refuses_a_claim_declared_under_a_bang_name() -> Result<()> {
    let document = "(claim (:demo/go! {:n text}) :demo.go/go)
         (claim (:demo/seen* text) :demo.seen/seen)
         (assert (x:1 :demo/seen* \"beside\"))";
    let checked = check(&mut Analyzer::new()?, document);
    let errors: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(errors.as_slice(), [Error::BangClaim(_, name, plain)]
            if name == ":demo/go!" && plain == ":demo/go"),
        "{errors:?}"
    );
    let mut notebook = Notebook::open().await?;
    let refused = notebook
        .submit(document)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(
        matches!(refused, Err(Ok(Error::BangClaim(..)))),
        "{refused:?}"
    );
    assert!(
        rows(
            &mut notebook,
            "(claim (:demo/seen* text) :demo.seen/seen) (select (?t :demo/seen* ?n :in _))"
        )
        .await?
        .is_empty(),
        "nothing is written"
    );
    // A `!` before the star is a `!` name too: declare the plain starred
    // name, `:demo/go*`.
    let errors: Vec<Error> = check(
        &mut Analyzer::new()?,
        "(claim (:demo/go!* text) :demo.go/go)",
    )
    .refusals()
    .filter_map(|said| said.refusal.clone())
    .collect();
    assert!(
        matches!(errors.as_slice(), [Error::BangClaim(_, name, plain)]
            if name == ":demo/go!*" && plain == ":demo/go*"),
        "{errors:?}"
    );
    let checked = check(
        &mut Analyzer::new()?,
        "(claim (:demo/go {:n text}) :demo.go/plain)
         (claim (:demo/seen* text) :demo.seen/seen)
         (induce {:when   #{(?t :demo/go! {:n ?n} :in channel:outbox)}
                  :assert #{(?t :demo/seen* ?n)}})",
    );
    let errors: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(matches!(errors.as_slice(), [Error::Sent(_)]), "{errors:?}");
    Ok(())
}

/// A concept's relation has no `!`: a deduced fact is in no layer.
#[dialog_common::test]
fn it_reads_no_bang_of_a_concept() -> Result<()> {
    let checked = check(
        &mut Analyzer::new()?,
        "(claim (:demo/n text) :demo.n/n)
         (concept (?t :demo/named {:n ?n}) (?t :demo/n ?n))
         (claim (:demo/seen* text) :demo.seen/seen)
         (induce {:when   #{(?t :demo/named! {:n ?n})}
                  :assert #{(?t :demo/seen* ?n)}})",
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

/// A concept, and a view, named by a `!` name is refused at the check,
/// `Error::Concluded`, as a `deduce` into it is: `!` is the channel, and a
/// deduction is in none. It is refused whether the claim of the plain name
/// is declared before it, after it or not at all; nothing of its document is
/// written, and the claim's command is still sent and heard.
#[dialog_common::test]
async fn it_refuses_a_definition_of_a_bang_name_and_still_sends() -> Result<()> {
    const HEARD: &str = "(claim (:demo/heard* text) :demo.ping/heard)
        (induce {:when   #{(?t :demo/ping! {:n ?n})}
                 :assert #{(?t :demo/heard* ?n)}})";
    const CLAIM: &str = "(claim (:demo/ping {:n text}) :demo.ping/ping)";
    const M: &str = "(claim (:demo/m text) :demo.m/m)";
    for definition in [
        "(concept (?t :demo/ping! {:n ?n}) (?t :demo/m ?n))",
        "(concept (?t :demo/ping! ?n) (?t :demo/m ?n))",
        "(concept (?t :demo/ping*! {:n ?n}) (?t :demo/m ?n))",
        "(concept (?t :demo/ping!* {:n ?n}) (?t :demo/m ?n))",
        "(view/html (?t :demo/ping! [:p ?n]) (?t :demo/m ?n))",
        "(deduce (?t :demo/ping! {:n ?n}) (?t :demo/m ?n))",
    ] {
        let mut documents = vec![
            format!("{CLAIM} {M} {definition}"),
            format!("{definition} {M} {CLAIM}"),
        ];
        if !definition.starts_with("(deduce") {
            documents.push(format!("{M} {definition}"));
        }
        for document in documents {
            let checked = check(&mut Analyzer::new()?, &document);
            let errors: Vec<Error> = checked
                .refusals()
                .filter_map(|said| said.refusal.clone())
                .collect();
            assert!(
                matches!(errors.as_slice(), [Error::Concluded(_)]),
                "{document}: {errors:?}"
            );
        }

        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{CLAIM} {M} {HEARD}")).await?;
        let refused = notebook
            .submit(&format!(r#"(assert (t:1 :demo/m "beside")) {definition}"#))
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(refused, Err(Ok(Error::Concluded(_)))),
            "{definition}: {refused:?}"
        );
        let written = rows(&mut notebook, "(select (?t :demo/m ?n))").await?;
        assert!(written.is_empty(), "{definition}: {written:?}");
        notebook.submit(r#"(:demo/ping! {:n "a"})"#).await?;
        let heard = rows(&mut notebook, r#"(select (?t :demo/heard* "a"))"#).await?;
        assert_eq!(heard.len(), 1, "{definition}: {heard:?}");
    }
    Ok(())
}

/// A starred claim's channel name is `*!`, `(:demo/tag*! "a")`; the
/// other order, `:demo/tag!*`, is refused as misnamed, naming `*!`.
#[dialog_common::test]
async fn it_names_a_starred_claims_channel_star_then_bang() -> Result<()> {
    let tags = "(claim (:demo/tag* text) :demo.tag/tag)
                (claim (:demo/seen* text) :demo.seen/seen)";
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{tags} (induce {{:when   #{{(?t :demo/tag*! ?n)}}
                              :assert #{{(?t :demo/seen* ?n)}}}})"
        ))
        .await?;
    notebook.submit(r#"(:demo/tag*! "a")"#).await?;
    let seen = rows(&mut notebook, "(select (?t :demo/seen* ?n))").await?;
    assert!(
        matches!(seen.as_slice(), [one] if one.ends_with(r#":demo/seen* "a")"#)),
        "{seen:?}"
    );
    let checked = check(
        &mut Analyzer::new()?,
        &format!(
            "{tags} (induce {{:when   #{{(?t :demo/tag!* ?n)}}
                              :assert #{{(?t :demo/seen* ?n)}}}})"
        ),
    );
    let errors: Vec<Error> = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    assert!(
        matches!(errors.as_slice(), [Error::Misnamed(written, near)]
            if written == ":demo/tag!*" && near == ":demo/tag*!"),
        "{errors:?}"
    );
    Ok(())
}

/// A `!` fact asserted as data with its subject and a layer is refused
/// as any `!` fact naming a layer, `Error::Sent`, and nothing is written.
#[dialog_common::test]
async fn it_refuses_a_bang_datum_naming_a_layer() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(PING).await?;
    let refused = notebook
        .submit(r#"(assert (x:1 :demo/ping! {:n "a"} :in :memory))"#)
        .await
        .map_err(|error| error.downcast::<Error>());
    assert!(matches!(&refused, Err(Ok(Error::Sent(_)))), "{refused:?}");
    assert!(
        rows(
            &mut notebook,
            "(select (x:1 :demo/ping {:n ?n} :in :memory))"
        )
        .await?
        .is_empty()
    );
    Ok(())
}
