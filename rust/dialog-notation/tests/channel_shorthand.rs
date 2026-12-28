//! `!` is shorthand for the channel (R46, milestone 1.2 C1): a claim
//! declared in no layer, `(concept :demo/ping :the demo.ping/ping :as {:n text})`, is
//! sent and read as `(:demo/ping! {…})`, which is `(:demo/ping {…} :in
//! :channel)`. A `!` fact names no other layer, `Error::Sent`; a send
//! into a named channel is written without `!`, `:in channel:outbox`.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A ping, a claim in no layer, and a rule hearing it through `!`.
const PING: &str = r#"(concept :demo/ping :the demo.ping/ping :as {:n text})
(concept :demo/heard :the demo.heard/heard :as text)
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
            "(concept :demo/go :the demo.go/go :as text)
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
        let analyzer = Analyzer::new()?;
        let checked = check(&analyzer, &format!("{PING}\n{text}"));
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
    let analyzer = Analyzer::new()?;
    let checked = check(
        &analyzer,
        &format!(
            "{PING}\n(induce {{:when #{{(?t :demo/heard* ?n)}} \
             :assert #{{(?t :demo/ping {{:n ?n}} :in channel:outbox)}}}})"
        ),
    );
    let refused: Vec<String> = checked.refusals().map(|r| r.message.clone()).collect();
    assert!(refused.is_empty(), "{refused:?}");
    Ok(())
}

/// What each of `reads` answers on a stack that holds `channel:outbox`,
/// once each of `documents` is checked and committed.
async fn on_a_stack(documents: &[&str], reads: &[&str]) -> Result<Vec<Vec<String>>> {
    let notebook = Notebook::open().await?;
    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    stack.channel(&"channel:outbox".parse()?)?;
    let mut analyzer = Analyzer::new()?;
    let checked = |analyzer: &Analyzer, text: &str| {
        let checked = check(analyzer, text);
        let refused: Vec<String> = checked.refusals().map(|r| r.message.clone()).collect();
        assert!(refused.is_empty(), "{text}: {refused:?}");
        checked
    };
    for document in documents {
        let document = checked(&analyzer, document);
        let (transaction, _) = dialog_notation::stage(
            stack.transaction(),
            &analyzer,
            &document,
            &notebook.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&notebook.operator)
            .await?;
        analyzer.applied(&document);
    }
    let mut answered = Vec::new();
    for read in reads {
        let read = checked(&analyzer, read);
        let mut found = Vec::new();
        for form in dialog_notation::answer(&stack, &read, &notebook.operator)
            .await
            .forms
        {
            found.extend(form.answered?.iter().map(ToString::to_string));
        }
        answered.push(found);
    }
    Ok(answered)
}

/// A fact written with no subject says its layer as any fact does, at the
/// top level, in an effect's body, as an effect's trigger and as a premise.
/// It is the fact of the entity that its `!` form derives: the layer is no
/// part of what the entity is derived from. Sent into a named channel, it
/// is heard there and not in `:channel`.
#[dialog_common::test]
async fn it_places_a_fact_with_no_subject_in_the_layer_it_names() -> Result<()> {
    const CLAIMS: &str = "(concept :demo/ping :the demo.ping/ping :as {:n text})
        (concept :demo/note :the demo.ping/note :as text)
        (concept :demo/heard :the demo.ping/heard :as entity)
        (concept :demo/said :the demo.ping/said :as text)
        (rule (?i :demo/ping! {:n ?n}) @name :demo.ping/hear
          (assert (x:1 :demo/heard* ?i)))
        (rule (:demo/ping {:n ?n} :in channel:outbox) @name :demo.ping/out
          (assert (x:2 :demo/said* ?n)))
        (rule (?i :demo/ping {:n ?n} :in channel:outbox) @name :demo.ping/out-hear
          (:demo/ping {:n ?n} :in channel:outbox)
          (assert (x:3 :demo/heard* ?i)))";
    const FORWARD: &str = "(rule (:demo/ping! {:n ?n}) @name :demo.ping/forward
          (assert (:demo/ping {:n ?n} :in channel:outbox)))";
    let reads = [
        "(select (x:1 :demo/heard* ?i))",
        "(select (x:2 :demo/said* ?n))",
        "(select (x:3 :demo/heard* ?i))",
    ];
    let mut entities = Vec::new();
    for send in [
        r#"(:demo/ping! {:n "a"})"#,
        r#"(assert (:demo/ping! {:n "a"}))"#,
        r#"(assert (:demo/ping {:n "a"} :in :channel))"#,
    ] {
        let answered = on_a_stack(&[CLAIMS, FORWARD, send], &reads).await?;
        let [heard, said, out] = answered.as_slice() else {
            unreachable!("three reads");
        };
        assert_eq!(heard.len(), 1, "{send}: {heard:?}");
        assert_eq!(said, &[r#"(x:2 :demo/said* "a")"#], "{send}");
        assert_eq!(out, &[heard[0].replace("x:1", "x:3")], "{send}");
        entities.push(heard[0].clone());
    }
    let send = r#"(assert (:demo/ping {:n "a"} :in channel:outbox))"#;
    let answered = on_a_stack(&[CLAIMS, send], &reads).await?;
    let [heard, said, out] = answered.as_slice() else {
        unreachable!("three reads");
    };
    assert!(heard.is_empty(), "{heard:?}");
    assert_eq!(said, &[r#"(x:2 :demo/said* "a")"#]);
    assert_eq!(out.len(), 1, "{out:?}");
    entities.push(out[0].replace("x:3", "x:1"));
    entities.dedup();
    assert_eq!(entities.len(), 1, "one invocation: {entities:?}");

    // A value that is no record, in a layer that keeps it.
    let kept = on_a_stack(
        &[CLAIMS, r#"(assert (:demo/note "kept" :in :session))"#],
        &[
            "(select (?i :demo/note ?n :in :session))",
            "(select (?i :demo/note ?n))",
        ],
    )
    .await?;
    assert_eq!(kept[0].len(), 1, "{kept:?}");
    assert!(kept[1].is_empty(), "{kept:?}");
    Ok(())
}

/// What a fact with no subject may not say of a layer: a `!` fact none, a
/// retract no fact with no subject at all, a write no `_`, a handler no
/// layer (R50), and a fact on its own, in no `assert`, is a fact said bare.
#[dialog_common::test]
fn it_refuses_a_misplaced_fact_with_no_subject() -> Result<()> {
    const CLAIMS: &str = "(concept :demo/ping :the demo.ping/ping :as {:n text})
        (concept :demo/m :the demo.m/m :as text)";
    type Is = fn(&Error) -> bool;
    let cases: [(&str, Is); 6] = [
        (r#"(assert (:demo/ping! {:n "a"} :in :session))"#, |e| {
            matches!(e, Error::Sent(_))
        }),
        (r#"(assert (:demo/ping {:n "a"} :in _))"#, |e| {
            matches!(e, Error::Unplaced(_))
        }),
        (r#"(retract (:demo/ping {:n "a"} :in :session))"#, |e| {
            matches!(e, Error::Subjectless(_))
        }),
        (r#"(:demo/ping {:n "a"} :in :channel)"#, |e| {
            matches!(e, Error::Bare(_))
        }),
        (
            "(concept :demo/k :the demo.demo/k :as {:html any})
             (rule (deduce (?t :demo/k {:html [:p {:onclick (:demo/ping {:n ?n} :in channel:outbox)} ?n]}))
               (?t :demo/m ?n))",
            |e| matches!(e, Error::Handler(..)),
        ),
        (
            "(view/html (?t :demo/v [:p {:onclick (:demo/ping {:n ?n} :in channel:outbox)} ?n])
               (?t :demo/m ?n))",
            |e| matches!(e, Error::Refused(_)),
        ),
    ];
    for (form, is) in cases {
        let checked = check(&Analyzer::new()?, &format!("{CLAIMS} {form}"));
        let errors: Vec<Error> = checked
            .refusals()
            .filter_map(|said| said.refusal.clone())
            .collect();
        assert!(
            matches!(errors.as_slice(), [error] if is(error)),
            "{form}: {errors:?}"
        );
    }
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
    let document = "(concept :demo/go! :the demo.go/go :as {:n text})
         (concept :demo/seen :the demo.seen/seen :as text)
         (assert (x:1 :demo/seen* \"beside\"))";
    let checked = check(&Analyzer::new()?, document);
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
            "(concept :demo/seen :the demo.seen/seen :as text) (select (?t :demo/seen* ?n :in _))"
        )
        .await?
        .is_empty(),
        "nothing is written"
    );
    // A `!` before the star is a `!` name too: declare the plain starred
    // name, `:demo/go*`.
    let errors: Vec<Error> = check(
        &Analyzer::new()?,
        "(concept :demo/go!* :the demo.go/go :as text)",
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
        &Analyzer::new()?,
        "(concept :demo/go :the demo.go/plain :as {:n text})
         (concept :demo/seen :the demo.seen/seen :as text)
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

/// A concept's relation has no `!`: a fact is deduced in no channel.
#[dialog_common::test]
fn it_reads_no_bang_of_a_concept() -> Result<()> {
    let checked = check(
        &Analyzer::new()?,
        "(concept :demo/n :the demo.n/n :as text)
         (rule (deduce (?t :app.demo/named {:n ?n})) (?t :demo/n ?n))
         (concept :demo/seen :the demo.seen/seen :as text)
         (induce {:when   #{(?t :app.demo/named! {:n ?n})}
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
            r#"(concept :demo/button :the demo.button/button :as {:html any})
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
    const HEARD: &str = "(concept :demo/heard :the demo.ping/heard :as text)
        (induce {:when   #{(?t :demo/ping! {:n ?n})}
                 :assert #{(?t :demo/heard* ?n)}})";
    const CLAIM: &str = "(concept :demo/ping :the demo.ping/ping :as {:n text})";
    const M: &str = "(concept :demo/m :the demo.m/m :as text)";
    for definition in [
        "(rule (deduce (?t :demo/ping! {:n ?n})) (?t :demo/m ?n))",
        "(rule (deduce (?t :demo/ping! ?n)) (?t :demo/m ?n))",
        "(rule (deduce (?t :demo/ping*! {:n ?n})) (?t :demo/m ?n))",
        "(rule (deduce (?t :demo/ping!* {:n ?n})) (?t :demo/m ?n))",
        "(view/html (?t :demo/ping! [:p ?n]) (?t :demo/m ?n))",
        "(deduce {:when #{(?t :demo/m ?n)} :assert #{(?t :demo/ping! {:n ?n})}})",
    ] {
        let mut documents = vec![
            format!("{CLAIM} {M} {definition}"),
            format!("{definition} {M} {CLAIM}"),
        ];
        if !definition.starts_with("(deduce") {
            documents.push(format!("{M} {definition}"));
        }
        for document in documents {
            let checked = check(&Analyzer::new()?, &document);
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
    let tags = "(concept :demo/tag :the demo.tag/tag :as text)
                (concept :demo/seen :the demo.seen/seen :as text)";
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
        &Analyzer::new()?,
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
