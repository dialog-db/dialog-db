//! The star, and the claim that says its layer and its attribute inline
//! (`design/layer-resolution/journal.md`, 2026-12-09, "the star is
//! adopted, names stay keywords, a head may list what picks").
//!
//! - A claim's head may end with its layer, `(:todo/title text :in
//!   :memory)`, in either spelling of the head, and its attribute may
//!   follow the head bare, `:app.todo/title`, in place of `{:the …}`. A
//!   command's too.
//! - A relation whose name ends in `*` holds many values a subject; any
//!   other holds one. `:cardinality` need not be said, and said against
//!   the name it is refused. The star is the short name's: the attribute
//!   is kept without it.
//! - An `assert` of an unstarred relation supersedes the value before
//!   it; of a starred one it adds; a `retract` removes one value.
//! - A premise may read a command with no subject, `(:todo/toggle!
//!   {:item ?todo})`, as `(_ :todo/toggle! {:item ?todo})`.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::phase::{self, Claim, Relations};
use dialog_notation::{Analyzer, Error, Syntax, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The claims `text` declares of the short name `name`.
fn declared(text: &str, name: &str) -> Result<Vec<Claim>> {
    let mut relations = Relations::new();
    let refused = phase::declare(&phase::read(text)?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    Ok(relations.claims(name).to_vec())
}

/// The one claim `text` declares of `name`.
fn the_claim(text: &str, name: &str) -> Result<Claim> {
    let [claim] = declared(text, name)?
        .try_into()
        .map_err(|claims| anyhow::anyhow!("one claim of {name}: {claims:?}"))?;
    Ok(claim)
}

/// The refusals `text` meets.
fn refusals(text: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, text);
    Ok(checked
        .refusals()
        .filter_map(|diagnostic| diagnostic.refusal.clone())
        .collect())
}

/// The rows `select` answers, sorted.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let mut rows = notebook.submit(select).await?.0;
    rows.sort();
    Ok(rows)
}

/// A claim's layer may end its head, in either spelling of the head, and
/// its attribute may follow the head bare: every spelling is one claim,
/// of one reference, shown in the spelling with a map.
#[dialog_common::test]
fn it_reads_a_claims_layer_in_its_head_and_its_attribute_bare() -> Result<()> {
    let shown = "(claim (:todo/title text) {:the :app.todo/title :in :memory})";
    let expected = the_claim(shown, "todo/title")?;
    for written in [
        // legacy-only: goes with the older pipeline
        "(claim (entity :todo/title text :in :memory) :app.todo/title)",
        "(claim (:todo/title text :in :memory) :app.todo/title)",
        "(claim (:todo/title text :in :memory) {:the :app.todo/title})",
        "(claim (:todo/title text) {:the :app.todo/title :in :memory})",
        "(claim (:todo/title text :in :memory) {:the :app.todo/title :in :memory})",
    ] {
        let claim = the_claim(written, "todo/title")?;
        assert_eq!(claim, expected, "{written}");
        assert_eq!(claim.refers(), expected.refers(), "{written}");
        assert_eq!(claim.form.to_string(), shown, "{written}");
        assert_eq!(claim.layer.as_deref(), Some("memory"), "{written}");
        assert_eq!(claim.the, "app.todo/title", "{written}");
    }
    // With no layer, a bare attribute is `{:the …}`.
    assert_eq!(
        the_claim("(claim (:todo/due text) :app.todo/due)", "todo/due")?,
        the_claim("(claim (:todo/due text) {:the :app.todo/due})", "todo/due")?
    );
    // A record the head applies its name to, and a description.
    let card = the_claim(
        "; How a todo is shown.\n(claim (:todo/card {:title text}) :app.todo/card)",
        "todo/card",
    )?;
    assert_eq!(card.the, "app.todo/card");
    Ok(())
}

/// A claim that says its layer in its head and another after it is
/// refused, naming both; one that says the same layer in both is read.
/// Nothing is declared of a refused claim.
#[dialog_common::test]
fn it_refuses_a_claim_that_says_two_layers() -> Result<()> {
    let text = "(claim (:todo/title text :in :memory) {:the :app.todo/title :in :session})";
    let refused = refusals(text)?;
    assert!(
        matches!(refused.as_slice(), [Error::Layered(_, head, after)]
            if head == ":memory" && after == ":session"),
        "{refused:?}"
    );
    let mut relations = Relations::new();
    let said = phase::declare(&phase::read(text)?, &mut relations);
    assert!(
        matches!(said.as_slice(), [(_, (_, Error::Layered(..)))]),
        "{said:?}"
    );
    assert!(relations.claims("todo/title").is_empty());
    // A head that ends with anything but its layer is no claim.
    let refused = refusals("(claim (:todo/title text :at :memory) :app.todo/title)")?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(message)] if message.contains("is no claim")),
        "{refused:?}"
    );
    Ok(())
}

/// A command's attribute may follow its head bare, and its layer end its
/// head in place of the channel; either way it is a claim of one value
/// an invocation, as any claim with no star is, and the claim written
/// out in full in the channel is the same claim.
#[dialog_common::test]
fn it_reads_a_command_whose_attribute_follows_its_head_bare() -> Result<()> {
    let bare = the_claim(
        "(command (:todo/toggle! {:item entity}) :app.todo/toggle)",
        "todo/toggle!",
    )?;
    let mapped = the_claim(
        "(command (:todo/toggle! {:item entity}) {:the :app.todo/toggle})",
        "todo/toggle!",
    )?;
    assert_eq!(bare, mapped);
    assert!(bare.in_channel());
    assert_eq!(bare.layer.as_deref(), Some("channel"));
    assert_eq!(bare.selector(), phase::Selector::One);
    let layered = the_claim(
        "(command (:todo/toggle! {:item entity} :in :memory) :app.todo/toggle)",
        "todo/toggle!",
    )?;
    assert_eq!(layered.layer.as_deref(), Some("memory"));
    assert!(!layered.in_channel());
    // A claim written as a claim in the channel is the command's claim.
    let claimed = the_claim(
        "(claim (:todo/toggle! {:item entity}) {:the :app.todo/toggle :in :channel})",
        "todo/toggle!",
    )?;
    assert_eq!(claimed.signature(), bare.signature());
    assert_eq!(
        (
            claimed.the.as_str(),
            claimed.layer.as_deref(),
            claimed.selector()
        ),
        (bare.the.as_str(), bare.layer.as_deref(), bare.selector())
    );
    Ok(())
}

/// A name that ends in `*` holds many values a subject, and any other
/// one: `:cardinality` need not be said. Said, it agrees with the name;
/// against it, it is refused, saying what to write. A claim of a record
/// may be many with no star: a command's, and the claim a concept or a
/// view derives into.
#[dialog_common::test]
fn it_reads_how_many_values_a_relation_holds_from_its_star() -> Result<()> {
    let tag = the_claim(
        "(claim (:todo/tag* text :in :memory) :app.todo/tag)",
        "todo/tag*",
    )?;
    assert_eq!(tag.selector(), phase::Selector::Many);
    assert!(tag.starred());
    assert_eq!(tag.the, "app.todo/tag");
    let title = the_claim(
        "(claim (:todo/title text :in :memory) :app.todo/title)",
        "todo/title",
    )?;
    assert_eq!(title.selector(), phase::Selector::One);
    // Said, and agreeing.
    assert_eq!(
        the_claim(
            "(claim (:todo/tag* text) {:the :app.todo/tag :cardinality :many})",
            "todo/tag*"
        )?
        .selector(),
        phase::Selector::Many
    );
    assert_eq!(
        the_claim(
            "(claim (:todo/title text) {:the :app.todo/title :cardinality :one})",
            "todo/title"
        )?
        .selector(),
        phase::Selector::One
    );
    // Said against the name.
    let refused = refusals("(claim (:todo/tag* text) {:the :app.todo/tag :cardinality :one})")?;
    assert!(
        matches!(refused.as_slice(), [Error::Cardinality(_, said, fix)]
            if said == ":one" && fix.contains("`:todo/tag`")),
        "{refused:?}"
    );
    let refused = refusals("(claim (:todo/tag text) {:the :app.todo/tag :cardinality :many})")?;
    assert!(
        matches!(refused.as_slice(), [Error::Cardinality(_, said, fix)]
            if said == ":many" && fix.contains("`:todo/tag*`")),
        "{refused:?}"
    );
    // A claim of a record follows the star as a scalar's does: many with
    // no star is refused, and the star is how it says many.
    let refused =
        refusals("(claim (:todo/card {:title text}) {:the :app.todo/card :cardinality :many})")?;
    assert!(
        matches!(refused.as_slice(), [Error::Cardinality(_, said, fix)]
            if said == ":many" && fix.contains("`:todo/card*`")),
        "{refused:?}"
    );
    let card = the_claim(
        "(claim (:todo/card* {:title text}) :app.todo/card)",
        "todo/card*",
    )?;
    assert_eq!(card.selector(), phase::Selector::Many);
    // A command's claim, which the notation writes many with no star, is
    // not refused: each invocation is a fact.
    assert!(
        refusals("(command (:todo/create {:title text}) :app.todo/create)")?.is_empty(),
        "a command is declared"
    );
    Ok(())
}

/// The star is the short name's: the attribute a claim keeps its facts
/// under is written without it, and one written with it is refused,
/// whichever way it is written. Two claims may name one attribute, one
/// starred and one not.
#[dialog_common::test]
fn it_refuses_an_attribute_that_ends_in_a_star() -> Result<()> {
    for text in [
        "(claim (:todo/tag* text) :app.todo/tag*)",
        "(claim (:todo/tag* text) {:the :app.todo/tag*})",
        "(command (:todo/ping {:n text}) :app.todo/ping*)",
    ] {
        let refused = refusals(text)?;
        assert!(
            matches!(refused.as_slice(), [Error::Starred(the)] if the.ends_with('*')),
            "{text}: {refused:?}"
        );
    }
    // Two claims of one attribute that differ in cardinality are refused
    // (`it_refuses_a_second_claim_of_an_attribute_with_the_other_cardinality`),
    // so each name keeps its own attribute.
    let text = "(claim (:todo/item entity) :app.todo/item)
                (claim (:todo/item* entity) :app.todo/items)";
    assert_eq!(
        the_claim(text, "todo/item")?.selector(),
        phase::Selector::One
    );
    assert_eq!(
        the_claim(text, "todo/item*")?.selector(),
        phase::Selector::Many
    );
    Ok(())
}

/// The reader takes a keyword ending in `*` as one name wherever a name
/// stands: a claim's head, a premise, a fact's relation, a record's key
/// and after `:the`; and prints it back as written.
#[dialog_common::test]
fn it_reads_a_name_ending_in_a_star_as_one_keyword() -> Result<()> {
    for text in [
        "(claim (:todo/tag* text) :app.todo/tag)",
        "(?t :todo/tag* ?tag)",
        "(todo:1 :todo/tag* \"home\")",
        "(?t :todo/card {:tags* ?tags})",
        "(claim (:todo/tag* text) {:the :app.todo/tag*})",
    ] {
        let forms = dialog_notation::parse(text)?;
        let [form] = forms.as_slice() else {
            anyhow::bail!("{text}: {forms:?}");
        };
        assert_eq!(form.to_string(), text);
    }
    let fact = &dialog_notation::parse("(?t :todo/tag* ?tag)")?[0];
    let relation = fact.operand().and_then(|operand| operand.items.first());
    assert_eq!(relation.and_then(Syntax::as_label), Some("todo/tag*"));
    Ok(())
}

/// What a write does is what the name says: an `assert` of a relation
/// with no star supersedes the value before it, of a starred one adds
/// another, and a `retract` of a starred one removes the one value it
/// names. On a branch, as data and by a rule.
#[dialog_common::test]
async fn it_supersedes_an_unstarred_relation_and_adds_to_a_starred_one() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(
            "(claim (:todo/title text :in :memory) :app.todo/title)
             (claim (:todo/tag* text :in :memory) :app.todo/tag)
             (command (:todo/retitle! {:todo entity :title text}) :app.todo/retitle)
             (command (:todo/label! {:todo entity :tag text}) :app.todo/label)
             (assert (?todo :todo/title ?title)
               (_ :todo/retitle! {:todo ?todo :title ?title}))
             (assert (?todo :todo/tag* ?tag)
               (_ :todo/label! {:todo ?todo :tag ?tag}))",
        )
        .await?;
    assert!(said.is_empty(), "{said:?}");

    // As data.
    notebook
        .submit(r#"(assert (todo:1 :todo/title "Buy milk")) (assert (todo:1 :todo/tag* "home"))"#)
        .await?;
    notebook
        .submit(
            r#"(assert (todo:1 :todo/title "Buy oat milk")) (assert (todo:1 :todo/tag* "shop"))"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?title))").await?,
        [r#"(todo:1 :todo/title "Buy oat milk")"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tag* ?tag))").await?,
        [
            r#"(todo:1 :todo/tag* "home")"#,
            r#"(todo:1 :todo/tag* "shop")"#
        ]
    );

    // By a rule.
    notebook
        .submit(r#"(:todo/retitle! {:todo todo:1 :title "Call the plumber"})"#)
        .await?;
    notebook
        .submit(r#"(:todo/label! {:todo todo:1 :tag "urgent"})"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?title))").await?,
        [r#"(todo:1 :todo/title "Call the plumber")"#]
    );
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tag* ?tag))").await?,
        [
            r#"(todo:1 :todo/tag* "home")"#,
            r#"(todo:1 :todo/tag* "shop")"#,
            r#"(todo:1 :todo/tag* "urgent")"#
        ]
    );

    // A retraction removes the one value it names.
    notebook
        .submit(r#"(retract (todo:1 :todo/tag* "shop"))"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/tag* ?tag))").await?,
        [
            r#"(todo:1 :todo/tag* "home")"#,
            r#"(todo:1 :todo/tag* "urgent")"#
        ]
    );
    notebook
        .submit(r#"(retract (todo:1 :todo/title "Call the plumber"))"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/title ?title))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// A premise that reads a command may leave out its subject:
/// `(:todo/done! {:todo ?todo})` reads as `(_ :todo/done! {:todo
/// ?todo})`, to the same rule. So may a premise of any other claim (C34:
/// subjectless reads apply to any claim), and one of a relation no claim
/// declares is refused as undeclared.
#[dialog_common::test]
async fn it_reads_a_command_premise_with_no_subject() -> Result<()> {
    let claims = "(claim (:todo/status [:todo :done] :in :memory) :app.todo/status)
                  (command (:todo/done! {:todo entity}) :app.todo/done)";
    let bare = "(assert (?todo :todo/status :done) (:todo/done! {:todo ?todo}))";
    let blank = "(assert (?todo :todo/status :done) (_ :todo/done! {:todo ?todo}))";
    let relations = {
        let mut relations = Relations::new();
        let refused = phase::declare(&phase::read(claims)?, &mut relations);
        anyhow::ensure!(refused.is_empty(), "{refused:?}");
        relations
    };
    let primitive = |text: &str| -> Result<Syntax> {
        let form = &dialog_notation::parse(text)?[0];
        let core = phase::expand(form)
            .map_err(|(_, error)| error)?
            .expect("a core form");
        Ok(phase::resolve(&core, &relations)
            .map_err(|(_, error)| error)?
            .primitive
            .bare()
            .form())
    };
    assert_eq!(primitive(bare)?, primitive(blank)?);

    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&format!("{claims}\n{bare}")).await?;
    assert!(said.is_empty(), "{said:?}");
    notebook
        .submit("(assert (todo:1 :todo/status :todo))")
        .await?;
    notebook.submit("(:todo/done! {:todo todo:1})").await?;
    assert_eq!(
        rows(&mut notebook, "(select (?t :todo/status ?s))").await?,
        ["(todo:1 :todo/status :done)"]
    );

    // Any other claim reads so too.
    let refused = refusals(&format!(
        "{claims}
         (claim (:todo/pick {{:todo entity}}) :app.todo/pick)
         (assert (?todo :todo/status :done) (:todo/pick {{:todo ?todo}}))"
    ))?;
    assert!(refused.is_empty(), "{refused:?}");
    let refused = refusals(&format!(
        "{claims}
         (assert (?todo :todo/status :done) (:todo/undone {{:todo ?todo}}))"
    ))?;
    assert!(
        matches!(refused.as_slice(), [Error::Undeclared(name)] if name == ":todo/undone"),
        "{refused:?}"
    );
    Ok(())
}

/// Two definitions of one relation whose head elects its record by
/// `(max ?r)` (`design/notation-integration.md`, A3), each reading its
/// own claim of ranked titles.
const CARDS: &str = r#"
    (claim (:doc/local* {:rank integer :title text} :in :memory) :app.doc/local)
    (claim (:doc/shared* {:rank integer :title text} :in :memory) :app.doc/shared)
    (concept (?d :doc/card {:rank (max ?r) :title ?t})
      (?d :doc/local* {:rank ?r :title ?t}))
    (concept (?d :doc/card {:rank (max ?r) :title ?t})
      (?d :doc/shared* {:rank ?r :title ?t}))"#;

/// The card a select answers, for each document, sorted.
const CARD: &str = "(select (?d :doc/card {:rank ?r :title ?t}))";

/// A card's row as the select answers it.
fn card(doc: &str, rank: u32, title: &str) -> String {
    format!(r#"({doc} :doc/card {{:rank {rank} :title "{title}"}})"#)
}

/// The record of the highest rank wins, whole, whichever definition
/// supplies it: Ant from shared at 10 over Zebra from local at 2, its
/// rank with it. A document with one candidate has that one.
#[dialog_common::test]
async fn it_elects_the_whole_record_of_the_highest_rank_across_definitions() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CARDS).await?;
    notebook
        .submit(
            r#"(assert (doc:a :doc/local* {:rank 2 :title "Zebra"}))
               (assert (doc:a :doc/shared* {:rank 10 :title "Ant"}))
               (assert (doc:b :doc/local* {:rank 1 :title "Bee"}))"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, CARD).await?,
        [card("doc:a", 10, "Ant"), card("doc:b", 1, "Bee")]
    );
    Ok(())
}

/// Two candidates at the greatest rank fall to the ordinary election of
/// one value, which elects the newer (A1): Cat, written after Ant, wins;
/// written the other way round, Ant does. Zebra, at a lower rank, never
/// does, though it is the oldest.
#[dialog_common::test]
async fn it_leaves_a_tie_at_the_greatest_rank_to_the_ordinary_election() -> Result<()> {
    let ant = r#"(assert (doc:a :doc/shared* {:rank 10 :title "Ant"}))"#;
    let cat = r#"(assert (doc:a :doc/local* {:rank 10 :title "Cat"}))"#;
    for (first, second, newer) in [(ant, cat, "Cat"), (cat, ant, "Ant")] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CARDS).await?;
        notebook
            .submit(r#"(assert (doc:a :doc/local* {:rank 2 :title "Zebra"}))"#)
            .await?;
        notebook.submit(first).await?;
        notebook.submit(second).await?;
        assert_eq!(
            rows(&mut notebook, CARD).await?,
            [card("doc:a", 10, newer)],
            "{first} then {second}"
        );
    }
    Ok(())
}

/// Retracting the winner reveals the next candidate, and retracting the
/// last withdraws the subject's card.
#[dialog_common::test]
async fn it_reveals_the_next_candidate_and_withdraws_with_none() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CARDS).await?;
    notebook
        .submit(
            r#"(assert (doc:a :doc/local* {:rank 2 :title "Zebra"}))
               (assert (doc:a :doc/shared* {:rank 10 :title "Ant"}))
               (assert (doc:b :doc/local* {:rank 1 :title "Bee"}))"#,
        )
        .await?;
    notebook
        .submit(r#"(retract (doc:a :doc/shared* {:rank 10 :title "Ant"}))"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, CARD).await?,
        [card("doc:a", 2, "Zebra"), card("doc:b", 1, "Bee")]
    );
    notebook
        .submit(r#"(retract (doc:a :doc/local* {:rank 2 :title "Zebra"}))"#)
        .await?;
    assert_eq!(rows(&mut notebook, CARD).await?, [card("doc:b", 1, "Bee")]);
    Ok(())
}

/// The claims [`CARDS`] reads.
const CARD_CLAIMS: &str = r#"
    (claim (:doc/local* {:rank integer :title text} :in :memory) :app.doc/local)
    (claim (:doc/shared* {:rank integer :title text} :in :memory) :app.doc/shared)"#;

/// The definition of the card that reads the local claim.
const LOCAL_CARD: &str = r#"
    (concept (?d :doc/card {:rank (max ?r) :title ?t})
      (?d :doc/local* {:rank ?r :title ?t}))"#;

/// The definition of the card that reads the shared claim.
const SHARED_CARD: &str = r#"
    (concept (?d :doc/card {:rank (max ?r) :title ?t})
      (?d :doc/shared* {:rank ?r :title ?t}))"#;

/// Zebra from local at 2 and Ant from shared at 10, of `doc:a`.
const ZEBRA_AND_ANT: &str = r#"(assert (doc:a :doc/local* {:rank 2 :title "Zebra"}))
    (assert (doc:a :doc/shared* {:rank 10 :title "Ant"}))"#;

/// A relation written in full, `:app.doc/card`, elects by its `max` field
/// as a short name does: the whole record of the highest rank, across
/// both definitions.
#[dialog_common::test]
async fn it_elects_by_max_on_a_relation_written_in_full() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook
        .submit(&format!(
            "{CARD_CLAIMS}
             (concept (?d :app.doc/card {{:rank (max ?r) :title ?t}})
               (?d :doc/local* {{:rank ?r :title ?t}}))
             (concept (?d :app.doc/card {{:rank (max ?r) :title ?t}})
               (?d :doc/shared* {{:rank ?r :title ?t}}))"
        ))
        .await?;
    assert!(said.is_empty(), "{said:?}");
    notebook.submit(ZEBRA_AND_ANT).await?;
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?d :app.doc/card {:rank ?r :title ?t}))"
        )
        .await?,
        [r#"(doc:a :app.doc/card {:rank 10 :title "Ant"})"#]
    );
    Ok(())
}

/// The election does not depend on the order the definitions were
/// installed in, nor on whether one document or two supplied them.
#[dialog_common::test]
async fn it_elects_the_same_record_whatever_order_or_document_defines_it() -> Result<()> {
    for (first, second, label) in [
        (LOCAL_CARD, SHARED_CARD, "local, then shared, apart"),
        (SHARED_CARD, LOCAL_CARD, "shared, then local, apart"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CARD_CLAIMS).await?;
        notebook.submit(first).await?;
        notebook.submit(second).await?;
        notebook.submit(ZEBRA_AND_ANT).await?;
        assert_eq!(
            rows(&mut notebook, CARD).await?,
            [card("doc:a", 10, "Ant")],
            "{label}"
        );
    }
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{CARD_CLAIMS}{SHARED_CARD}{LOCAL_CARD}"))
        .await?;
    notebook.submit(ZEBRA_AND_ANT).await?;
    assert_eq!(
        rows(&mut notebook, CARD).await?,
        [card("doc:a", 10, "Ant")],
        "shared, then local, together"
    );
    Ok(())
}

/// A select that constrains the elected record tests the winner after
/// the election: it finds the winner by its title or its rank, and never
/// a candidate that lost.
#[dialog_common::test]
async fn it_filters_on_the_elected_record_after_the_election() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CARDS).await?;
    notebook.submit(ZEBRA_AND_ANT).await?;
    assert_eq!(
        rows(
            &mut notebook,
            r#"(select (?d :doc/card {:rank ?r :title "Ant"}))"#
        )
        .await?,
        [card("doc:a", 10, "Ant")]
    );
    assert_eq!(
        rows(
            &mut notebook,
            "(select (?d :doc/card {:rank 10 :title ?t}))"
        )
        .await?,
        [card("doc:a", 10, "Ant")]
    );
    assert_eq!(
        rows(
            &mut notebook,
            r#"(select (?d :doc/card {:rank ?r :title "Zebra"}))"#
        )
        .await?,
        Vec::<String>::new(),
        "the losing title is no card"
    );
    assert_eq!(
        rows(&mut notebook, "(select (?d :doc/card {:rank 2 :title ?t}))").await?,
        Vec::<String>::new(),
        "the losing rank is no card"
    );
    Ok(())
}

/// The rules a branch stores whose `dialog.rule/reads` index names
/// `attribute`.
async fn rules_reading(notebook: &mut Notebook, attribute: &str) -> Result<Vec<String>> {
    let rows = notebook
        .submit("(claim (:rule/reads* any) {:the :dialog.rule/reads :cardinality :many}) (select (?r :rule/reads* ?v))")
        .await?
        .0;
    let mut rules: Vec<String> = rows
        .iter()
        .filter(|row| row.contains(attribute))
        .filter_map(|row| {
            row.split_whitespace()
                .map(|word| word.trim_start_matches('('))
                .find(|word| word.starts_with("rule:"))
                .map(str::to_string)
        })
        .collect();
    rules.sort();
    rules.dedup();
    Ok(rules)
}

/// Removing the last definition that supports the winner reveals the
/// other definition's candidate: with the shared definition's rules
/// retracted, Zebra from local is the card.
#[dialog_common::test]
async fn it_reveals_the_other_candidate_when_the_winners_definition_is_removed() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CARDS).await?;
    notebook.submit(ZEBRA_AND_ANT).await?;
    assert_eq!(rows(&mut notebook, CARD).await?, [card("doc:a", 10, "Ant")]);
    let shared = rules_reading(&mut notebook, "app.doc/shared").await?;
    anyhow::ensure!(!shared.is_empty(), "the shared definition is stored");
    for rule in &shared {
        notebook.submit(&format!("(retract {rule})")).await?;
    }
    assert_eq!(
        rows(&mut notebook, CARD).await?,
        [card("doc:a", 2, "Zebra")]
    );
    Ok(())
}

/// A head record with two electing fields, two `max`, two `min`, or one
/// of each, is refused where it is defined, naming both: which of the two
/// orders the records is not said.
#[dialog_common::test]
fn it_refuses_a_record_elected_by_two_fields() -> Result<()> {
    for (rank, at) in [
        ("max", "max"),
        ("min", "min"),
        ("max", "min"),
        ("min", "max"),
    ] {
        let refused = refusals(&format!(
            r#"(claim (:doc/local* {{:rank integer :at integer :title text}} :in :memory) :app.doc/local)
               (concept (?d :doc/card {{:rank ({rank} ?r) :at ({at} ?a) :title ?t}})
                 (?d :doc/local* {{:rank ?r :at ?a :title ?t}}))"#,
        ))?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)]
                if why.contains(":rank and :at both elect")),
            "{rank} {at}: {refused:?}"
        );
    }
    Ok(())
}

/// Two claims over one attribute that differ in how many values a
/// subject holds, one unstarred and one starred, are refused where the
/// second is written, `Error::Uncardinal`, naming both: a read through
/// either would elect, or not, over the same facts, and a view would
/// take a starred read of it for one value a subject. Nothing of the
/// document is kept, whichever order the two are written in, in one
/// document or in two; a claim of another attribute, and the same claim
/// written again, are not refused.
#[dialog_common::test]
async fn it_refuses_a_second_claim_of_an_attribute_with_the_other_cardinality() -> Result<()> {
    let one = "(claim (:todo/tag text) :app.todo/tag)";
    let many = "(claim (:todo/tags* text) :app.todo/tag)";
    for (first, second) in [(one, many), (many, one)] {
        let refused = refusals(&format!("{first}\n{second}"))?;
        assert!(
            matches!(refused.as_slice(), [Error::Uncardinal(claim, known)]
                if claim.contains(second.split_whitespace().nth(1).unwrap_or_default())
                    && known.contains(first.split_whitespace().nth(1).unwrap_or_default())),
            "{first} then {second}: {refused:?}"
        );
        let checked = check(&mut Analyzer::new()?, &format!("{first}\n{second}"));
        assert!(checked.steps().is_empty(), "nothing is kept");
        let mut notebook = Notebook::open().await?;
        notebook.submit(first).await?;
        let installed = notebook
            .submit(&format!("{second}\n(assert (t:1 :todo/tag \"x\"))"))
            .await;
        assert!(
            matches!(
                installed
                    .as_ref()
                    .map_err(|error| error.downcast_ref::<Error>()),
                Err(Some(Error::Uncardinal(..)))
            ),
            "{installed:?}"
        );
        let name = if first == one {
            ":todo/tag"
        } else {
            ":todo/tags*"
        };
        assert!(
            rows(&mut notebook, &format!("(select (?t {name} ?x))"))
                .await?
                .is_empty(),
            "nothing written"
        );
    }
    assert!(refusals(&format!("{one}\n{one}"))?.is_empty());
    assert!(refusals(&format!("{one}\n(claim (:todo/note* text) :app.todo/note)"))?.is_empty());
    Ok(())
}
