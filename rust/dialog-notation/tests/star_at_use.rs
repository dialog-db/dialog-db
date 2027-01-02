//! One claim, `(concept :grocery/tag :the demo.grocery/tag :as text)`, which
//! says no count, and both uses of it: `:grocery/tag` reads the last value
//! and a write through it replaces that value, and `:grocery/tag*` reads
//! every value and a write through it adds one (the maintainer, 2026-12-26,
//! #1955). Text whose claim is written with a star reads the same.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The claim: its name has no star, and a use may give it one.
const CLAIM: &str = "(concept :grocery/tag :the demo.grocery/tag :as text)";

/// Every value of `item:1`, and the one elected.
const ALL: &str = "(select (item:1 :grocery/tag* ?tag))";
const SHOWN: &str = "(select (item:1 :grocery/tag ?tag))";

/// A notebook where the claim stands and `item:1` is tagged `"dairy"` and
/// then `"organic"`.
async fn tagged() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIM).await?;
    for tag in ["dairy", "organic"] {
        notebook
            .submit(&format!(r#"(assert (item:1 :grocery/tag* "{tag}"))"#))
            .await?;
    }
    Ok(notebook)
}

/// The values the rows of `select` hold, sorted.
async fn values(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (rows, _) = notebook.submit(select).await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.split('"').nth(1).map(str::to_string))
        .collect())
}

/// The first refusal of `text`.
fn refusal(text: &str) -> Result<Option<Error>> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    Ok(check(&analyzer, text)
        .refusals()
        .find_map(|diagnostic| diagnostic.refusal.clone()))
}

/// The claim is of both names whichever it is written with, once or twice,
/// in one document or in two.
#[dialog_common::test]
async fn it_reads_both_names_of_one_claim() -> Result<()> {
    for documents in [
        vec![CLAIM.to_string()],
        vec![format!("{CLAIM} {CLAIM}")],
        vec![CLAIM.to_string(), CLAIM.to_string()],
    ] {
        let mut notebook = Notebook::open().await?;
        for document in &documents {
            let (_, said) = notebook.submit(document).await?;
            assert!(said.is_empty(), "{document}: {said:?}");
        }
        for tag in ["dairy", "organic"] {
            notebook
                .submit(&format!(r#"(assert (item:1 :grocery/tag* "{tag}"))"#))
                .await?;
        }
        assert_eq!(values(&mut notebook, SHOWN).await?, ["organic"]);
        assert_eq!(values(&mut notebook, ALL).await?, ["dairy", "organic"]);
    }
    Ok(())
}

/// The two names are of one relation: a second claim of it under
/// another attribute is refused where it is written.
#[dialog_common::test]
fn it_refuses_the_two_names_as_two_relations() -> Result<()> {
    let other = "(concept :grocery/tag :the demo.grocery/label :as text)";
    let refused = refusal(&format!("{CLAIM} {other}"))?;
    assert!(
        matches!(&refused, Some(Error::Overlapping(..))),
        "{refused:?}"
    );
    Ok(())
}

/// A position holds every member written at it, so a use of a positional
/// collection says `*`; its claim need not.
#[dialog_common::test]
async fn it_reads_a_positional_collection_through_the_star_alone() -> Result<()> {
    let claim = "(concept :list/item :the demo.list.item :as {position entity})";
    for form in [
        "(select (list:1 :list/item {?at ?item}))",
        "(assert (list:1 :list/item {\"V\" item:1}))",
    ] {
        let refused = refusal(&format!("{claim} {form}"))?;
        assert!(
            matches!(&refused, Some(Error::UnstarredPosition(used, starred))
                if used == ":list/item" && starred == ":list/item*"),
            "{form}: {refused:?}"
        );
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(claim).await?;
    notebook
        .submit("(assert (list:1 :list/item* {\"V\" item:1})) (assert (list:1 :list/item* {\"V\" item:2}))")
        .await?;
    let (rows, _) = notebook
        .submit("(select (list:1 :list/item* {?at ?item}))")
        .await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    Ok(())
}

/// A write through the starred name adds a value, and one through the other
/// takes the place of the one value a read shows, leaving the rest.
#[dialog_common::test]
async fn it_adds_through_the_star_and_replaces_the_value_shown_without_it() -> Result<()> {
    let mut notebook = tagged().await?;
    notebook
        .submit(r#"(assert (item:1 :grocery/tag "breakfast"))"#)
        .await?;
    assert_eq!(values(&mut notebook, ALL).await?, ["breakfast", "dairy"]);
    assert_eq!(values(&mut notebook, SHOWN).await?, ["breakfast"]);

    notebook
        .submit(r#"(assert (item:1 :grocery/tag* "vegan"))"#)
        .await?;
    assert_eq!(
        values(&mut notebook, ALL).await?,
        ["breakfast", "dairy", "vegan"]
    );
    assert_eq!(values(&mut notebook, SHOWN).await?, ["vegan"]);
    Ok(())
}

/// A value held already and not shown is shown once it is written through
/// the name with no star.
#[dialog_common::test]
async fn it_shows_a_value_held_already_once_it_is_written_as_the_one() -> Result<()> {
    let mut notebook = tagged().await?;
    notebook
        .submit(r#"(assert (item:1 :grocery/tag "dairy"))"#)
        .await?;
    assert_eq!(values(&mut notebook, SHOWN).await?, ["dairy"]);
    assert_eq!(values(&mut notebook, ALL).await?, ["dairy"]);
    Ok(())
}

/// Two writes in one document have no order, and two documents do: in one, the
/// plain name's value takes the place of what was shown and the starred one's
/// is beside it; of two, each reads what the one before it left.
#[dialog_common::test]
async fn it_writes_through_both_names_in_one_document() -> Result<()> {
    let plain = r#"(assert (item:1 :grocery/tag "breakfast"))"#;
    let starred = r#"(assert (item:1 :grocery/tag* "vegan"))"#;
    let beside = (["breakfast", "dairy", "vegan"], "vegan");
    let last = (["breakfast", "dairy", "organic"], "breakfast");
    for (documents, (all, shown)) in [
        (vec![format!("{plain} {starred}")], beside),
        (vec![format!("{starred} {plain}")], beside),
        (vec![plain.to_string(), starred.to_string()], beside),
        // vegan is added, and breakfast takes its place.
        (vec![starred.to_string(), plain.to_string()], last),
    ] {
        let mut notebook = tagged().await?;
        for document in &documents {
            notebook.submit(document).await?;
        }
        assert_eq!(values(&mut notebook, ALL).await?, all, "{documents:?}");
        assert_eq!(
            values(&mut notebook, SHOWN).await?,
            [shown],
            "{documents:?}"
        );
    }
    Ok(())
}

/// A rule makes its writes at once, so one that asserts through both names of
/// one entity is taken with a warning: a read of the one may show either.
/// Writes of two entities, of one value, or through one name are of no
/// matter, nor is a retraction beside an assertion.
#[dialog_common::test]
fn it_warns_of_a_rule_that_writes_one_entity_through_both_names() -> Result<()> {
    let warned = |head: &str| -> Result<Vec<String>> {
        let text = format!(
            "{CLAIM} (concept :grocery/put :the demo.grocery/put
                       :as {{:item entity :other entity :tag text :more text}})
             (rule (_ :grocery/put!
               {{:item ?i :other ?o :tag ?t :more ?m}}) @name :app.grocery/put {head})"
        );
        let checked = check(&Analyzer::new()?, &text);
        assert_eq!(checked.refusals().next(), None, "{head}");
        Ok(checked
            .diagnostics()
            .iter()
            .filter(|said| said.message.contains(dialog_notation::UNORDERED))
            .map(|said| said.message.clone())
            .collect())
    };
    let said = warned("(assert (?i :grocery/tag ?t)) (assert (?i :grocery/tag* ?m))")?;
    assert!(
        matches!(said.as_slice(), [one] if one.contains("both `:grocery/tag` and `:grocery/tag*`")),
        "{said:?}"
    );
    for head in [
        "(assert (?i :grocery/tag ?t)) (assert (?o :grocery/tag* ?m))",
        "(assert (?i :grocery/tag ?t)) (assert (?i :grocery/tag* ?t))",
        "(assert (?i :grocery/tag* ?t)) (assert (?i :grocery/tag* ?m))",
        "(retract (?i :grocery/tag* ?t)) (assert (?i :grocery/tag ?m))",
    ] {
        assert!(warned(head)?.is_empty(), "{head}");
    }
    Ok(())
}

/// A retraction through either name takes the value it names, and what is
/// left is shown.
#[dialog_common::test]
async fn it_retracts_a_value_through_either_name() -> Result<()> {
    for name in [":grocery/tag", ":grocery/tag*"] {
        let mut notebook = tagged().await?;
        notebook
            .submit(&format!(r#"(retract (item:1 {name} "organic"))"#))
            .await?;
        assert_eq!(values(&mut notebook, ALL).await?, ["dairy"], "{name}");
        assert_eq!(values(&mut notebook, SHOWN).await?, ["dairy"], "{name}");
    }
    Ok(())
}

/// A retraction through the plain name is of the last value alone, as every
/// plain use is: one that names an earlier value takes nothing, in a document
/// and in an effect, and one through the starred name takes it.
#[dialog_common::test]
async fn it_retracts_no_value_but_the_last_through_the_plain_name() -> Result<()> {
    let effects = "(concept :grocery/drop :the demo.grocery/drop :as {:item entity :tag text})
         (concept :grocery/purge :the demo.grocery/purge :as {:item entity :tag text})
         (rule (_ :grocery/drop! {:item ?i :tag ?t}) (retract (?i :grocery/tag ?t)))
         (rule (_ :grocery/purge! {:item ?i :tag ?t}) (retract (?i :grocery/tag* ?t)))";
    for (plain, starred) in [
        (
            r#"(retract (item:1 :grocery/tag "dairy"))"#,
            r#"(retract (item:1 :grocery/tag* "dairy"))"#,
        ),
        (
            r#"(:grocery/drop! {:item item:1 :tag "dairy"})"#,
            r#"(:grocery/purge! {:item item:1 :tag "dairy"})"#,
        ),
    ] {
        let mut notebook = tagged().await?;
        notebook.submit(effects).await?;
        notebook.submit(plain).await?;
        assert_eq!(values(&mut notebook, ALL).await?, ["dairy", "organic"]);
        notebook.submit(starred).await?;
        assert_eq!(values(&mut notebook, ALL).await?, ["organic"], "{starred}");
        // It is the last one now, once it is written again.
        notebook
            .submit(r#"(assert (item:1 :grocery/tag* "dairy"))"#)
            .await?;
        notebook.submit(plain).await?;
        assert_eq!(values(&mut notebook, ALL).await?, ["organic"], "{plain}");
    }
    Ok(())
}

/// Two retractions in one document are of what the document found, in any order:
/// the last value there goes, and no other. Of two documents the second is of
/// what the first left last.
#[dialog_common::test]
async fn it_retracts_the_last_value_once_in_a_document() -> Result<()> {
    let dairy = r#"(retract (item:1 :grocery/tag "dairy"))"#;
    let organic = r#"(retract (item:1 :grocery/tag "organic"))"#;
    let starred = r#"(retract (item:1 :grocery/tag* "organic"))"#;
    let vegan = r#"(assert (item:1 :grocery/tag* "vegan"))"#;
    let blank = "(retract (item:1 :grocery/tag _))";
    for (first, second, together, apart) in [
        (organic, dairy, vec!["dairy"], vec![]),
        // dairy is not the last yet.
        (dairy, organic, vec!["dairy"], vec!["dairy"]),
        (starred, dairy, vec!["dairy"], vec![]),
        (blank, blank, vec!["dairy"], vec![]),
        (blank, dairy, vec!["dairy"], vec![]),
        (
            vegan,
            blank,
            vec!["dairy", "vegan"],
            vec!["dairy", "organic"],
        ),
    ] {
        for (documents, left) in [
            (vec![format!("{first} {second}")], &together),
            (vec![format!("{second} {first}")], &together),
            (vec![first.to_string(), second.to_string()], &apart),
        ] {
            let mut notebook = tagged().await?;
            for document in &documents {
                notebook.submit(document).await?;
            }
            assert_eq!(&values(&mut notebook, ALL).await?, left, "{documents:?}");
        }
    }
    Ok(())
}

/// A pattern takes the last value of each entity and leaves the ones before,
/// whatever the order of the values.
#[dialog_common::test]
async fn it_leaves_the_values_before_the_last_to_a_pattern() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIM).await?;
    let written = [
        ["b", "a", "c"],
        ["a", "b", "c"],
        ["c", "b", "a"],
        ["b", "c", "a"],
    ];
    for at in 0..3 {
        let facts = written.iter().enumerate();
        let facts = facts
            .map(|(item, tags)| format!(r#"(assert (item:{item} :grocery/tag* "{}"))"#, tags[at]));
        let text = facts.collect::<Vec<_>>().join(" ");
        notebook.submit(&text).await?;
    }
    notebook.submit("(retract (_ :grocery/tag _))").await?;
    for (item, [one, two, _]) in written.iter().enumerate() {
        let read = format!("(select (item:{item} :grocery/tag* ?tag))");
        let mut left = [*one, *two];
        left.sort();
        assert_eq!(values(&mut notebook, &read).await?, left, "{item}");
    }
    Ok(())
}

/// Two values one document adds have no order, so the last is the one a read
/// elects, and a retraction takes that one, whichever was written last. One in
/// the same document finds neither.
#[dialog_common::test]
async fn it_retracts_the_value_a_read_shows_of_two_added_in_one_document() -> Result<()> {
    for (one, two) in [("b", "a"), ("a", "b")] {
        let added = format!(
            r#"{CLAIM} (assert (item:1 :grocery/tag* "{one}")) (assert (item:1 :grocery/tag* "{two}"))"#
        );
        let mut notebook = Notebook::open().await?;
        notebook.submit(&added).await?;
        let shown = values(&mut notebook, SHOWN).await?;
        let [last] = shown.as_slice() else {
            anyhow::bail!("one value is shown: {shown:?}");
        };
        let left = if last == "a" { "b" } else { "a" };
        for retraction in [
            "(retract (item:1 :grocery/tag _))".to_string(),
            format!(r#"(retract (item:1 :grocery/tag "{last}"))"#),
        ] {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&format!("{added} {retraction}")).await?;
            let held = values(&mut notebook, ALL).await?;
            assert_eq!(held, ["a", "b"], "{one} {two} {retraction}");
            notebook.submit(&retraction).await?;
            let held = values(&mut notebook, ALL).await?;
            assert_eq!(held, [left], "{one} {two} {retraction}");
        }
    }
    Ok(())
}

/// A retraction of a blank takes the last value through the plain name and
/// every value through the starred one, in a document and in an effect.
#[dialog_common::test]
async fn it_retracts_the_last_value_or_every_one_by_a_blank() -> Result<()> {
    let effects = "(concept :grocery/drop :the demo.grocery/drop :as {:item entity})
         (concept :grocery/purge :the demo.grocery/purge :as {:item entity})
         (rule (_ :grocery/drop! {:item ?i}) (retract (?i :grocery/tag _)))
         (rule (_ :grocery/purge! {:item ?i}) (retract (?i :grocery/tag* _)))";
    for (write, left) in [
        ("(retract (item:1 :grocery/tag _))", vec!["dairy"]),
        ("(:grocery/drop! {:item item:1})", vec!["dairy"]),
        ("(retract (item:1 :grocery/tag* _))", vec![]),
        ("(:grocery/purge! {:item item:1})", vec![]),
    ] {
        let mut notebook = tagged().await?;
        notebook.submit(effects).await?;
        notebook.submit(write).await?;
        assert_eq!(values(&mut notebook, ALL).await?, left, "{write}");
    }
    Ok(())
}

/// `4` retracted through the starred name takes every number the claim reads
/// as `4`, and through the plain one the last number alone, where that reads
/// as it.
#[dialog_common::test]
async fn it_retracts_every_number_that_reads_as_the_one_named() -> Result<()> {
    let claims = "(concept :p/score :the demo.p/score :as integer)
         (concept :p/stored :the demo.p/score :as any)";
    for (retracted, left) in [
        ("(retract (p:1 :p/score* 4))", 1),
        ("(retract (p:1 :p/score 4))", 3),
        ("(retract (p:1 :p/score 5))", 2),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(claims).await?;
        for number in ["4.3", "4.7", "5"] {
            notebook
                .submit(&format!("(assert (p:1 :p/stored* {number}))"))
                .await?;
        }
        notebook.submit(retracted).await?;
        let (rows, _) = notebook.submit("(select (p:1 :p/stored* ?n))").await?;
        assert_eq!(rows.len(), left, "{retracted}: {rows:?}");
    }
    Ok(())
}

/// What a rule or a view that concludes one value reads is judged by the
/// name it reads through: many through the starred one, and one through the
/// other.
#[dialog_common::test]
fn it_judges_a_definition_of_one_value_by_the_name_it_reads_through() -> Result<()> {
    for claims in [CLAIM] {
        let claims = format!(
            "{claims} (concept :grocery/label :the demo.grocery/label :as text)
             (concept :grocery/card :the demo.grocery/card :as {{:tag text}})
             (concept :grocery/ui :the demo.grocery/ui :as {{:html any}})"
        );
        for (head, tail) in [
            ("(rule (deduce (?i :grocery/card {:tag ?t}))", ")"),
            ("(deduce {:assert #{(?i :grocery/label ?t)} :when #{", "}})"),
            ("(view/html (?i :grocery/ui ?h) (?h = [:p ?t])", ")"),
        ] {
            let definition = |name: &str| format!("{claims} {head} (?i {name} ?t){tail}");
            let one = refusal(&definition(":grocery/tag"))?;
            assert!(one.is_none(), "{head}: {one:?}");
            let many = refusal(&definition(":grocery/tag*"))?;
            assert!(
                matches!(&many, Some(Error::Shape(ShapeError::Undetermined(hole))) if hole == "t"),
                "{head}: {many:?}"
            );
        }
    }
    Ok(())
}

/// Stored rules read and write the relation by the name each was written
/// with, and a replica that reads them back with the claim answers
/// the same.
#[dialog_common::test]
async fn it_keeps_what_a_stored_rule_reads_and_writes() -> Result<()> {
    let mut notebook = tagged().await?;
    let rules = "(concept :grocery/found :the demo.grocery/found :as text)
         (concept :grocery/first :the demo.grocery/first :as text)
         (concept :grocery/set :the demo.grocery/set :as {:item entity :tag text})
         (concept :grocery/add :the demo.grocery/add :as {:item entity :tag text})
         (deduce {:when #{(?i :grocery/tag* ?t)} :assert #{(?i :grocery/found* ?t)}})
         (deduce {:when #{(?i :grocery/tag ?t)} :assert #{(?i :grocery/first ?t)}})
         (induce {:when #{(_ :grocery/set! {:item ?i :tag ?t})} :assert #{(?i :grocery/tag ?t)}})
         (induce {:when #{(_ :grocery/add! {:item ?i :tag ?t})} :assert #{(?i :grocery/tag* ?t)}})";
    notebook.submit(rules).await?;
    let found = "(select (item:1 :grocery/found* ?t))";
    let first = "(select (item:1 :grocery/first ?t))";
    assert_eq!(values(&mut notebook, found).await?, ["dairy", "organic"]);
    assert_eq!(values(&mut notebook, first).await?, ["organic"]);

    notebook
        .submit(r#"(:grocery/set! {:item item:1 :tag "breakfast"})"#)
        .await?;
    assert_eq!(values(&mut notebook, found).await?, ["breakfast", "dairy"]);
    assert_eq!(values(&mut notebook, first).await?, ["breakfast"]);
    notebook.reopen(&[CLAIM, rules])?;
    notebook
        .submit(r#"(:grocery/add! {:item item:1 :tag "vegan"})"#)
        .await?;
    assert_eq!(
        values(&mut notebook, found).await?,
        ["breakfast", "dairy", "vegan"]
    );
    assert_eq!(values(&mut notebook, first).await?, ["vegan"]);
    Ok(())
}

/// A standing read through each name is told what changed of what it
/// reads: a value replaced is one row for one through the name with no
/// star, and a value added beside the one shown is one more through the
/// starred one.
#[dialog_common::test]
async fn it_keeps_a_standing_read_through_each_name() -> Result<()> {
    let mut notebook = tagged().await?;
    let one = notebook.select("(select (?i :grocery/tag ?t))")?;
    let many = notebook.select("(select (?i :grocery/tag* ?t))")?;
    let mut one = notebook.branch.subscribe(one.select.clone());
    let mut many = notebook.branch.subscribe(many.select.clone());
    for (write, shown, held) in [
        ("", (1, 0), (2, 0)),
        // organic gives way to breakfast.
        (
            r#"(assert (item:1 :grocery/tag "breakfast"))"#,
            (1, 1),
            (1, 1),
        ),
        // vegan is newest, and beside the others.
        (r#"(assert (item:1 :grocery/tag* "vegan"))"#, (1, 1), (1, 0)),
        // dairy was not shown.
        (
            r#"(retract (item:1 :grocery/tag* "dairy"))"#,
            (0, 0),
            (0, 1),
        ),
        // breakfast is shown again.
        (r#"(retract (item:1 :grocery/tag "vegan"))"#, (1, 1), (0, 1)),
    ] {
        notebook.submit(write).await?;
        for (live, expected, name) in [(&mut one, shown, "one"), (&mut many, held, "many")] {
            let changed = live
                .poll(&notebook.operator)
                .await?
                .map_or((0, 0), |delta| {
                    (delta.asserted.len(), delta.retracted.len())
                });
            assert_eq!(changed, expected, "{name}: {write}");
        }
    }
    Ok(())
}

/// Two branches that each replaced the one value apart hold both after a
/// merge: the starred name reads them, and the other elects one, the same
/// on either.
#[dialog_common::test]
async fn it_reads_values_written_apart_through_both_names() -> Result<()> {
    let (mut main, mut other) = Notebook::open_two().await?;
    for (notebook, tag) in [(&mut main, "dairy"), (&mut other, "organic")] {
        notebook.submit(CLAIM).await?;
        notebook
            .submit(&format!(r#"(assert (item:1 :grocery/tag "{tag}"))"#))
            .await?;
    }
    for (ours, theirs) in [(&main, &other), (&other, &main)] {
        ours.branch
            .set_upstream(&theirs.branch)
            .perform(&ours.operator)
            .await?;
        ours.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&ours.operator)
            .await?;
    }
    assert_eq!(values(&mut main, ALL).await?, ["dairy", "organic"]);
    assert_eq!(values(&mut other, ALL).await?, ["dairy", "organic"]);
    let shown = values(&mut main, SHOWN).await?;
    assert_eq!(shown.len(), 1, "{shown:?}");
    assert_eq!(values(&mut other, SHOWN).await?, shown);
    Ok(())
}

/// What rules conclude of the relation is read as what is stored is: every
/// value through the starred name and one through the other, whichever name
/// the rule concludes it through.
#[dialog_common::test]
async fn it_reads_what_a_rule_concludes_through_both_names() -> Result<()> {
    for (name, read, found) in [
        (":grocery/tag*", ALL, vec!["dairy", "organic"]),
        (":grocery/tag*", SHOWN, vec!["organic"]),
        (":grocery/tag", ALL, vec!["organic"]),
        (":grocery/tag", SHOWN, vec!["organic"]),
    ] {
        let mut notebook = Notebook::open().await?;
        let source = match name {
            ":grocery/tag" => ":grocery/label",
            _ => ":grocery/label*",
        };
        notebook
            .submit(&format!(
                "{CLAIM}
                 (concept :grocery/label :the demo.grocery/label :as text)
                 (deduce {{:when #{{(?i {source} ?t)}} :assert #{{(?i {name} ?t)}}}})"
            ))
            .await?;
        for tag in ["dairy", "organic"] {
            notebook
                .submit(&format!(r#"(assert (item:1 :grocery/label* "{tag}"))"#))
                .await?;
        }
        assert_eq!(values(&mut notebook, read).await?, found, "{name} {read}");
    }
    Ok(())
}
