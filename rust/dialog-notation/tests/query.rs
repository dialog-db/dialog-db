//! Concepts that gather, asked on a real branch.
//!
//! A concept reads rows from claims and other concepts, and gathers a
//! field of its head: `(distinct ?x)` is the set of the values `?x` takes
//! over the premises only it names, `#{}` for none, and `(count ?x)` how
//! many. Asking is `(select …)`. Each test is a claim of
//! design/macros/design-queries.md, with the answers its tables give,
//! read through a concept now that `query` is removed.

#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::Error;
use dialog_notation::view::shape::ShapeError;
use dialog_query::SetPatternError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// The report of a document.
async fn report(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(text).await?.0)
}

/// Why a document was refused: the notation's own error.
async fn refused(notebook: &mut Notebook, text: &str) -> Error {
    match notebook.submit(text).await {
        Ok(done) => panic!("{text} was not refused: {done:?}"),
        Err(error) => match error.downcast::<Error>() {
            Ok(error) => error,
            Err(other) => panic!("{text} failed otherwise: {other}"),
        },
    }
}

/// "Buy milk" is tagged `errand` and `home`. "Call mum" has no tag.
const TODOS: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/tag :the xyz.todo/tag :as text)

    (assert (todo:1 :todo/title "Buy milk"))
    (assert (todo:1 :todo/tag* "errand"))
    (assert (todo:1 :todo/tag* "home"))
    (assert (todo:2 :todo/title "Call mum"))
"#;

/// The cards of the to-dos, each with the whole of its tags.
const CARD: &str = r#"
    (concept :todo/card :the xyz.todo/card :as {:tags any :title text})
    (rule (deduce (?t :todo/card {:tags (distinct ?g) :title ?title}))
      (?t :todo/title ?title)
      (?t :todo/tag* ?g))
"#;

async fn todos() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(TODOS).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(notebook)
}

/// All required: a row for each way every condition holds, so two for
/// "Buy milk" and none for "Call mum".
#[dialog_common::test]
async fn it_answers_a_row_for_each_way_its_conditions_hold() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(
            "(concept :todo/tagged :the xyz.todo/tagged :as {:tag text :title text})
             (rule (deduce (?t :todo/tagged* {:title ?title :tag ?g}))
               (?t :todo/title ?title)
               (?t :todo/tag* ?g))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/tagged* ?pair))").await?,
        vec![
            r#"(todo:1 :todo/tagged* {:tag "errand" :title "Buy milk"})"#,
            r#"(todo:1 :todo/tagged* {:tag "home" :title "Buy milk"})"#,
        ]
    );
    Ok(())
}

/// The whole of a field: one row a to-do, its tags a set, and the empty
/// set, `#{}`, for a to-do with none. Gathering never keeps the row.
#[dialog_common::test]
async fn it_collects_the_whole_of_a_field_as_a_set() -> Result<()> {
    let mut notebook = todos().await?;
    notebook.submit(CARD).await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/card ?card))").await?,
        vec![
            r#"(todo:1 :todo/card {:tags #{"errand" "home"} :title "Buy milk"})"#,
            r#"(todo:2 :todo/card {:tags #{} :title "Call mum"})"#,
        ]
    );
    // The subject given narrows the read to it.
    assert_eq!(
        report(&mut notebook, "(select (todo:2 :todo/card ?card))").await?,
        vec![r#"(todo:2 :todo/card {:tags #{} :title "Call mum"})"#]
    );
    Ok(())
}

/// A set of constants is stored as a set, and is found and answered as
/// one whatever order it is written in. A set with a part after `...` is
/// a pattern where it is matched, which parts the members of the set it
/// meets, whichever part is written first; one that takes a member by a
/// variable without `...` beside one with it is refused, and so is one whose
/// parts do not say which of them holds a member. Without `...` it is a set of
/// as many members as are written. Where a rule
/// concludes a set with a variable among its members, it concludes the
/// set of what they are.
#[dialog_common::test]
async fn it_parts_a_set_a_read_names_members_of_and_builds_one_a_rule_concludes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :s/v :the xyz.s/v :as any)
               (concept :s/w :the xyz.s/w :as any)
               (assert (s:1 :s/v #{5 1}))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?e :s/v #{1 5}))").await?,
        vec!["(s:1 :s/v #{1 5})"]
    );
    for text in [
        "(select (?e :s/v #{... ?a 5}))",
        "(select (?e :s/v #{5 ... ?a}))",
    ] {
        assert_eq!(
            report(&mut notebook, text).await?,
            vec!["(s:1 :s/v #{1 5})"],
            "{text}"
        );
    }
    // No member of the set is 6, and a set of 5 alone is another set.
    for text in ["(select (?e :s/v #{... ?a 6}))", "(select (?e :s/v #{5}))"] {
        assert_eq!(
            report(&mut notebook, text).await?,
            Vec::<String>::new(),
            "{text}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (?e :s/v #{?a}))").await?,
        Vec::<String>::new()
    );
    assert_eq!(
        report(&mut notebook, "(select (?e :s/v #{?a 5}))").await?,
        vec!["(s:1 :s/v #{1 5})"]
    );
    for text in [
        "(select (?e :s/v #{?a ... ?b}))",
        "(select (?e :s/v #{... ?a ... ?b}))",
    ] {
        assert!(
            matches!(
                refused(&mut notebook, text).await,
                Error::SetPattern(
                    _,
                    SetPatternError::EqualSpecificity { .. } | SetPatternError::VariablePart { .. }
                )
            ),
            "{text}"
        );
    }
    // Nothing was written by the refusals, and nothing concludes
    // `:s/w` yet.
    assert_eq!(
        report(&mut notebook, "(select (?e :s/w ?w))").await?,
        Vec::<String>::new()
    );
    // Where a set is written, one with a variable among its members is
    // the set of what they are: of the list `[7 5]`, the set of 7 and 5.
    notebook
        .submit(
            "(assert (s:2 :s/v [7 5]))
             (rule (deduce (?e :s/w #{?a 5})) (?e :s/v [?a 5]))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?e :s/w ?w))").await?,
        vec!["(s:2 :s/w #{5 7})"]
    );
    Ok(())
}

/// The subscription a select of a concept's gathered field is kept by:
/// checked after `definitions`, kept on `notebook`'s branch, and the
/// host its edits fold into.
struct Watched {
    leveled: dialog_notation::view::leveled::Leveled,
    mount: dialog_notation::view::mount::Mount,
    host: dialog_notation::view::shape::ValueHost,
}

impl Watched {
    fn of(notebook: &Notebook, definitions: &str, select: &str) -> Result<Self> {
        let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
        let checked =
            dialog_notation::compiler::check(&analyzer, &format!("{definitions}\n{select}"));
        let subscription = dialog_notation::view::shape::Subscription::edits(&analyzer, &checked)?
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("{select} is subscribed: {:?}", checked.steps()))?;
        let leveled =
            dialog_notation::live::Live::new(notebook.branch.clone()).watch(&subscription)?;
        let mount = dialog_notation::view::mount::Mount::new(leveled.chains().to_vec())?;
        Ok(Self {
            leveled,
            mount,
            host: subscription.shaped.host(),
        })
    }

    /// The edits of what changed on the branch since the last poll,
    /// folded in.
    async fn poll<E: dialog_notation::live::Reader>(
        &mut self,
        notebook: &Notebook,
        env: &E,
    ) -> Result<Vec<dialog_notation::view::mount::Edit>> {
        notebook.branch.refresh(&notebook.operator).await?;
        let edits = self.mount.apply(self.leveled.poll(env).await?)?;
        self.host.apply(&edits)?;
        Ok(edits)
    }

    /// The value of each subject the subscription holds, sorted.
    fn values(&self) -> Vec<String> {
        let mut values: Vec<String> = self
            .host
            .values()
            .iter()
            .map(|(_, value)| value.to_string())
            .collect();
        values.sort();
        values
    }

    /// How many times the subscription's levels evaluated their queries
    /// whole so far.
    fn recomputes(&self) -> usize {
        self.leveled
            .counts()
            .iter()
            .flatten()
            .map(|counts| counts.recomputes)
            .sum()
    }
}

/// The value each answer of `rows` holds, sorted: what follows its
/// relation.
fn values(rows: &[String]) -> Vec<String> {
    let mut values: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            // `(subject :domain/name value)`: the value is the rest after
            // the subject and the relation.
            let value = row.splitn(3, ' ').nth(2)?;
            value.strip_suffix(')').map(str::to_string)
        })
        .collect();
    values.sort();
    values
}

/// The cards, a concept gathering the tags, kept by a subscription:
/// after a tag added, a tag taken away and a to-do added, what it has
/// reported is what a select of the cards gives.
#[dialog_common::test]
async fn it_keeps_a_collected_read_folded_under_a_subscription() -> Result<()> {
    let mut notebook = todos().await?;
    notebook.submit(CARD).await?;
    let mut watched = Watched::of(
        &notebook,
        &format!("{TODOS}{CARD}"),
        "(select (?t :todo/card ?card))",
    )?;
    for write in [
        None,
        Some(r#"(assert (todo:2 :todo/tag* "call"))"#),
        Some(r#"(retract (todo:1 :todo/tag* "home"))"#),
        Some(r#"(assert (todo:3 :todo/title "Water plants"))"#),
    ] {
        if let Some(write) = write {
            let (_, diagnostics) = notebook.submit(write).await?;
            assert!(diagnostics.is_empty(), "{diagnostics:?}");
        }
        let edits = watched.poll(&notebook, &notebook.operator).await?;
        assert!(!edits.is_empty(), "each write moves a card: {write:?}");
        assert_eq!(
            watched.values(),
            values(&report(&mut notebook, "(select (?t :todo/card ?card))").await?),
            "after {write:?}"
        );
    }
    assert_eq!(watched.values().len(), 3);
    Ok(())
}

/// The card of one to-do kept current by the crate's driver,
/// `Live::watch`: each poll after a write gives what a select gives
/// then, with no level evaluated whole again. The last tag removed is
/// the empty set.
#[dialog_common::test]
async fn it_keeps_a_selection_standing_through_the_driver() -> Result<()> {
    let mut notebook = todos().await?;
    notebook.submit(CARD).await?;
    let asked = "(select (todo:2 :todo/card ?card))";
    let mut watched = Watched::of(&notebook, &format!("{TODOS}{CARD}"), asked)?;
    let first = watched.poll(&notebook, &notebook.operator).await?;
    assert!(!first.is_empty(), "the first poll answers");
    assert_eq!(
        watched.values(),
        values(&report(&mut notebook, asked).await?)
    );
    let evaluated = watched.recomputes();
    for change in [
        r#"(assert (todo:2 :todo/tag* "call"))"#,
        r#"(retract (todo:1 :todo/tag* "home"))"#,
        r#"(retract (todo:2 :todo/tag* "call"))"#,
        r#"(assert (todo:3 :todo/title "Water plants"))"#,
    ] {
        notebook.submit(change).await?;
        watched.poll(&notebook, &notebook.operator).await?;
        assert_eq!(
            watched.values(),
            values(&report(&mut notebook, asked).await?),
            "after {change}"
        );
    }
    assert_eq!(watched.recomputes(), evaluated);
    assert_eq!(watched.values(), [r#"{:tags #{} :title "Call mum"}"#]);
    assert!(
        report(&mut notebook, asked)
            .await?
            .contains(&r#"(todo:2 :todo/card {:tags #{} :title "Call mum"})"#.to_string())
    );
    Ok(())
}

/// A count is of what is gathered: `count` of the tags is 2 and 0. A
/// fold other than `count` is refused.
#[dialog_common::test]
async fn it_counts_what_was_collected() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(
            "(concept :todo/counted :the xyz.todo/counted :as {:tags any :title text})
             (rule (deduce (?t :todo/counted {:title ?title :tags (count ?g)}))
               (?t :todo/title ?title)
               (?t :todo/tag* ?g))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/counted ?card))").await?,
        vec![
            r#"(todo:1 :todo/counted {:tags 2 :title "Buy milk"})"#,
            r#"(todo:2 :todo/counted {:tags 0 :title "Call mum"})"#,
        ]
    );
    let summed = refused(
        &mut notebook,
        "(concept :todo/summed :the xyz.todo/summed :as {:n any}) (rule (deduce (?t :todo/summed {:n (sum ?g)}))
           (?t :todo/title ?title)
           (?t :todo/tag* ?g))",
    )
    .await;
    assert!(
        matches!(&summed, Error::Unfolded(said) if said == "(sum ?g)"),
        "{summed:?}"
    );
    Ok(())
}

/// A notebook, its title and its blocks, each at its position, and each
/// block's source. "Untitled" has no block, and block `c` has no source.
const NOTEBOOK: &str = r##"
    (concept :notebook/title :the xyz.example.notebook/title :as text)
    (concept :notebook/blocks :the xyz.example.notebook :as {position entity})
    (concept :notebook/source :the xyz.example.notebook.block/source :as text)

    (assert (notebook:1 :notebook/title "Field notes"))
    (assert (notebook:1 :notebook/blocks* {"N1" block:a}))
    (assert (notebook:1 :notebook/blocks* {"N2" block:b}))
    (assert (notebook:1 :notebook/blocks* {"N3" block:c}))
    (assert (block:a :notebook/source "# Monday"))
    (assert (block:b :notebook/source "Rained."))
    (assert (notebook:2 :notebook/title "Untitled"))
"##;

async fn notebooks() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook.submit(NOTEBOOK).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(notebook)
}

/// Items whose tags are read through two definitions of `:item/tag*`,
/// one of the tag attribute and one of the label attribute.
const LABELLED: &str = r#"
    (concept :item/title :the xyz.item/title :as text)
    (concept :item/raw-tag :the xyz.item/tag :as text)
    (concept :item/label :the xyz.item/label :as text)
    (concept :item/source :the xyz.item/source :as text)
    (concept :item/tag :the demo.item/tag :as text)
    (rule (deduce (?t :item/tag* ?g)) (?t :item/raw-tag* ?g))
    (rule (deduce (?t :item/tag* ?g)) (?t :item/label* ?g) (?t :item/source _))
    (concept :item/card :the xyz.item/card :as {:tags any :title text})
    (rule (deduce (?t :item/card {:title ?title :tags (distinct ?g)}))
      (?t :item/title ?title)
      (?t :item/tag* ?g))"#;

/// A gathered read through two definitions is one relation: each
/// definition derives the relation of the part, so the tags of both are
/// gathered.
#[dialog_common::test]
async fn it_folds_a_collected_read_through_several_definitions() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!(
            r#"{LABELLED}
               (assert (item:1 :item/title "One"))
               (assert (item:1 :item/raw-tag* "a"))
               (assert (item:1 :item/label* "b"))
               (assert (item:1 :item/source "s"))
               (assert (item:2 :item/title "Two"))"#
        ))
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        report(&mut notebook, "(select (?t :item/card ?card))").await?,
        vec![
            r#"(item:1 :item/card {:tags #{"a" "b"} :title "One"})"#,
            r#"(item:2 :item/card {:tags #{} :title "Two"})"#,
        ]
    );
    Ok(())
}

/// `distinct` of the subject of a premise: the to-dos of a list that are
/// open, a set of entities, and `#{}` for a list with none.
#[dialog_common::test]
async fn it_collects_in_the_entity_position() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :list/name :the xyz.list/name :as text)
               (concept :task/list :the xyz.task/list :as entity)
               (concept :task/state :the xyz.task/state :as keyword)
               (concept :list/open :the xyz.list/open :as {:open any})
               (rule (deduce (?l :list/open {:open (distinct ?t)}))
                 (?l :list/name _)
                 (?t :task/list ?l)
                 (?t :task/state :open))

               (assert (list:home :list/name "Home"))
               (assert (list:work :list/name "Work"))
               (assert (task:1 :task/list list:home))
               (assert (task:1 :task/state :open))
               (assert (task:2 :task/list list:home))
               (assert (task:2 :task/state :done))
               (assert (task:3 :task/list list:home))
               (assert (task:3 :task/state :open))
               (assert (task:4 :task/list list:work))
               (assert (task:4 :task/state :done))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?l :list/open ?open))").await?,
        vec![
            "(list:home :list/open {:open #{task:1 task:3}})",
            "(list:work :list/open {:open #{}})",
        ]
    );
    Ok(())
}

/// A concept of a subject whose premises only gather is refused at the
/// check: nothing but the gathered read says which subjects it answers
/// for, `ShapeError::Unrooted`.
#[dialog_common::test]
async fn it_refuses_a_concept_of_an_entity_that_only_gathers() -> Result<()> {
    let mut notebook = todos().await?;
    let error = refused(
        &mut notebook,
        "(concept :todo/bag :the xyz.todo/bag :as {:tags any}) (rule (deduce (?t :todo/bag {:tags (distinct ?g)}))
           (?t :todo/tag* ?g))",
    )
    .await;
    assert!(
        matches!(&error, Error::Shape(ShapeError::Unrooted { free: subject, .. }) if subject == "t"),
        "{error:?}"
    );
    Ok(())
}

/// A variable first bound in a gathered premise is that premise's own
/// (`tests/within.rs`): `?u` below is no todo the head names, so the
/// field gathers every todo's tags, the same set for each todo. The
/// query-era refusal of such a term ("collects … ?u") went with `query`:
/// a concept's premises bind every term, and this one is accepted and
/// runs.
#[dialog_common::test]
async fn it_gathers_a_term_its_gathered_premise_binds_alone() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(
            "(concept :todo/loose :the xyz.todo/loose :as {:tags any :title text})
             (rule (deduce (?t :todo/loose {:title ?title :tags (distinct ?g)}))
               (?t :todo/title ?title)
               (?u :todo/tag* ?g))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/loose ?v))").await?,
        vec![
            r#"(todo:1 :todo/loose {:tags #{"errand" "home"} :title "Buy milk"})"#,
            r#"(todo:2 :todo/loose {:tags #{"errand" "home"} :title "Call mum"})"#,
        ]
    );
    Ok(())
}

/// The whole of a field is never written: an assert of `(distinct ?x)`
/// is refused, with no premise and with one, and nothing is written. A
/// fold read in a premise is accepted, `tests/premise_folds.rs`.
#[dialog_common::test]
async fn it_refuses_a_write_of_the_whole_of_a_field() -> Result<()> {
    let mut notebook = todos().await?;
    let whole = refused(
        &mut notebook,
        "(assert (todo:1 :todo/tag* (distinct ?tags)))",
    )
    .await;
    assert!(
        matches!(&whole, Error::Refused(why) if why.contains("needs a value for xyz.todo/tag")),
        "{whole:?}"
    );
    let in_head = refused(
        &mut notebook,
        "(induce {:when   #{(?t :todo/title \"Buy milk\")}
                  :assert #{(?t :todo/tag* (distinct ?tags))}})",
    )
    .await;
    assert!(
        matches!(&in_head, Error::Refused(why)
            if why.contains("xyz.todo/tag folds its value, in a rule that writes")),
        "{in_head:?}"
    );
    // Nothing of a refused document is written.
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/tag* ?g))").await?,
        vec![
            r#"(todo:1 :todo/tag* "errand")"#,
            r#"(todo:1 :todo/tag* "home")"#,
        ]
    );
    Ok(())
}

/// A concept that gathers what it derives itself is refused at the
/// check, `ShapeError::Recursive`.
#[dialog_common::test]
async fn it_refuses_a_concept_that_gathers_from_itself() -> Result<()> {
    let mut notebook = todos().await?;
    let error = refused(
        &mut notebook,
        "(concept :todo/loop :the xyz.todo/loop :as {:x any}) (rule (deduce (?t :todo/loop {:x (distinct ?x)}))
           (?t :todo/title _)
           (?t :todo/loop* ?x))",
    )
    .await;
    assert!(
        matches!(&error, Error::Shape(ShapeError::Recursive { .. })),
        "{error:?}"
    );
    Ok(())
}

/// A collection's field is one entry, its key and its value. Read one at
/// a time it is a row an entry, and no row for none; a write goes
/// through one entry, and so does a retract.
#[dialog_common::test]
async fn it_reads_and_writes_a_collection_an_entry_at_a_time() -> Result<()> {
    let mut notebook = notebooks().await?;
    let blocks = "(select (notebook:1 :notebook/blocks* {?k ?b}))";
    assert_eq!(
        report(&mut notebook, blocks).await?,
        vec![
            r#"(notebook:1 :notebook/blocks* {"N1" block:a})"#,
            r#"(notebook:1 :notebook/blocks* {"N2" block:b})"#,
            r#"(notebook:1 :notebook/blocks* {"N3" block:c})"#,
        ]
    );
    assert!(
        report(
            &mut notebook,
            "(select (notebook:2 :notebook/blocks* {?k ?b}))"
        )
        .await?
        .is_empty()
    );
    // The key as a constant reads one entry.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (notebook:1 :notebook/blocks* {"N2" ?b}))"#
        )
        .await?,
        vec![r#"(notebook:1 :notebook/blocks* {"N2" block:b})"#]
    );
    notebook
        .submit(r#"(assert (notebook:2 :notebook/blocks* {"N1" block:d}))"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (notebook:2 :notebook/blocks* {?k ?b}))"
        )
        .await?,
        vec![r#"(notebook:2 :notebook/blocks* {"N1" block:d})"#]
    );
    notebook
        .submit(r#"(retract (notebook:1 :notebook/blocks* {"N2" block:b}))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, blocks).await?,
        vec![
            r#"(notebook:1 :notebook/blocks* {"N1" block:a})"#,
            r#"(notebook:1 :notebook/blocks* {"N3" block:c})"#,
        ]
    );
    Ok(())
}

/// A set, `#{1 2}`, is stored in a record as a set: its members each
/// once. What is stored reads back as that set.
#[dialog_common::test]
async fn it_stores_a_set_in_a_record_as_a_set() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :thing/about :the xyz.thing/about :as any)
               (assert (thing:1 :thing/about {:tags #{"home" "errand" "home"}}))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?x :thing/about ?about))").await?,
        vec![r#"(thing:1 :thing/about {:tags #{"errand" "home"}})"#]
    );
    Ok(())
}

/// The empty set, `#{}`, is stored as the empty set, and a pattern
/// `#{}` finds it and nothing else.
#[dialog_common::test]
async fn it_stores_and_finds_the_empty_set() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :thing/about :the xyz.thing/about :as any)
               (concept :s/v :the xyz.s/v :as any)
               (assert (thing:1 :thing/about {:tags #{}}))
               (assert (s:1 :s/v #{}))
               (assert (s:2 :s/v #{1}))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?x :thing/about ?about))").await?,
        vec![r#"(thing:1 :thing/about {:tags #{}})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (?e :s/v #{}))").await?,
        vec!["(s:1 :s/v #{})"]
    );
    Ok(())
}

/// A pin, not a decision (gaps row 53): what `(distinct ?x)` gathers is a
/// set, so two entities whose field holds the same value are gathered
/// once, and a count of them counts the value once.
#[dialog_common::test]
async fn it_pins_that_a_collection_is_a_set() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept :memo/text :the xyz.memo/text :as text)
               (concept :memo/texts :the xyz.memo/texts :as {:all any})
               (rule (deduce (memo:all :memo/texts {:all (distinct ?x)})) (?m :memo/text ?x))
               (concept :memo/size :the xyz.memo/size :as {:texts any})
               (rule (deduce (memo:all :memo/size {:texts (count ?x)})) (?m :memo/text ?x))
               (assert (memo:1 :memo/text "same"))
               (assert (memo:2 :memo/text "same"))
               (assert (memo:3 :memo/text "other"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?m :memo/texts ?all))").await?,
        vec![r#"(memo:all :memo/texts {:all #{"other" "same"}})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (?m :memo/size ?size))").await?,
        vec!["(memo:all :memo/size {:texts 2})"]
    );
    Ok(())
}

/// What a count is told when it is asked of what the head also names, the
/// subject itself, `ShapeError::Beside`, and what a fold
/// that is not there yet is told: the folds there are today are named.
#[dialog_common::test]
async fn it_tells_a_count_what_it_counts() -> Result<()> {
    let base = r#"(concept :item/title :the xyz.item/title :as text)
        (assert (item:1 :item/title "same"))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(base).await?;
    let counted = refused(
        &mut notebook,
        "(concept :q/ents :the demo.q/ents :as {:n any})
         (rule (deduce (?t :q/ents {:n (count ?t)})) (?t :item/title ?x))",
    )
    .await;
    assert!(
        matches!(&counted, Error::Shape(ShapeError::Beside(said, of)) if said == "(count ?t)" && of == "t"),
        "{counted:?}"
    );
    let summed = refused(
        &mut notebook,
        "(concept :q/sum :the demo.q/sum :as {:n any})
         (rule (deduce (item:all :q/sum {:n (sum ?all)})) (?t :item/title ?all))",
    )
    .await;
    assert!(
        matches!(&summed, Error::Unfolded(said) if said == "(sum ?all)"),
        "{summed:?}"
    );
    assert!(
        summed.to_string().contains("`(count ?x)`") && summed.to_string().contains("a mean"),
        "{summed}"
    );
    Ok(())
}

/// What a read gathers is marked `(distinct ?x)`, Datomic's word for the
/// set of a variable's distinct values; `(collect ?x)`, the word before
/// it, is refused in a concept's field as no fold a field takes.
#[dialog_common::test]
async fn it_refuses_collect_as_the_word_before_distinct() -> Result<()> {
    let mut notebook = todos().await?;
    // In a concept's field, `collect` is no fold a field takes.
    let in_field = refused(
        &mut notebook,
        "(concept :todo/titles :the xyz.todo/titles :as {:all any})
         (rule (deduce (todo:all :todo/titles {:all (collect ?all)})) (?t :todo/title ?all))",
    )
    .await;
    assert!(
        matches!(&in_field, Error::Unfolded(said) if said == "(collect ?all)"),
        "{in_field:?}"
    );
    notebook
        .submit(
            "(concept :todo/titles :the xyz.todo/titles :as {:all any})
                 (rule (deduce (todo:all :todo/titles {:all (distinct ?all)})) (?t :todo/title ?all))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?i :todo/titles ?all))").await?,
        vec![r#"(todo:all :todo/titles {:all #{"Buy milk" "Call mum"}})"#]
    );
    Ok(())
}

/// A list's entries, and the claim of a page a view of them derives.
const ENTRIES: &str = r#"
    (concept :list/entry :the app.list/entry :as {:todo entity :title text})
    (concept :list/name :the app.list/name :as text)
    (concept :list/page :the app.list/page :as {:html any})
    (assert (l:1 :list/name "Errands"))
    (assert (l:1 :list/entry* {:todo t:1 :title "A"}))
    (assert (l:1 :list/entry* {:todo t:2 :title "B"}))"#;

/// A view whose rows are a spread, `[:ul ... (distinct [:li ?title])]`, is
/// accepted and draws a row an entry.
#[dialog_common::test]
async fn it_draws_a_row_an_entry_through_a_views_spread() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(ENTRIES).await?;
    let (_, diagnostics) = notebook
        .submit(
            "(view/html (?l :list/page [:ul ... (distinct [:li ?title])]) (?l :list/name _) \
             (?l :list/entry* {:title ?title}))",
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let page = report(&mut notebook, "(select (l:1 :list/page {:html ?h}))").await?;
    assert_eq!(
        page,
        [r#"(l:1 :list/page {:html [:ul [:li "A"] [:li "B"]]})"#]
    );
    Ok(())
}

/// A read whose term folds, `(?t :todo/tag* (distinct ?g))`, is folded
/// by Dialog-DB with a rule laid over the select alone: one fold for the
/// tags, asked for every to-do or for one, and the to-do with no tag
/// answers `#{}`.
#[dialog_common::test]
async fn it_asks_dialog_db_to_fold_a_collected_read() -> Result<()> {
    let mut notebook = todos().await?;
    for (select, answered) in [
        (
            "(select {:t ?t :title ?title} (?t :todo/title ?title) (?t :todo/tag* ?each) (?g = (distinct ?each)) (?g = #{\"home\" \"errand\"}))",
            vec![r#"{:t todo:1 :title "Buy milk"}"#],
        ),
        (
            "(select {:title ?title} (todo:2 :todo/title ?title) (todo:2 :todo/tag* ?each) (?g = (distinct ?each)) (?g = #{}))",
            vec![r#"{:title "Call mum"}"#],
        ),
    ] {
        let query = notebook.select(select)?;
        assert_eq!(query.laid.len(), 1, "{select}: one fold");
        assert_eq!(report(&mut notebook, select).await?, answered, "{select}");
    }
    Ok(())
}
