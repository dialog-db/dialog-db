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

/// "Buy milk" is tagged `errand` and `home`. "Call mum" has no tag. The
/// claims read the attributes the concepts write.
const TODOS: &str = r#"
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (todo/tag ?t tag: ?g)
      (xyz.todo/tag of: ?t is: ?g as: :text cardinality: :many))
    (claim (:todo/title text) :xyz.todo/title)
    (claim (:todo/tag* text) :xyz.todo/tag)

    (assert (todo todo:1 title: "Buy milk"))
    (assert (todo/tag todo:1 tag: "errand"))
    (assert (todo/tag todo:1 tag: "home"))
    (assert (todo todo:2 title: "Call mum"))
"#;

/// The cards of the to-dos, each with the whole of its tags.
const CARD: &str = r#"
    (concept (?t :todo/card {:title ?title :tags (distinct ?g)})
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
            "(concept (?t :todo/tagged* {:title ?title :tag ?g})
               (?t :todo/title ?title)
               (?t :todo/tag* ?g))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/tagged* ?pair))").await?,
        vec![
            r#"(concept.todo todo:1 tagged: {:tag "errand" :title "Buy milk"})"#,
            r#"(concept.todo todo:1 tagged: {:tag "home" :title "Buy milk"})"#,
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
            r#"(concept.todo todo:1 card: {:title "Buy milk" :tags #{"errand" "home"}})"#,
            r#"(concept.todo todo:2 card: {:title "Call mum" :tags #{}})"#,
        ]
    );
    // The subject given narrows the read to it.
    assert_eq!(
        report(&mut notebook, "(select (todo:2 :todo/card ?card))").await?,
        vec![r#"(concept.todo todo:2 card: {:title "Call mum" :tags #{}})"#]
    );
    Ok(())
}

/// A set of constants is stored as the list of its members in order,
/// and is found whatever order it is written in. A set with a variable
/// among its members is refused where it would be matched or written:
/// a stored set is a list, matched member by member, and the pattern
/// would match one order of what is stored and miss every other.
#[dialog_common::test]
async fn it_refuses_a_set_whose_members_are_not_constants() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(r#"(assert (xyz.s/v of: s:1 is: #{5 1}))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (xyz.s/v of: ?e is: #{1 5}))").await?,
        vec!["(xyz.s s:1 v: [1 5])"]
    );
    for text in [
        "(select (xyz.s/v of: ?e is: #{?a 5}))",
        "(select (xyz.s/v of: ?e is: #{5 ?a}))",
        "(rule (assert (xyz.s/w of: ?e is: ?a)) (xyz.s/v of: ?e is: #{?a 5}))",
        "(rule (assert (xyz.s/w of: ?e is: #{?a 5})) (xyz.s/v of: ?e is: [?a 5]))",
    ] {
        assert!(
            matches!(refused(&mut notebook, text).await, Error::Unsupported(why) if why.contains("not a constant")),
            "{text}"
        );
    }
    // Nothing was written by the refusals.
    assert_eq!(
        report(&mut notebook, "(select (xyz.s/w of: ?e is: ?w))").await?,
        Vec::<String>::new()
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
        let mut analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = dialog_notation::check(&mut analyzer, &format!("{definitions}\n{select}"));
        let subscription = checked
            .steps()
            .iter()
            .find_map(|step| match step {
                dialog_notation::Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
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
/// relation's field name.
fn values(rows: &[String]) -> Vec<String> {
    let mut values: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            let (_, value) = row.split_once(": ")?;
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
        Some(r#"(assert (todo/tag todo:2 tag: "call"))"#),
        Some(r#"(retract (todo/tag todo:1 tag: "home"))"#),
        Some(r#"(assert (todo todo:3 title: "Water plants"))"#),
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
        r#"(assert (todo/tag todo:2 tag: "call"))"#,
        r#"(retract (todo/tag todo:1 tag: "home"))"#,
        r#"(retract (todo/tag todo:2 tag: "call"))"#,
        r#"(assert (todo todo:3 title: "Water plants"))"#,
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
    assert_eq!(watched.values(), [r#"{:title "Call mum" :tags #{}}"#]);
    assert!(
        report(&mut notebook, asked)
            .await?
            .contains(&r#"(concept.todo todo:2 card: {:title "Call mum" :tags #{}})"#.to_string())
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
            "(concept (?t :todo/counted {:title ?title :tags (count ?g)})
               (?t :todo/title ?title)
               (?t :todo/tag* ?g))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/counted ?card))").await?,
        vec![
            r#"(concept.todo todo:1 counted: {:title "Buy milk" :tags 2})"#,
            r#"(concept.todo todo:2 counted: {:title "Call mum" :tags 0})"#,
        ]
    );
    let summed = refused(
        &mut notebook,
        "(concept (?t :todo/summed {:n (sum ?g)})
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

/// A notebook, its title and its blocks, each block's source. "Untitled"
/// has no block, and block `c` has no source. The claims read the
/// attributes the concepts write.
const NOTEBOOK: &str = r##"
    (concept (notebook/named ?n title: ?title)
      (xyz.example.notebook/title of: ?n is: ?title as: :text cardinality: :one))
    (concept (notebook/blocks ?n key: ?k block: ?b)
      (xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :many by: :position))
    (concept (notebook/block ?b source: ?s)
      (xyz.example.notebook.block/source of: ?b is: ?s as: :text cardinality: :one))
    (claim (:notebook/title text) :xyz.example.notebook/title)
    (claim (:notebook/blocks* {position entity}) :xyz.example.notebook)
    (claim (:notebook/source text) :xyz.example.notebook.block/source)

    (assert (notebook/named notebook:1 title: "Field notes"))
    (assert (notebook/blocks notebook:1 key: "N1" block: block:a))
    (assert (notebook/blocks notebook:1 key: "N2" block: block:b))
    (assert (notebook/blocks notebook:1 key: "N3" block: block:c))
    (assert (notebook/block block:a source: "# Monday"))
    (assert (notebook/block block:b source: "Rained."))
    (assert (notebook/named notebook:2 title: "Untitled"))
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
    (claim (:item/title text) :xyz.item/title)
    (claim (:item/raw-tag* text) :xyz.item/tag)
    (claim (:item/label* text) :xyz.item/label)
    (claim (:item/source text) :xyz.item/source)
    (concept (?t :item/tag* ?g) (?t :item/raw-tag* ?g))
    (concept (?t :item/tag* ?g) (?t :item/label* ?g) (?t :item/source _))
    (concept (?t :item/card {:title ?title :tags (distinct ?g)})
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
            r#"(concept.item item:1 card: {:title "One" :tags #{"a" "b"}})"#,
            r#"(concept.item item:2 card: {:title "Two" :tags #{}})"#,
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
            r#"(claim (:list/name text) :xyz.list/name)
               (claim (:task/list entity) :xyz.task/list)
               (claim (:task/state keyword) :xyz.task/state)
               (concept (?l :list/open {:open (distinct ?t)})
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
            "(concept.list list:home open: {:open #{task:1 task:3}})",
            "(concept.list list:work open: {:open #{}})",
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
        "(concept (?t :todo/bag {:tags (distinct ?g)})
           (?t :todo/tag* ?g))",
    )
    .await;
    assert!(
        matches!(&error, Error::Shape(ShapeError::Unrooted(subject)) if subject == "t"),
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
            "(concept (?t :todo/loose {:title ?title :tags (distinct ?g)})
               (?t :todo/title ?title)
               (?u :todo/tag* ?g))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?t :todo/loose ?v))").await?,
        vec![
            r#"(concept.todo todo:1 loose: {:title "Buy milk" :tags #{"errand" "home"}})"#,
            r#"(concept.todo todo:2 loose: {:title "Call mum" :tags #{"errand" "home"}})"#,
        ]
    );
    Ok(())
}

/// `distinct` gathers in a concept's field and nowhere else: not in a
/// rule's premise, not in a concept's attribute, and the whole of a
/// field is never written.
#[dialog_common::test]
async fn it_refuses_collect_outside_a_concepts_field() -> Result<()> {
    let mut notebook = notebooks().await?;
    let in_rule = refused(
        &mut notebook,
        "(rule (xyz.tagged ?t tags: ?tags)
           (todo/tag ?t tag: (distinct ?tags)))",
    )
    .await;
    assert!(
        matches!(&in_rule, Error::Refused(why)
            if why.contains("stands in a rule") && why.contains("could feed itself")),
        "{in_rule:?}"
    );
    let in_concept = refused(
        &mut notebook,
        "(concept (todo/tags ?t tags: ?tags)
           (xyz.todo/tag of: ?t is: (distinct ?tags) as: :text cardinality: :many))",
    )
    .await;
    assert!(
        matches!(&in_concept, Error::Refused(why)
            if why.contains("stands in a concept") && why.contains("where nothing gathers it")),
        "{in_concept:?}"
    );
    let whole = refused(
        &mut notebook,
        "(assert (notebook/blocks notebook:1 block: (distinct ?blocks)))",
    )
    .await;
    assert!(
        matches!(&whole, Error::Refused(why)
            if why.contains("writes the whole of a field") && why.contains("one entry")),
        "{whole:?}"
    );
    let in_head = refused(
        &mut notebook,
        "(rule (assert (notebook/blocks ?n block: (distinct ?blocks)))
           (notebook/named ?n title: \"x\"))",
    )
    .await;
    assert!(
        matches!(&in_head, Error::Refused(why) if why.contains("writes the whole of a field")),
        "{in_head:?}"
    );
    // Nothing of a refused document is written.
    assert_eq!(
        report(
            &mut notebook,
            "(select (notebook/blocks notebook:1 key: ?k block: ?b))"
        )
        .await?
        .len(),
        3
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
        "(concept (?t :todo/loop {:x (distinct ?x)})
           (?t :todo/title _)
           (?t :todo/loop ?x))",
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
    let blocks = "(select (notebook/blocks notebook:1 key: ?k block: ?b))";
    assert_eq!(
        report(&mut notebook, blocks).await?,
        vec![
            "(xyz.example.notebook notebook:1 N1: block:a)",
            "(xyz.example.notebook notebook:1 N2: block:b)",
            "(xyz.example.notebook notebook:1 N3: block:c)",
        ]
    );
    assert!(
        report(
            &mut notebook,
            "(select (notebook/blocks notebook:2 key: ?k block: ?b))"
        )
        .await?
        .is_empty()
    );
    // The key as a constant reads one entry.
    assert_eq!(
        report(
            &mut notebook,
            r#"(select (notebook/blocks notebook:1 key: "N2" block: ?b))"#
        )
        .await?,
        vec!["(xyz.example.notebook notebook:1 N2: block:b)"]
    );
    notebook
        .submit(r#"(assert (notebook/blocks notebook:2 key: "N1" block: block:d))"#)
        .await?;
    assert_eq!(
        report(
            &mut notebook,
            "(select (notebook/blocks notebook:2 key: ?k block: ?b))"
        )
        .await?,
        vec!["(xyz.example.notebook notebook:2 N1: block:d)"]
    );
    notebook
        .submit(r#"(retract (notebook/blocks notebook:1 key: "N2" block: block:b))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, blocks).await?,
        vec![
            "(xyz.example.notebook notebook:1 N1: block:a)",
            "(xyz.example.notebook notebook:1 N3: block:c)",
        ]
    );
    Ok(())
}

/// A set, `#{1 2}`, is stored in a record as a list: its members in
/// the order of their values, each once. What is stored reads back as
/// that list.
#[dialog_common::test]
async fn it_stores_a_set_in_a_record_as_a_list() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(r#"(assert (xyz.thing thing:1 about: {:tags #{"home" "errand" "home"}}))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (xyz.thing ?x about: ?about))").await?,
        vec![r#"(xyz.thing thing:1 about: {:tags ["errand" "home"]})"#]
    );
    Ok(())
}

/// The empty set, `#{}`, is stored as the empty list, and a pattern
/// `#{}` finds it and nothing else.
#[dialog_common::test]
async fn it_stores_and_finds_the_empty_set() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(assert (xyz.thing thing:1 about: {:tags #{}}))
               (assert (xyz.s/v of: s:1 is: #{}))
               (assert (xyz.s/v of: s:2 is: #{1}))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (xyz.thing ?x about: ?about))").await?,
        vec![r#"(xyz.thing thing:1 about: {:tags []})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (xyz.s/v of: ?e is: #{}))").await?,
        vec!["(xyz.s s:1 v: [])"]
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
            r#"(claim (:memo/text text) :xyz.memo/text)
               (concept (memo:all :memo/texts {:all (distinct ?x)}) (?m :memo/text ?x))
               (concept (memo:all :memo/size {:texts (count ?x)}) (?m :memo/text ?x))
               (assert (memo:1 :memo/text "same"))
               (assert (memo:2 :memo/text "same"))
               (assert (memo:3 :memo/text "other"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?m :memo/texts ?all))").await?,
        vec![r#"(concept.memo memo:all texts: {:all #{"other" "same"}})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (?m :memo/size ?size))").await?,
        vec!["(concept.memo memo:all size: {:texts 2})"]
    );
    Ok(())
}

/// What a count is told when it is asked of what its premises do not
/// gather, the subject itself, `ShapeError::Unread`, and what a fold
/// that is not there yet is told: the folds there are today are named.
#[dialog_common::test]
async fn it_tells_a_count_what_it_counts() -> Result<()> {
    let base = r#"(claim (:item/title text) :xyz.item/title)
        (assert (item:1 :item/title "same"))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(base).await?;
    let counted = refused(
        &mut notebook,
        "(concept (?t :q/ents {:n (count ?t)}) (?t :item/title ?x))",
    )
    .await;
    assert!(
        matches!(&counted, Error::Shape(ShapeError::Unread(said)) if said == "(count ?t)"),
        "{counted:?}"
    );
    let summed = refused(
        &mut notebook,
        "(concept (item:all :q/sum {:n (sum ?all)}) (?t :item/title ?all))",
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
/// it, is refused saying so, wherever it stands.
#[dialog_common::test]
async fn it_refuses_collect_as_the_word_before_distinct() -> Result<()> {
    let mut notebook = todos().await?;
    // In a concept's field, `collect` is no fold a field takes.
    let in_field = refused(
        &mut notebook,
        "(concept (todo:all :todo/titles {:all (collect ?all)}) (?t :todo/title ?all))",
    )
    .await;
    assert!(
        matches!(&in_field, Error::Unfolded(said) if said == "(collect ?all)"),
        "{in_field:?}"
    );
    let text = "(select (todo ?t title: (collect ?all)))";
    let said = refused(&mut notebook, text).await;
    assert!(
        matches!(&said, Error::Refused(why) if why.contains("`collect` is written `distinct`")),
        "{text}: {said:?}"
    );
    notebook
        .submit("(concept (todo:all :todo/titles {:all (distinct ?all)}) (?t :todo/title ?all))")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (?i :todo/titles ?all))").await?,
        vec![r#"(concept.todo todo:all titles: {:all #{"Buy milk" "Call mum"}})"#]
    );
    Ok(())
}

/// A list's entries, and the claim of a page a view of them derives.
const ENTRIES: &str = r#"
    (claim (:list/entry* {:todo entity :title text}) :app.list/entry)
    (claim (:list/name text) :app.list/name)
    (claim (:list/page {:html any}) :app.list/page)
    (assert (l:1 :list/name "Errands"))
    (assert (l:1 :list/entry* {:todo t:1 :title "A"}))
    (assert (l:1 :list/entry* {:todo t:2 :title "B"}))"#;

/// Markup in a concept's value that repeats as the retired repeat did,
/// `[:ul (... [:li ?title])]`, bound by an equality or by `is`, is
/// refused at the check, `ShapeError::Malformed`, naming the spread that
/// draws a row an entry; a view whose rows are a spread is accepted and
/// draws a row an entry.
#[dialog_common::test]
async fn it_refuses_the_retired_repeat_in_a_concept_naming_a_spread() -> Result<()> {
    for markup in [
        "(?view = [:ul (... [:li ?title])])",
        "(is ?view [:ul (... [:li ?title])])",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(ENTRIES).await?;
        let concept = format!(
            "(concept (?l :list/card {{:view ?view}}) (?l :list/entry* {{:title ?title}}) {markup})"
        );
        let refused = refused(&mut notebook, &concept).await;
        assert!(
            matches!(&refused, Error::Shape(ShapeError::Malformed(said))
                if said == "(... [:li ?title])"),
            "{markup}: {refused:?}"
        );
        let (rows, diagnostics) = notebook
            .submit("(select (l:1 :list/card {:view ?v}))")
            .await
            .unwrap_or_default();
        assert!(rows.is_empty() && diagnostics.is_empty(), "nothing kept");
    }
    let mut notebook = Notebook::open().await?;
    notebook.submit(ENTRIES).await?;
    let (_, diagnostics) = notebook
        .submit(
            "(view (?l :list/page {:html [:ul ... #{[:li ?title]}]}) (?l :list/name _) \
             (?l :list/entry* {:title ?title}))",
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let page = report(&mut notebook, "(select (l:1 :list/page {:html ?h}))").await?;
    assert_eq!(
        page,
        [r#"(app.list l:1 page: {:html [:ul [:li "A"] [:li "B"]]})"#]
    );
    Ok(())
}

/// A read whose term folds, `(?t :todo/tag* (distinct ?g))`, is folded
/// by Dialog-DB with a rule laid over the select alone: one fold for the
/// tags, asked for every to-do or for one, and the to-do with no tag
/// answers `[]`.
#[dialog_common::test]
async fn it_asks_dialog_db_to_fold_a_collected_read() -> Result<()> {
    let mut notebook = todos().await?;
    for (select, answered) in [
        (
            "(select (?t :todo/title ?title) (?t :todo/tag* (distinct ?g)) (?g = [\"errand\" \"home\"]))",
            vec![r#"(xyz.todo todo:1 title: "Buy milk")"#],
        ),
        (
            "(select (todo:2 :todo/title ?title) (todo:2 :todo/tag* (distinct ?g)) (?g = []))",
            vec![r#"(xyz.todo todo:2 title: "Call mum")"#],
        ),
    ] {
        let query = notebook.select(select)?;
        assert_eq!(query.laid.len(), 1, "{select}: one fold");
        assert_eq!(report(&mut notebook, select).await?, answered, "{select}");
    }
    Ok(())
}
