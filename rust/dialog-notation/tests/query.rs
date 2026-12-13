//! Queries, the second layer, asked on a real branch.
//!
//! A query reads rows from concepts and rules, nests, and collects: the
//! whole of a field is `(distinct ?x)` on the term of a read, one row with
//! a map, `{}` for none. Asking is `(select …)`. Each test is a claim of
//! design/macros/design-queries.md, with the answers its tables give.

#![allow(deprecated)]

use anyhow::Result;
use dialog_corpus::Value;
use dialog_notation::Error;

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
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (todo/tag ?t tag: ?g)
      (xyz.todo/tag of: ?t is: ?g as: :text cardinality: :many))

    (assert (todo todo:1 title: "Buy milk"))
    (assert (todo/tag todo:1 tag: "errand"))
    (assert (todo/tag todo:1 tag: "home"))
    (assert (todo todo:2 title: "Call mum"))
"#;

/// The cards of the to-dos, each with the whole of its tags.
const CARD: &str = r#"
    (query (todo/card ?t is: ?card)
      (todo ?t title: ?title)
      (todo/tag ?t tag: (distinct ?tags))
      (is ?card {:title ?title :tags ?tags}))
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
            "(query (todo/tagged ?t is: ?pair)
               (todo ?t title: ?title)
               (todo/tag ?t tag: ?g)
               (is ?pair {:title ?title :tag ?g}))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo/tagged ?t is: ?pair))").await?,
        vec![
            r#"(todo/tagged todo:1 is: {:title "Buy milk" :tag "errand"})"#,
            r#"(todo/tagged todo:1 is: {:title "Buy milk" :tag "home"})"#,
        ]
    );
    Ok(())
}

/// The whole of a field: one row a to-do, its tags a set, and the empty
/// set, `#{}`, for a to-do with none. Collecting never keeps the row.
#[dialog_common::test]
async fn it_collects_the_whole_of_a_field_as_a_set() -> Result<()> {
    let mut notebook = todos().await?;
    notebook.submit(CARD).await?;
    assert_eq!(
        report(&mut notebook, "(select (todo/card ?t is: ?card))").await?,
        vec![
            r#"(todo/card todo:1 is: {:title "Buy milk" :tags #{"errand" "home"}})"#,
            r#"(todo/card todo:2 is: {:title "Call mum" :tags #{}})"#,
        ]
    );
    // A field passed bound is a parameter.
    assert_eq!(
        report(&mut notebook, "(select (todo/card todo:2 is: ?card))").await?,
        vec![r#"(todo/card todo:2 is: {:title "Call mum" :tags #{}})"#]
    );
    Ok(())
}

/// An answer prints as text that reads back as the same tree, and an
/// embedder can make a value of what it read: a set, a map, one nested
/// in a record, and none. A set says the same in any order of its
/// members, and says a member once.
///
/// The empty set is written `#{}` and the empty map `{}`: they read
/// back as two trees and make two values.
#[dialog_common::test]
async fn it_reads_back_a_set_or_a_map_it_answers() -> Result<()> {
    use dialog_notation::{Syntax, parse};
    let mut notebook = todos().await?;
    notebook.submit(CARD).await?;
    let mut answers = report(&mut notebook, "(select (todo/card ?t is: ?card))").await?;
    let mut notebooks = notebooks().await?;
    notebooks
        .submit(
            "(query (notebook/outline ?n is: ?outline)
               (notebook/named ?n title: ?title)
               (is ?outline {:title ?title
                             :blocks (distinct {?k ?b} (notebook/blocks ?n key: ?k block: ?b))}))",
        )
        .await?;
    answers.extend(
        report(
            &mut notebooks,
            "(select (notebook/outline ?n is: ?outline))",
        )
        .await?,
    );
    // a set nested in a record, the empty set, a map nested in a
    // record and the empty map
    assert!(
        answers
            .iter()
            .any(|answer| answer.contains(r#"#{"errand" "home"}"#))
    );
    assert!(
        answers
            .iter()
            .any(|answer| answer.contains(r#"{"N1" block:a"#))
    );
    assert_eq!(
        answers
            .iter()
            .filter(|answer| answer.contains("#{}"))
            .count(),
        1
    );
    assert_eq!(
        answers
            .iter()
            .filter(|answer| answer.replace("#{}", "").contains("{}"))
            .count(),
        1
    );
    for answer in answers.iter().map(String::as_str).chain([
        r#"#{"errand" "home"}"#,
        r#"#{#{1 2} {:a 1}}"#,
        r#"{"N1" block:a "N2" block:b}"#,
        "{}",
        "#{}",
        "{:tags #{} :blocks {}}",
    ]) {
        let read = parse(answer)?;
        assert_eq!(read.len(), 1, "{answer}");
        assert_eq!(read[0].to_string(), answer);
        let value = read[0]
            .value()
            .map_err(|error| anyhow::anyhow!("{answer}: {error}"))?;
        // A map is kept in the order of its keys and a set in the order
        // of its members, not as written: what is read back of the value
        // says the same, and makes the same value.
        assert_eq!(Syntax::try_from(&value)?.value()?, value, "{answer}");
    }
    // A set has no order and holds a member once.
    assert_eq!(
        parse(r#"#{"home" "errand"}"#)?[0].value()?,
        parse(r#"#{"errand" "home"}"#)?[0].value()?
    );
    assert!(matches!(
        parse(r#"#{"home" "home"}"#)?[0].value(),
        Err(Error::Refused(why)) if why.contains("twice")
    ));
    // The empty set and the empty map read back as two trees, and make
    // two values.
    assert_ne!(parse("#{}")?, parse("{}")?);
    assert_ne!(parse("#{}")?[0].value()?, parse("{}")?[0].value()?);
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

/// Two concepts of one name and other parameter names stand side by side, and a
/// use finds the one its parameter names fit, whichever is declared first: a
/// collection of entries under one, a plain field under the other. No
/// refusal names a variable the compiler made.
#[dialog_common::test]
async fn it_finds_the_concept_of_one_name_its_labels_fit_in_any_order() -> Result<()> {
    let entries = "(concept (notebook/blocks ?n key: ?k block: ?b)
       (xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :many by: :position))";
    let notes = "(concept (notebook/blocks ?n note: ?x)
       (xyz.example.notebook/note of: ?n is: ?x as: :text cardinality: :one))";
    let query = "(concept (notebook/named ?n title: ?title)
       (xyz.example.notebook/title of: ?n is: ?title as: :text cardinality: :one))
     (query (notebook/outline ?n is: ?outline)
       (notebook/named ?n title: ?title)
       (is ?outline {:title ?title
                     :blocks (distinct {?k ?b} (notebook/blocks ?n key: ?k block: ?b))}))";
    let mut answers = Vec::new();
    for (first, second) in [(entries, notes), (notes, entries)] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!(
                "{first}\n{second}\n{query}
                 (assert (notebook/blocks notebook:1 key: \"N1\" block: block:a))
                 (assert (notebook/blocks notebook:1 note: \"hello\"))
                 (assert (notebook/named notebook:1 title: \"Field notes\"))"
            ))
            .await
            .map_err(|error| anyhow::anyhow!("{first} first: {error:#}"))?;
        let answer = notebook
            .submit("(select (notebook/outline ?n is: ?outline))")
            .await;
        if let Err(error) = &answer {
            assert!(!error.to_string().contains("?["), "{error}");
        }
        answers.push(
            answer
                .map_err(|error| anyhow::anyhow!("{first} first: {error:#}"))?
                .0,
        );
    }
    assert_eq!(answers[0], answers[1]);
    // A use with `...` that fits two concepts is read through each, so
    // where one has the field as an entry and the other as a value it is
    // refused, naming both, and no variable the compiler made. Without
    // `...` it fits the one whose fields are those it says.
    let both = "(concept (notebook/blocks ?n block: ?x note: ?y)
               (xyz.example.notebook/block of: ?n is: ?x as: :text cardinality: :many)
               (xyz.example.notebook/note of: ?n is: ?y as: :text cardinality: :one))";
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!("{entries} {both} {query}"))
        .await?;
    let mut notebook = Notebook::open().await?;
    // A read with `...` fits every concept whose fields include its own,
    // and is read through each: the block of the keyed concept and of the
    // one with a note are one union. With the key a field of its own the
    // two agree on what `block:` is, so nothing is ambiguous.
    let loose = "(concept (notebook/named ?n title: ?title)
       (xyz.example.notebook/title of: ?n is: ?title as: :text cardinality: :one))
     (query (notebook/outline ?n is: ?outline)
       (notebook/named ?n title: ?title)
       (is ?outline {:title ?title
                     :blocks (distinct ?b (notebook/blocks ?n block: ?b ...))}))";
    notebook
        .submit(&format!(
            "{entries} {both} {loose}
             (assert (notebook/blocks notebook:1 key: \"N1\" block: block:a))
             (assert (notebook/named notebook:1 title: \"Field notes\"))"
        ))
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (notebook/outline ?n is: ?outline))").await?,
        vec![r#"(notebook/outline notebook:1 is: {:title "Field notes" :blocks #{block:a}})"#]
    );
    assert_eq!(
        answers[0],
        vec![r#"(notebook/outline notebook:1 is: {:title "Field notes" :blocks {"N1" block:a}})"#]
    );
    Ok(())
}

/// The folds a selection asks Dialog-DB for.
fn folds(text: &str) -> Result<usize> {
    let analysis = dialog_notation::Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&dialog_notation::parse(text)?);
    for tree in &analysis.analyzed {
        if let [dialog_notation::Step::Select(selection)] =
            dialog_notation::compile(tree)?.as_slice()
        {
            return Ok(selection.folds.len());
        }
    }
    Err(anyhow::anyhow!("no selection: {:?}", analysis.diagnostics))
}

/// A read that collects one variable, whose shared terms the conditions
/// every answer needs bind, is folded by Dialog-DB, with `distinct` and
/// `count-distinct`: the card's tags are one fold, asked for every card
/// or for one. A read that collects entries is folded too, each entry
/// the record of the row it was read from.
#[dialog_common::test]
fn it_asks_dialog_db_to_fold_a_collected_read() -> Result<()> {
    assert_eq!(
        folds(&format!("{TODOS}{CARD}(select (todo/card ?t is: ?card))"))?,
        1
    );
    assert_eq!(
        folds(&format!(
            "{TODOS}{CARD}(select (todo/card todo:2 is: ?card))"
        ))?,
        1
    );
    let outline = "(query (notebook/outline ?n is: ?outline)
           (notebook/named ?n title: ?title)
           (is ?outline {:title ?title
                         :blocks (distinct {?k ?b} (notebook/blocks ?n key: ?k block: ?b))}))
         (select (notebook/outline ?n is: ?outline))";
    assert_eq!(folds(&format!("{NOTEBOOK}{outline}"))?, 1);
    Ok(())
}

/// The selection a document compiles to.
fn selection(text: &str) -> Result<dialog_notation::Selection> {
    let analysis = dialog_notation::Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&dialog_notation::parse(text)?);
    for tree in &analysis.analyzed {
        if let [dialog_notation::Step::Select(selection)] =
            dialog_notation::compile(tree)?.as_slice()
        {
            return Ok((**selection).clone());
        }
    }
    Err(anyhow::anyhow!("no selection: {:?}", analysis.diagnostics))
}

/// The card's tags, the fold of two concept queries whose rules are laid
/// on the branch's session overlay, kept by a standing fold: after a tag
/// added, a tag taken away and a to-do added, what it has reported is
/// what a select of the fold gives, and neither query was asked again
/// whole.
#[dialog_common::test]
async fn it_keeps_a_collected_read_folded_under_a_subscription() -> Result<()> {
    use dialog_query::query::Output as _;
    let mut notebook = todos().await?;
    let selection = selection(&format!("{TODOS}{CARD}(select (todo/card ?t is: ?card))"))?;
    let folded = &selection.folds[0];
    for rule in &folded.rules {
        notebook.branch.overlay().assert(rule.clone())?;
    }
    let mut standing = notebook.branch.subscribe_fold(folded.fold.clone());
    let mut answer = Vec::new();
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
        let delta = standing
            .poll(&notebook.operator)
            .await?
            .expect("each write moves a card");
        for row in &delta.retracted {
            let at = answer.iter().position(|held| held == row).expect("held");
            answer.swap_remove(at);
        }
        answer.extend(delta.asserted);
        let selected = notebook
            .branch
            .query()
            .select(folded.fold.clone())
            .perform(&notebook.operator)
            .try_vec()
            .await?;
        let rows = |rows: &[dialog_query::FoldConclusion]| {
            let mut rows: Vec<String> = rows
                .iter()
                .map(|row| format!("{:?}", folded.values(row)))
                .collect();
            rows.sort();
            rows
        };
        assert_eq!(rows(&answer), rows(&selected), "after {write:?}");
    }
    assert_eq!(answer.len(), 3);
    assert_eq!(standing.recomputes(), 2);
    Ok(())
}

/// What a tag added to one of `n` to-dos costs the card's standing fold
/// once it has been polled: how many times its inner subscriptions were
/// evaluated whole again, and how many tree nodes the poll read.
async fn tag_added(n: usize) -> Result<(usize, u64)> {
    let mut notebook = Notebook::open().await?;
    let mut seed = String::from(TODOS);
    for i in 0..n {
        seed.push_str(&format!(
            "\n(assert (todo todo:n{i} title: \"Task {i}\"))\
             \n(assert (todo/tag todo:n{i} tag: \"a{}\"))\
             \n(assert (todo/tag todo:n{i} tag: \"b{}\"))",
            i % 7,
            i % 5
        ));
    }
    let (_, diagnostics) = notebook.submit(&seed).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let selection = selection(&format!("{TODOS}{CARD}(select (todo/card ?t is: ?card))"))?;
    let folded = &selection.folds[0];
    for rule in &folded.rules {
        notebook.branch.overlay().assert(rule.clone())?;
    }
    let env = dialog_repository::helpers::Interposing::new(notebook.operator.clone());
    let mut standing = notebook.branch.subscribe_fold(folded.fold.clone());
    standing.poll(&env).await?;
    let recomputed = standing.recomputes();
    notebook
        .submit(&format!(
            r#"(assert (todo/tag todo:n{} tag: "new"))"#,
            n / 2
        ))
        .await?;
    let reads = env.reads();
    let delta = standing.poll(&env).await?.expect("the tag moves a card");
    assert_eq!((delta.asserted.len(), delta.retracted.len()), (1, 1));
    Ok((standing.recomputes() - recomputed, env.reads() - reads))
}

/// A tag added to one to-do is maintained for that to-do alone: the
/// fold's inner subscriptions are not evaluated whole again, and the
/// poll reads a few nodes, as many among 200 to-dos as among 20 (about
/// 20 each; reported under an entity made of the row's values, as they
/// were, the poll read 88 and 94, and its time grew with the to-dos). Each
/// inner query reports its rows under the entity they are about, the
/// to-do, so the subscription re-derives the one to-do whose fact moved.
#[dialog_common::test]
async fn it_maintains_a_folded_read_for_the_entity_that_changed() -> Result<()> {
    let (few, few_reads) = tag_added(20).await?;
    let (many, many_reads) = tag_added(200).await?;
    assert_eq!((few, many), (0, 0), "an inner subscription recomputed");
    assert!(
        few_reads <= 40 && many_reads <= 40,
        "node reads grew: {few_reads} at 20, {many_reads} at 200"
    );
    Ok(())
}

/// The card kept standing by the crate's driver, `Live::standing`: the
/// tags are a standing fold, which alone reads the tags' query, and each
/// poll after a write gives what a select gives then, with no query
/// evaluated whole again. The last tag removed is the empty set.
#[dialog_common::test]
async fn it_keeps_a_selection_standing_through_the_driver() -> Result<()> {
    let mut notebook = todos().await?;
    notebook.submit(CARD).await?;
    let selection = selection(&format!("{TODOS}{CARD}(select (todo/card ?t is: ?card))"))?;
    let live = dialog_notation::live::Live::new(notebook.branch.clone());
    let mut standing = live.standing(selection.clone())?;
    assert_eq!(standing.folds().len(), 1);
    assert_eq!(
        standing
            .feeds()
            .iter()
            .filter(|feed| feed.is_some())
            .count(),
        1,
        "the tags are read by the fold alone"
    );
    let answers = |answers: Vec<dialog_notation::Syntax>| -> Vec<String> {
        answers.iter().map(ToString::to_string).collect()
    };
    let first = standing
        .poll(&notebook.operator)
        .await?
        .expect("the first poll answers");
    assert_eq!(
        answers(first),
        report(&mut notebook, "(select (todo/card ?t is: ?card))").await?
    );
    assert_eq!(
        answers(live.select(&selection, &notebook.operator).await?),
        report(&mut notebook, "(select (todo/card ?t is: ?card))").await?
    );
    let evaluated = standing.recomputes();
    for change in [
        r#"(assert (todo/tag todo:2 tag: "call"))"#,
        r#"(retract (todo/tag todo:1 tag: "home"))"#,
        r#"(retract (todo/tag todo:2 tag: "call"))"#,
        r#"(assert (todo todo:3 title: "Water plants"))"#,
    ] {
        notebook.submit(change).await?;
        let now = standing
            .poll(&notebook.operator)
            .await?
            .expect("a card moved");
        assert_eq!(
            answers(now),
            report(&mut notebook, "(select (todo/card ?t is: ?card))").await?,
            "after {change}"
        );
    }
    assert_eq!(standing.recomputes(), evaluated);
    assert!(
        report(&mut notebook, "(select (todo/card todo:2 is: ?card))")
            .await?
            .contains(&r#"(todo/card todo:2 is: {:title "Call mum" :tags #{}})"#.to_string())
    );
    Ok(())
}

/// A fold is a function of what was collected: `count` of the tags is 2
/// and 0. A function other than `count` is refused.
#[dialog_common::test]
async fn it_counts_what_was_collected() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(
            "(query (todo/counted ?t is: ?card)
               (todo ?t title: ?title)
               (todo/tag ?t tag: (distinct ?tags))
               (is ?card {:title ?title :tags (count ?tags)}))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo/counted ?t is: ?card))").await?,
        vec![
            r#"(todo/counted todo:1 is: {:title "Buy milk" :tags 2})"#,
            r#"(todo/counted todo:2 is: {:title "Call mum" :tags 0})"#,
        ]
    );
    let summed = refused(
        &mut notebook,
        "(query (todo/summed ?t is: ?n)
           (todo ?t title: ?title)
           (todo/tag ?t tag: (distinct ?tags))
           (is ?n (sum ?tags)))",
    )
    .await;
    assert!(
        matches!(&summed, Error::Unsupported(why) if why.contains("`(count ?x)`")),
        "{summed:?}"
    );
    Ok(())
}

/// A notebook, its title and its blocks, each block's source. "Untitled"
/// has no block, and block `c` has no source.
const NOTEBOOK: &str = r##"
    (concept (notebook/named ?n title: ?title)
      (xyz.example.notebook/title of: ?n is: ?title as: :text cardinality: :one))
    (concept (notebook/blocks ?n key: ?k block: ?b)
      (xyz.example.notebook/?k of: ?n is: ?b as: :entity cardinality: :many by: :position))
    (concept (notebook/block ?b source: ?s)
      (xyz.example.notebook.block/source of: ?b is: ?s as: :text cardinality: :one))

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

/// The whole of a keyed collection is a map of key to value, and `{}`
/// for a notebook with no block.
#[dialog_common::test]
async fn it_collects_a_keyed_collection_as_a_map() -> Result<()> {
    let mut notebook = notebooks().await?;
    notebook
        .submit(
            "(query (notebook/outline ?n is: ?outline)
               (notebook/named ?n title: ?title)
               (is ?outline {:title ?title
                             :blocks (distinct {?k ?b} (notebook/blocks ?n key: ?k block: ?b))}))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (notebook/outline ?n is: ?outline))").await?,
        vec![
            r#"(notebook/outline notebook:1 is: {:title "Field notes" :blocks {"N1" block:a "N2" block:b "N3" block:c}})"#,
            r#"(notebook/outline notebook:2 is: {:title "Untitled" :blocks {}})"#,
        ]
    );
    Ok(())
}

/// The outline: a notebook's title and the whole of its blocks, a map.
const OUTLINE: &str = "(query (notebook/outline ?n is: ?outline)
       (notebook/named ?n title: ?title)
       (is ?blocks (distinct {?k ?b} (notebook/blocks ?n key: ?k block: ?b)))
       (is ?outline {:title ?title :blocks ?blocks :count (count ?blocks)}))";

/// The answers of a selection, its rows asked once and its folds kept
/// standing: each fold polled after its rules are laid, its rows those a
/// standing fold reports, so a map Dialog-DB folds is the same selected
/// and maintained.
async fn standing(
    notebook: &Notebook,
    selection: &dialog_notation::Selection,
) -> Result<Vec<String>> {
    use dialog_query::query::Output as _;
    let mut results = Vec::new();
    for query in &selection.queries {
        let mut layer = notebook.branch.query();
        if let Some(rule) = &query.rule {
            layer = layer.with(rule.clone());
        }
        let rows: Vec<dialog_query::ConceptConclusion> = layer
            .select(query.select.clone())
            .perform(&notebook.operator)
            .try_vec()
            .await?;
        results.push(
            rows.iter()
                .map(|row| query.values(row))
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    let mut folded = Vec::new();
    for fold in &selection.folds {
        for rule in &fold.rules {
            notebook.branch.overlay().assert(rule.clone())?;
        }
        let mut kept = notebook.branch.subscribe_fold(fold.fold.clone());
        let rows = match kept.poll(&notebook.operator).await? {
            Some(delta) => delta.asserted,
            None => Vec::new(),
        };
        folded.push(rows.iter().map(|row| fold.values(row)).collect());
    }
    Ok(selection
        .answer(&results, &folded)?
        .iter()
        .map(ToString::to_string)
        .collect())
}

/// A collected entry `{?k ?v}` is folded by Dialog-DB as the record of
/// the row it was read from, so its key stays beside its value: two
/// blocks of one source under two keys are two entries, and two blocks
/// under one key are one, the first in the order of their values, as
/// what is put together in memory keeps. It is counted by its keys.
#[dialog_common::test]
async fn it_folds_a_collected_entry_keeping_its_key_beside_its_value() -> Result<()> {
    let mut notebook = notebooks().await?;
    let (_, diagnostics) = notebook
        .submit(
            r#"(assert (notebook/named notebook:3 title: "Shared"))
               (assert (notebook/blocks notebook:3 key: "N1" block: block:a))
               (assert (notebook/blocks notebook:3 key: "N2" block: block:a))
               (assert (notebook/named notebook:4 title: "Keyed"))
               (assert (notebook/blocks notebook:4 key: "N1" block: block:b))
               (assert (notebook/blocks notebook:4 key: "N1" block: block:a))"#,
        )
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let asked = format!("{NOTEBOOK}{OUTLINE}(select (notebook/outline ?n is: ?outline))");
    let selection = selection(&asked)?;
    assert_eq!(selection.folds.len(), 1);
    let expected = vec![
        r#"(notebook/outline notebook:1 is: {:title "Field notes" :blocks {"N1" block:a "N2" block:b "N3" block:c} :count 3})"#,
        r#"(notebook/outline notebook:2 is: {:title "Untitled" :blocks {} :count 0})"#,
        r#"(notebook/outline notebook:3 is: {:title "Shared" :blocks {"N1" block:a "N2" block:a} :count 2})"#,
        r#"(notebook/outline notebook:4 is: {:title "Keyed" :blocks {"N1" block:a} :count 1})"#,
    ];
    assert_eq!(standing(&notebook, &selection).await?, expected);
    notebook.submit(OUTLINE).await?;
    assert_eq!(
        report(&mut notebook, "(select (notebook/outline ?n is: ?outline))").await?,
        expected
    );
    Ok(())
}

/// Items whose tags are read through two definitions of `item/tag`, one
/// of the tag attribute and one of the parameter name attribute.
const LABELLED: &str = r#"
    (concept (item ?t title: ?title)
      (xyz.item/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (item/tag ?t tag: ?g)
      (xyz.item/tag of: ?t is: ?g as: :text cardinality: :many))
    (concept (item/tag ?t tag: ?g source: ?s)
      (xyz.item/label of: ?t is: ?g as: :text cardinality: :many)
      (xyz.item/source of: ?t is: ?s as: :text cardinality: :one))
    (query (item/card ?t is: ?card)
      (item ?t title: ?title)
      (item/tag ?t tag: (distinct ?tags) ...)
      (is ?card {:title ?title :tags ?tags}))"#;

/// A collected read through two definitions is one query: each
/// definition derives the one relation of the part, so Dialog-DB folds
/// the tags of both.
#[dialog_common::test]
async fn it_folds_a_collected_read_through_several_definitions() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (_, diagnostics) = notebook
        .submit(&format!(
            r#"{LABELLED}
               (assert (item item:1 title: "One"))
               (assert (item/tag item:1 tag: "a"))
               (assert (item/tag item:1 tag: "b" source: "s"))
               (assert (item item:2 title: "Two"))"#
        ))
        .await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let selection = selection(&format!("{LABELLED}(select (item/card ?t is: ?card))"))?;
    assert_eq!(
        selection.queries.len(),
        3,
        "the title, and the tags through each definition"
    );
    assert_eq!(selection.folds.len(), 1);
    let expected = vec![
        r#"(item/card item:1 is: {:title "One" :tags #{"a" "b"}})"#,
        r#"(item/card item:2 is: {:title "Two" :tags #{}})"#,
    ];
    assert_eq!(standing(&notebook, &selection).await?, expected);
    assert_eq!(
        report(&mut notebook, "(select (item/card ?t is: ?card))").await?,
        expected
    );
    Ok(())
}

/// A collected call is put together in memory: what a query answers may
/// itself be collected, and a query is not a relation Dialog-DB can
/// fold. The fallback answers it.
#[dialog_common::test]
fn it_puts_a_collected_call_together_in_memory() -> Result<()> {
    let chips = "(query (todo/chip ?t tag: ?g is: ?chip)
           (todo/tag ?t tag: ?g)
           (is ?chip {:tag ?g}))
         (query (todo/chips ?t is: ?card)
           (todo ?t title: ?title)
           (todo/chip ?t is: (distinct ?chips))
           (is ?card {:title ?title :chips ?chips}))
         (select (todo/chips ?t is: ?card))";
    assert_eq!(folds(&format!("{TODOS}{chips}"))?, 0);
    Ok(())
}

/// A collected read that shares a term with the rest beside its entity,
/// and has more than one column beside the entity, is put together in
/// memory: its rows are reported as a record under the entity, and a
/// field of one row could be read beside a field of another, so a fold
/// could not group by the term the read shares. The fallback answers.
#[dialog_common::test]
async fn it_puts_a_read_grouped_beside_its_entity_together_in_memory() -> Result<()> {
    let noted = r#"
        (concept (todo/note ?t day: ?d text: ?x)
          (xyz.todo.note/day of: ?t is: ?d as: :text cardinality: :many)
          (xyz.todo.note/text of: ?t is: ?x as: :text cardinality: :many))
        (query (todo/day ?t is: ?card)
          (todo ?t title: ?title)
          (todo/note ?t day: ?d ...)
          (todo/note ?t day: ?d text: (distinct ?texts))
          (is ?card {:title ?title :day ?d :texts ?texts}))"#;
    assert_eq!(
        folds(&format!("{TODOS}{noted}(select (todo/day ?t is: ?card))"))?,
        0
    );
    let mut notebook = todos().await?;
    notebook.submit(noted).await?;
    notebook
        .submit(r#"(assert (todo/note todo:1 day: "mon" text: "early"))"#)
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo/day ?t is: ?card))").await?,
        vec![r#"(todo/day todo:1 is: {:title "Buy milk" :day "mon" :texts #{"early"}})"#]
    );
    Ok(())
}

/// A query whose answer is an entry, collected by another, gives a map
/// again: each block's source by its position. A block with no source is
/// no answer of the item, so it is absent from the map.
#[dialog_common::test]
async fn it_collects_a_query_whose_answer_is_an_entry_as_a_map() -> Result<()> {
    let mut notebook = notebooks().await?;
    notebook
        .submit(
            "(query (notebook/source ?n is: {?k ?s})
               (notebook/blocks ?n key: ?k block: ?b)
               (notebook/block ?b source: ?s))
             (query (notebook/outline ?n is: ?outline)
               (notebook/named ?n title: ?title)
               (notebook/source ?n is: (distinct ?sources))
               (is ?outline {:title ?title :blocks ?sources}))",
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (notebook/source ?n is: ?entry))").await?,
        vec![
            r##"(notebook/source notebook:1 is: {"N1" "# Monday"})"##,
            r#"(notebook/source notebook:1 is: {"N2" "Rained."})"#,
        ]
    );
    assert_eq!(
        report(&mut notebook, "(select (notebook/outline ?n is: ?outline))").await?,
        vec![
            r##"(notebook/outline notebook:1 is: {:title "Field notes" :blocks {"N1" "# Monday" "N2" "Rained."}})"##,
            r#"(notebook/outline notebook:2 is: {:title "Untitled" :blocks {}})"#,
        ]
    );
    Ok(())
}

/// `distinct` in the entity position: the to-dos of a list that are open,
/// a set of entities, and `#{}` for a list with none.
#[dialog_common::test]
async fn it_collects_in_the_entity_position() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (list ?l name: ?name)
                 (xyz.list/name of: ?l is: ?name as: :text cardinality: :one))
               (concept (task ?t list: ?l state: ?s)
                 (xyz.task/list of: ?t is: ?l as: :entity cardinality: :one)
                 (xyz.task/state of: ?t is: ?s as: [:open :done] cardinality: :one))
               (query (list/open ?l is: ?open)
                 (list ?l name: ?name)
                 (task (distinct ?open) list: ?l state: :open))

               (assert (list list:home name: "Home"))
               (assert (list list:work name: "Work"))
               (assert (task task:1 list: list:home state: :open))
               (assert (task task:2 list: list:home state: :done))
               (assert (task task:3 list: list:home state: :open))
               (assert (task task:4 list: list:work state: :done))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (list/open ?l is: ?open))").await?,
        vec![
            "(list/open list:home is: #{task:1 task:3})",
            "(list/open list:work is: #{})",
        ]
    );
    Ok(())
}

/// A query of no entity that only collects is an index: it answers once,
/// with what there is, and once with `#{}` when there is nothing. It may
/// collect the answers of another query too.
#[dialog_common::test]
async fn it_answers_an_index_once_whatever_there_is() -> Result<()> {
    let index = r#"
        (query (todo/titles is: ?titles)
          (todo _ title: (distinct ?titles)))
        (query (todo/deck is: ?deck)
          (todo/card _ is: (distinct ?deck)))
        (query (todo/size is: ?size)
          (todo/card _ is: (distinct ?deck))
          (is ?size {:cards (count ?deck)}))
    "#;
    let mut notebook = todos().await?;
    notebook.submit(&format!("{CARD} {index}")).await?;
    assert_eq!(
        report(&mut notebook, "(select (todo/titles is: ?titles))").await?,
        vec![r#"(todo/titles is: #{"Buy milk" "Call mum"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (todo/deck is: ?deck))").await?,
        vec![
            r#"(todo/deck is: #{{:title "Buy milk" :tags #{"errand" "home"}} {:title "Call mum" :tags #{}}})"#
        ]
    );

    let mut empty = Notebook::open().await?;
    let declared: String = TODOS
        .lines()
        .filter(|line| !line.trim_start().starts_with("(assert"))
        .collect::<Vec<_>>()
        .join("\n");
    empty.submit(&format!("{declared} {CARD} {index}")).await?;
    assert_eq!(
        report(&mut empty, "(select (todo/titles is: ?titles))").await?,
        vec!["(todo/titles is: #{})"]
    );
    assert_eq!(
        report(&mut empty, "(select (todo/deck is: ?deck))").await?,
        vec!["(todo/deck is: #{})"]
    );
    // The empty set counts none.
    assert_eq!(
        report(&mut empty, "(select (todo/size is: ?size))").await?,
        vec!["(todo/size is: {:cards 0})"]
    );
    Ok(())
}

/// A query of an entity whose body only collects answers of the entity
/// an ask gives, and only then: asked of no entity, nothing says which
/// entities it answers for, and it is refused. The entity is a parameter
/// like any head term (2026-12-01, a head term the ask supplies is
/// bound).
#[dialog_common::test]
async fn it_refuses_a_query_of_an_entity_that_only_collects() -> Result<()> {
    let mut notebook = todos().await?;
    notebook
        .submit(
            "(query (todo/bag ?t is: ?tags)
               (todo/tag ?t tag: (distinct ?tags)))",
        )
        .await?;
    let error = refused(&mut notebook, "(select (todo/bag ?t is: ?tags))").await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("only collects")),
        "{error:?}"
    );
    assert_eq!(
        report(&mut notebook, "(select (todo/bag todo:1 is: ?tags))")
            .await?
            .len(),
        1
    );
    Ok(())
}

/// In a read that collects every other term is bound by a condition that
/// does not collect, a constant, or `_`.
#[dialog_common::test]
async fn it_refuses_an_unbound_term_in_a_collecting_read() -> Result<()> {
    let mut notebook = todos().await?;
    let error = refused(
        &mut notebook,
        "(query (todo/loose ?t is: ?tags)
           (todo ?t title: ?title)
           (todo/tag ?u tag: (distinct ?tags)))",
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("collects") && why.contains("?u")),
        "{error:?}"
    );
    Ok(())
}

/// `distinct` stands in a query and nowhere else: not in a rule, not in a
/// concept, and the whole of a field is never written.
#[dialog_common::test]
async fn it_refuses_collect_outside_a_query() -> Result<()> {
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
            if why.contains("stands in a concept") && why.contains("no fact")),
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

/// A rule and a concept give rows, and never read a query.
#[dialog_common::test]
async fn it_refuses_a_rule_or_a_concept_that_applies_a_query() -> Result<()> {
    let mut notebook = todos().await?;
    notebook.submit(CARD).await?;
    let in_rule = refused(
        &mut notebook,
        "(rule (xyz.seen ?t card: ?card)
           (todo/card ?t is: ?card))",
    )
    .await;
    assert!(
        matches!(&in_rule, Error::Refused(why)
            if why.contains("applies the query todo/card") && why.contains("never by a rule")),
        "{in_rule:?}"
    );
    let in_concept = refused(
        &mut notebook,
        "(concept (todo/carded ?t card: ?card)
           (todo/card ?t is: ?card))",
    )
    .await;
    assert!(
        matches!(&in_concept, Error::Refused(why) if why.contains("applies the query todo/card")),
        "{in_concept:?}"
    );
    Ok(())
}

/// A query that calls itself, directly, is refused.
#[dialog_common::test]
async fn it_refuses_a_query_that_calls_itself() -> Result<()> {
    let mut notebook = todos().await?;
    let error = refused(
        &mut notebook,
        "(query (todo/loop ?t is: ?x)
           (todo ?t title: ?title)
           (todo/loop ?t is: (distinct ?x)))",
    )
    .await;
    assert!(
        matches!(&error, Error::Refused(why) if why.contains("calls itself")),
        "{error:?}"
    );
    Ok(())
}

/// Asking is `(select …)`. `(query …)` written the old way, as a
/// question, is refused with what to write.
#[dialog_common::test]
async fn it_refuses_a_query_written_as_a_question() -> Result<()> {
    let mut notebook = todos().await?;
    for asked in [
        "(query (todo ?t title: ?title))",
        "(query (todo ?t title: ?title) (todo/tag ?t tag: ?g))",
        "(query (xyz.todo/title of: ?t is: ?title))",
    ] {
        let error = refused(&mut notebook, asked).await;
        assert!(
            matches!(&error, Error::Refused(why) if why.contains("asking is written `(select …)`")),
            "{asked}: {error:?}"
        );
    }
    assert_eq!(
        report(&mut notebook, "(select (todo ?t title: ?title))").await?,
        vec![
            r#"(xyz.todo todo:1 title: "Buy milk")"#,
            r#"(xyz.todo todo:2 title: "Call mum")"#,
        ]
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

/// The rows of each query and of each fold of a selection, asked once.
async fn given(
    notebook: &Notebook,
    selection: &dialog_notation::Selection,
) -> Result<(Vec<Vec<Row>>, Vec<Vec<Row>>)> {
    use dialog_query::query::Output as _;
    let mut results = Vec::new();
    for query in &selection.queries {
        let mut layer = notebook.branch.query();
        if let Some(rule) = &query.rule {
            layer = layer.with(rule.clone());
        }
        let rows: Vec<dialog_query::ConceptConclusion> = layer
            .select(query.select.clone())
            .perform(&notebook.operator)
            .try_vec()
            .await?;
        results.push(
            rows.iter()
                .map(|row| query.values(row))
                .collect::<Result<Vec<_>, _>>()?,
        );
    }
    let mut folded = Vec::new();
    for fold in &selection.folds {
        let mut layer = notebook.branch.query();
        for rule in &fold.rules {
            layer = layer.with(rule.clone());
        }
        let rows = layer
            .select(fold.fold.clone())
            .perform(&notebook.operator)
            .try_vec()
            .await?;
        folded.push(rows.iter().map(|row| fold.values(row)).collect());
    }
    Ok((results, folded))
}

type Row = std::collections::BTreeMap<String, Value>;

/// Every value of `rows` that is a composite of `kind`, replaced by
/// `with`; whether one was.
fn replaced(rows: &mut [Vec<Row>], kind: fn(&Value) -> bool, with: &Value) -> bool {
    let mut any = false;
    for row in rows.iter_mut().flatten() {
        for value in row.values_mut() {
            if kind(value) {
                *value = with.clone();
                any = true;
            }
        }
    }
    any
}

fn list(value: &Value) -> bool {
    matches!(value, Value::Composite(composite) if composite.is_list())
}

fn record(value: &Value) -> bool {
    matches!(value, Value::Composite(composite) if composite.is_map())
}

/// Rows a selection cannot read, a record that is no record, the whole
/// of a fold that is no list, a member of an entry fold that is no
/// record, are refused, where they were read as nothing or as fewer.
#[dialog_common::test]
async fn it_refuses_the_rows_it_cannot_read() -> Result<()> {
    let text = Value::String("not what was folded".into());
    let strings = dialog_notation::parse(r#"["N1" "N2"]"#)?[0].value()?;

    let notebook = notebooks().await?;
    let outline = selection(&format!(
        "{NOTEBOOK}{OUTLINE}(select (notebook/outline ?n is: ?outline))"
    ))?;
    let (results, folded) = given(&notebook, &outline).await?;
    assert!(outline.answer(&results, &folded).is_ok());
    let mut whole = folded.clone();
    assert!(replaced(&mut whole, list, &text));
    assert!(
        matches!(outline.answer(&results, &whole), Err(Error::Refused(_))),
        "the whole of a fold that is no list"
    );
    let mut members = folded.clone();
    assert!(replaced(&mut members, list, &strings));
    assert!(
        matches!(outline.answer(&results, &members), Err(Error::Refused(_))),
        "an entry that is no record"
    );

    let notebook = todos().await?;
    let pairs = selection(&format!(
        "{TODOS}(query (todo/pair ?t is: ?pair)
           (todo ?t title: ?title)
           (todo/tag ?t tag: ?g)
           (is ?pair {{:title ?title :tag ?g}}))
         (select (todo/pair ?t is: ?pair))"
    ))?;
    let (results, folded) = given(&notebook, &pairs).await?;
    assert!(!pairs.answer(&results, &folded)?.is_empty());
    let mut rows = results.clone();
    assert!(
        replaced(&mut rows, record, &text),
        "a row reported as one record"
    );
    assert!(
        matches!(pairs.answer(&rows, &folded), Err(Error::Refused(_))),
        "a row that is no record"
    );
    Ok(())
}

/// A value a query's rows hold is read with `value`: a row reported as
/// one record by its names, and the whole of a fold by its members, as an
/// embedder reads one.
#[dialog_common::test]
async fn it_reads_a_record_and_a_list_through_value() -> Result<()> {
    let notebook = todos().await?;
    let pairs = selection(&format!(
        "{TODOS}(query (todo/pair ?t is: ?pair)
           (todo ?t title: ?title)
           (todo/tag ?t tag: ?g)
           (is ?pair {{:title ?title :tag ?g}}))
         (select (todo/pair ?t is: ?pair))"
    ))?;
    let (results, _) = given(&notebook, &pairs).await?;
    let records: Vec<_> = results
        .iter()
        .flatten()
        .flat_map(|row| row.values())
        .filter_map(|value| dialog_notation::value::record(value).transpose())
        .collect::<Result<_, _>>()?;
    assert!(!records.is_empty(), "a row of two columns is one record");
    for record in &records {
        assert!(
            record.iter().count() >= 2,
            "{:?}",
            record.iter().collect::<Vec<_>>()
        );
    }

    let notebook = notebooks().await?;
    let outline = selection(&format!(
        "{NOTEBOOK}{OUTLINE}(select (notebook/outline ?n is: ?outline))"
    ))?;
    let (_, folded) = given(&notebook, &outline).await?;
    let lists: Vec<Vec<Value>> = folded
        .iter()
        .flatten()
        .flat_map(|row| row.values())
        .filter_map(|value| dialog_notation::value::list(value).transpose())
        .collect::<Result<_, _>>()?;
    assert!(
        lists.iter().any(|members| members.len() == 3),
        "the three blocks of notebook:1: {lists:?}"
    );
    assert!(dialog_notation::value::list(&Value::String("x".into()))?.is_none());
    assert!(dialog_notation::value::record(&Value::String("x".into()))?.is_none());
    Ok(())
}

/// A call that takes a query's answer apart by a record's keys matches
/// it whatever order the keys are written in, the call's or the
/// query's: a record says the same in any order.
#[dialog_common::test]
async fn it_takes_an_answer_apart_by_its_keys_in_any_order() -> Result<()> {
    let mut notebook = todos().await?;
    let mut answers = Vec::new();
    for written in ["{:title ?x :tags ?g}", "{:tags ?g :title ?x}"] {
        let asked = format!(
            "{TODOS}{CARD}
             (query (todo/titled ?t is: ?title)
               (todo/card ?t is: {written})
               (is ?title ?x))
             (select (todo/titled ?t is: ?title))"
        );
        let found = report(&mut notebook, &asked).await?;
        answers.push(found);
    }
    assert!(!answers[0].is_empty(), "{answers:?}");
    assert_eq!(answers[0], answers[1]);
    Ok(())
}

/// A pin, not a decision (gaps row 53): what `(distinct ?x)` gathers is a
/// set, so two entities whose field holds the same value are collected
/// once, and a count over the collection counts the value once.
#[dialog_common::test]
async fn it_pins_that_a_collection_is_a_set() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            r#"(concept (memo ?m text: ?x)
                 (xyz.memo/text of: ?m is: ?x as: :text cardinality: :one))
               (query (memo/texts is: ?all) (memo _ text: (distinct ?all)))
               (query (memo/size is: ?size)
                 (memo _ text: (distinct ?all))
                 (is ?size {:texts (count ?all)}))
               (assert (memo memo:1 text: "same"))
               (assert (memo memo:2 text: "same"))
               (assert (memo memo:3 text: "other"))"#,
        )
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (memo/texts is: ?all))").await?,
        vec![r#"(memo/texts is: #{"other" "same"})"#]
    );
    assert_eq!(
        report(&mut notebook, "(select (memo/size is: ?size))").await?,
        vec!["(memo/size is: {:texts 2})"]
    );
    Ok(())
}

/// What a count is told when it is asked of what was not collected, and
/// what a fold that is not there yet is told: count counts what was
/// collected, a set merges equal values, and entities are counted by
/// collecting something that holds each; the folds there are today are
/// named.
#[dialog_common::test]
async fn it_tells_a_count_what_it_counts() -> Result<()> {
    let base = r#"(concept (item ?t title: ?x)
          (xyz.item/title of: ?t is: ?x as: :text cardinality: :one))
        (assert (item item:1 title: "same"))"#;
    let mut notebook = Notebook::open().await?;
    notebook.submit(base).await?;
    notebook
        .submit("(query (q/ents ?t is: ?s) (item ?t title: ?x) (is ?s {:n (count ?t)}))")
        .await?;
    let counted = notebook
        .submit("(select (q/ents ?t is: ?s))")
        .await
        .map_err(|error| format!("{error:#}"));
    assert!(
        matches!(&counted, Err(said) if said.contains("count counts what was gathered")
            && said.contains("a set")
            && said.contains("(distinct ?cards)")),
        "{counted:?}"
    );
    let summed = refused(
        &mut notebook,
        "(query (q/sum is: ?s) (item _ title: (distinct ?all)) (is ?s {:n (sum ?all)}))",
    )
    .await;
    assert!(
        matches!(&summed, Error::Unsupported(said) if said.contains("`(count ?x)`")
            && said.contains("`count-distinct`")
            && said.contains("`avg`")),
        "{summed:?}"
    );
    Ok(())
}

/// What a read gathers is marked `(distinct ?x)`, Datomic's word for the
/// set of a variable's distinct values; `(collect ?x)`, the word before
/// it, is refused saying so, wherever it stands.
#[dialog_common::test]
async fn it_refuses_collect_as_the_word_before_distinct() -> Result<()> {
    let mut notebook = todos().await?;
    for text in [
        "(query (todo/titles is: ?all) (todo _ title: (collect ?all)))",
        "(select (todo ?t title: (collect ?all)))",
    ] {
        let said = refused(&mut notebook, text).await;
        assert!(
            matches!(&said, Error::Refused(why) if why.contains("`collect` is written `distinct`")),
            "{text}: {said:?}"
        );
    }
    notebook
        .submit("(query (todo/titles is: ?all) (todo _ title: (distinct ?all)))")
        .await?;
    assert_eq!(
        report(&mut notebook, "(select (todo/titles is: ?all))").await?,
        vec![r#"(todo/titles is: #{"Buy milk" "Call mum"})"#]
    );
    Ok(())
}

/// A comparison of what a query reads from another query is decided as
/// Dialog-DB decides it: for each pair of values, of every kind a
/// comparison meets, and each comparison, the query that reads the pair
/// with its own reads, whose comparison is a constraint of the rule
/// Dialog-DB runs, and the query that reads the pair from another query,
/// whose comparison is checked of each row that query's answer joins,
/// keep the same pairs. So does each against a literal, which adapts to
/// a number of another type where it can. A NaN is not among the pairs:
/// Dialog-DB stores none (`NaN is not a value`), so no row holds one;
/// `dialog-query`'s `it_holds_of_no_pair_with_a_nan` covers it.
#[dialog_common::test]
async fn it_compares_what_a_query_reads_from_another_as_dialog_db_does() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let entity = |name: &str| name.parse::<dialog_query::Entity>();
    let pairs = vec![
        (Value::UnsignedInt(1), Value::UnsignedInt(2)),
        (Value::UnsignedInt(1), Value::Float(1.0)),
        (Value::UnsignedInt(1), Value::Float(1.5)),
        (Value::SignedInt(-1), Value::UnsignedInt(0)),
        (Value::Float(2.5), Value::SignedInt(2)),
        (Value::UnsignedInt(1), Value::String("1".into())),
        (Value::String("a".into()), Value::String("b".into())),
        (Value::String("b".into()), Value::String("b".into())),
        (Value::String("aa".into()), Value::String("z".into())),
        (
            Value::Entity(entity("item:a")?),
            Value::Entity(entity("item:b")?),
        ),
        (
            Value::Entity(entity("item:a")?),
            Value::String("item:a".into()),
        ),
        (
            Value::Symbol("xyz.a/b".parse()?),
            Value::Symbol("xyz.a/c".parse()?),
        ),
        (
            Value::Symbol("xyz.a/b".parse()?),
            Value::String("xyz.a/b".into()),
        ),
        (Value::Boolean(false), Value::Boolean(true)),
    ];
    // Bytes, which Dialog-DB orders by their encoding, a short run
    // before a longer one it begins.
    let blobs = [
        (Value::Bytes(vec![1]), Value::Bytes(vec![1, 0])),
        (Value::Bytes(vec![2]), Value::Bytes(vec![1, 9])),
    ];
    notebook
        .submit(
            "(claim (:pair/a any) {:the :xyz.pair/a :cardinality :one})
             (claim (:pair/b any) {:the :xyz.pair/b :cardinality :one})
             (claim (:blob/a any) {:the :xyz.blob/a :cardinality :one})
             (claim (:blob/b any) {:the :xyz.blob/b :cardinality :one})
             (query (?p :pair/both {:a ?a :b ?b}) (?p :pair/a ?a) (?p :pair/b ?b))
             (query (?p :blob/both {:a ?a :b ?b}) (?p :blob/a ?a) (?p :blob/b ?b))",
        )
        .await?;
    let statement =
        |of: String, the: &str, is: &Value| -> Result<dialog_query::AttributeStatement> {
            Ok(dialog_query::AttributeStatement {
                the: the.parse()?,
                of: entity(&of)?,
                is: is.clone(),
                cardinality: Some(dialog_query::Cardinality::One),
            })
        };
    let mut written = Vec::new();
    for (at, (a, b)) in pairs.iter().enumerate() {
        written.push(statement(format!("pair:{at}"), "xyz.pair/a", a)?);
        written.push(statement(format!("pair:{at}"), "xyz.pair/b", b)?);
    }
    for (at, (a, b)) in blobs.iter().enumerate() {
        written.push(statement(format!("blob:{at}"), "xyz.blob/a", a)?);
        written.push(statement(format!("blob:{at}"), "xyz.blob/b", b)?);
    }
    notebook
        .branch
        .transact(|transaction| {
            let written = written.clone();
            async move {
                Ok::<_, dialog_repository::CommitError>(
                    written
                        .into_iter()
                        .fold(transaction, |transaction, fact| transaction.assert(fact)),
                )
            }
        })
        .perform(&notebook.operator)
        .await?;
    // The pairs a query keeps, by the entity each is of.
    async fn kept(notebook: &mut Notebook, name: &str) -> Result<Vec<String>> {
        let mut kept: Vec<String> = report(notebook, &format!("(select (?p :{name} ?r))"))
            .await?
            .iter()
            .filter_map(|row| row.split_whitespace().nth(1).map(str::to_string))
            .collect();
        kept.sort();
        Ok(kept)
    }
    assert_eq!(kept(&mut notebook, "pair/both").await?.len(), pairs.len());
    let mut decided = 0;
    for (at, operator) in ["<", "<=", ">", ">=", "!="].into_iter().enumerate() {
        for (side, compared) in [("pair", "?b"), ("literal", "1")] {
            let (read, called) = (
                format!("pair/read-{side}-{at}"),
                format!("pair/called-{side}-{at}"),
            );
            notebook
                .submit(&format!(
                    "(query (?p :{read} {{:a ?a}})
                       (?p :pair/a ?a) (?p :pair/b ?b) (?a {operator} {compared}))
                     (query (?p :{called} {{:a ?a}})
                       (?p :pair/both {{:a ?a :b ?b}}) (?a {operator} {compared}))"
                ))
                .await?;
            let by_dialog_db = kept(&mut notebook, &read).await?;
            assert_eq!(
                kept(&mut notebook, &called).await?,
                by_dialog_db,
                "?a {operator} {compared}"
            );
            assert!(
                by_dialog_db.len() < pairs.len(),
                "?a {operator} {compared} leaves some pair out: {by_dialog_db:?}"
            );
            decided += by_dialog_db.len();
        }
    }
    assert!(decided > 0, "some comparison holds of some pair");
    // Bytes Dialog-DB compares; an answer holds them as the list of them,
    // which does not say it is bytes, so the check is refused rather
    // than decided otherwise.
    notebook
        .submit(
            "(query (?p :blob/read {:a ?a}) (?p :blob/a ?a) (?p :blob/b ?b) (?a < ?b))
             (query (?p :blob/called {:a ?a}) (?p :blob/both {:a ?a :b ?b}) (?a < ?b))",
        )
        .await?;
    assert_eq!(kept(&mut notebook, "blob/read").await?, vec!["blob:0"]);
    let asked = notebook.submitted("(select (?p :blob/called ?r))").await;
    assert!(
        asked.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<Error>(),
            Some(Error::Refused(message))
                if message.contains("compares ?a") && message.contains("which is no scalar")
        )),
        "{asked:?}"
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

/// Markup in a query's value that repeats as the retired repeat did,
/// `[:ul (... [:li ?title])]`, bound by an equality or by `is`, is
/// refused at the check, where it was accepted and its select refused
/// (or rewritten into a read the select then asked): a query's value
/// repeats nothing. The refusal names a view whose rows are a spread,
/// and that view is accepted and draws a row an entry.
#[dialog_common::test]
async fn it_refuses_the_retired_repeat_in_a_query_naming_a_view() -> Result<()> {
    for markup in [
        "(?view = [:ul (... [:li ?title])])",
        "(is ?view [:ul (... [:li ?title])])",
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(ENTRIES).await?;
        let query = format!(
            "(query (?l :list/card {{:view ?view}}) (?l :list/entry* {{:title ?title}}) {markup})"
        );
        let refused = refused(&mut notebook, &query).await;
        assert!(
            matches!(&refused, Error::Refused(said)
                if said.contains("the retired repeat")
                    && said.contains("(view (?l :list/page {:html [:ul ... #{[:li ?title]}]}) \
                        (?l :list/name _) (?l :list/entry* {:title ?title}))")),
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
