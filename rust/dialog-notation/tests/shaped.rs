//! A select of a rule whose value is structured: its answers are the
//! fold of its subscription's first frame
//! (`design/views/differential-subscriptions.md`, stage 2).

use anyhow::{Result, bail};
use dialog_notation::compiler::check;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Checked, Error, Step, answer, stage};
use dialog_repository::Stack;

#[path = "support/session.rs"]
mod session;
use session::{Notebook, beside_unstored};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Boards and their lists.
const BOARDS: &str = r#"
(claim :board/name :the app.board/name :as text)
(claim :list/board :the app.list/board :as entity)
(claim :list/name :the app.list/name :as text)
(claim :board/view :the app.board/view :as any)
(claim :board/busy :the app.board/busy :as boolean)
(assert (?b :board/view {:name ?bn :lists [... #{{:name ?ln}}]})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln))
"#;

/// Two boards, one with two lists, which stand in the order of their
/// entities: `l:1`, "To do", before `l:2`, "Done".
const DATA: &str = r#"
(assert (b:1 :board/name "Home"))
(assert (b:2 :board/name "Work"))
(assert (l:1 :list/board b:1 :list/name "To do"))
(assert (l:2 :list/board b:1 :list/name "Done"))
"#;

fn checked(analyzer: &mut Analyzer, text: &str) -> Result<Checked> {
    let checked = accepted(analyzer, text)?;
    analyzer.applied(&checked);
    Ok(checked)
}

/// `text` checked, with nothing of it refused, and not yet landed.
fn accepted(analyzer: &Analyzer, text: &str) -> Result<Checked> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked)
}

/// A stack with `BOARDS` and `DATA` on it, and the analyzer that read
/// them.
async fn boards<E: dialog_notation::apply::Writer>(env: &E, stack: &Stack) -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?;
    for text in [BOARDS, DATA] {
        let checked = accepted(&analyzer, text)?;
        let (transaction, _) = stage(stack.transaction(), &analyzer, &checked, env).await?;
        transaction.commit().publish().perform(env).await?;
        analyzer.applied(&checked);
    }
    Ok(analyzer)
}

/// What `text`, a select, answers, each row as the notation writes it.
async fn rows<E: dialog_notation::live::Reader>(
    analyzer: &mut Analyzer,
    stack: &Stack,
    text: &str,
    env: &E,
) -> Result<Vec<String>> {
    let checked = checked(analyzer, text)?;
    if !matches!(checked.steps(), [Step::Subscribed(_)]) {
        bail!("{text} is no subscription: {:?}", checked.steps().len());
    }
    let mut said = Vec::new();
    for form in answer(stack, &checked, env).await.forms {
        let rows = form.answered?;
        said.extend(rows.iter().map(ToString::to_string));
    }
    Ok(said)
}

#[dialog_common::test]
async fn it_answers_a_select_of_every_subject_by_folding_its_subscription() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut analyzer = boards(&env, &stack).await?;
    let said = rows(&mut analyzer, &stack, "(select (?b :board/view ?v))", &env).await?;
    assert_eq!(
        said,
        [
            r#"(b:1 :board/view {:name "Home" :lists [{:name "To do"} {:name "Done"}]})"#,
            r#"(b:2 :board/view {:name "Work" :lists []})"#,
        ]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_answers_a_select_of_a_pattern_with_the_values_it_matches() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut analyzer = boards(&env, &stack).await?;
    let said = rows(
        &mut analyzer,
        &stack,
        r#"(select (?b :board/view {:name "Work" :lists ?lists}))"#,
        &env,
    )
    .await?;
    assert_eq!(said, [r#"(b:2 :board/view {:name "Work" :lists []})"#]);
    let said = rows(
        &mut analyzer,
        &stack,
        "(select (b:1 :board/view {:name ?name}))",
        &env,
    )
    .await?;
    assert_eq!(said, [r#"(b:1 :board/view {:name "Home"})"#]);
    Ok(())
}

/// A rule that reads a shaped value for a filter is refused: nothing of a
/// shaped rule is stored for it to read, and it would read nothing.
#[dialog_common::test]
async fn it_refuses_a_rule_that_reads_a_shaped_value_for_a_filter() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, BOARDS)?;
    let refused = check(
        &analyzer,
        "(assert (?b :board/busy true) (?b :board/view {:lists ?l}) (unless (?l = [])))",
    );
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Unsupported(why)) if why.contains("kept as a shape")),
        "{refusal:?}"
    );
    assert!(
        refused.steps().is_empty(),
        "a refused rule installs nothing"
    );
    Ok(())
}

/// A concept whose head gathers is a shape too, which no premise joins on.
/// The refusal says what to write in its place, and that is accepted and
/// answers, whether what is gathered is the value of a premise, its
/// subject, a member of its record or a key of its entries (#1568).
#[dialog_common::test]
async fn it_says_what_to_write_for_a_premise_on_a_count() -> Result<()> {
    const HELD: &str =
        "(claim :k/on :the app.k/on :as boolean) (claim :k/m* :the app.k/m :as natural)
        (claim :k/held* :the app.k/held :as any) (claim :k/board :the app.k/board :as entity)
        (claim :k/r* :the app.k/r :as {:n natural :s text})
        (claim :k/e* :the app.k.e :as {text natural}) (claim :k/size :the app.k/size :as {:n any})
        (claim :k/one* :the app.k/one :as any) (claim :k/each* :the app.k/each :as any)
        (claim :k/two :the app.k/two :as {:n any})";
    const FACTS: &str = r#"(assert (x:1 :k/on true)) (assert (x:2 :k/on false))
        (assert (x:1 :k/m* 1)) (assert (x:1 :k/m* 5)) (assert (x:2 :k/m* 1))
        (assert (t:1 :k/board x:1)) (assert (t:2 :k/board x:1)) (assert (t:3 :k/board x:2))
        (assert (x:1 :k/r* {:n 1 :s "a"})) (assert (x:1 :k/r* {:n 5 :s "a"}))
        (assert (x:1 :k/e* {"a" 1})) (assert (x:1 :k/e* {"b" 1}))
        (assert (x:3 :k/on true))"#;
    for (reads, values) in [
        ("(?x :k/m* ?v)", ["1", "5"]),
        ("(?v :k/board ?x)", ["t:1", "t:2"]),
        ("(?x :k/r* {:n ?v :s _})", ["1", "5"]),
        ("(?x :k/e* {?v _})", ["\"a\"", "\"b\""]),
    ] {
        for word in ["count", "distinct"] {
            let gathers = format!("(assert (?x :k/size {{:n ({word} ?v)}}) (?x :k/on _) {reads})");
            for refused in [
                "(select (?x :k/on true) (?x :k/size {:n ?n}))",
                "(assert (?x :k/held* ?n) (?x :k/on true) (?x :k/size {:n ?n}))",
                "(assert (?x :k/one* ?n) (?x :k/on true) (?x :k/size {:n ?n}))",
            ] {
                let checked = check(&Analyzer::new()?, &format!("{HELD} {gathers} {refused}"));
                let refusal = checked.refusals().find_map(|said| said.refusal.clone());
                let each = "`(assert (?s :name/each* ?x) \u{2026})`";
                let instead = format!("`(?s :name/each* ({word} ?n))`");
                assert!(
                    matches!(&refusal, Some(Error::Unsupported(why))
                        if why.contains(each) && why.contains(&instead)),
                    "{refused}: {refusal:?}"
                );
            }
            let each = format!("(assert (?x :k/each* ?v) {reads})");
            let instead = format!("(?x :k/on true) (?x :k/each* ({word} ?n))");
            for (rules, select) in [
                (
                    each.clone(),
                    format!("(select (?x :k/each* ({word} ?n)) (?x :k/on true))"),
                ),
                (
                    format!("{each} (assert (?x :k/held* ?n) {instead})"),
                    "(select (?x :k/held* ?n))".into(),
                ),
                // The other way the refusal names, over the concept itself.
                (
                    format!(
                        "{gathers} (assert (?x :k/two {{:n ?n}}) (?x :k/on true) (?x :k/size {{:n ?n}}))"
                    ),
                    "(select (?x :k/two {:n ?n}))".into(),
                ),
            ] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(&format!("{HELD} {rules}")).await?;
                notebook.submit(FACTS).await?;
                let (rows, _) = notebook.submit(&select).await?;
                let of = |subject: &str| rows.iter().find(|row| row.starts_with(subject));
                assert_eq!(rows.len(), 2, "{rules} {select}: {rows:?}");
                let (Some(two), Some(none)) = (of("(x:1 "), of("(x:3 ")) else {
                    panic!("{rules} {select}: {rows:?}");
                };
                let (found, empty) = match word {
                    "count" => (two.contains('2'), none.contains('0')),
                    _ => (
                        values.iter().all(|value| two.contains(value)),
                        none.contains("#{}"),
                    ),
                };
                assert!(found && empty, "{rules} {select}: {rows:?}");
            }
        }
    }
    Ok(())
}

/// The refusal of a premise on a shape that gathers by several words names
/// each, since the premise may read any, and one of a shape whose rows alone
/// gather names none.
#[dialog_common::test]
fn it_names_each_word_a_shape_gathers_by() -> Result<()> {
    const HELD: &str =
        "(claim :k/on :the app.k/on :as boolean) (claim :k/m* :the app.k/m :as natural)
        (claim :k/board :the app.k/board :as entity)";
    let refusal = |claim: &str, head: &str, premises: &str| -> Result<String> {
        let text = format!(
            "{HELD} (claim :k/size :the app.k/size :as {claim}) (assert (?x :k/size {head}) {premises}) (select (?x :k/on true) (?x :k/size ?n))"
        );
        let checked = check(&Analyzer::new()?, &text);
        match checked.refusals().find_map(|said| said.refusal.clone()) {
            Some(Error::Unsupported(why)) => Ok(why),
            other => anyhow::bail!("{head}: {other:?}"),
        }
    };
    let both = refusal(
        "{:n any :d any}",
        "{:n (count ?v) :d (distinct ?w)}",
        "(?x :k/on _) (?x :k/m* ?v) (?x :k/m* ?w)",
    )?;
    for word in ["count", "distinct"] {
        assert!(
            both.contains(&format!("(?s :name/each* ({word} ?n))")),
            "{both}"
        );
    }
    let row = refusal(
        "{:rows any}",
        "{:rows [... #{{:t ?t :n (count ?v)}}]}",
        "(?x :k/on _) (?t :k/board ?x) (?t :k/m* ?v)",
    )?;
    assert!(!row.contains("name/each"), "{row}");
    Ok(())
}

/// `BOARDS` with `before` written before the shaped rule.
fn boards_with(before: &str) -> String {
    let at = BOARDS
        .find("(assert (?b :board/view")
        .expect("the shaped rule");
    format!("{}{before}\n{}", &BOARDS[..at], &BOARDS[at..])
}

/// What a form means does not hang on where it is written: a select of
/// a shaped rule's relation written before the rule is its subscription,
/// as one after it is, and a rule reading it for a filter is refused
/// there as after.
#[dialog_common::test]
fn it_reads_a_shape_whatever_its_place_in_the_document() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let checked = checked(&mut analyzer, &boards_with("(select (b:1 :board/view ?v))"))?;
    let subscribed = checked
        .steps()
        .iter()
        .filter(|step| matches!(step, Step::Subscribed(_)))
        .count();
    let shaped = checked
        .steps()
        .iter()
        .position(|step| matches!(step, Step::Shaped(_)));
    let select = checked
        .steps()
        .iter()
        .position(|step| matches!(step, Step::Subscribed(_)));
    assert_eq!(subscribed, 1, "the select is the shape's subscription");
    assert!(select < shaped, "and stands where it is written");

    let analyzer = Analyzer::new()?;
    let refused = check(
        &analyzer,
        &boards_with(
            "(assert (?b :board/busy true) (?b :board/view {:lists ?l}) (unless (?l = [])))",
        ),
    );
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Unsupported(why)) if why.contains("kept as a shape")),
        "{refusal:?}"
    );
    assert!(
        refused.steps().is_empty(),
        "a refused document installs nothing"
    );
    Ok(())
}

/// A relation a rule kept on the branch reads as stored is not kept as
/// a shape by a later document: nothing of a shape is stored, so the
/// kept rule would read nothing. The later document is refused with
/// `ShapeError::Stored`, and the analyzer keeps no shape of it.
#[dialog_common::test]
fn it_refuses_a_shape_of_a_relation_a_kept_rule_reads_as_stored() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let at = BOARDS
        .find("(assert (?b :board/view")
        .expect("the shaped rule");
    let claims = &BOARDS[..at];
    checked(
        &mut analyzer,
        &format!("{claims}\n(assert (?b :board/busy true) (?b :board/view ?v))"),
    )?;
    let refused = check(&analyzer, &BOARDS[at..]);
    analyzer.applied(&refused);
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(
            &refusal,
            Some(Error::Shape(ShapeError::Stored { relation })) if relation == "app.board/view"
        ),
        "{refusal:?}"
    );
    assert!(refused.steps().is_empty(), "nothing is installed");
    let select = check(&analyzer, "(select (b:1 :board/view ?v))");
    assert!(
        !select
            .steps()
            .iter()
            .any(|step| matches!(step, Step::Subscribed(_))),
        "no shape of it is kept"
    );
    Ok(())
}

/// Todos, for what tells a repeat's rows apart.
const TODOS: &str = r#"
(claim :board/name :the app.board/name :as text)
(claim :board/tag :the app.board/tag :as text)
(claim :todo/board :the app.todo/board :as entity)
(claim :todo/title :the app.todo/title :as text)
(claim :board/titles :the app.board/titles :as any)
(claim :board/tags :the app.board/tags :as any)
"#;

/// A repeat over an entity and a value read of it is told apart by the
/// entity alone, which determines the value: a change of the value sets
/// it in the row, and nothing is said.
#[dialog_common::test]
fn it_tells_a_repeat_apart_by_its_entity() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, TODOS)?;
    let titles = checked(
        &mut analyzer,
        "(assert (?b :board/titles {:titles [... #{{:title ?title}}]})
           (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))",
    )?;
    assert!(
        beside_unstored(titles.diagnostics()).is_empty(),
        "{:?}",
        titles.diagnostics()
    );
    let [Step::Shaped(shaped)] = titles.steps() else {
        bail!("one shape: {:?}", titles.steps().len());
    };
    assert_eq!(shaped.parts[1].identity, ["t"]);
    Ok(())
}

/// A repetition is a spread of rows: `...` before a map that two
/// variables key is no spread of rows and is refused as malformed, and
/// the removed `(... ROW)` form is refused by the ordinary value rule;
/// nothing is installed. `...` before a record, a map whose keys are
/// written out, is no spread either: it is what each item of a list is,
/// so one that names what holds a title and no list of them is refused
/// as any rule whose types disagree is.
#[dialog_common::test]
fn it_refuses_a_repeat_that_is_no_spread() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, TODOS)?;
    let refused = check(
        &analyzer,
        "(assert (?b :board/titles {:titles [... {?t {:title ?title} ?u {:title ?title}}]})
           (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title) (?u :todo/board ?b))",
    );
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Shape(ShapeError::Malformed(_)))),
        "two keys: {refusal:?}"
    );
    assert!(refused.steps().is_empty(), "nothing is installed");

    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, TODOS)?;
    let refused = check(
        &analyzer,
        "(assert (?b :board/titles {:titles [... {:title ?title}]})
           (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))",
    );
    analyzer.applied(&refused);
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Refused(why)) if why.contains("?title")),
        "[... {{:title ?title}}]: {refusal:?}"
    );
    assert!(refused.steps().is_empty(), "nothing is installed");

    for repeat in [
        "(... {:title ?title})",
        "(... {:title ?title} {:key ?t})",
        "(... {:title ?title} {:by ?title})",
    ] {
        let mut analyzer = Analyzer::new()?;
        checked(&mut analyzer, TODOS)?;
        let refused = check(
            &analyzer,
            &format!(
                "(assert (?b :board/titles {{:titles {repeat}}})
                   (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))"
            ),
        );
        let refusal = refused
            .refusals()
            .next()
            .and_then(|diagnostic| diagnostic.refusal.clone());
        assert!(
            matches!(&refusal, Some(Error::Refused(_))),
            "{repeat}: {refusal:?}"
        );
        assert!(refused.steps().is_empty(), "{repeat}: nothing is installed");
    }
    Ok(())
}

/// A keyed spread whose key is no entry's and no value the row reads of
/// its own entity, `[... {?t ROW}]`, the row's entity itself, or
/// `[... {?name ROW}]`, a value of the board above the rows, is refused
/// through the analyzer as unkeyed, naming the key it was given, and
/// nothing is installed.
#[dialog_common::test]
fn it_refuses_a_keyed_spread_whose_key_is_no_entrys() -> Result<()> {
    for key in ["t", "name"] {
        let mut analyzer = Analyzer::new()?;
        checked(&mut analyzer, TODOS)?;
        let refused = check(
            &analyzer,
            &format!(
                "(assert (?b :board/titles {{:titles [... {{?{key} {{:title ?title}}}}]}})
                   (?b :board/name ?name) (?t :todo/board ?b) (?t :todo/title ?title))"
            ),
        );
        let refusal = refused
            .refusals()
            .next()
            .and_then(|diagnostic| diagnostic.refusal.clone());
        assert!(
            matches!(&refusal, Some(Error::Shape(ShapeError::Unkeyed(_, given))) if given == key),
            "{key}: {refusal:?}"
        );
        assert!(refused.steps().is_empty(), "{key}: nothing is installed");
    }
    Ok(())
}

/// A keyed spread whose key is a value one a subject the row reads of
/// its own entity, `[... {?title ROW}]` over `(?t :todo/title ?title)`,
/// is accepted, and its rows stand in the order of that value
/// (`design/notation-integration.md`, "Lists and reorderable sets").
#[dialog_common::test]
fn it_accepts_a_keyed_spread_by_a_value_the_rows_entity_holds() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, TODOS)?;
    let accepted = checked(
        &mut analyzer,
        "(assert (?b :board/titles {:titles [... {?title {:title ?title}}]})
           (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))",
    )?;
    assert!(!accepted.steps().is_empty(), "the rule is installed");
    Ok(())
}

/// A repeat over values alone is told apart by them: nothing is said.
#[dialog_common::test]
fn it_says_nothing_of_a_repeat_over_values_alone() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, TODOS)?;
    let values = checked(
        &mut analyzer,
        "(assert (?b :board/tags {:tags [... #{?tag}]}) (?b :board/name _) (?b :board/tag ?tag))",
    )?;
    assert!(
        beside_unstored(values.diagnostics()).is_empty(),
        "{:?}",
        values.diagnostics()
    );
    Ok(())
}
