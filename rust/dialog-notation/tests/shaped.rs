//! A select of a rule whose value is structured: its answers are read from
//! what the rule is stored as, on the device of its author as on any other
//! (`design/views/differential-subscriptions.md`, §3.12).

#[path = "support/row.rs"]
mod row;

use anyhow::{Context, Result, bail};
use dialog_html::StringHost;
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::shape::{ShapeError, Subscription};
use dialog_notation::{Analyzer, Checked, Error, Step, answer, stage};
use dialog_repository::Stack;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Boards and their lists.
const BOARDS: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :list/board :the app.list/board :as entity)
(concept :list/name :the app.list/name :as text)
(concept :board/view :the app.board/view :as any)
(concept :board/busy :the app.board/busy :as boolean)
(rule (deduce (?b :board/view {:name ?bn :lists [... (distinct {:name ?ln})]}))
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln))
"#;

/// The boards with lists, read from their views.
const BUSY: &str =
    "(rule (deduce (?b :board/busy true)) (?b :board/view {:lists ?l}) (unless (?l = [])))";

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
    if !matches!(checked.steps(), [Step::Query(_)]) {
        bail!("{text} is no query: {:?}", checked.steps().len());
    }
    let mut said = Vec::new();
    for form in answer(stack, &checked, env).await.forms {
        let rows = form.answered?;
        said.extend(rows.iter().map(row::value));
    }
    Ok(said)
}

#[dialog_common::test]
async fn it_answers_a_select_of_every_subject() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut analyzer = boards(&env, &stack).await?;
    let said = rows(&mut analyzer, &stack, "(?b :board/view ?v)", &env).await?;
    assert_eq!(
        said,
        [
            r#"(b:1 :board/view {:lists [{:name "Done"} {:name "To do"}] :name "Home"})"#,
            r#"(b:2 :board/view {:lists [] :name "Work"})"#,
        ]
    );
    Ok(())
}

/// A pattern says which values a select answers with, and each is answered
/// whole, as every other device answers it.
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
        r#"(?b :board/view {:name "Work" :lists ?lists})"#,
        &env,
    )
    .await?;
    assert_eq!(said, [r#"(b:2 :board/view {:lists [] :name "Work"})"#]);
    let said = rows(
        &mut analyzer,
        &stack,
        "(b:1 :board/view {:name ?name ... ?rest})",
        &env,
    )
    .await?;
    assert_eq!(
        said,
        [r#"(b:1 :board/view {:lists [{:name "Done"} {:name "To do"}] :name "Home"})"#]
    );
    Ok(())
}

/// A rule that reads a shaped value to filter by reads what the shape is
/// stored as: board b:2 has no lists.
#[dialog_common::test]
async fn it_reads_a_shaped_value_for_a_filter() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let stack = main.stack().perform(&env).await?;
    let mut analyzer = boards(&env, &stack).await?;
    let busy = accepted(&analyzer, BUSY)?;
    let (transaction, _) = stage(stack.transaction(), &analyzer, &busy, &env).await?;
    transaction.commit().publish().perform(&env).await?;
    analyzer.applied(&busy);
    let select = accepted(&analyzer, "(?b :board/busy ?v)")?;
    let mut said = Vec::new();
    for form in answer(&stack, &select, &env).await.forms {
        said.extend(form.answered?.iter().map(row::value));
    }
    assert_eq!(said, ["(b:1 :board/busy true)"]);
    Ok(())
}

/// A premise joins on what a concept gathers in its head, in a select and in
/// a rule, and reads what a rule of each value and a premise that gathers
/// them read, whether what is gathered is the value of a premise, its
/// subject, a member of its record or a key of its entries (#1568).
#[dialog_common::test]
async fn it_joins_a_premise_on_a_count() -> Result<()> {
    const HELD: &str =
        "(concept :k/on :the app.k/on :as boolean) (concept :k/m :the app.k/m :as natural)
        (concept :k/held :the app.k/held :as any) (concept :k/board :the app.k/board :as entity)
        (concept :k/r :the app.k/r :as {:n natural :s text})
        (concept :k/e :the app.k.e :as {text natural}) (concept :k/size :the app.k/size :as {:n any})
        (concept :k/one :the app.k/one :as any) (concept :k/each :the app.k/each :as any)
        (concept :k/two :the app.k/two :as {:n any})";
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
            let gathers =
                format!("(rule (deduce (?x :k/size {{:n ({word} ?v)}})) (?x :k/on _) {reads})");
            let each = format!("(rule (deduce (?x :k/each* ?v)) {reads})");
            let instead = format!("(?x :k/on true) (?x :k/each* ?each) (?n = ({word} ?each))");
            for (rules, select) in [
                (each.clone(), format!("(query (deduce (my:row :my/row* [?x ?n])) {instead})")),
                (
                    format!("{each} (rule (deduce (?x :k/held* ?n)) {instead})"),
                    "(?x :k/held* ?n)".into(),
                ),
                (
                    gathers.clone(),
                    "(query (deduce (my:row :my/row* {:x ?x :n ?n})) (?x :k/size {:n ?n}) (?x :k/on true))".into(),
                ),
                (
                    format!(
                        "{gathers} (rule (deduce (?x :k/held* ?n)) (?x :k/on true) (?x :k/size {{:n ?n}}))"
                    ),
                    "(?x :k/held* ?n)".into(),
                ),
                (
                    format!(
                        "{gathers} (rule (deduce (?x :k/one* ?n)) (?x :k/on true) (?x :k/size {{:n ?n}}))"
                    ),
                    "(?x :k/one* ?n)".into(),
                ),
                (
                    format!(
                        "{gathers} (rule (deduce (?x :k/two {{:n ?n}})) (?x :k/on true) (?x :k/size {{:n ?n}}))"
                    ),
                    "(?x :k/two {:n ?n})".into(),
                ),
            ] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(&format!("{HELD} {rules}")).await?;
                notebook.submit(FACTS).await?;
                let (rows, _) = notebook.submit(&select).await?;
                let of = |subject: &str| rows.iter().find(|row| row.contains(subject));
                assert_eq!(rows.len(), 2, "{rules} {select}: {rows:?}");
                let (Some(two), Some(none)) = (of("x:1"), of("x:3")) else {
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

/// `BOARDS` with `before` written before the shaped rule.
fn boards_with(before: &str) -> String {
    let at = BOARDS
        .find("(rule (deduce (?b :board/view")
        .expect("the shaped rule");
    format!("{}{before}\n{}", &BOARDS[..at], &BOARDS[at..])
}

/// What a form means does not hang on where it is written: a select of
/// a shaped rule's relation written before the rule asks its value and has its
/// subscription, as one after it does, and a rule reading it for a filter is accepted
/// there as after.
#[dialog_common::test]
fn it_reads_a_shape_whatever_its_place_in_the_document() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let checked = checked(&mut analyzer, &boards_with("(b:1 :board/view ?v)"))?;
    let subscribed = Subscription::edits(&analyzer, &checked)?.len();
    let shaped = checked
        .steps()
        .iter()
        .position(|step| matches!(step, Step::Shaped(_)));
    let select = checked
        .steps()
        .iter()
        .position(|step| matches!(step, Step::Query(_)));
    assert_eq!(subscribed, 1, "the select has the shape's subscription");
    assert!(shaped > select, "and stands where it is written");

    accepted(&Analyzer::new()?, &boards_with(BUSY))?;
    Ok(())
}

/// Todos, for what tells a repeat's rows apart.
const TODOS: &str = r#"
(concept :board/name :the app.board/name :as text)
(concept :board/tag :the app.board/tag :as text)
(concept :todo/board :the app.todo/board :as entity)
(concept :todo/title :the app.todo/title :as text)
(concept :board/titles :the app.board/titles :as any)
(concept :board/tags :the app.board/tags :as any)
"#;

/// A repeat whose row shows an entity and a value read of it is told apart by
/// the entity alone, which determines the value: a change of the value sets
/// it in the row, and nothing is said. A row that shows only the value is told
/// apart by that.
#[dialog_common::test]
fn it_tells_a_repeat_apart_by_its_entity() -> Result<()> {
    for (row, told) in [
        ("{:id ?t :title ?title}", "t"),
        ("{:title ?title}", "title"),
    ] {
        let mut analyzer = Analyzer::new()?;
        checked(&mut analyzer, TODOS)?;
        let titles = checked(
            &mut analyzer,
            &format!(
                "(rule (deduce (?b :board/titles {{:titles [... (distinct {row})]}}))
                   (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))"
            ),
        )?;
        assert!(
            titles.diagnostics().is_empty(),
            "{:?}",
            titles.diagnostics()
        );
        let [Step::Shaped(shaped)] = titles.steps() else {
            bail!("one shape: {:?}", titles.steps().len());
        };
        assert_eq!(shaped.parts[1].identity, [told], "{row}");
    }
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
        "(rule (deduce (?b :board/titles {:titles [... {?t {:title ?title} ?u {:title ?title}}]}))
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
        "(rule (deduce (?b :board/titles {:titles [... {:title ?title}]}))
           (?b :board/name _) (?t :todo/board ?b) (?t :todo/title ?title))",
    );
    analyzer.applied(&refused);
    let refusal = refused
        .refusals()
        .next()
        .and_then(|diagnostic| diagnostic.refusal.clone());
    assert!(
        matches!(&refusal, Some(Error::Shape(ShapeError::Undetermined(name))) if name == "title"),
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
                "(rule (deduce (?b :board/titles {{:titles {repeat}}}))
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
/// its own entity, `(list ROW :by ?t)`, the row's entity itself, or
/// `(list ROW :by ?name)`, a value of the board above the rows, is refused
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
                "(rule (deduce (?b :board/titles {{:titles (list {{:title ?title}} :by ?{key})}}))
                   (?b :board/name _) (?b :board/name ?name) (?t :todo/board ?b)
                   (?t :todo/title ?title))"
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
/// its own entity, `(list ROW :by ?title)` over `(?t :todo/title ?title)`,
/// is accepted, and its rows stand in the order of that value
/// (`design/notation-integration.md`, "Lists and reorderable sets").
#[dialog_common::test]
fn it_accepts_a_keyed_spread_by_a_value_the_rows_entity_holds() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    checked(&mut analyzer, TODOS)?;
    let accepted = checked(
        &mut analyzer,
        "(rule (deduce (?b :board/titles {:titles (list {:title ?title} :by ?title)}))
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
        "(rule (deduce (?b :board/tags {:tags [... (distinct ?tag)]})) (?b :board/name _) (?b :board/tag* ?tag))",
    )?;
    assert!(
        values.diagnostics().is_empty(),
        "{:?}",
        values.diagnostics()
    );
    Ok(())
}

/// A value asserted under the name of a rule that builds a list or a record is
/// read alike by the program that wrote the rule and by one that never saw it,
/// plainly, with `*` and in the value of another rule, whichever came first and whoever asserted it (#2314).
/// The latest of the two is read, as where a rule counts or takes the least.
#[dialog_common::test]
async fn it_reads_a_value_asserted_under_a_built_one_alike_everywhere() -> Result<()> {
    const CLAIMED: &str = "(concept :shop/name :the app.shop/name :as text)
        (concept :item/shop :the app.item/shop :as entity)
        (concept :item/name :the app.item/name :as text)
        (concept :shop/out :the app.shop/out :as any)
        (concept :shop/page :the app.shop/page :as any)";
    const FACTS: &str = r#"(assert (s:1 :shop/name "Corner"))
        (assert (i:1 :item/shop s:1 :item/name "Milk"))
        (assert (i:2 :item/shop s:1 :item/name "Eggs"))"#;
    const LATER: &str = r#"(assert (i:3 :item/shop s:1 :item/name "Rye"))"#;
    let read = "(?s :shop/name _) (?i :item/shop ?s) (?i :item/name ?n)";
    for (head, value, built, grown) in [
        (
            "[... (distinct ?n)]",
            r#""Tea""#,
            r#"["Eggs" "Milk"]"#,
            r#"["Eggs" "Milk" "Rye"]"#,
        ),
        ("{:n (count ?i)}", "{:n 7}", "{:n 2}", "{:n 3}"),
        (
            "{:n [... (distinct {:of ?n})]}",
            "{:n []}",
            r#"{:n [{:of "Eggs"} {:of "Milk"}]}"#,
            r#"{:n [{:of "Eggs"} {:of "Milk"} {:of "Rye"}]}"#,
        ),
    ] {
        // And a rule beside it that holds the value.
        let rule = format!(
            "(rule (deduce (?s :shop/out {head})) {read})
             (rule (deduce (?s :shop/page {{:got ?v}})) (?s :shop/name _) (?s :shop/out ?v))"
        );
        let asserted = format!("(assert (s:1 :shop/out {value}))");
        // The author of the rule asserts it first, and the other after it.
        for author_asserts in [true, false] {
            let mut opened = Notebook::open_branches(&["main", "main"])
                .await?
                .into_iter();
            let (Some(mut author), Some(mut other)) = (opened.next(), opened.next()) else {
                bail!("two notebooks");
            };
            author.submit(&format!("{CLAIMED} {FACTS}")).await?;
            if author_asserts {
                author.submit(&asserted).await?;
                author.submit(&rule).await?;
                other.branch.refresh(&other.operator).await?;
                other.submit(CLAIMED).await?;
            } else {
                author.submit(&rule).await?;
                other.branch.refresh(&other.operator).await?;
                other.submit(CLAIMED).await?;
                other.submit(&asserted).await?;
            }
            for (later, held) in [(None, built), (Some(LATER), grown)] {
                if let Some(later) = later {
                    other.submit(later).await?;
                }
                author.branch.refresh(&author.operator).await?;
                let plain = match later {
                    None => value,
                    Some(_) => held,
                };
                let mut both = [value, held].map(|held| format!("(s:1 :shop/out* {held})"));
                both.sort();
                for (select, expected) in [
                    (
                        "(s:1 :shop/out ?x)",
                        vec![format!("(s:1 :shop/out {plain})")],
                    ),
                    ("(s:1 :shop/out* ?x)", both.to_vec()),
                    (
                        "(s:1 :shop/page ?x)",
                        vec![format!("(s:1 :shop/page {{:got {plain}}})")],
                    ),
                ] {
                    for (who, reader) in [("author", &mut author), ("other", &mut other)] {
                        let (mut rows, said) = reader.submit(select).await?;
                        rows.sort();
                        assert_eq!(rows, expected, "{who} {head} {author_asserts}: {said:?}");
                    }
                }
                // A layer is named by either program.
                for layer in [":memory", ":session", "_"] {
                    let select = format!("(s:1 :shop/out* ?x :in {layer})");
                    let mut mine = author.submit(&select).await?.0;
                    let mut theirs = other.submit(&select).await?.0;
                    mine.sort();
                    theirs.sort();
                    assert_eq!(mine, theirs, "{head} {author_asserts}: {select}");
                    assert_eq!(mine.is_empty(), layer == ":session", "{select}");
                }
            }
        }
    }
    Ok(())
}

/// A live select of a list keeps what a select of it then answers, on the device
/// of the rule's author and on another: the list, the value asserted under its
/// name, and the list again where something it is built of is the later (#2314).
#[dialog_common::test]
async fn it_keeps_a_value_asserted_under_a_built_one_alike_everywhere() -> Result<()> {
    const CLAIMED: &str = "(concept :shop/name :the app.shop/name :as text)
        (concept :item/shop :the app.item/shop :as entity)
        (concept :item/name :the app.item/name :as text)
        (concept :shop/out :the app.shop/out :as any)";
    const RULE: &str = "(rule (deduce (?s :shop/out [... (distinct ?n)]))
        (?s :shop/name _) (?i :item/shop ?s) (?i :item/name ?n))";
    let mut opened = Notebook::open_branches(&["main", "main"])
        .await?
        .into_iter();
    let (Some(mut author), Some(mut other)) = (opened.next(), opened.next()) else {
        bail!("two notebooks");
    };
    author
        .submit(&format!(
            r#"{CLAIMED} {RULE} (assert (s:1 :shop/name "Corner"))
               (assert (i:1 :item/shop s:1 :item/name "Milk"))"#
        ))
        .await?;
    other.branch.refresh(&other.operator).await?;
    other.submit(CLAIMED).await?;
    let mut kept = Vec::new();
    for known in [format!("{CLAIMED} {RULE}"), CLAIMED.to_string()] {
        let mut analyzer = Analyzer::new()?;
        checked(&mut analyzer, &known)?;
        let select = accepted(&analyzer, "(s:1 :shop/out ?x)")?;
        let [Step::Query(query)] = select.steps() else {
            bail!("a select of a list is a query");
        };
        kept.push(Live::new(author.branch.clone()).standing(&**query)?);
    }
    for (written, held) in [
        ("", r#"["Milk"]"#),
        (r#"(assert (s:1 :shop/out "Tea"))"#, r#""Tea""#),
        (
            r#"(assert (i:2 :item/shop s:1 :item/name "Eggs"))"#,
            r#"["Eggs" "Milk"]"#,
        ),
    ] {
        other.submit(written).await?;
        author.branch.refresh(&author.operator).await?;
        for (who, standing) in ["author", "other"].into_iter().zip(&mut kept) {
            let rows = standing.poll(&author.operator).await?.unwrap_or_default();
            let rows: Vec<String> = rows.iter().map(row::value).collect();
            assert_eq!(
                rows,
                [format!("(s:1 :shop/out {held})")],
                "{who}, {written}"
            );
        }
    }
    Ok(())
}

/// A rule that collects what another rule collected is accepted, and answers
/// alike, by the program that wrote the first and by one that never saw it, in
/// either order of the two, asked once and kept (#2337). A repeat that no premise
/// tells the rows of is refused by both.
#[dialog_common::test]
async fn it_collects_what_another_rule_collected_whoever_asks() -> Result<()> {
    const CLAIMED: &str = "(concept :list/name :the app.list/name :as text)
        (concept :item/list :the app.item/list :as entity)
        (concept :item/title :the app.item/title :as text)
        (concept :list/shape :the app.list/shape :as {:r any})
        (concept :list/again :the app.list/again :as any)";
    const FACTS: &str = r#"(assert (l:1 :list/name "L"))
        (assert (i:1 :item/list l:1 :item/title "A"))
        (assert (i:2 :item/list l:1 :item/title "B"))"#;
    const SELECT: &str = "(l:1 :list/again ?x)";
    for (built, again, read, held) in [
        (
            "[... (distinct ?t)]",
            "[... (distinct ?v)]",
            "* ?v",
            r#"[{:r ["A" "B"]}]"#,
        ),
        (
            "[... (distinct ?t)]",
            "(distinct ?v)",
            "* ?v",
            r#"#{{:r ["A" "B"]}}"#,
        ),
        ("[... (distinct ?t)]", "(count ?v)", "* ?v", "1"),
        (
            "(distinct ?t)",
            "[... (distinct ?v)]",
            "* ?v",
            r#"[{:r #{"A" "B"}}]"#,
        ),
        ("(count ?t)", "[... (distinct ?v)]", "* ?v", "[{:r 2}]"),
        (
            "[... (distinct ?t)]",
            "[... (distinct ?v)]",
            "* {:r ?v}",
            r#"[["A" "B"]]"#,
        ),
        ("[... (distinct ?t)]", "?v", " ?v", r#"{:r ["A" "B"]}"#),
    ] {
        let first = format!(
            "(rule (deduce (?l :list/shape {{:r {built}}}))
               (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t))"
        );
        let second = format!(
            "(rule (deduce (?l :list/again {{:got {again}}}))
               (?l :list/name _) (?l :list/shape{read}))"
        );
        let expected = [format!("(l:1 :list/again {{:got {held}}})")];
        // Who writes the second rule, and whether it comes before the first.
        for (stranger, before) in [(false, false), (true, false), (false, true), (true, true)] {
            let said = format!("{first} {second}, by a stranger {stranger}, first {before}");
            let mut opened = Notebook::open_branches(&["main", "main"])
                .await?
                .into_iter();
            let (Some(mut author), Some(mut other)) = (opened.next(), opened.next()) else {
                bail!("two notebooks");
            };
            author.submit(&format!("{CLAIMED} {FACTS}")).await?;
            other.branch.refresh(&other.operator).await?;
            other.submit(CLAIMED).await?;
            let rules = match before {
                true => [&second, &first],
                false => [&first, &second],
            };
            for rule in rules {
                let writer = match stranger && *rule == second {
                    true => &mut other,
                    false => &mut author,
                };
                writer.branch.refresh(&writer.operator).await?;
                let (_, diagnostics) = writer.submit(rule).await?;
                assert!(diagnostics.is_empty(), "{said}: {diagnostics:?}");
            }
            for reader in [&mut author, &mut other] {
                reader.branch.refresh(&reader.operator).await?;
                assert_eq!(reader.submit(SELECT).await?.0, expected, "{said}");
            }
            // A program that starts on the branch and says both rules itself.
            let mut analyzer = Analyzer::new()?;
            checked(&mut analyzer, &format!("{CLAIMED} {first} {second}"))?;
            let select = accepted(&analyzer, SELECT)?;
            let [Step::Query(query)] = select.steps() else {
                bail!("{said}: a query");
            };
            let mut standing = Live::new(author.branch.clone()).standing(&**query)?;
            let rows = standing.poll(&author.operator).await?.unwrap_or_default();
            let rows: Vec<String> = rows.iter().map(row::value).collect();
            assert_eq!(rows, expected, "{said}, kept");
        }
    }
    let unread = "(rule (deduce (?l :list/again {:got [... (distinct [... (distinct ?t)])]}))
        (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t))";
    let refused = check(&Analyzer::new()?, &format!("{CLAIMED} {unread}"));
    let refusal = refused
        .refusals()
        .next()
        .and_then(|said| said.refusal.clone());
    assert!(
        matches!(refusal, Some(Error::Shape(ShapeError::Unread(..)))),
        "{refusal:?}"
    );
    Ok(())
}

/// A record that holds the value of another rule holds what that rule
/// answers, and is gone where it has no answer: selected, and kept while the
/// facts change. A part with no rows leaves an empty list, and no part no
/// record.
#[dialog_common::test]
async fn it_keeps_a_record_that_holds_what_another_rule_builds() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :board/name :the app.board/name :as text)
             (concept :board/open :the app.board/open :as boolean)
             (concept :list/board :the app.list/board :as entity)
             (concept :list/name :the app.list/name :as text)
             (concept :board/lists :the app.board/lists :as any)
             (concept :board/page :the app.board/page :as any)
             (rule (deduce (?b :board/lists {:lists [... (distinct {:name ?ln})]}))
               (?b :board/open true) (?l :list/board ?b) (?l :list/name ?ln))
             (rule (deduce (?b :board/page {:title ?bn :lists ?lists}))
               (?b :board/name ?bn) (?b :board/lists {:lists ?lists}))",
        )
        .await?;
    let select = "(b:1 :board/page ?v)";
    let asked = notebook.check(select);
    let [Step::Query(query)] = asked.steps() else {
        bail!("a query");
    };
    let mut standing = Live::new(notebook.branch.clone()).standing(&**query)?;
    for (write, page) in [
        (r#"(assert (b:1 :board/name "Home"))"#, None),
        (
            "(assert (b:1 :board/open true))",
            Some(r#"{:lists [] :title "Home"}"#),
        ),
        (
            r#"(assert (l:1 :list/board b:1 :list/name "To do"))"#,
            Some(r#"{:lists [{:name "To do"}] :title "Home"}"#),
        ),
        (
            r#"(assert (b:1 :board/name "Work"))"#,
            Some(r#"{:lists [{:name "To do"}] :title "Work"}"#),
        ),
        ("(assert (b:1 :board/open false))", None),
    ] {
        notebook.submit(write).await?;
        let page = page.map(|page| format!("(b:1 :board/page {page})"));
        let expected: Vec<String> = page.into_iter().collect();
        assert_eq!(notebook.submit(select).await?.0, expected, "{write}");
        let kept = standing.poll(&notebook.operator).await?.unwrap_or_default();
        let kept: Vec<String> = kept.iter().map(ToString::to_string).collect();
        assert_eq!(kept, expected, "{write}, kept");
    }
    Ok(())
}

/// A select that names some members of a record is answered with those, and with
/// the whole record where `... ?rest` asks for it, as of one stored: by the
/// program that wrote the rule and by another, whether the rule gathers a member
/// or none (#2278).
#[dialog_common::test]
async fn it_answers_a_select_of_one_member_alike_of_one_built_and_one_stored() -> Result<()> {
    const CLAIMED: &str = "(concept :b/name :the app.b/name :as text)
        (concept :b/x :the app.b/x :as any)
        (concept :b/card :the app.b/card :as any)";
    for (built, read, held) in [
        ("?x", ":b/x", "3"),
        ("(count ?x)", ":b/x*", "1"),
        ("[... (distinct ?x)]", ":b/x*", "[3]"),
    ] {
        let mut opened = Notebook::open_branches(&["main", "main"])
            .await?
            .into_iter();
        let (Some(mut author), Some(mut other)) = (opened.next(), opened.next()) else {
            bail!("two notebooks");
        };
        author
            .submit(&format!(
                "{CLAIMED} (assert (b:1 :b/name \"N\" :b/x 3))
                 (rule (deduce (?b :b/card {{:name ?n :x {built}}}))
                   (?b :b/name ?n) (?b {read} ?x))"
            ))
            .await?;
        other.branch.refresh(&other.operator).await?;
        // One stored, beside the one the rule builds.
        let stored = format!("(assert (b:2 :b/card {{:name \"N\" :x {held}}}))");
        other.submit(&format!("{CLAIMED} {stored}")).await?;
        author.branch.refresh(&author.operator).await?;
        let all = format!("{{:name \"N\" :x {held}}}");
        let (name, x) = (r#"{:name "N"}"#.to_string(), format!("{{:x {held}}}"));
        for (asked, shown) in [
            ("{:name ?n}", &name),
            ("{:name _}", &name),
            ("{:x ?x}", &x),
            ("{:name ?n ... ?rest}", &all),
            ("?v", &all),
        ] {
            for of in ["b:1", "b:2"] {
                let select = format!("({of} :b/card {asked})");
                let row = [format!("({of} :b/card {shown})")];
                assert_eq!(author.submit(&select).await?.0, row, "{built}: {select}");
                assert_eq!(other.submit(&select).await?.0, row, "{built}: {select}");
            }
        }
    }
    Ok(())
}

/// Two rules that need each other's value, one of them gathering it, are refused
/// where the second is written, whichever that is and whether they stand in one
/// document or two: no order answers them. Nothing of the second is stored. Two
/// that only ask whether the other holds something are taken.
#[dialog_common::test]
async fn it_refuses_two_rules_that_gather_each_other() -> Result<()> {
    const CLAIMED: &str = "(concept :shop/name :the app.shop/name :as text)
        (concept :item/shop :the app.item/shop :as entity)
        (concept :shop/out :the app.shop/out :as any)
        (concept :shop/two :the app.shop/two :as any)
        (concept :shop/three :the app.shop/three :as any)";
    let gathers = |head: &str, value: &str, read: &str| {
        format!("(rule (deduce (?s {head} {value})) (?s :shop/name _) {read})")
    };
    let list = "[... (distinct ?v)]";
    for rules in [
        vec![
            gathers(":shop/two", list, "(?s :shop/out* ?v)"),
            gathers(":shop/out", list, "(?s :shop/two* ?v)"),
        ],
        // Through a third, and where one of them only holds the value.
        vec![
            gathers(":shop/two", list, "(?s :shop/out* ?v)"),
            gathers(":shop/three", list, "(?s :shop/two* ?v)"),
            gathers(":shop/out", list, "(?s :shop/three* ?v)"),
        ],
        vec![
            gathers(
                ":shop/two",
                "{:v ?v :c [... (distinct ?i)]}",
                "(?i :item/shop ?s) (?s :shop/out {:k ?v})",
            ),
            gathers(
                ":shop/out",
                "{:k ?v :c [... (distinct ?i)]}",
                "(?i :item/shop ?s) (?s :shop/two {:v ?v})",
            ),
        ],
        // The second reads a part of the first's list, so the first can't be put
        // in its place.
        vec![
            gathers(
                ":shop/two",
                "{:k [... (distinct ?v)]}",
                "(?s :shop/out* ?v)",
            ),
            gathers(":shop/out", list, "(?s :shop/two* {:k [?v ... _]})"),
        ],
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{CLAIMED} (assert (s:1 :shop/name \"Corner\"))"))
            .await?;
        let whole = notebook.check(&rules.join(" "));
        let refusal = |checked: &Checked| {
            let refused = checked.refusals().next();
            refused.and_then(|said| said.refusal.clone())
        };
        // In one document the refusal is of whichever rule closes the cycle.
        let recursive = |refused: &Option<Error>, of: &str| {
            matches!(
                refused,
                Some(Error::Shape(ShapeError::Recursive { relation, .. }))
                    if relation.starts_with(of)
            )
        };
        let refused = refusal(&whole);
        assert!(recursive(&refused, "app.shop/"), "{rules:?}: {refused:?}");
        let (last, before) = rules.split_last().unwrap();
        for rule in before {
            notebook.submit(rule).await?;
        }
        let refused = refusal(&notebook.check(last));
        assert!(recursive(&refused, "app.shop/out"), "{last}: {refused:?}");
        assert!(notebook.submit(last).await.is_err(), "{last}");
        let (rows, said) = notebook.submit("(?s :shop/out ?v)").await?;
        assert_eq!((rows.len(), said.len()), (0, 0), "{said:?}");
    }
    let mut notebook = Notebook::open().await?;
    let there = [
        gathers(
            ":shop/two",
            "[... (distinct ?i)]",
            "(?i :item/shop ?s) (?s :shop/out _)",
        ),
        gathers(
            ":shop/out",
            "[... (distinct ?i)]",
            "(?i :item/shop ?s) (?s :shop/two _)",
        ),
    ];
    let checked = notebook.check(&format!("{CLAIMED} {}", there.join(" ")));
    assert_eq!(checked.refusals().count(), 0, "{:?}", checked.diagnostics());
    Ok(())
}

/// A page draws what a record holds of another page as markup, and reads a
/// member of a value a record holds, whoever wrote the page.
#[dialog_common::test]
async fn it_draws_what_a_record_holds_of_another_rule() -> Result<()> {
    const CLAIMED: &str = "(concept :shop/name :the app.shop/name :as text)
        (concept :item/shop :the app.item/shop :as entity)
        (concept :item/name :the app.item/name :as text)
        (concept :shop/list :the app.shop/list :as any)
        (concept :shop/out :the app.shop/out :as any)
        (concept :shop/two :the app.shop/two :as any)
        (concept :shop/three :the app.shop/three :as any)";
    const LIST: &str = "(rule (deduce (?s :shop/list {:r [... (distinct ?i)]}))
        (?s :shop/name _) (?i :item/shop ?s))";
    for (out, two, three, drawn, html) in [
        (
            "(rule (deduce (?s :shop/out {:html [:b ?t]})) (?s :shop/name ?t))",
            "(rule (deduce (?s :shop/two {:in ?v :n ?t}))
               (?s :shop/name ?t) (?s :shop/out {:html ?v}))",
            "(?s :shop/two {:in ?h})",
            "[:div [:b \"Corner\"]]",
            "<div><b>Corner</b></div>",
        ),
        (
            "(rule (deduce (?s :shop/out {:n [... (distinct ?n)] :t ?t}))
               (?s :shop/name ?t) (?i :item/shop ?s) (?i :item/name ?n))",
            "(rule (deduce (?s :shop/two {:in ?v :all [... (distinct ?i)]}))
               (?s :shop/name _) (?i :item/shop ?s) (?s :shop/out ?v))",
            "(?s :shop/two {:in {:t ?h}})",
            "[:div \"Corner\"]",
            "<div>Corner</div>",
        ),
        // A record that gathers another rule's list reads that as it is stored,
        // and the rest of it is put in as ever.
        (
            "(rule (deduce (?s :shop/out {:n [... (distinct ?i)] :t ?t}))
               (?s :shop/name ?t) (?i :item/shop ?s))",
            "(rule (deduce (?s :shop/two {:in ?v :c (count ?w)}))
               (?s :shop/name _) (?s :shop/out ?v) (?s :shop/out* {:n ?w}))",
            "(?s :shop/two {:in {:t ?h}})",
            "[:div \"Corner\"]",
            "<div>Corner</div>",
        ),
        (
            "(rule (deduce (?s :shop/out {:html [:b ?t]})) (?s :shop/name ?t))",
            "(rule (deduce (?s :shop/two {:in ?v :got [... (distinct ?w)]}))
               (?s :shop/name _) (?s :shop/out {:html ?v}) (?s :shop/list* {:r ?w}))",
            "(?s :shop/two {:in ?h})",
            "[:div [:b \"Corner\"]]",
            "<div><b>Corner</b></div>",
        ),
        // Where the page asks for a part of what is read so, it reads that as it
        // is stored too.
        (
            "(rule (deduce (?s :shop/out {:n [... (distinct {:t ?n})]}))
               (?s :shop/name _) (?i :item/shop ?s) (?i :item/name ?n))",
            "(rule (deduce (?s :shop/two {:first ?v :all [... (distinct ?i)]}))
               (?s :shop/name _) (?i :item/shop ?s) (?s :shop/out {:n [?v ... _]}))",
            "(?s :shop/two {:first {:t ?h}})",
            "[:div \"Milk\"]",
            "<div>Milk</div>",
        ),
    ] {
        let page = format!(
            "(rule (deduce (?s :shop/three {{:html [:div ?h]}})) (?s :shop/name _) {three})"
        );
        // Who writes the page: the program that wrote the rules, one that never
        // saw them, or the first before the rules.
        for (stranger, first) in [(false, false), (true, false), (false, true)] {
            let said = format!("{two} {page}, by a stranger {stranger}, first {first}");
            let mut opened = Notebook::open_branches(&["main", "main"])
                .await?
                .into_iter();
            let (Some(mut author), Some(mut other)) = (opened.next(), opened.next()) else {
                bail!("two notebooks");
            };
            author
                .submit(&format!(
                    "{CLAIMED} (assert (s:1 :shop/name \"Corner\"))
                     (assert (i:1 :item/shop s:1 :item/name \"Milk\"))"
                ))
                .await?;
            other.branch.refresh(&other.operator).await?;
            other.submit(CLAIMED).await?;
            if first {
                author.submit(&page).await?;
            }
            for rule in [LIST, out, two] {
                author.submit(rule).await.context(said.clone())?;
            }
            let writer = match stranger {
                true => &mut other,
                false => &mut author,
            };
            writer.branch.refresh(&writer.operator).await?;
            if !first {
                writer.submit(&page).await.context(said.clone())?;
            }
            let select = "(s:1 :shop/three {:html ?h})";
            let (rows, warned) = writer.submit(select).await?;
            assert_eq!(
                rows,
                [format!("(s:1 :shop/three {{:html {drawn}}})")],
                "{said}: {warned:?}"
            );
            // A page over rules its program put in it draws their markup as
            // markup. What it reads as stored is a value, drawn as text.
            if !stranger && !first {
                let mut shown = writer.page(select, StringHost::default()).await?;
                writer.frame(&mut shown).await?;
                assert_eq!(shown.html.host().html(), html, "{said}");
            }
        }
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMED).await?;
        for rule in [LIST, out, two] {
            notebook.submit(rule).await?;
        }
        // A page places a member of the record, never the whole of it.
        let whole = notebook.check(
            "(rule (deduce (?s :shop/three {:html [:div ?h]})) (?s :shop/name _) (?s :shop/two ?h))",
        );
        let refused = whole.refusals().next();
        let refused = refused.and_then(|said| said.refusal.clone());
        assert!(
            matches!(
                refused,
                Some(Error::Shape(ShapeError::WholeInMarkup { .. }))
            ),
            "{two}: {refused:?}"
        );
        // Another value is stored beside what the rule concludes, as beside any
        // rule, and who stores it is told.
        let (_, said) = notebook.submit("(assert (s:1 :shop/two {:in 1}))").await?;
        assert!(
            matches!(said.as_slice(), [said] if said.message.contains("a rule puts it together")),
            "{two}: {said:?}"
        );
    }
    Ok(())
}

/// A rule that gathers from another's value what is never there, a field the
/// value doesn't have or a layer it isn't in, is taken by the program that knows
/// the other rule as by any other, and both find nothing.
#[dialog_common::test]
async fn it_finds_nothing_where_another_rule_holds_nothing() -> Result<()> {
    const CLAIMED: &str = "(concept :list/name :the app.list/name :as text)
        (concept :list/shape :the app.list/shape :as any)
        (concept :list/again :the app.list/again :as any)";
    for read in [
        "(?l :list/shape* {:zz ?v})",
        "(?l :list/shape* ?v :in :session)",
    ] {
        let mut opened = Notebook::open_branches(&["main", "main"])
            .await?
            .into_iter();
        let (Some(mut author), Some(mut other)) = (opened.next(), opened.next()) else {
            bail!("two notebooks");
        };
        author
            .submit(&format!("{CLAIMED} (assert (l:1 :list/name \"L\"))"))
            .await?;
        author
            .submit(
                "(rule (deduce (?l :list/shape {:r [... (distinct ?n)]}))
                   (?l :list/name _) (?l :list/name* ?n))",
            )
            .await?;
        other.branch.refresh(&other.operator).await?;
        other.submit(CLAIMED).await?;
        let rule = format!(
            "(rule (deduce (?l :list/again {{:got [... (distinct ?v)]}})) (?l :list/name _) {read})"
        );
        let refused = |checked: Checked| checked.refusals().next().map(|said| said.message.clone());
        assert_eq!(refused(other.check(&rule)), None, "{read}, another program");
        assert_eq!(refused(author.check(&rule)), None, "{read}, the author");
        author.submit(&rule).await?;
        other.branch.refresh(&other.operator).await?;
        for (who, notebook) in [("author", &mut author), ("other", &mut other)] {
            let (rows, said) = notebook.submit("(l:1 :list/again ?x)").await?;
            assert_eq!(
                rows,
                ["(l:1 :list/again {:got []})"],
                "{who} {read}: {said:?}"
            );
        }
    }
    Ok(())
}
