//! The relation a select's head fold is laid in is named by what it
//! gathers (#1197): every order of the premises and every naming of the
//! variables gives one name, and two selects that answer differently
//! never share one. Selects of one name are answered, and subscribed to,
//! side by side.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Result, anyhow, ensure};
use dialog_notation::compiler::check;
use dialog_notation::live::{Live, Standing};
use dialog_notation::{Analyzer, Query, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/spellings.rs"]
mod spellings;
use spellings::spellings;

const CLAIMS: &str = "
    (concept :c/v :the xyz.c/v :as integer)
    (concept :c/w :the xyz.c/w :as integer)
    (concept :c/f :the xyz.c/f :as float)
    (concept :c/knows :the xyz.c/knows :as entity)
    (concept :c/name :the xyz.c/name :as text)
    (concept :c/tag :the xyz.c/tag :as any)
    (concept :out/m :the xyz.out/m :as integer)
    (concept :out/again :the xyz.out/m :as integer)";

fn analyzer() -> Result<Analyzer> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&analyzer, CLAIMS);
    analyzer.applied(&checked);
    let refusals: Vec<_> = checked.refusals().collect();
    assert!(refusals.is_empty(), "{refusals:?}");
    Ok(analyzer)
}

/// The query of each select of `text`.
fn queries(analyzer: &Analyzer, text: &str) -> Result<Vec<Query>> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{text}: {}", refused.message));
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .collect())
}

/// The relation the fold of `query` is laid in, and the identity of the
/// rule laid there.
fn named(query: &Query) -> Result<(String, String)> {
    let [rule] = query.laid.as_slice() else {
        return Err(anyhow!("one fold laid: {:?}", query.laid));
    };
    let fields = rule.concluded();
    let [field] = fields.as_slice() else {
        return Err(anyhow!("one relation concluded: {rule:?}"));
    };
    Ok((
        field.descriptor().the().to_string(),
        rule.this().to_string(),
    ))
}

fn name(analyzer: &Analyzer, select: &str) -> Result<(String, String)> {
    let queries = queries(analyzer, select)?;
    let [query] = queries.as_slice() else {
        return Err(anyhow!("one select: {select}"));
    };
    named(query)
}

/// Each select's head and its premises.
const SELECTS: &[(&str, &[&str])] = &[
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &["(?t :c/v* ?v)"],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &["(?t :c/v* ?v)", "(?t :c/name ?n)", "(?v > 3)"],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (min ?n)})) %)",
        &["(?t :c/v* ?a)", "(?t :c/w* ?b)", "(?n = ?a)", "(?n = ?b)"],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?n)})) %)",
        &[
            "(?t :c/v* ?a)",
            "(?t :c/w* ?b)",
            "({:of ?a :with ?b} math-sum ?n)",
        ],
    ),
    // Premises alike but for how their variables join them.
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &[
            "(?t :c/knows* ?a)",
            "(?a :c/knows* ?b)",
            "(?b :c/knows* ?t)",
            "(?b :c/v* ?v)",
        ],
    ),
    // Alike in every way, so no order tells them apart.
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &[
            "(?t :c/knows* ?a)",
            "(?t :c/knows* ?b)",
            "(?a :c/v* ?v)",
            "(?b :c/v* ?v)",
        ],
    ),
    (
        "(query (deduce (my:row :my/row* {:m (max ?v)})) %)",
        &["(c:1 :c/v* ?v)", "(?o :c/w* ?v)"],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t :f (max ?v)})) %)",
        &["(?t :c/f* ?v)", "(?t :c/f* 1.0)", "(?t :c/v* 1)"],
    ),
    // Premises alike but for the type of one number, which a rule's
    // identity holds as one value.
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &["(?t :c/v* ?v)", "(?t :c/tag* 1)", "(?t :c/tag* 1.0)"],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &["(?t :c/v* ?v)", "(?v > 1)", "(?v > 1.0)"],
    ),
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &[
            "(?t :c/v* ?v) (?t :c/f* ?f)",
            "({:of ?f :with 1} math-sum ?a)",
            "({:of ?f :with 1.0} math-sum ?b)",
        ],
    ),
    // The type of one number tells apart the variables beside it.
    (
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &[
            "(?t :c/v* ?v)",
            "(?t :c/knows* ?a) (?t :c/knows* ?b)",
            "(?a :c/tag* 1)",
            "(?b :c/tag* 1.0)",
        ],
    ),
];

/// Every order of a select's premises, as written and renamed, lays one
/// rule in one relation.
#[dialog_common::test]
fn it_names_a_head_fold_alike_in_every_order_and_naming() -> Result<()> {
    let analyzer = analyzer()?;
    let mut names = BTreeMap::new();
    for (form, premises) in SELECTS {
        let mut found = BTreeSet::new();
        for (select, _) in spellings(form, premises) {
            found.insert(name(&analyzer, &select)?);
        }
        assert_eq!(found.len(), 1, "{form} {premises:?}: {found:?}");
        for name in found {
            let other = names.insert(name, (form, premises));
            assert!(other.is_none(), "{form} {premises:?} and {other:?}");
        }
    }
    Ok(())
}

/// An equality says one thing whichever side is written first.
#[dialog_common::test]
fn it_names_a_head_fold_alike_whichever_side_of_a_tie_is_first() -> Result<()> {
    let analyzer = analyzer()?;
    let tied = |tie: &str| {
        let select = format!(
            "(query (deduce (my:row :my/row* [?t (max ?v)])) (?t :c/v* ?a) (?t :c/w* ?b) {tie})"
        );
        name(&analyzer, &select).map(|(name, _)| name)
    };
    let one = tied("(?v = ?a) (?v = ?b)")?;
    for other in [
        "(?a = ?v) (?v = ?b)",
        "(?v = ?a) (?b = ?v)",
        "(?b = ?v) (?a = ?v)",
    ] {
        assert_eq!(tied(other)?, one, "{other}");
    }
    Ok(())
}

/// A number tied to a variable is the number written in the variable's place,
/// and a number read through a type is what the type makes of it, `1` or `1.0`
/// alike for a float.
#[dialog_common::test]
fn it_names_a_head_fold_alike_however_its_number_is_written() -> Result<()> {
    let analyzer = analyzer()?;
    let with = |premises: &str| {
        let select =
            format!("(query (deduce (my:row :my/row* [?t (max ?v)])) (?t :c/v* ?v) {premises})");
        name(&analyzer, &select)
    };
    for (one, other) in [
        (
            "(?t :c/tag* 1) (?t :c/tag* 1.0)",
            "(?t :c/tag* ?x) (?t :c/tag* ?y) (?x = 1) (?y = 1.0)",
        ),
        ("(?t :c/f* 1)", "(?t :c/f* 1.0)"),
    ] {
        assert_eq!(with(one)?, with(other)?, "{one} and {other}");
    }
    Ok(())
}

/// Where a select stands in its document, and what stands beside it, is
/// no part of its fold's name.
#[dialog_common::test]
fn it_names_a_head_fold_alike_wherever_its_select_stands() -> Result<()> {
    let analyzer = analyzer()?;
    let one =
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/name ?n))";
    let two = "(query (deduce (my:row :my/row* {:t ?t :k (min ?v)})) (?t :c/w* ?v))";
    let alone = [name(&analyzer, one)?, name(&analyzer, two)?];
    for (text, order) in [
        (format!("{one} {two}"), [0, 1]),
        (format!("{two} {one}"), [1, 0]),
    ] {
        let queries = queries(&analyzer, &text)?;
        assert_eq!(queries.len(), 2, "{text}");
        for (query, at) in queries.iter().zip(order) {
            assert_eq!(named(query)?, alone[at], "{text}");
        }
    }
    Ok(())
}

/// Selects that answer differently fold different relations: by another
/// word, by another subject, over premises that read, join, compare or hold
/// something else.
#[dialog_common::test]
fn it_names_head_folds_of_different_meanings_apart() -> Result<()> {
    let analyzer = analyzer()?;
    let mut names = BTreeMap::new();
    for select in [
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v))",
        "(query (deduce (my:row :my/row* {:t ?t :m (min ?v)})) (?t :c/v* ?v))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/w* ?v))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/w* ?w))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/w* ?v))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/w* 1))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/w* 2))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?v > 1))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?v < 1))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/f* 1))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v*! ?v))",
        "(query (deduce (my:row :my/row* {:m (max ?v)})) (c:1 :c/v* ?v))",
        "(query (deduce (my:row :my/row* {:m (max ?v)})) (c:2 :c/v* ?v))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/knows* ?a) (?a :c/v* ?v))",
        "(query (deduce (my:row :my/row* {:a ?a :m (max ?v)})) (?t :c/knows* ?a) (?a :c/v* ?v))",
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?a :c/knows* ?t) (?a :c/v* ?v))",
    ] {
        let other = names.insert(name(&analyzer, select)?, select);
        assert!(other.is_none(), "{select} and {other:?}");
    }
    Ok(())
}

const FACTS: &str = "
    (assert (c:1 :c/v* 3))
    (assert (c:1 :c/v* 5))
    (assert (c:1 :c/w* 5))
    (assert (c:2 :c/v* 7))
    (assert (c:2 :c/w* 8))
    (assert (c:1 :c/name \"one\"))
    (assert (c:2 :c/name \"two\"))";

/// Selects of one fold in one document are each answered in full, as
/// each is alone: spelled apart, and spelled alike.
#[dialog_common::test]
async fn it_answers_selects_of_one_fold_side_by_side() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    let one =
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/name ?n))";
    let alone = notebook.submit(one).await?.0;
    assert_eq!(alone, ["{:t c:1 :m 5}", "{:t c:2 :m 7}"]);
    for (form, premises) in [(
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) %)",
        &["(?t :c/v* ?v)", "(?t :c/name ?n)"],
    )] {
        for (other, _) in spellings(form, premises) {
            let mut both = notebook.submit(&format!("{one} {other}")).await?.0;
            both.dedup();
            assert_eq!(both, alone, "{one} {other}");
            // The second is answered though nothing is said of the first.
            assert_eq!(notebook.submit(&other).await?.0, alone, "{other}");
        }
    }
    let other =
        "(query (deduce (my:row :my/row* {:s ?s :m (max ?x)})) (?s :c/name ?y) (?s :c/v* ?x))";
    let both = notebook.submit(&format!("{one} {other}")).await?.0;
    assert_eq!(
        both,
        [
            "{:s c:1 :m 5}",
            "{:s c:2 :m 7}",
            "{:t c:1 :m 5}",
            "{:t c:2 :m 7}"
        ],
        "each select is answered"
    );
    Ok(())
}

/// A select is answered as it is written: two of one meaning that say it
/// under two names are each answered, whether they fold or not, and only one
/// written again is a repeat of the first.
#[dialog_common::test]
async fn it_answers_each_select_of_two_names() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    notebook.submit("(assert (c:3 :out/m 4))").await?;
    for (one, other, rows) in [
        (
            "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v))",
            "(query (deduce (my:row :my/row* {:t ?t :again (max ?v)})) (?t :c/v* ?v))",
            vec!["{:t c:1 :m 5}", "{:t c:2 :m 7}"],
        ),
        (
            "(?t :out/m ?v)",
            "(?t :out/again ?v)",
            vec!["(c:3 :out/m 4)"],
        ),
    ] {
        let again: Vec<String> = rows
            .iter()
            .map(|row| {
                row.replace(":m ", ":again ")
                    .replace(":out/m", ":out/again")
            })
            .collect();
        assert_eq!(notebook.submit(one).await?.0, rows, "{one}");
        assert_eq!(notebook.submit(other).await?.0, again, "{other}");
        let mut each: Vec<String> = rows.iter().map(row::value).chain(again).collect();
        each.sort();
        for text in [format!("{one} {other}"), format!("{other} {one}")] {
            assert_eq!(notebook.submit(&text).await?.0, each, "{text}");
        }
        assert_eq!(notebook.submit(&format!("{one} {one}")).await?.0, rows);
    }
    Ok(())
}

async fn polled<E: dialog_notation::live::Reader>(
    standing: &mut Standing,
    env: &E,
) -> Result<Vec<String>> {
    let answers = standing
        .poll(env)
        .await?
        .ok_or_else(|| anyhow!("nothing moved"))?;
    let mut answers: Vec<String> = answers.iter().map(row::value).collect();
    answers.sort();
    Ok(answers)
}

/// Two subscriptions of one fold hold one laid rule between them: each is
/// kept current, and one let go leaves the other its rule. A third whose
/// fold is another is kept apart.
#[dialog_common::test]
async fn it_keeps_subscriptions_of_one_fold_side_by_side() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    let one = notebook.select(
        "(query (deduce (my:row :my/row* {:t ?t :m (max ?v)})) (?t :c/v* ?v) (?t :c/name ?n))",
    )?;
    let two = notebook.select(
        "(query (deduce (my:row :my/row* {:t ?s :m (max ?x)})) (?s :c/name ?y) (?s :c/v* ?x))",
    )?;
    let least = notebook.select(
        "(query (deduce (my:row :my/row* {:t ?t :m (min ?v)})) (?t :c/v* ?v) (?t :c/name ?n))",
    )?;
    ensure!(named(&one)? == named(&two)?, "one fold");
    ensure!(named(&one)? != named(&least)?, "two folds");
    let live = Live::new(notebook.branch.clone());
    let env = notebook.operator.clone();
    let mut first = live.standing(&one)?;
    let mut second = live.standing(&two)?;
    let mut third = live.standing(&least)?;
    let greatest = ["{:t c:1 :m 5}", "{:t c:2 :m 7}"];
    assert_eq!(polled(&mut first, &env).await?, greatest);
    assert_eq!(polled(&mut second, &env).await?, greatest);
    assert_eq!(
        polled(&mut third, &env).await?,
        ["{:t c:1 :m 3}", "{:t c:2 :m 7}"]
    );
    notebook.submit("(assert (c:2 :c/v* 9))").await?;
    let greatest = ["{:t c:1 :m 5}", "{:t c:2 :m 9}"];
    assert_eq!(polled(&mut first, &env).await?, greatest);
    assert_eq!(polled(&mut second, &env).await?, greatest);
    drop(first);
    notebook.submit("(assert (c:1 :c/v* 1))").await?;
    notebook.submit("(assert (c:1 :c/v* 11))").await?;
    assert_eq!(
        polled(&mut second, &env).await?,
        ["{:t c:1 :m 11}", "{:t c:2 :m 9}"]
    );
    assert_eq!(
        polled(&mut third, &env).await?,
        ["{:t c:1 :m 1}", "{:t c:2 :m 7}"]
    );
    Ok(())
}
