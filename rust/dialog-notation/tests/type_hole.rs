//! An undeclared value type is a type hole that usage narrows (#1071).
//!
//! A variable's type is what every use of it holds. A read of a relation
//! whose claim declares a type adds that type; a read of one claimed as
//! `any` adds nothing. So `(?p :a/any ?v) (?q :r/f32 ?v)` reads `?v` as
//! `float32` in both reads, whatever order the premises are written in,
//! and arithmetic of such a variable is computed in that type. Two
//! declared number types on one variable, or a number written out that
//! the type does not hold, are still refused at the check. A variable
//! nothing narrows reads values as stored.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::{Analyzer, Error, check};
use dialog_query::Value;
use dialog_query::query::Output as _;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:a/any any) :xyz.a/any)
(claim (:a/f32 float32) :xyz.a/f32)
(claim (:a/i integer) :xyz.a/i)
(claim (:a/n natural) :xyz.a/n)
(claim (:a/f float) :xyz.a/f)
(claim (:a/f64 float64) :xyz.a/f64)
(claim (:a/t text) :xyz.a/t)
(claim (:r/f32 float32) :xyz.r/f32)
(claim (:r/i integer) :xyz.r/i)
(claim (:dst/any any) :xyz.dst/any)
(claim (:app/page {:html any}) :xyz.app/page)"#;

/// The refusals of `document` checked after [`CLAIMS`].
fn refusals(document: &str) -> Vec<Error> {
    let mut analyzer = Analyzer::new().expect("an analyzer");
    assert!(check(&mut analyzer, CLAIMS).refusals().next().is_none());
    check(&mut analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect()
}

/// A notebook holding [`CLAIMS`] and each `(the, of, is)` written through
/// the engine's own spelling, as a peer's facts arrive.
async fn notebook(facts: &[(&str, &str, Value)]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let mut statements = Vec::new();
    for (the, of, is) in facts {
        statements.push(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                the.to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is: is.clone(),
            cardinality: Some(dialog_query::Cardinality::One),
        });
    }
    notebook
        .branch
        .transact(|mut transaction| {
            let statements = statements.clone();
            async move {
                for statement in statements {
                    transaction = transaction.assert(statement);
                }
                Ok::<_, dialog_repository::CommitError>(transaction)
            }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    Ok(notebook)
}

/// The issue's case: a relation with no declared type holds `0.1` and
/// `0.5` for x:2 and x:4; a `float32` relation holds them for y:1 and y:2,
/// and for x:2 and x:4 on a relation of their own.
async fn floats() -> Result<Notebook> {
    notebook(&[
        ("xyz.a/any", "x:2", Value::Float(0.1)),
        ("xyz.a/any", "x:4", Value::Float(0.5)),
        ("xyz.r/f32", "y:1", Value::Float(0.1)),
        ("xyz.r/f32", "y:2", Value::Float(0.5)),
        ("xyz.a/f32", "x:2", Value::Float(0.1)),
        ("xyz.a/f32", "x:4", Value::Float(0.5)),
    ])
    .await
}

/// Every entity `x:…` or `y:…` named in `rows`, each once.
fn named(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .flat_map(|row| {
            row.split(|c: char| c.is_whitespace() || "(){}[]".contains(c))
                .filter(|word| word.starts_with("x:") || word.starts_with("y:"))
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .collect()
}

fn set(subjects: &[&str]) -> BTreeSet<String> {
    subjects.iter().map(|subject| subject.to_string()).collect()
}

/// The rows `read` answers, none refused.
async fn answered(notebook: &mut Notebook, read: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(read).await?;
    assert!(
        said.iter().all(|said| said.refusal.is_none()),
        "{read}: {said:?}"
    );
    Ok(rows)
}

/// The page a subscription to `select`, a select of a view's markup,
/// kept on `notebook`'s branch, draws on its first frame.
async fn drawn(notebook: &mut Notebook, select: &str) -> Result<String> {
    let mut page = notebook
        .page(select, dialog_html::StringHost::default())
        .await?;
    notebook.frame(&mut page).await?;
    Ok(page.html.host().html())
}

/// Every spelling of a read of no declared type joined with a `float32`
/// read answers both values, `0.1` and `0.5`, in every order of its
/// premises: by one variable across two subjects, by one variable on one
/// subject, and by two variables a `=` ties. A rule concludes both in
/// every order; a select, whose first premise must read a relation,
/// reports the rows of its first read. Before, the check took the
/// undeclared read for a type of its own.
#[dialog_common::test]
async fn it_answers_every_spelling_of_a_hole_joined_with_float32_alike() -> Result<()> {
    let mut wrong = Vec::new();
    for premises in [
        ["(?p :a/any ?v)", "(?q :r/f32 ?v)", ""],
        ["(?p :a/any ?v)", "(?p :a/f32 ?v)", ""],
        ["(?p :a/any ?v)", "(?q :r/f32 ?w)", "(?v = ?w)"],
        ["(?p :a/any ?v)", "(?q :r/f32 ?w)", "(?w = ?v)"],
    ] {
        for order in [
            [0, 1, 2],
            [1, 0, 2],
            [2, 0, 1],
            [1, 2, 0],
            [2, 1, 0],
            [0, 2, 1],
        ] {
            let body = order
                .iter()
                .map(|at| premises[*at])
                .filter(|premise| !premise.is_empty())
                .collect::<Vec<_>>()
                .join(" ");
            let mut notebook = floats().await?;
            let deduce = format!("(deduce (?p :dst/any ?v) {body})");
            let refused = refusals(&deduce);
            if !refused.is_empty() {
                wrong.push(format!("{deduce}: refused {refused:?}"));
                continue;
            }
            answered(&mut notebook, &deduce).await?;
            let mut concluded = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
            concluded.sort();
            // Each value read through `float32`, the same rows in every
            // spelling and order.
            if concluded != ["(x:2 :dst/any 0.10000000149011612)", "(x:4 :dst/any 0.5)"] {
                wrong.push(format!("{deduce}: {concluded:?}"));
            }
            let first = order
                .iter()
                .map(|at| premises[*at])
                .find(|premise| !premise.is_empty())
                .unwrap_or_default();
            if first.contains(" = ") {
                continue;
            }
            let select = format!("(select {body})");
            let refused = refusals(&select);
            if !refused.is_empty() {
                wrong.push(format!("{select}: refused {refused:?}"));
                continue;
            }
            let expected = match first.contains(":r/f32") {
                true => set(&["y:1", "y:2"]),
                false => set(&["x:2", "x:4"]),
            };
            let found = answered(&mut notebook, &select).await?;
            if named(&found) != expected || found.len() != 2 {
                wrong.push(format!("{select}: {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A view drawing the joined value draws both values, each read through
/// `float32`: a subscription to its markup answers as the rule does.
#[dialog_common::test]
async fn it_subscribes_to_a_hole_joined_with_float32() -> Result<()> {
    for body in [
        "(?p :a/any ?v) (?q :r/f32 ?w) (?v = ?w)",
        "(?q :r/f32 ?w) (?w = ?v) (?p :a/any ?v)",
        "(?q :r/f32 ?v) (?p :a/any ?v)",
    ] {
        let mut notebook = floats().await?;
        answered(
            &mut notebook,
            &format!("(deduce (?p :app/page {{:html [:p ?v]}}) {body})"),
        )
        .await?;
        let html = drawn(&mut notebook, "(select (?p :app/page {:html ?h}))").await?;
        assert!(
            html.matches("<p>").count() == 2 && html.contains("0.5") && html.contains("0.1"),
            "{body}: {html}"
        );
    }
    Ok(())
}

/// A number written out meets a stored value alike: `0.1` tied to a
/// variable a `float32` read narrows is the `float32` nearest it, whether
/// the variable is read only as `float32` or also from a relation of no
/// declared type, and in a concept's field as in the select.
#[dialog_common::test]
async fn it_meets_a_number_written_out_as_a_stored_one() -> Result<()> {
    let mut notebook = floats().await?;
    for select in [
        "(select (?p :a/f32 ?v) (?v = 0.1))",
        "(select (?p :a/any ?v) (?p :a/f32 ?v) (?v = 0.1))",
        "(select (?p :a/f32 ?v) (?p :a/any ?v) (?v = 0.1))",
    ] {
        assert!(
            refusals(select).is_empty(),
            "{select}: {:?}",
            refusals(select)
        );
        let found = named(&answered(&mut notebook, select).await?);
        assert_eq!(found, set(&["x:2"]), "{select}");
    }
    // In a rule, in every order, the number first included.
    for body in [
        "(?p :a/any ?v) (?p :a/f32 ?v) (?v = 0.1)",
        "(?v = 0.1) (?p :a/any ?v) (?p :a/f32 ?v)",
        "(?p :a/f32 ?v) (?v = 0.1) (?p :a/any ?v)",
        "(?p :a/any ?v) (?p :a/f32 ?w) (?w = ?v) (?v = 0.1)",
    ] {
        let mut notebook = floats().await?;
        answered(&mut notebook, &format!("(deduce (?p :dst/any ?v) {body})")).await?;
        let found = named(&answered(&mut notebook, "(select (?p :dst/any ?v))").await?);
        assert_eq!(found, set(&["x:2"]), "{body}");
    }
    for (name, concept) in [
        (
            ":c/k",
            "(concept (?p :c/k {:x ?x}) (?p :a/any ?x) (?p :a/f32 ?x))",
        ),
        (
            ":c/j",
            "(concept (?p :c/j {:x ?x}) (?p :a/f32 ?x) (?p :a/any ?x))",
        ),
    ] {
        answered(&mut notebook, concept).await?;
        for read in [
            format!("(select (?p {name} {{:x 0.1}}))"),
            format!("(select (?p {name} {{:x ?x}}) (?x = 0.1))"),
        ] {
            let document = format!("{concept} {read}");
            assert!(
                refusals(&document).is_empty(),
                "{document}: {:?}",
                refusals(&document)
            );
            let found = named(&answered(&mut notebook, &read).await?);
            assert_eq!(found, set(&["x:2"]), "{read}");
        }
    }
    Ok(())
}

/// Arithmetic of a variable read from a relation of no declared type and
/// from a `float32` one is computed in `float32`, in a select and in a
/// rule, in every order: `0.5 + 1` is `1.5`.
#[dialog_common::test]
async fn it_computes_arithmetic_of_a_narrowed_hole_in_the_narrowed_type() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/any", "x:1", Value::Float(0.5)),
        ("xyz.a/f32", "x:1", Value::Float(0.5)),
        ("xyz.r/f32", "x:1", Value::Float(1.5)),
        ("xyz.a/any", "x:2", Value::Float(0.25)),
        ("xyz.a/f32", "x:2", Value::Float(0.25)),
        ("xyz.r/f32", "x:2", Value::Float(9.0)),
    ])
    .await?;
    for body in [
        "(?p :a/any ?x) (?p :a/f32 ?x) (?p :r/f32 ?r) ({:of ?x :with 1} math/sum ?r)",
        "(?p :a/f32 ?x) (?p :a/any ?x) (?p :r/f32 ?r) ({:of ?x :with 1} math/sum ?r)",
        "(?p :r/f32 ?r) ({:of ?x :with 1} math/sum ?r) (?p :a/any ?x) (?p :a/f32 ?x)",
    ] {
        let select = format!("(select {body})");
        assert!(
            refusals(&select).is_empty(),
            "{select}: {:?}",
            refusals(&select)
        );
        let found = named(&answered(&mut notebook, &select).await?);
        assert_eq!(found, set(&["x:1"]), "{select}");
    }
    for order in [
        "({:of ?x :with 1} math/sum ?r) (?p :a/any ?x) (?p :a/f32 ?x)",
        "(?p :a/f32 ?x) ({:of ?x :with 1} math/sum ?r) (?p :a/any ?x)",
    ] {
        let mut notebook = notebook_with(&format!("(deduce (?p :dst/any ?r) {order})")).await?;
        let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
        assert_eq!(rows, ["(x:1 :dst/any 1.5)"], "{order}: {rows:?}");
    }
    let mut notebook = notebook_with(
        "(deduce (?p :dst/any ?r) (?p :a/any ?x) (?p :a/f32 ?x) ({:of ?x :with 1} math/sum ?r))",
    )
    .await?;
    let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(rows, ["(x:1 :dst/any 1.5)"], "{rows:?}");
    Ok(())
}

/// A notebook holding x:1 as `0.5` in a relation of no declared type and
/// in a `float32` one, and the rule `rule`.
async fn notebook_with(rule: &str) -> Result<Notebook> {
    let mut notebook = notebook(&[
        ("xyz.a/any", "x:1", Value::Float(0.5)),
        ("xyz.a/f32", "x:1", Value::Float(0.5)),
    ])
    .await?;
    answered(&mut notebook, rule).await?;
    Ok(notebook)
}

/// Whether a refusal is the variant a case expects.
type Expected = dyn Fn(&Error) -> bool;

/// What still contradicts is refused at the check, and a rule so refused
/// is not installed: arithmetic of a variable two declared number types
/// read, also beside a read of no declared type, as `Mistyped`, as
/// before; the same through a `=`, as `Unsupported` in a select and as
/// the joined body in a deduce, which is closed over it; a fraction added to
/// a variable an integer read narrows, as `Mistyped`; and a `float32`
/// sum read as an integer, as `Unsupported`.
#[dialog_common::test]
async fn it_refuses_what_still_contradicts_at_the_check() -> Result<()> {
    let mistyped = |error: &Error| matches!(error, Error::Mistyped(_));
    let unsupported = |error: &Error| matches!(error, Error::Unsupported(_));
    // A deduce is closed over its `=` as a rule is (#1078), so the tied
    // body is the joined one there and refused as it is, `Mistyped`; a
    // select, which is not closed, refuses the tie as `Unsupported`.
    let tied = |error: &Error| matches!(error, Error::Unsupported(_) | Error::Mistyped(_));
    let mut wrong = Vec::new();
    let cases: [(&str, &Expected); 5] = [
        (
            "(?p :a/f32 ?x) (?p :a/i ?x) ({:of ?x :with 1} math/sum ?r)",
            &mistyped,
        ),
        (
            "(?p :a/any ?x) (?p :a/f32 ?x) (?p :a/i ?x) ({:of ?x :with 1} math/sum ?r)",
            &mistyped,
        ),
        (
            "(?p :a/any ?x) (?p :a/f32 ?y) (?p :a/i ?x) (?x = ?y) ({:of ?x :with 1} math/sum ?r)",
            &tied,
        ),
        (
            "(?p :a/any ?x) (?p :a/i ?x) ({:of ?x :with 0.5} math/sum ?r)",
            &mistyped,
        ),
        (
            "(?p :a/any ?x) (?p :r/i ?r) ({:of ?x :with 1} math/sum ?r) (?p :a/f32 ?x)",
            &unsupported,
        ),
    ];
    for (body, expected) in cases {
        for document in [
            format!("(select {body})"),
            format!("(deduce (?p :dst/any ?p) {body})"),
        ] {
            let refused = refusals(&document);
            if !matches!(refused.as_slice(), [error] if expected(error)) {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    let mut notebook = notebook(&[
        ("xyz.a/any", "x:1", Value::Float(0.5)),
        ("xyz.a/f32", "x:1", Value::Float(0.5)),
        ("xyz.a/i", "x:1", Value::SignedInt(1)),
    ])
    .await?;
    let submitted = notebook
        .submit(
            "(deduce (?p :dst/any ?r) (?p :a/f32 ?x) (?p :a/i ?x) \
             ({:of ?x :with 1} math/sum ?r))",
        )
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .err()
                .and_then(|error| error.downcast_ref::<Error>()),
            Some(Error::Mistyped(_))
        ),
        "{:?}",
        submitted.map(|(rows, _)| rows)
    );
    assert!(
        answered(&mut notebook, "(select (?p :dst/any ?v))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// A variable nothing narrows reads values as stored: a select of a
/// relation of no declared type answers a natural, an integer and a
/// float as each is.
#[dialog_common::test]
async fn it_reads_an_unnarrowed_hole_as_stored() -> Result<()> {
    let mut notebook = notebook(&[
        ("xyz.a/any", "x:1", Value::UnsignedInt(2)),
        ("xyz.a/any", "x:2", Value::SignedInt(-2)),
        ("xyz.a/any", "x:3", Value::Float(0.1)),
    ])
    .await?;
    let mut rows = answered(&mut notebook, "(select (?p :a/any ?v))").await?;
    rows.sort();
    assert_eq!(
        rows,
        ["(x:1 :a/any 2)", "(x:2 :a/any -2)", "(x:3 :a/any 0.1)"],
        "{rows:?}"
    );
    Ok(())
}

/// A relation of no declared type holding `2.5`, read through a variable
/// an integer read narrows, is read as the integer `2` (a type's view
/// rounds down, R69), in either premise order: a value the integer read
/// binds is found among the stored numbers the narrowed read reads as it,
/// so the join holds of `2.5` and `2` whichever read binds `?v` first,
/// and whatever the variables are named.
#[dialog_common::test]
async fn it_reads_a_fraction_through_an_integer_narrowed_hole_as_the_lens_does() -> Result<()> {
    for (body, head) in [
        ("(?p :a/any ?v) (?q :r/i ?v)", "?p :h/v* ?q"),
        ("(?q :r/i ?v) (?p :a/any ?v)", "?p :h/v* ?q"),
        ("(?a :a/any ?n) (?b :r/i ?n)", "?a :h/v* ?b"),
        ("(?b :r/i ?n) (?a :a/any ?n)", "?a :h/v* ?b"),
    ] {
        let mut notebook = notebook(&[
            ("xyz.a/any", "x:1", Value::Float(2.5)),
            ("xyz.r/i", "y:1", Value::SignedInt(2)),
        ])
        .await?;
        let (_, said) = notebook.submit("(claim (:h/v* any) :xyz.h/v)").await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let (_, said) = notebook
            .submit(&format!("(deduce ({head}) {body})"))
            .await?;
        assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
        let rows = answered(&mut notebook, "(select (?p :h/v* ?q))").await?;
        assert_eq!(rows, ["(x:1 :h/v* y:1)"], "{body}");
    }
    Ok(())
}

/// The rule `local` compiles to under [`CLAIMS`], each `(from, to)`
/// relation in it then swapped: what a peer of another build, or one
/// bypassing the check, stores.
fn stored_as_a_peer(local: &str, swaps: &[(&str, &str)]) -> Result<dialog_query::DeductiveRule> {
    use dialog_notation::Step;
    use dialog_notation::phase;
    let mut relations = phase::Relations::new();
    let refused = phase::declare(&phase::read(&format!("{CLAIMS}\n{local}"))?, &mut relations);
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    let mut stored = None;
    for form in phase::read(local)? {
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else {
            continue;
        };
        let primitive = phase::resolve(&core, &relations)
            .map_err(|(_, error)| error)?
            .primitive;
        for step in phase::compile(&primitive)?.steps {
            if let Step::Deduce(rule) = step {
                stored = Some(*rule);
            }
        }
    }
    let stored = stored.ok_or_else(|| anyhow::anyhow!("no rule compiled"))?;
    let mut json = serde_json::to_string(&stored)?;
    for (from, to) in swaps {
        anyhow::ensure!(json.contains(from), "{json}");
        json = json.replace(from, to);
    }
    Ok(serde_json::from_str(&json)?)
}

/// The rules set aside as quarantined on `notebook`'s branch.
async fn quarantined(notebook: &Notebook) -> Result<Vec<dialog_query::Entity>> {
    let predicate: dialog_query::ConceptDescriptor =
        serde_json::from_value(serde_json::json!({ "with": {
            "concept": { "the": "dialog.rule/quarantined", "as": "entity:" }
        }}))?;
    let mut terms = dialog_query::Parameters::new();
    terms.insert(
        "this".to_string(),
        dialog_query::Term::<dialog_query::types::Any>::var("this"),
    );
    terms.insert(
        "concept".to_string(),
        dialog_query::Term::<dialog_query::types::Any>::var("concept"),
    );
    let rows = notebook
        .branch
        .select(dialog_query::ConceptQuery { predicate, terms })
        .perform(&notebook.operator)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.get::<dialog_query::Entity>("this").ok())
        .collect())
}

/// As a peer: a stored rule summing a value read from a relation of no
/// declared type and a `float32` one, landed as a peer's rule arrives,
/// answers as the local rule does, `0.5 + 1 = 1.5`, is not set aside,
/// and every other read answers as before. (A peer's rule whose body no
/// type can read is set aside as `dialog.rule/invalid`, whatever its
/// shape: `dialog-repository`'s `head_type_tests`.)
#[dialog_common::test]
async fn it_answers_a_peers_rule_of_a_narrowed_hole() -> Result<()> {
    let local = "(deduce (?p :dst/any ?r) (?p :a/f32 ?x) (?p :r/f32 ?x) \
                 ({:of ?x :with 1} math/sum ?r))";
    let narrowed = stored_as_a_peer(local, &[("xyz.r/f32", "xyz.a/any")])?;
    let mut notebook = notebook(&[
        ("xyz.a/any", "x:1", Value::Float(0.5)),
        ("xyz.a/f32", "x:1", Value::Float(0.5)),
        ("xyz.a/i", "x:9", Value::SignedInt(-7)),
    ])
    .await?;
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        narrowed.clone().assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(rows, ["(x:1 :dst/any 1.5)"], "{rows:?}");
    assert_eq!(
        named(&answered(&mut notebook, "(select (?p :a/i ?x))").await?),
        set(&["x:9"])
    );
    let set_aside = quarantined(&notebook).await?;
    assert!(!set_aside.contains(&narrowed.this()), "{set_aside:?}");
    Ok(())
}

/// A hole tied to two typed variables takes both their types whatever
/// order the ties are written in: concluded into a `float32` or an
/// `integer` field it is `Mistyped` in every order, and into an `any`
/// field it is treated alike in every order. Before the fix the last tie
/// written won, so one order was refused and another accepted. (A
/// `float32` read tied to an `integer` one is accepted with or without
/// the hole, as before this change, and its rule and select disagree on
/// a stored fraction: filed apart, not pinned here.)
#[dialog_common::test]
fn it_types_a_hole_tied_to_two_typed_reads_alike_in_every_order() {
    let mut wrong = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    for head in [":r/f32", ":r/i", ":dst/any"] {
        for ties in [
            "(?v = ?w) (?v = ?u)",
            "(?v = ?u) (?v = ?w)",
            "(?u = ?v) (?w = ?v)",
        ] {
            let rule = format!(
                "(deduce (?p {head} ?v) (?p :a/any ?v) (?p :a/f32 ?w) (?p :a/i ?u) {ties})"
            );
            let refused = refusals(&rule);
            if head != ":dst/any" && !matches!(refused.as_slice(), [Error::Mistyped(_)]) {
                wrong.push(format!("{rule}: {refused:?}"));
            }
            if head == ":dst/any" {
                seen.push(format!("{refused:?}"));
            }
        }
    }
    if seen.iter().any(|said| *said != seen[0]) {
        wrong.push(format!(":dst/any: {seen:?}"));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// A number tied to a hole the check cannot read it through is refused
/// as before, `Unsupported`: a hole behind a concept's field, and a hole
/// read under `unless` beside one that must hold. Dialog-DB narrows
/// neither (a concept's field compares a number written into it exactly,
/// and #1073 does not narrow what must not hold), so the number would
/// meet the stored value exactly there and through `float32` elsewhere.
/// A hole read only under `unless` narrows nothing that must hold, and
/// is accepted as before.
#[dialog_common::test]
async fn it_refuses_a_number_tied_to_a_hole_it_cannot_read_through() -> Result<()> {
    let concept = "(concept (?p :c/u {:x ?x}) (?p :a/any ?x))";
    let mut wrong = Vec::new();
    for document in [
        format!("{concept} (select (?p :c/u {{:x ?v}}) (?p :a/f32 ?v) (?v = 0.1))"),
        format!("{concept} (select (?p :a/f32 ?v) (?p :c/u {{:x ?v}}) (?v = 0.1))"),
        format!("{concept} (select (?p :c/u {{:x ?v}}) (?p :a/f32 ?v) (?p :a/any ?v) (?v = 0.1))"),
        format!(
            "{concept} (select (?p :c/u {{:x ?v}}) (?p :a/f32 ?w) (?p :a/any ?v) (?v = ?w) \
             (?w = 0.1))"
        ),
        "(select (?p :a/any ?v) (?p :a/f32 ?v) (?v = 0.1) (unless (?p :a/any ?v)))".to_string(),
        "(select (?p :a/f32 ?v) (?p :a/any ?v) (?v = 0.1) (unless (?p :a/any ?v)))".to_string(),
        "(deduce (?p :dst/any ?v) (?p :a/any ?v) (?p :a/f32 ?v) (?v = 0.1) \
         (unless (?p :a/any ?v)))"
            .to_string(),
    ] {
        let refused = refusals(&document);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    let mut notebook = floats().await?;
    let select = "(select (?p :a/f32 ?v) (?v = 0.1) (unless (?p :a/any ?v)))";
    assert!(refusals(select).is_empty(), "{:?}", refusals(select));
    answered(&mut notebook, select).await?;
    Ok(())
}

/// A hole only arithmetic's result reads stays refused, as before:
/// `(?p :a/f32 ?a) ({:of ?a :with 1} math/sum ?w) (?q :a/any ?w)` is
/// `Unsupported`, by one variable and through `=`. Dialog-DB reads the
/// hole through the result's type where the formula must hold, and
/// compares exactly where it must not (`unless`, `!=`, #1073), so a
/// fraction stored under `any` would answer both ways.
#[dialog_common::test]
fn it_refuses_a_hole_only_arithmetic_narrows() {
    for select in [
        "(select (?p :a/f32 ?a) ({:of ?a :with 1} math/sum ?w) (?q :a/any ?w))",
        "(select (?p :a/f32 ?a) ({:of ?a :with 1} math/sum ?w) (?q :a/any ?v) (?v = ?w))",
    ] {
        let refused = refusals(select);
        assert!(
            matches!(refused.as_slice(), [Error::Unsupported(_)]),
            "{select}: {refused:?}"
        );
    }
}

/// `0.1` tied to a variable read as `any` and `integer` is no value of
/// both: refused at the check as `Refused`, in a select and a rule, and
/// the document refused keeps nothing it asserts.
#[dialog_common::test]
async fn it_refuses_a_number_the_narrowed_type_does_not_hold() -> Result<()> {
    for document in [
        "(select (?p :a/any ?v) (?p :a/i ?v) (?v = 0.1))",
        "(deduce (?p :dst/any ?v) (?p :a/any ?v) (?p :a/i ?v) (?v = 0.1))",
        "(deduce (?p :dst/any ?v) (?p :a/i ?v) (?p :a/any ?w) (?w = ?v) (?w = 0.1))",
    ] {
        let refused = refusals(document);
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)] if why.contains("no value is both")),
            "{document}: {refused:?}"
        );
    }
    let mut notebook = floats().await?;
    let submitted = notebook
        .submit(
            "(assert (x:9 :a/i 9))\n\
             (deduce (?p :dst/any ?v) (?p :a/any ?v) (?p :a/i ?v) (?v = 0.1))",
        )
        .await;
    assert!(
        matches!(
            submitted
                .as_ref()
                .map_err(|error| error.downcast_ref::<Error>()),
            Err(Some(Error::Refused(_)))
        ),
        "{submitted:?}"
    );
    assert!(
        answered(&mut notebook, "(select (x:9 :a/i ?v))")
            .await?
            .is_empty()
    );
    assert!(
        answered(&mut notebook, "(select (?p :dst/any ?v))")
            .await?
            .is_empty()
    );
    Ok(())
}

/// Refused now and accepted before: a hole tied by `=` to a `float32`
/// read, concluded into an `integer` field. It is refused as the same rule
/// written with one variable already was, `Mistyped` in both spellings.
#[dialog_common::test]
fn it_refuses_a_narrowed_hole_concluded_into_another_type_in_both_spellings() {
    for rule in [
        "(deduce (?p :r/i ?v) (?p :a/f32 ?w) (?p :a/any ?v) (?w = ?v))",
        "(deduce (?p :r/i ?v) (?p :a/f32 ?v) (?p :a/any ?v))",
    ] {
        let refused = refusals(rule);
        assert!(
            matches!(refused.as_slice(), [Error::Mistyped(_)]),
            "{rule}: {refused:?}"
        );
    }
}

/// As a peer: the rule a number tied to a narrowed hole compiles to, its
/// `any` read written through `float32`, landed as a peer's rule arrives,
/// answers as the local rule does.
#[dialog_common::test]
async fn it_answers_a_peers_rule_of_a_hole_tied_to_a_number() -> Result<()> {
    let local = "(deduce (?p :dst/any ?v) (?p :a/any ?v) (?p :a/f32 ?v) (?v = 0.1))";
    let stored = stored_as_a_peer(local, &[])?;
    let mut notebook = floats().await?;
    let mut changes = dialog_corpus::Changes::new();
    {
        use dialog_corpus::Statement as _;
        stored.clone().assert(&mut changes);
    }
    dialog_repository::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
    assert_eq!(named(&rows), set(&["x:2"]), "{rows:?}");
    assert!(!quarantined(&notebook).await?.contains(&stored.this()));
    Ok(())
}

/// A whole number tied to a hole an `integer` or `natural` read narrows
/// is refused as before, `Unsupported`: the hole reads a stored fraction
/// rounded down while the number matches it exactly, so `1` and `1.0`,
/// a select and a rule, would answer differently.
#[dialog_common::test]
fn it_refuses_a_number_tied_to_a_hole_a_whole_number_type_narrows() {
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/any ?v) (?p :a/i ?v) (?v = 1.0)",
        "(?p :a/i ?v) (?p :a/any ?v) (?v = 1)",
        "(?p :a/any ?v) (?p :a/i ?w) (?w = ?v) (?w = 1.0)",
    ] {
        for document in [
            format!("(select {body})"),
            format!("(deduce (?p :dst/any ?v) {body})"),
        ] {
            let refused = refusals(&document);
            if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Arithmetic of a hole that `unless` reads too, beside a read that must
/// hold, is refused as before, `Unsupported`: Dialog-DB reads the hole
/// through the narrowed type where it must hold and exactly under
/// `unless` (#1073), so a fact and its negation would both hold.
#[dialog_common::test]
fn it_refuses_arithmetic_of_a_hole_unless_reads_too() {
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/any ?x) (?p :a/f32 ?x) (unless (?p :a/any ?x)) ({:of ?x :with 1} math/sum ?r)",
        "(?p :a/f32 ?x) (?p :a/any ?x) (unless (?p :a/any ?x)) ({:of ?x :with 1} math/sum ?r)",
    ] {
        for document in [
            format!("(select {body})"),
            format!("(deduce (?p :dst/any ?r) {body})"),
        ] {
            let refused = refusals(&document);
            if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
                wrong.push(format!("{document}: {refused:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Through `float64`, a sized float, a number tied to a hole answers the
/// same in a `deduce` and a concept, as `1` and `1.0` and as
/// the range spelling: a stored `1.5` never meets `1`. Through an unsized
/// `float` it is refused as before, `Unsupported`: a rule and a concept
/// would compare the number exactly with the hole and meet `1.5`.
#[dialog_common::test]
async fn it_meets_a_tied_number_through_a_sized_float_hole_in_every_form() -> Result<()> {
    let facts = [
        ("xyz.a/any", "x:1", Value::UnsignedInt(1)),
        ("xyz.a/f64", "x:1", Value::Float(1.0)),
        ("xyz.a/any", "x:2", Value::Float(1.0)),
        ("xyz.a/f64", "x:2", Value::Float(1.0)),
        ("xyz.a/any", "x:5", Value::Float(1.5)),
        ("xyz.a/f64", "x:5", Value::Float(1.5)),
    ];
    let mut wrong = Vec::new();
    for body in [
        "(?p :a/f64 ?x) (?p :a/any ?x) (?x = 1)",
        "(?p :a/any ?x) (?p :a/f64 ?x) (?x = 1.0)",
        "(?x = 1) (?p :a/any ?x) (?p :a/f64 ?x)",
        "(?p :a/any ?x) (?p :a/f64 ?y) (?y = ?x) (?x = 1)",
        "(?p :a/any ?x) (?p :a/f64 ?x) (?x >= 1) (?x <= 1)",
    ] {
        for form in ["deduce"] {
            let mut notebook = notebook(&facts).await?;
            let document = format!("({form} (?p :dst/any ?x) {body})");
            if !refusals(&document).is_empty() {
                wrong.push(format!("{document}: {:?}", refusals(&document)));
                continue;
            }
            answered(&mut notebook, &document).await?;
            let rows = answered(&mut notebook, "(select (?p :dst/any ?v))").await?;
            if named(&rows) != set(&["x:1", "x:2"]) {
                wrong.push(format!("{document}: {rows:?}"));
            }
        }
        let mut notebook = notebook(&facts).await?;
        let concept = format!("(concept (?p :c/z {{:x ?x}}) {body})");
        answered(&mut notebook, &concept).await?;
        let rows = answered(&mut notebook, "(select (?p :c/z ?v))").await?;
        if named(&rows) != set(&["x:1", "x:2"]) {
            wrong.push(format!("{concept}: {rows:?}"));
        }
    }
    for document in [
        "(deduce (?p :dst/any ?x) (?p :a/f ?x) (?p :a/any ?x) (?x = 1))",
        "(deduce (?p :dst/any ?x) (?p :a/any ?x) (?p :a/f ?x) (?x = 1))",
        "(select (?p :a/f ?x) (?p :a/any ?x) (?x = 1))",
    ] {
        let refused = refusals(document);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// A hole behind a concept's field is not narrowed, as Dialog-DB does not
/// narrow it: a number written into such a field through `integer`,
/// `natural` or an unsized `float`, and arithmetic of it, are refused as
/// before, `Unsupported`; through `float32` a number written into the
/// field is read through the float and accepted.
#[dialog_common::test]
fn it_keeps_a_hole_behind_a_concepts_field_unnarrowed() {
    let mut wrong = Vec::new();
    for (concept, read) in [
        (
            "(concept (?p :c/ki {:x ?x}) (?p :a/any ?x) (?p :a/i ?x))",
            "(select (?p :c/ki {:x 1}))",
        ),
        (
            "(concept (?p :c/kf {:x ?x}) (?p :a/any ?x) (?p :a/f ?x))",
            "(select (?p :c/kf {:x 1.0}))",
        ),
        (
            "(concept (?p :c/u {:x ?x}) (?p :a/any ?x))",
            "(select (?p :c/u {:x ?v}) (?p :a/i ?v) ({:of ?v :with 1} math/sum ?r))",
        ),
    ] {
        let document = format!("{concept} {read}");
        let refused = refusals(&document);
        if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
            wrong.push(format!("{document}: {refused:?}"));
        }
    }
    let accepted = "(concept (?p :c/kf32 {:x ?x}) (?p :a/any ?x) (?p :a/f32 ?x)) \
                    (select (?p :c/kf32 {:x 0.1}))";
    if !refusals(accepted).is_empty() {
        wrong.push(format!("{accepted}: {:?}", refusals(accepted)));
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Entities x:1 to x:4 holding, in a relation of no declared type and in
/// two `float32` ones, `0.1` and `0.1f32` widened to 64 bits in every mix
/// (x:1 both `0.1`, x:2 both widened, x:3 `0.1` then widened, x:4 widened
/// then `0.1`), as a peer's facts arrive: through the `float32` lens all
/// four hold `0.1`. With `balanced`, 40 more entities hold `0.1` in the
/// `float32` relation alone and 40 the widened number in the other alone,
/// so the engine weighs the two reads alike and joins them by a merge.
async fn mixed_floats(balanced: bool) -> Result<Notebook> {
    let w = f64::from(0.1f32);
    let mut facts: Vec<(&str, String, Value)> = Vec::new();
    for (of, any, f32) in [
        ("x:1", 0.1, 0.1),
        ("x:2", w, w),
        ("x:3", 0.1, w),
        ("x:4", w, 0.1),
    ] {
        facts.push(("xyz.a/any", of.into(), Value::Float(any)));
        facts.push(("xyz.a/f32", of.into(), Value::Float(f32)));
        facts.push(("xyz.r/f32", of.into(), Value::Float(f32)));
    }
    if balanced {
        for at in 0..40 {
            facts.push(("xyz.a/f32", format!("z:{at}"), Value::Float(0.1)));
            facts.push(("xyz.a/any", format!("q:{at}"), Value::Float(w)));
        }
    }
    let facts: Vec<(&str, &str, Value)> = facts
        .iter()
        .map(|(the, of, is)| (*the, of.as_str(), is.clone()))
        .collect();
    notebook(&facts).await
}

/// A number written out tied to a hole a `float32` read narrows meets
/// every stored number `float32` reads as it, in a select, a `deduce`
/// and a concept alike, by `=` and by the range spelling, through
/// a tie, beside a second `float32` read and through the lens written
/// out: each answers x:1 to x:4. A concept makes the number
/// the value of every read, so the `float32` read is pinned to the stored
/// numbers reading as `0.1`; where the engine joined it with the hole's
/// read by a merge on the entity (the `balanced` data), it took the pinned
/// read for sorted on the entity, and answered only the entities whose
/// `float32` relation held `0.1` exactly, x:1 and x:4.
#[dialog_common::test]
async fn it_meets_a_tied_number_through_a_float32_hole_over_mixed_stored_numbers() -> Result<()> {
    let mut wrong = Vec::new();
    for balanced in [false, true] {
        for body in [
            "(?p :a/any ?v) (?p :a/f32 ?v) (?v = 0.1)",
            "(?p :a/f32 ?v) (?p :a/any ?v) (?v = 0.1)",
            "(?p :a/any ?v) (?p :a/f32 ?v) (?v >= 0.1) (?v <= 0.1)",
            "(?p :a/any ?v) (?p :a/f32 ?w) (?w = ?v) (?w = 0.1)",
            "(?p :a/any ?v) (?p :a/f32 ?v) (?p :r/f32 ?v) (?v = 0.1)",
            "(?p :a/any (float32 ?v)) (?p :a/f32 ?v) (?v = 0.1)",
            "(?p :a/f32 ?v) (?p :r/f32 ?v) (?v = 0.1)",
        ] {
            for form in ["select", "deduce", "concept"] {
                let mut notebook = mixed_floats(balanced).await?;
                let rows = match form {
                    "select" => answered(&mut notebook, &format!("(select {body})")).await?,
                    "concept" => {
                        let concept = format!("(concept (?p :c/z {{:x ?v}}) {body})");
                        answered(&mut notebook, &concept).await?;
                        answered(&mut notebook, "(select (?p :c/z ?v))").await?
                    }
                    _ => {
                        let rule = format!("({form} (?p :dst/any ?v) {body})");
                        answered(&mut notebook, &rule).await?;
                        answered(&mut notebook, "(select (?p :dst/any ?v))").await?
                    }
                };
                if named(&rows) != set(&["x:1", "x:2", "x:3", "x:4"]) {
                    wrong.push(format!("balanced {balanced}, {form} {body}: {rows:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}

/// Arithmetic of a hole an `integer`, `natural` or unsized `float` read
/// narrows is refused as before, `Unsupported`, in a select and a rule,
/// in both premise orders and through a tie, as a number tied to such a
/// hole is: the arithmetic is computed in the type that narrows the hole
/// and a fraction tied to its result is read through that type, so `0.1`
/// met a sum of `0`. Only a sized float narrows a hole for arithmetic
/// (`it_computes_arithmetic_of_a_narrowed_hole_in_the_narrowed_type`).
#[dialog_common::test]
fn it_refuses_arithmetic_of_a_hole_a_whole_number_type_narrows() {
    let mut wrong = Vec::new();
    for relation in [":a/i", ":a/n", ":a/f"] {
        for body in [
            format!(
                "(?p :a/any ?x) (?p {relation} ?x) ({{:of ?x :with 1}} math/sum ?v) (?v = 0.1)"
            ),
            format!(
                "(?p {relation} ?x) (?p :a/any ?x) ({{:of ?x :with 1}} math/sum ?v) (?v = 1.5)"
            ),
            format!("(?p :a/any ?x) (?p {relation} ?x) ({{:of ?x :with 1}} math/sum ?v)"),
            format!("(?p {relation} ?x) (?p :a/any ?x) ({{:of ?x :with 1}} math/sum ?v)"),
            format!("(?p :a/any ?x) (?p {relation} ?y) (?x = ?y) ({{:of ?x :with 1}} math/sum ?v)"),
            format!("(?p {relation} ?y) (?p :a/any ?x) (?y = ?x) ({{:of ?x :with 1}} math/sum ?v)"),
        ] {
            for document in [
                format!("(select {body})"),
                format!("(deduce (?p :dst/any ?v) {body})"),
            ] {
                let refused = refusals(&document);
                if !matches!(refused.as_slice(), [Error::Unsupported(_)]) {
                    wrong.push(format!("{document}: {refused:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}
