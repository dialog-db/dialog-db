//! A natural and an integer compute as integers (#1079), as every natural
//! is an integer: two reads, or a read and a number written out, in a
//! select and in a rule, whatever order the premises are written in. A
//! whole number and a float are refused still, unless one is converted.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::Error;
use dialog_query::Value;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :a/n :the xyz.a/n :as natural)
(concept :a/i :the xyz.a/i :as integer)
(concept :a/f :the xyz.a/f :as float)
(concept :a/n8 :the xyz.a/n8 :as natural8)
(concept :r/n :the xyz.r/n :as natural)
(concept :out/n :the xyz.out/n :as natural)
(concept :out/i :the xyz.out/i :as integer)
(concept :out/any :the xyz.out/any :as any)"#;

/// A notebook holding [`CLAIMS`] and one thing, `x:1`, whose natural is 7,
/// integer -3 and float 2.5, and whose `:r/n` is 4.
async fn notebook() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CLAIMS).await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    let (_, said) = notebook
        .submit(
            "(assert (x:1 :a/n 7)) (assert (x:1 :a/i -3)) (assert (x:1 :a/f 2.5)) \
             (assert (x:1 :a/n8 7)) (assert (x:1 :r/n 4))",
        )
        .await?;
    assert!(said.iter().all(|said| said.refusal.is_none()), "{said:?}");
    Ok(notebook)
}

/// Every order of `items`.
fn orders(items: &[&str]) -> Vec<String> {
    match items {
        [] => vec![String::new()],
        items => (0..items.len())
            .flat_map(|at| {
                let mut rest = items.to_vec();
                let first = rest.remove(at);
                orders(&rest)
                    .into_iter()
                    .map(move |rest| format!("{first} {rest}"))
            })
            .collect(),
    }
}

/// The refusal of `document`, `None` where it is accepted, and its rows.
async fn submitted(
    notebook: &mut Notebook,
    document: &str,
) -> Result<(Vec<String>, Option<Error>)> {
    match notebook.submit(document).await {
        Ok((rows, said)) => Ok((rows, said.into_iter().find_map(|said| said.refusal))),
        Err(error) => match error.downcast::<Error>() {
            Ok(refusal) => Ok((Vec::new(), Some(refusal))),
            Err(error) => Err(error),
        },
    }
}

/// What a natural and an integer make is the integer it is, in every
/// order of the premises: read by a select, concluded by a rule into an
/// integer field and into one of `any`, and made of what arithmetic made.
#[dialog_common::test]
async fn it_computes_a_natural_with_an_integer() -> Result<()> {
    let mut notebook = notebook().await?;
    let (n, i, r) = ("(?p :a/n ?n)", "(?p :a/i ?i)", "(?p :r/n ?m)");
    let mut at = 0;
    let mut wrong = Vec::new();
    for (premises, made) in [
        (vec![n, i, "({:of ?n :with ?i} math-sum ?r)"], 4),
        (vec![n, i, "({:of ?i :with ?n} math-sum ?r)"], 4),
        (vec![n, i, "({:of ?n :subtract ?i} math-difference ?r)"], 10),
        (
            vec![n, i, "({:of ?i :subtract ?n} math-difference ?r)"],
            -10,
        ),
        (vec![n, i, "({:of ?n :times ?i} math-product ?r)"], -21),
        // The remainder takes the sign of the number divided.
        (vec![n, i, "({:of ?n :by ?i} math-modulo ?r)"], 1),
        (vec![n, i, "({:of ?i :by ?n} math-modulo ?r)"], -3),
        (vec![n, "({:of ?n :times -1} math-product ?r)"], -7),
        (vec![n, "({:of -1 :times ?n} math-product ?r)"], -7),
        (vec![n, "({:of ?n :with -9} math-sum ?r)"], -2),
        (vec![n, "({:of -9 :by ?n} math-modulo ?r)"], -2),
        (vec![n, "(?m = -9)", "({:of ?n :with ?m} math-sum ?r)"], -2),
        // What a natural computes with is made an integer elsewhere.
        (
            vec![
                n,
                r,
                "({:of ?n :subtract 9} math-difference ?d)",
                "({:of ?m :with ?d} math-sum ?r)",
            ],
            2,
        ),
        (
            vec![
                n,
                "({:of ?n :with 1} math-sum ?s)",
                "({:of ?s :times -1} math-product ?t)",
                "({:of ?t :with ?n} math-sum ?r)",
            ],
            -1,
        ),
        (
            vec![
                r,
                "({:of ?n :subtract 9} math-difference ?e)",
                "(?d = ?e)",
                n,
                "({:of ?m :with ?d} math-sum ?r)",
            ],
            2,
        ),
        // Numbers written out alone make a number, of the type of its value.
        (
            vec![
                n,
                "({:of 1 :subtract 10} math-difference ?m)",
                "({:of ?n :with ?m} math-sum ?r)",
            ],
            -2,
        ),
        (
            vec![
                n,
                "({:of 3 :subtract 1} math-difference ?m)",
                "({:of ?n :with ?m} math-sum ?r)",
            ],
            9,
        ),
        (
            vec![
                n,
                "(?p :a/f ?f)",
                "({:of ?f} math-floor ?w)",
                "({:of ?n :with ?w} math-sum ?r)",
            ],
            9,
        ),
    ] {
        for body in orders(&premises) {
            // A select begins with a fact.
            let first = if !body.starts_with("(?p") { n } else { "" };
            let read = asking(&format!("{first} {body} (?r = {made})"));
            let (rows, refusal) = submitted(&mut notebook, &read).await?;
            if refusal.is_some() || rows.len() != 1 {
                wrong.push(format!("select {body}: {refusal:?} {rows:?}"));
            }
            // Of naturals alone it is a natural.
            let whole = match body.contains("{:of 3 :subtract 1}") {
                true => "natural",
                false => "integer",
            };
            for (field, kind) in [("whole", whole), ("any", "any")] {
                at += 1;
                let rule = format!(
                    "(concept :made/k{at} :the xyz.made/k{at} :as {kind}) (rule (deduce (?p :made/k{at} ?r)) {body})"
                );
                let (_, refusal) = submitted(&mut notebook, &rule).await?;
                let read = format!("(select (?p :made/k{at} {made}))");
                let (rows, _) = submitted(&mut notebook, &read).await?;
                if refusal.is_some() || rows.len() != 1 {
                    wrong.push(format!("{field} {rule}: {refusal:?} {rows:?}"));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// An effect concludes what a rule and a select of its premises do, where the
/// integer is computed with through a variable that is only equal to it.
#[dialog_common::test]
async fn it_computes_with_what_is_equal_to_an_integer() -> Result<()> {
    let mut notebook = notebook().await?;
    let (n, i) = ("(?p :a/n ?n)", "(?p :a/i ?i)");
    let mut at = 0;
    let mut wrong = Vec::new();
    for (premises, made) in [
        (
            vec![n, i, "(?d = ?i)", "({:of ?n :with ?d} math-sum ?r)"],
            4,
        ),
        (
            vec![
                n,
                i,
                "(?i = ?d)",
                "({:of ?d :subtract ?n} math-difference ?r)",
            ],
            -10,
        ),
        (
            vec![
                n,
                i,
                "(?d = ?i)",
                "(?e = ?d)",
                "({:of ?n :times ?e} math-product ?r)",
            ],
            -21,
        ),
    ] {
        for body in orders(&premises) {
            at += 1;
            for (form, rule) in [
                (
                    "rule",
                    format!("(rule (deduce (?p :made/rule{at} ?r)) {body})"),
                ),
                (
                    "effect",
                    format!(
                        "(induce {{:when #{{{body} (unless (?p :made/effect{at} _))}} \
                                  :assert #{{(?p :made/effect{at} ?r)}}}})"
                    ),
                ),
            ] {
                let made_by = format!(":made/{form}{at}");
                let claim = format!("(concept {made_by} :the xyz.made/{form}{at} :as integer)");
                let (_, refusal) = submitted(&mut notebook, &format!("{claim} {rule}")).await?;
                let read = format!("(select (?p {made_by} {made}))");
                let (rows, _) = submitted(&mut notebook, &read).await?;
                if refusal.is_some() || rows.len() != 1 {
                    wrong.push(format!("{rule}: {refusal:?} {rows:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What may be rounded, or is no value of the field it is concluded into,
/// is refused at the check in every order, and nothing is stored: a whole
/// number with a float, and an integer into a natural.
#[dialog_common::test]
async fn it_refuses_a_whole_number_with_a_float() -> Result<()> {
    let mut notebook = notebook().await?;
    let (n, i, f) = ("(?p :a/n ?n)", "(?p :a/i ?i)", "(?p :a/f ?f)");
    let floor = "float";
    let mut wrong = Vec::new();
    for (field, premises, says) in [
        ("any", vec![n, f, "({:of ?n :with ?f} math-sum ?r)"], floor),
        (
            "any",
            vec![i, f, "({:of ?f :times ?i} math-product ?r)"],
            floor,
        ),
        (
            "any",
            vec![n, f, "({:of ?n :subtract ?f} math-difference ?r)"],
            floor,
        ),
        ("any", vec![n, "({:of ?n :with 1.5} math-sum ?r)"], "1.5"),
        (
            "n",
            vec![n, i, "({:of ?n :with ?i} math-sum ?r)"],
            "integer",
        ),
        (
            "n",
            vec![n, "({:of ?n :times -1} math-product ?r)"],
            "integer",
        ),
        (
            "any",
            vec!["(?p :a/n8 ?n)", i, "({:of ?n :with ?i} math-sum ?r)"],
            "natural8",
        ),
    ] {
        for body in orders(&premises) {
            let rule = format!("(rule (deduce (?p :out/{field} ?r)) {body})");
            let (_, refusal) = submitted(&mut notebook, &rule).await?;
            let refused = match &refusal {
                Some(error @ (Error::Mistyped(_) | Error::Unsupported(_))) => {
                    error.to_string().contains(says)
                }
                _ => false,
            };
            if !refused {
                wrong.push(format!("{rule}: {refusal:?}"));
            }
        }
        let (rows, _) = submitted(&mut notebook, &format!("(select (?p :out/{field} ?r))")).await?;
        assert!(rows.is_empty(), "{rows:?}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Past the ends of the integers there is no result, as for any overflow:
/// `integer` ends at `2^127 - 1`, and a natural above it is no integer.
#[dialog_common::test]
async fn it_makes_nothing_past_the_integers() -> Result<()> {
    let mut notebook = notebook().await?;
    let top = i128::MAX as u128;
    let peer = |of: &str, is: u128| -> Result<_> {
        Ok(dialog_query::AttributeStatement {
            the: dialog_query::attribute::Relation::from(dialog_corpus::Relation::try_from(
                "xyz.a/n".to_string(),
            )?),
            of: of.parse::<dialog_query::Entity>()?,
            is: Value::UnsignedInt(is),
            cardinality: Some(dialog_query::Cardinality::One),
        })
    };
    let (last, past) = (peer("x:2", top)?, peer("x:3", top + 1)?);
    notebook
        .branch
        .transact(|transaction| {
            let (last, past) = (last.clone(), past.clone());
            async move {
                Ok::<_, dialog_repository::CommitError>(transaction.assert(last).assert(past))
            }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    for (formula, held) in [
        ("({:of ?n :with -1} math-sum ?r)", vec!["x:1", "x:2"]),
        ("({:of ?n :times -1} math-product ?r)", vec!["x:1", "x:2"]),
        ("({:of ?n :subtract -1} math-difference ?r)", vec!["x:1"]),
    ] {
        let read = format!("(select [?p ?n] (?p :a/n ?n) {formula})");
        let (rows, refusal) = submitted(&mut notebook, &read).await?;
        assert!(refusal.is_none(), "{read}: {refusal:?}");
        assert_eq!(rows.len(), held.len(), "{read}: {rows:?}");
        for of in held {
            assert!(rows.iter().any(|row| row.contains(of)), "{read}: {rows:?}");
        }
    }
    Ok(())
}
