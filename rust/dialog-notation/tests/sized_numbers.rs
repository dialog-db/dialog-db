//! A number read through a sized type is the number: what is computed of it
//! and what it is compared with do not change with the width it was read at.

#[path = "support/session.rs"]
mod session;

use anyhow::Result;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Every type of whole numbers a claim may have.
const WHOLE: [&str; 12] = [
    "natural",
    "natural8",
    "natural16",
    "natural32",
    "natural64",
    "natural128",
    "integer",
    "integer8",
    "integer16",
    "integer32",
    "integer64",
    "integer128",
];

/// A notebook with `:c/n` of `kind`, holding `stored`.
async fn holding(kind: &str, stored: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "(claim (:c/n {kind}) :xyz.c/n) (claim (:c/f float) :xyz.c/f)
             (claim (:c/r {{:m {kind}}}) :xyz.c/r) (claim (:c/out any) :xyz.c/out)
             (assert (t:1 :c/n {stored})) (assert (t:1 :c/r {{:m {stored}}}))"
        ))
        .await?;
    Ok(notebook)
}

/// What a rule concludes of `body`, `?out`.
async fn concluded(notebook: &mut Notebook, body: &str) -> Result<Vec<String>> {
    notebook
        .submit(&format!("(concept (?p :c/out ?out) {body})"))
        .await?;
    Ok(notebook.submit("(select (?p :c/out ?v))").await?.0)
}

/// A quotient divides the number, whichever operand is sized, and whether it
/// is a fact's own value, one an `=` passes on, or a member of a record.
#[dialog_common::test]
async fn it_divides_a_number_of_any_width_as_the_number() -> Result<()> {
    for kind in WHOLE {
        for (quotient, is) in [
            ("{:of ?x :by 2}", "1.5"),
            ("{:of 2 :by ?x}", "0.6666666666666666"),
            ("{:of ?x :by ?x}", "1.0"),
        ] {
            for read in [
                "(?p :c/n ?x)",
                "(?p :c/n ?y) (?x = ?y)",
                "(?p :c/r {:m ?x})",
            ] {
                let mut notebook = holding(kind, "3").await?;
                let body = format!("{read} ({quotient} math/quotient ?out)");
                assert_eq!(
                    concluded(&mut notebook, &body).await?,
                    vec![format!("(t:1 :c/out {is})")],
                    "{kind}: {body}"
                );
            }
        }
    }
    Ok(())
}

/// Dividing by a number changes nothing of the number read: a whole number
/// is answered as the whole number it is, and a whole zero divides nothing.
#[dialog_common::test]
async fn it_reads_a_number_it_divides_as_it_is_stored() -> Result<()> {
    const HALVED: &str = "(select (?p :c/n ?x) ({:of ?x :by 2} math/quotient ?r))";
    const INTO: &str = "(?p :c/n ?x) ({:of 3 :by ?x} math/quotient ?out)";
    for kind in WHOLE {
        let mut notebook = holding(kind, "3").await?;
        assert_eq!(
            notebook.submit(HALVED).await?.0,
            vec!["(t:1 :c/n 3)"],
            "{kind}"
        );
        let mut notebook = holding(kind, "0").await?;
        let found = concluded(&mut notebook, INTO).await?;
        assert_eq!(found, Vec::<String>::new(), "{kind}");
    }
    Ok(())
}

/// A sized whole number equals a float where the two are one number, and not
/// where the float is that number once its fraction is cut.
#[dialog_common::test]
async fn it_compares_a_number_of_any_width_with_a_float_by_value() -> Result<()> {
    for kind in WHOLE {
        for (float, holds) in [("3.0", true), ("3.5", false)] {
            let mut notebook = holding(kind, "3").await?;
            notebook
                .submit(&format!("(assert (t:1 :c/f {float}))"))
                .await?;
            for equal in ["(?x = ?y)", "(?y = ?x)"] {
                let ask = format!("(select (?p :c/n ?x) (?p :c/f ?y) {equal})");
                assert_eq!(
                    notebook.submit(&ask).await?.0.is_empty(),
                    !holds,
                    "{kind}: {float}, {equal}"
                );
            }
        }
    }
    Ok(())
}
