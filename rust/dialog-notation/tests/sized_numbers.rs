//! A number read through a sized type is the number: what is computed of it
//! and what it is compared with do not change with the width it was read at.

#[path = "support/session.rs"]
mod session;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};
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
            "(concept :c/n :the xyz.c/n :as {kind}) (concept :c/f :the xyz.c/f :as float)
             (concept :c/r :the xyz.c/r :as {{:m {kind}}}) (concept :c/out :the xyz.c/out :as any)
             (assert (t:1 :c/n {stored})) (assert (t:1 :c/r {{:m {stored}}}))"
        ))
        .await?;
    Ok(notebook)
}

/// What a rule concludes of `body`, `?out`.
async fn concluded(notebook: &mut Notebook, body: &str) -> Result<Vec<String>> {
    notebook
        .submit(&format!("(rule (deduce (?p :c/out ?out)) {body})"))
        .await?;
    Ok(notebook.submit("(?p :c/out ?v)").await?.0)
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
                let body = format!("{read} ({quotient} math-quotient ?out)");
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
    const HALVED: &str = "(query (deduce (my:row :my/row* {:p ?p :x ?x})) (?p :c/n ?x) ({:of ?x :by 2} math-quotient ?r))";
    const INTO: &str = "(?p :c/n ?x) ({:of 3 :by ?x} math-quotient ?out)";
    for kind in WHOLE {
        let mut notebook = holding(kind, "3").await?;
        assert_eq!(
            notebook.submit(HALVED).await?.0,
            vec!["{:p t:1 :x 3}"],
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
                let ask = format!(
                    "(query (deduce (my:row :my/row* [?p ?x])) (?p :c/n ?x) (?p :c/f ?y) {equal})"
                );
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

/// A quotient reads its operands as floats and leaves them as they are for the
/// rest of the rule, where nothing gives them a type as well: a whole zero
/// divides nothing, however it is bound, and `3` stays `3`.
#[dialog_common::test]
async fn it_leaves_what_it_divides_as_it_is() -> Result<()> {
    const STORED: &str = r#"
        (concept :c/n :the xyz.c/n :as natural) (concept :c/out :the xyz.c/out :as any)
        (assert (t:1 :c/n 3))"#;
    for (body, out, expected) in [
        (
            "(?p :c/n ?x) (?k = 0) ({:of ?x :by ?k} math-quotient ?r)",
            "?r",
            &[][..],
        ),
        (
            "(?p :c/n ?x) (0 = ?j) (?k = ?j) ({:of ?x :by ?k} math-quotient ?r)",
            "?r",
            &[],
        ),
        ("(?p :c/n ?x) ({:of ?x :by 0} math-quotient ?r)", "?r", &[]),
        (
            "(?p :c/n ?x) (?k = 2) ({:of ?x :by ?k} math-quotient ?r)",
            "[?k ?r]",
            &["(t:1 :c/out [2 1.5])"],
        ),
        (
            "(?p :c/n ?x) (?k = 2) ({:of ?k :by ?x} math-quotient ?r)",
            "[?k ?r]",
            &["(t:1 :c/out [2 0.6666666666666666])"],
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(STORED).await?;
        notebook
            .submit(&format!("(rule (deduce (?p :c/out {out})) {body})"))
            .await?;
        let mut rows = notebook.submit("(?p :c/out ?v)").await?.0;
        rows.sort();
        assert_eq!(rows, expected, "{body}");
    }
    Ok(())
}

/// A zero divides nothing, of whatever type and however it reaches the
/// divisor.
#[dialog_common::test]
async fn it_divides_nothing_by_a_zero() -> Result<()> {
    for divisor in ["0", "0.0", "-0.0"] {
        for kind in WHOLE.into_iter().chain(["float"]) {
            let written = format!("({{:of ?x :by {divisor}}} math-quotient ?r)");
            let tied = format!("(?k = {divisor}) ({{:of ?x :by ?k}} math-quotient ?r)");
            let read = "(?p :c/d ?k) ({:of ?x :by ?k} math-quotient ?r)".to_string();
            for quotient in [written, tied, read] {
                let mut notebook = Notebook::open().await?;
                notebook
                    .submit(&format!(
                        "(concept :c/n :the xyz.c/n :as {kind}) (concept :c/d :the xyz.c/d :as {kind})
                         (concept :c/out :the xyz.c/out :as any)
                         (assert (t:1 :c/n 3)) (assert (t:1 :c/d 0))"
                    ))
                    .await?;
                notebook
                    .submit(&format!(
                        "(rule (deduce (?p :c/out ?r)) (?p :c/n ?x) {quotient})"
                    ))
                    .await?;
                let rows = notebook.submit("(?p :c/out ?v)").await?.0;
                assert_eq!(rows, Vec::<String>::new(), "{kind}: {quotient}");
            }
        }
    }
    Ok(())
}

/// A quotient of a variable nothing gives a number type is refused, over a
/// relation no claim declares as over one declared `any`, wherever it stands.
#[dialog_common::test]
fn it_refuses_a_quotient_of_a_variable_of_no_type() {
    let analyzer = Analyzer::new().expect("an analyzer");
    let read = "(_ claim-one {:the :demo.g/a :of ?s :is ?n})";
    let count = "(_ claim-one {:the :demo.g/b :of ?s :is (natural ?m)})";
    let concluding = |when: String, is: &str| {
        format!(
            "(deduce {{:when #{{{when}}} :assert #{{(_ claim-one {{:the :demo.out/a :of ?s :is {is}}})}}}})"
        )
    };
    for claimed in ["", "(concept :g/a :the demo.g/a :as any) "] {
        for (when, is) in [
            (
                format!("{read} ({{:of 6 :by ?n}} math-quotient ?r)"),
                "[?n ?r]",
            ),
            (format!("{read} ({{:of ?n :by 2}} math-quotient ?r)"), "?n"),
            (format!("({{:of ?n :by 2}} math-quotient ?r) {read}"), "?r"),
            (
                format!("{read} (?j = ?n) ({{:of 6 :by ?j}} math-quotient ?r)"),
                "?r",
            ),
            (
                format!("{read} {count} (unless ({{:of ?m :by ?n}} math-quotient 2))"),
                "?m",
            ),
            // What must not hold says nothing of the type.
            (
                format!("{read} (unless (natural ?n)) ({{:of 6 :by ?n}} math-quotient ?r)"),
                "?r",
            ),
        ] {
            let text = format!("{claimed}{}", concluding(when, is));
            let checked = check(&analyzer, &text);
            assert!(
                checked
                    .diagnostics()
                    .iter()
                    .any(|said| matches!(said.refusal, Some(Error::Unsupported(_)))),
                "{text}: {:?}",
                checked.diagnostics()
            );
        }
    }
    // One that is no number is refused as what it is.
    let text = concluding(
        format!("{read} (text ?n) ({{:of ?n :by 2}} math-quotient ?r)"),
        "?r",
    );
    let checked = check(&analyzer, &text);
    assert!(
        checked.diagnostics().iter().any(|said| {
            matches!(&said.refusal, Some(Error::Unsupported(why)) if why.contains("?n as text"))
        }),
        "{:?}",
        checked.diagnostics()
    );
    for when in [
        format!("{count} ({{:of ?m :by 2}} math-quotient ?r)"),
        format!("{read} (natural ?n) ({{:of 6 :by ?n}} math-quotient ?r)"),
        format!("{count} (?j = ?m) ({{:of ?j :by 2}} math-quotient ?r)"),
        "(_ claim-one {:the :demo.g/c :of ?s :is {:k (float ?m)}}) ({:of ?m :by 2} math-quotient ?r)"
            .to_string(),
        format!("{read} (?n text-length ?l) ({{:of ?l :by 2}} math-quotient ?r)"),
    ] {
        let text = concluding(when, "?r");
        let checked = check(&analyzer, &text);
        let said = checked.diagnostics();
        assert!(said.is_empty(), "{text}: {said:?}");
    }
}

/// A quotient that leaves its operands as they are is spelled as before it
/// did, so the rule's identity says nothing of it. The read is in the layer
/// the head's fact is in, `memory:`, and that is a part of the identity.
#[dialog_common::test]
fn it_keeps_the_identity_of_a_quotient() {
    let mut moved = Vec::new();
    let analyzer = Analyzer::new().expect("an analyzer");
    for (kind, identity) in [
        (
            "natural8",
            "deduce:1:ERNNPLi9JJaTG1zYgFNjt9ta9ZJhXVCoeztLiZXQ9bpS",
        ),
        (
            "natural",
            "deduce:1:Fb9wKJBuf5S7C1WNagh8NUVSFffqwJnsa9TiZvrHZxfB",
        ),
    ] {
        let text = format!(
            "(concept :c/n :the xyz.c/n :as {kind}) (concept :c/out :the xyz.c/out :as any)
             (rule (deduce (?p :c/out ?r)) (?p :c/n ?x) ({{:of ?x :by 2}} math-quotient ?r))"
        );
        let checked = check(&analyzer, &text);
        let rule = checked.steps().iter().find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        });
        if rule.as_deref() != Some(identity) {
            moved.push(format!("{kind}: {identity} is {rule:?}"));
        }
    }
    assert!(moved.is_empty(), "{}", moved.join("\n"));
}

/// A type a premise says of a variable is what a quotient divides, over a
/// relation claimed `any` as over one read by its parts, in either order.
#[dialog_common::test]
async fn it_divides_what_a_premise_types() -> Result<()> {
    for read in [
        "(?p :c/any ?n)",
        "(_ claim-one {:the :xyz.c/any :of ?p :is ?n})",
    ] {
        for body in [
            format!("{read} (natural ?n) ({{:of 6 :by ?n}} math-quotient ?out)"),
            format!("({{:of 6 :by ?n}} math-quotient ?out) (natural ?n) {read}"),
        ] {
            let mut notebook = holding("any", "1").await?;
            notebook
                .submit(
                    "(concept :c/any :the xyz.c/any :as any)
                     (assert (t:1 :c/any 2)) (assert (t:2 :c/any 0)) (assert (t:3 :c/any \"a\"))",
                )
                .await?;
            let found = concluded(&mut notebook, &body).await?;
            assert_eq!(found, ["(t:1 :c/out 3.0)"], "{body}");
        }
    }
    Ok(())
}

/// The quotient of a `float` is a `float`, in every order of the premises:
/// `1 / 10` is the nearest to `0.1`. So it is where the operand is another's
/// quotient, where an `=` passes it on, and where a fact holds the quotient.
#[dialog_common::test]
async fn it_gives_a_quotient_of_floats_in_every_order() -> Result<()> {
    let (x, y) = ("(?p :c/x ?x)", "(?p :c/y ?y)");
    let quotient = "({:of ?x :by ?y} math-quotient ?out)";
    for premises in [
        vec![x, y, quotient],
        vec![x, y, quotient, "(?p :c/t ?out)"],
        vec![x, y, "(?x = ?z)", "({:of ?z :by ?y} math-quotient ?out)"],
        vec![
            x,
            y,
            "({:of ?x :by ?x} math-quotient ?one)",
            "({:of ?one :by ?y} math-quotient ?out)",
        ],
    ] {
        for turn in 0..premises.len() {
            let mut body = premises.clone();
            body.rotate_left(turn);
            let forward = body.join(" ");
            body.reverse();
            for body in [forward, body.join(" ")] {
                let mut notebook = holding("any", "1").await?;
                notebook
                    .submit(
                        "(concept :c/x :the xyz.c/x :as float) (concept :c/y :the xyz.c/y :as float)
                         (concept :c/t :the xyz.c/t :as float)
                         (assert (t:1 :c/x 1.0)) (assert (t:1 :c/y 10.0)) (assert (t:1 :c/t 0.1))",
                    )
                    .await?;
                let found = concluded(&mut notebook, &body).await?;
                assert_eq!(found, ["(t:1 :c/out 0.1)"], "{body}");
            }
        }
    }
    Ok(())
}
