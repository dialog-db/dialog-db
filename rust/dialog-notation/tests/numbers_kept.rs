//! Number reads that once answered wrong and answer right now: two reads
//! typed `any` meet by the numbers held (part of #1081), and a rule that
//! pins a derived `float` to a number reads that number alone (part of
//! #1110). Both answer alike with the definitions in one text and in
//! several.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What `select` answers after `parts`, submitted one by one and as one
/// text, which answer alike.
async fn answers(parts: &[&str], select: &str) -> Result<Vec<String>> {
    let mut answered = Vec::new();
    let several = parts.iter().map(ToString::to_string).collect::<Vec<_>>();
    for texts in [several, vec![parts.join("\n")]] {
        let mut notebook = Notebook::open().await?;
        for text in texts {
            let (_, said) = notebook.submit(&text).await?;
            anyhow::ensure!(said.is_empty(), "{text}: {said:?}");
        }
        answered.push(notebook.submit(select).await?.0);
    }
    assert_eq!(answered[0], answered[1], "in several texts, and in one");
    Ok(answered.remove(0))
}

/// `0.5` is not the natural `0`: a stored `any` and one a rule concludes
/// from naturals meet at the numbers both hold, in either order.
#[dialog_common::test]
async fn it_meets_two_untyped_reads_by_the_numbers_held() -> Result<()> {
    for body in [
        "(?s :a/any ?x) (?p :d/any* ?x)",
        "(?p :d/any* ?x) (?s :a/any ?x)",
    ] {
        for (head, row) in [("?p", "(n:1 :o/r* 1)"), ("?s", "(x:1 :o/r* 1)")] {
            let got = answers(
                &[
                    "(claim (:a/any any) :xyz.a/any)
                     (claim (:a/n natural) :xyz.a/n)
                     (claim (:d/any* any) :xyz.d/any)
                     (claim (:o/r* any) :xyz.o/r)",
                    "(assert (x:1 :a/any 1)) (assert (x:5 :a/any 0.5))
                     (assert (n:1 :a/n 1)) (assert (n:3 :a/n 0))",
                    "(deduce (?p :d/any* ?r) (?p :a/n ?r))",
                    &format!("(deduce ({head} :o/r* ?x) {body})"),
                ],
                "(select (?z :o/r* ?v))",
            )
            .await?;
            assert_eq!(got, [row], "{head} of {body}");
        }
    }
    Ok(())
}

/// A rule, an `unless` and a concept that write a number in a read of a
/// derived `float` find the entities holding that number, and no other.
#[dialog_common::test]
async fn it_pins_a_derived_float_to_the_number_written() -> Result<()> {
    let claims = "(claim (:s/v* float) :xyz.s/v)
         (claim (:a/v* float) :xyz.a/v)
         (claim (:h/b* text) :xyz.h/b)
         (claim (:t/t text) :xyz.t/t)";
    let facts = "(assert (n:1 :s/v* 1.0)) (assert (n:2 :s/v* 1.5))
         (assert (n:3 :a/v* 1.5)) (assert (n:4 :a/v* 1.0))
         (assert (n:1 :t/t \"t\")) (assert (n:2 :t/t \"t\"))
         (assert (n:3 :t/t \"t\")) (assert (n:4 :t/t \"t\"))";
    let derives = "(deduce (?p :a/v* ?v) (?p :s/v* ?v))";
    for (rule, select, want) in [
        (
            "(deduce (?p :h/b* \"y\") (?p :a/v* 1.5))",
            "(select (?p :h/b* ?v))",
            ["(n:2 :h/b* \"y\")", "(n:3 :h/b* \"y\")"],
        ),
        (
            "(deduce (?p :h/b* \"y\") (?p :t/t _) (unless (?p :a/v* 1.5)))",
            "(select (?p :h/b* ?v))",
            ["(n:1 :h/b* \"y\")", "(n:4 :h/b* \"y\")"],
        ),
        (
            "(concept (?p :c/c {:v ?v}) (?p :a/v* ?v) (?v = 1.5))",
            "(select (?p :c/c ?v))",
            ["(n:2 :c/c {:v 1.5})", "(n:3 :c/c {:v 1.5})"],
        ),
    ] {
        for parts in [
            [claims, derives, rule, facts],
            [claims, rule, derives, facts],
        ] {
            assert_eq!(answers(&parts, select).await?, want, "{rule}");
        }
    }
    Ok(())
}
