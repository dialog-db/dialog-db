//! An optional member that holds a value its type does not have is missing
//! for the one who reads it by that type, as a fact's own value is (#1732).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context, Result};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/any :the x.c/r :as any)
    (concept :c/text :the x.c/r :as {:m (option text)})
    (concept :c/natural :the x.c/r :as {:m (option natural)})
    (concept :c/listed :the x.c/r :as {:m (option [:a :b])})
    (concept :c/deep :the x.c/r :as {:in {:m (option text)}})
    (concept :c/loose :the x.c/v :as any)
    (concept :c/told :the x.c/v :as text)
    (concept :c/known :the x.c/known :as boolean)
    (concept :o/v :the x.o/v :as any)";

async fn submit(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (mut rows, refused) = notebook
        .submitted(text)
        .await
        .with_context(|| text.to_string())?;
    assert!(refused.is_empty(), "{text}: {refused:?}");
    rows.sort();
    Ok(rows)
}

async fn holding(facts: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    submit(&mut notebook, CLAIMS).await?;
    for fact in facts {
        submit(&mut notebook, &format!("(assert {fact})")).await?;
    }
    Ok(notebook)
}

/// The value the member has for the reader, or `:none`.
#[dialog_common::test]
async fn it_reads_a_member_of_another_type_as_missing() -> Result<()> {
    for (read, stored, found) in [
        ("(?s :c/text {:m (option ?v)})", "{:m \"a\"}", "\"a\""),
        ("(?s :c/text {:m (option ?v)})", "{}", ":none"),
        ("(?s :c/text {:m (option ?v)})", "{:m 7}", ":none"),
        ("(?s :c/text {:m (option ?v)})", "{:m {:n 1}}", ":none"),
        ("(?s :c/natural {:m (option ?v)})", "{:m 3}", "3"),
        ("(?s :c/natural {:m (option ?v)})", "{:m -3}", ":none"),
        ("(?s :c/natural {:m (option ?v)})", "{:m \"a\"}", ":none"),
        ("(?s :c/listed {:m (option ?v)})", "{:m :a}", ":a"),
        ("(?s :c/listed {:m (option ?v)})", "{:m :z}", ":none"),
        ("(?s :c/listed {:m (option ?v)})", "{:m 5}", ":none"),
        ("(?s :c/any {:m (option (text ?v))})", "{:m 7}", ":none"),
        // The member is there, so a record of no other member still fits.
        (
            "(?s :c/any {:m (option (text ?v)) ... _})",
            "{:m 7 :n 1}",
            ":none",
        ),
        (
            "(?s :c/deep {:in {:m (option ?v)}})",
            "{:in {:m 7}}",
            ":none",
        ),
        ("(?s :c/any [_ (option (text ?v))])", "[1 \"a\"]", "\"a\""),
        ("(?s :c/any [_ (option (text ?v))])", "[1 7]", ":none"),
    ] {
        let mut notebook = holding(&[&format!("(s:1 :c/any {stored})")]).await?;
        submit(
            &mut notebook,
            &format!(
                "(rule (deduce (?s :o/v ?o)) {read} ({{:source ?v :fallback :none}} coalesce ?o))"
            ),
        )
        .await?;
        let rows = submit(&mut notebook, "(select (?s :o/v ?o))").await?;
        assert_eq!(rows, [format!("(s:1 :o/v {found})")], "{read} of {stored}");
        let rows = submit(&mut notebook, &format!("(select {read})")).await?;
        assert_eq!(rows.len(), 1, "{read} of {stored}: {rows:?}");
    }
    Ok(())
}

/// What a rule asks to be missing is not stored as missing for a record that
/// is there with a member of another type.
#[dialog_common::test]
async fn it_does_not_take_a_record_with_such_a_member_to_be_missing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    submit(
        &mut notebook,
        "(concept :p/name :the x.p/name :as text)
         (concept :p/card :the x.p/card :as {:note (option text)})
         (concept :p/any :the x.p/card :as any)
         (concept :p/carded :the x.p/carded :as boolean)
         (concept :p/flag :the x.p/flag :as text)
         (rule (deduce (?p :p/carded true)) (?p :p/card {:note (option (text ?n))}))
         (rule (?p :p/name _) (unless (?p :p/carded true)) (unless (?p :p/flag _))
           (assert (?p :p/flag \"no card\")))",
    )
    .await?;
    submit(
        &mut notebook,
        "(assert (p:1 :p/any {:note 7} :p/name \"Ann\"))",
    )
    .await?;
    submit(&mut notebook, "(assert (p:2 :p/name \"Bob\"))").await?;
    let flags = submit(&mut notebook, "(select (?p :p/flag ?f))").await?;
    assert_eq!(flags, ["(p:2 :p/flag \"no card\")"]);
    Ok(())
}

/// The variable of the member may be bound first, by a value or by none, and
/// the answer is that of the other order. A record that is built of what is
/// bound is not the one looked for.
#[dialog_common::test]
async fn it_answers_alike_whatever_binds_the_member() -> Result<()> {
    let facts = [
        "(s:1 :c/any {:m 7})",
        "(s:2 :c/any {})",
        "(s:3 :c/any {:m \"a\"})",
        "(k:none :c/known true)",
        "(k:number :c/known true)",
        "(k:number :c/loose 7)",
        "(k:a :c/known true)",
        "(k:a :c/loose \"a\")",
        "(k:b :c/known true)",
        "(k:b :c/loose \"b\")",
    ];
    let known = "(?k :c/known true) (?k :c/told (option ?v))";
    let card = "(?s :c/text {:m (option ?v)})";
    let expected = [
        "k:a s:3",
        "k:none s:1",
        "k:none s:2",
        "k:number s:1",
        "k:number s:2",
    ];
    for body in [format!("{known} {card}"), format!("{card} {known}")] {
        let mut notebook = holding(&facts).await?;
        submit(
            &mut notebook,
            &format!(
                "(concept :o/pair :the x.o/pair :as entity)
                 (rule (deduce (?k :o/pair* ?s)) {body})"
            ),
        )
        .await?;
        let rows = submit(&mut notebook, "(select (?k :o/pair* ?s))").await?;
        let expected: Vec<String> = expected
            .iter()
            .map(|pair| {
                let (known, card) = pair.split_once(' ').unwrap_or_default();
                format!("({known} :o/pair* {card})")
            })
            .collect();
        assert_eq!(rows, expected, "{body}");
    }
    Ok(())
}

/// Two premises that hold one pattern join on its variable, and not on the
/// record.
#[dialog_common::test]
async fn it_joins_two_records_on_the_member_and_not_on_the_record() -> Result<()> {
    let mut notebook = holding(&[
        "(s:1 :c/any {:m 7})",
        "(s:2 :c/any {})",
        "(s:3 :c/any {:m \"a\"})",
    ])
    .await?;
    submit(
        &mut notebook,
        "(concept :o/pair :the x.o/pair :as entity)
         (rule (deduce (?x :o/pair* ?y))
           (?x :c/text {:m (option ?v)}) (?y :c/text {:m (option ?v)}))",
    )
    .await?;
    let rows = submit(&mut notebook, "(select (?x :o/pair* ?y))").await?;
    assert_eq!(
        rows,
        [
            "(s:1 :o/pair* s:1)",
            "(s:1 :o/pair* s:2)",
            "(s:2 :o/pair* s:1)",
            "(s:2 :o/pair* s:2)",
            "(s:3 :o/pair* s:3)",
        ]
    );
    Ok(())
}
