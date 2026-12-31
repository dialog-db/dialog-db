//! A field that may be missing is missing for every read of the same type,
//! however many a rule has and through whichever concept (#1777).

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;

use anyhow::Result;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// `t:1` has a text for a flag, `t:2` none, and `t:3` a number, written
/// through a claim of any type.
const HELD: &str = r#"
    (concept :todo/title :the app.todo/title :as text)
    (concept :todo/flag :the app.todo/flag :as text)
    (concept :todo/any :the app.todo/flag :as any)
    (concept :c/opt :the demo.c/opt :as {:x text :y (option text)})
    (rule (deduce (?t :c/opt {:x ?x :y (option ?y)})) (?t :todo/title ?x) (?t :todo/flag (option ?y)))
    (assert (t:1 :todo/title "with" :todo/flag "f"))
    (assert (t:2 :todo/title "without"))
    (assert (t:3 :todo/title "number" :todo/any 5))"#;

/// What a concept of `body` answers, and what a select of `body` has rows of.
async fn read(body: &str) -> Result<(Vec<String>, usize)> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(HELD).await?;
    let selected = notebook.submit(&asking(&body)).await?.0;
    notebook
        .submit(&format!(
            "(concept :c/read :the demo.c/read :as {{:x any :y (option any)}})
                          (rule (deduce (?t :c/read {{:x ?x :y (option ?y)}})) {body})"
        ))
        .await?;
    let mut rows = notebook.submit("(select (?t :c/read ?v))").await?.0;
    rows.sort();
    Ok((rows, selected.len()))
}

#[dialog_common::test]
async fn it_reads_a_field_twice_as_it_reads_it_once() -> Result<()> {
    let (once, _) = read("(?t :todo/title ?x) (?t :todo/flag (option ?y))").await?;
    assert_eq!(
        once,
        [
            r#"(t:1 :c/read {:x "with" :y "f"})"#,
            r#"(t:2 :c/read {:x "without"})"#,
            r#"(t:3 :c/read {:x "number"})"#,
        ]
    );
    let concept = "(?t :c/opt {:x ?x :y (option ?y)})";
    for body in [
        format!("{concept} (?t :todo/flag (option ?y))"),
        format!("(?t :todo/title ?x) (?t :todo/flag (option ?y)) {concept}"),
    ] {
        assert_eq!(read(&body).await?, (once.clone(), 3), "{body}");
    }
    // A read of any type finds the number, which the other says is no value.
    let any = format!("{concept} (?t :todo/any (option ?y))");
    assert_eq!(read(&any).await?, (once[..2].to_vec(), 2));
    Ok(())
}
