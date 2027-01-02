//! `text-suffix` and `text-common-suffix-length`: the shortest end of a key
//! that tells it from every other key of its name, said by rules.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::{Notebook, renderers};

/// Three people called Ana, one called Ben, and rules that end each name with
/// one character more than its key shares with another of its name.
const PEOPLE: &str = r#"
(concept :person/name :the app.person/name :as text)
(concept :person/key :the app.person/key :as text)
(concept :person/shared :the app.person/shared :as natural)
(concept :person/end :the app.person/end :as text)
(assert (p:1 :person/name "Ana" :person/key "z6Mkx2doé"))
(assert (p:2 :person/name "Ana" :person/key "z6Mky2doé"))
(assert (p:3 :person/name "Ana" :person/key "z6Mkzvkt"))
(assert (p:4 :person/name "Ben" :person/key "z6Mkx2doé"))
(rule (deduce (?p :person/shared* ?n))
  (?p :person/name ?name) (?p :person/key ?mine)
  (?other :person/name ?name) (?other :person/key ?theirs)
  (unless (?mine = ?theirs))
  ({:compare ?mine :with ?theirs} text-common-suffix-length ?n))
(rule (deduce (?p :person/end ?end))
  (?p :person/key ?key) (?p :person/shared* ?n-each) (?n = (max ?n-each))
  ([?n 1] math-sum ?length)
  ({:text ?key :length ?length} text-suffix ?end))"#;

/// The rules are stored, and answer the same read again from the branch; a
/// person who leaves shortens what tells the others apart.
#[dialog_common::test]
async fn it_ends_a_name_with_what_tells_its_key_apart() -> Result<()> {
    let mut notebook = Notebook::open_with(renderers()).await?;
    notebook.submit(PEOPLE).await?;
    let mut ends = async |text: &str| -> Result<Vec<String>> {
        let (mut rows, _) = notebook.submitted(text).await?;
        rows.sort();
        Ok(rows)
    };
    let every = "(?p :person/end ?end)";
    assert_eq!(
        ends(every).await?,
        [
            "(p:1 :person/end \"x2doé\")",
            "(p:2 :person/end \"y2doé\")",
            "(p:3 :person/end \"t\")",
        ]
    );
    ends("(retract (p:2 :person/name \"Ana\"))").await?;
    assert_eq!(
        ends(every).await?,
        ["(p:1 :person/end \"é\")", "(p:3 :person/end \"t\")",]
    );
    Ok(())
}

/// A length is read of a field of any type of number. One that counts nothing,
/// below zero or with a fraction, gives no ending.
#[dialog_common::test]
async fn it_takes_a_length_of_every_type_of_number() -> Result<()> {
    for (kind, written) in [
        ("natural", "2"),
        ("integer", "2"),
        ("float", "2.0"),
        ("any", "2"),
    ] {
        let mut notebook = Notebook::open_with(renderers()).await?;
        notebook
            .submit(&format!(
                r#"
(concept :key/text :the app.key/text :as text)
(concept :key/keep :the app.key/keep :as {kind})
(concept :key/end :the app.key/end :as text)
(assert (k:1 :key/text "abcdé" :key/keep {written}))
(rule (deduce (?k :key/end ?end))
  (?k :key/text ?text) (?k :key/keep ?length)
  ({{:text ?text :length ?length}} text-suffix ?end))"#
            ))
            .await?;
        let (rows, _) = notebook.submitted("(?k :key/end ?end)").await?;
        assert_eq!(rows, ["(k:1 :key/end \"dé\")"], "{kind}");
    }
    for (kind, written) in [("integer", "-1"), ("float", "2.5"), ("float", "-2.0")] {
        let mut notebook = Notebook::open_with(renderers()).await?;
        notebook
            .submit(&format!(
                r#"
(concept :key/text :the app.key/text :as text)
(concept :key/keep :the app.key/keep :as {kind})
(assert (k:1 :key/text "abcdé" :key/keep {written}))"#
            ))
            .await?;
        let (rows, _) = notebook
            .submitted(
                "(query (deduce (my:row :my/row* {:k ?k :text ?text})) (?k :key/text ?text) (?k :key/keep ?length) \
                 ({:text ?text :length ?length} text-suffix ?end))",
            )
            .await?;
        assert!(rows.is_empty(), "{kind} {written}: {rows:?}");
    }
    Ok(())
}
