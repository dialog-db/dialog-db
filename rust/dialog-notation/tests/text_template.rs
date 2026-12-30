//! Trial: one pattern that takes a text apart and builds it, a tag over the
//! formula `text-template`, which runs by whichever side is known.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::{Notebook, renderers};

/// `(text/is ?text (text/pattern … ))`: the macros walk the parts of the
/// pattern into the template and the list of its variables.
const PATTERN: &str = r##"
(rule (deduce (?f :syntax-expansion* `(text/walk [:is ?text] [] [] ... ?parts)))
  (?f :syntax-form `(text/is ?text (text/pattern ... ?parts))))
(rule (deduce (?f :syntax-expansion* `(text/walk [:fits ?text] [] [] ... ?parts)))
  (?f :syntax-form `(text/fits ?text (text/pattern ... ?parts))))
(rule (deduce (?f :syntax-expansion* `(text/walk ?text [... ?by :text] [... ?is ?part] ... ?rest)))
  (?f :syntax-form `(text/walk ?text [... ?by] [... ?is] (text ?part) ... ?rest)))
(rule (deduce (?f :syntax-expansion* `(text/walk ?text [... ?by ?part] ?is ... ?rest)))
  (?f :syntax-form `(text/walk ?text [... ?by] ?is ?part ... ?rest))
  (text ?part))
(rule (deduce (?f :syntax-expansion* `(text/walk ?text [... ?by :text] [... ?is ?part] ... ?rest)))
  (?f :syntax-form `(text/walk ?text [... ?by] [... ?is] ?part ... ?rest))
  (variable ?part))
(rule (deduce (?f :syntax-expansion* `(text/walk ?text [... ?by :entity] [... ?is ?part] ... ?rest)))
  (?f :syntax-form `(text/walk ?text [... ?by] [... ?is] (entity ?part) ... ?rest)))
(rule (deduce (?f :syntax-expansion* `(text/walk ?text [... ?by :natural] [... ?is ?part] ... ?rest)))
  (?f :syntax-form `(text/walk ?text [... ?by] [... ?is] (natural ?part) ... ?rest)))
(rule (deduce (?f :syntax-expansion* `({:of ?text :by ?by} text-template ?is)))
  (?f :syntax-form `(text/walk [:is ?text] ?by ?is)))
(rule (deduce (?f :syntax-expansion* `({:of ?text :by ?by} text-template _)))
  (?f :syntax-form `(text/walk [:fits ?text] ?by ?is)))"##;

/// A notebook with the pattern's macros, which `document` is given to.
async fn notebook(document: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open_with(renderers()).await?;
    notebook.submit(PATTERN).await?;
    notebook.submit(document).await?;
    Ok(notebook)
}

/// What each of `relations` holds.
async fn told(notebook: &mut Notebook, relations: &[&str]) -> Result<Vec<String>> {
    let mut said = Vec::new();
    for relation in relations {
        let (mut rows, _) = notebook
            .submitted(&format!("(select (?a :{relation} ?is))"))
            .await?;
        rows.sort();
        said.extend(rows);
    }
    Ok(said)
}

/// The formula with no macro.
#[dialog_common::test]
async fn it_reads_and_builds_without_a_macro() -> Result<()> {
    let mut notebook = notebook(
        r##"
(concept :p/path :the app.p/path :as text)
(concept :p/note :the app.p/note :as entity)
(concept :p/made :the app.p/made :as text)
(assert (p:1 :p/path "/note:1/a"))
(rule (deduce (?p :p/note ?note))
  (?p :p/path ?path) ({:of ?path :by ["/" :entity]} text-template [?note]))
(rule (deduce (?p :p/made* ?path))
  (?p :p/note ?note) ({:of ?path :by ["/" :entity]} text-template [?note]))"##,
    )
    .await?;
    assert_eq!(
        told(&mut notebook, &["p/note", "p/made*"]).await?,
        ["(p:1 :p/note note:1/a)", "(p:1 :p/made* \"/note:1/a\")"]
    );
    Ok(())
}

/// `/{*entity}` and `/{*entity}@{*model}`, read, built, and with one variable
/// known.
#[dialog_common::test]
async fn it_reads_and_builds_a_route() -> Result<()> {
    let mut notebook = notebook(
        r##"
(concept :tab/address :the app.tab/address :as text)
(concept :tab/shows :the app.tab/shows :as entity)
(concept :tab/model :the app.tab/model :as text)
(concept :tab/link :the app.tab/link :as text)
(concept :tab/whole :the app.tab/whole :as entity)
(concept :tab/of-note :the app.tab/of-note :as text)
(concept :tab/problem :the app.tab/problem :as text)
(assert (t:1 :tab/address "/note:1/a@app/note@2"))
(assert (t:2 :tab/address "/note:1"))
(assert (t:3 :tab/address "x/note:1@app/note"))
(rule (deduce (?t :tab/shows ?note))
  (?t :tab/address ?path)
  (text/is ?path #text/pattern "/"(entity ?note)"@"?model))
(rule (deduce (?t :tab/model ?model))
  (?t :tab/address ?path)
  (text/is ?path #text/pattern "/"(entity ?note)"@"?model))
(rule (deduce (?t :tab/link* ?path))
  (?t :tab/shows ?note) (?t :tab/model ?model)
  (text/is ?path #text/pattern "/"(entity ?note)"@"?model))
(rule (deduce (?t :tab/whole ?note))
  (?t :tab/address ?path)
  (text/is ?path #text/pattern "/"(entity ?note)))
(rule (deduce (?t :tab/of-note ?model))
  (?t :tab/address ?path) (?t :tab/shows ?note)
  (text/is ?path #text/pattern "/"(entity ?note)"@"?model))
(rule (deduce (?t :tab/problem "an address is `/note@model`"))
  (?t :tab/address ?path)
  (unless (text/fits ?path #text/pattern "/"(entity _)"@"(text _))))"##,
    )
    .await?;
    assert_eq!(
        told(
            &mut notebook,
            &[
                "tab/shows",
                "tab/model",
                "tab/link*",
                "tab/whole",
                "tab/of-note",
                "tab/problem"
            ]
        )
        .await?,
        [
            "(t:1 :tab/shows note:1/a)",
            "(t:1 :tab/model \"app/note@2\")",
            "(t:1 :tab/link* \"/note:1/a@app/note@2\")",
            "(t:1 :tab/whole note:1/a@app/note@2)",
            "(t:2 :tab/whole note:1)",
            "(t:1 :tab/of-note \"app/note@2\")",
            "(t:2 :tab/problem \"an address is `/note@model`\")",
            "(t:3 :tab/problem \"an address is `/note@model`\")",
        ]
    );
    Ok(())
}

/// Neither the text nor every variable known: refused where the rule is
/// written.
#[dialog_common::test]
async fn it_refuses_what_neither_side_gives() -> Result<()> {
    let mut notebook = notebook(
        r##"
(concept :n/note :the app.n/note :as entity)
(concept :n/link :the app.n/link :as text)"##,
    )
    .await?;
    let refused = notebook
        .submit(
            r##"(rule (deduce (?n :n/link* ?path))
  (?n :n/note ?note)
  (text/is ?path #text/pattern "/"(entity ?note)"@"?model))"##,
        )
        .await;
    println!(
        "REFUSED: {:#}",
        refused
            .as_ref()
            .err()
            .map(|e| format!("{e:?}").replace('\n', " "))
            .unwrap_or_default()
    );
    assert!(refused.is_err());
    let refused = notebook
        .submit(
            r##"(rule (deduce (?n :n/note ?note))
  (?n :n/link ?path)
  (text/is ?path #text/pattern (entity ?note)?model))"##,
        )
        .await;
    println!(
        "REFUSED: {:#}",
        refused
            .as_ref()
            .err()
            .map(|e| format!("{e:?}").replace('\n', " "))
            .unwrap_or_default()
    );
    assert!(refused.is_err());
    Ok(())
}

/// Building and reading back: what would read back as something else is not
/// built, and a text that would be built otherwise is not read.
#[dialog_common::test]
async fn it_gives_back_what_it_was_given() -> Result<()> {
    let mut notebook = notebook(
        r##"
(concept :s/name :the app.s/name :as text)
(concept :s/ending :the app.s/ending :as text)
(concept :s/selector :the app.s/selector :as text)
(concept :s/problem :the app.s/problem :as text)
(concept :s/back :the app.s/back :as any)
(concept :v/text :the app.v/text :as text)
(concept :v/major :the app.v/major :as natural-number)
(assert (s:1 :s/name "Ana"))
(assert (s:1 :s/ending "2doK"))
(assert (s:2 :s/name "Ana"))
(assert (s:2 :s/ending "2d#K"))
(assert (s:3 :s/name "A#a"))
(assert (s:3 :s/ending "2doK"))
(assert (v:1 :v/text "1.2"))
(assert (v:2 :v/text "01.2"))
(rule (deduce (?s :s/selector* ?selector))
  (?s :s/name ?name) (?s :s/ending ?ending)
  (text/is ?selector #text/pattern ?name"#"?ending))
(rule (deduce (?s :s/problem "a name with `#` can't be written in a selector"))
  (?s :s/name ?name) (?s :s/ending ?ending)
  (?parts = [?name ?ending])
  (unless ({:of _ :by [:text "#" :text]} text-template ?parts)))
(rule (deduce (?s :s/back* [?name ?ending]))
  (?s :s/selector* ?selector)
  (text/is ?selector #text/pattern ?name"#"?ending))
(rule (deduce (?v :v/major ?major))
  (?v :v/text ?text)
  (text/is ?text #text/pattern (natural ?major)"."(natural ?minor)))"##
            .replace(":as natural-number", ":as any")
            .as_str(),
    )
    .await?;
    assert_eq!(
        told(
            &mut notebook,
            &["s/selector*", "s/problem", "s/back*", "v/major"]
        )
        .await?,
        [
            "(s:1 :s/selector* \"Ana#2doK\")",
            "(s:2 :s/selector* \"Ana#2d#K\")",
            "(s:3 :s/problem \"a name with `#` can't be written in a selector\")",
            "(s:1 :s/back* [\"Ana\" \"2doK\"])",
            "(s:2 :s/back* [\"Ana\" \"2d#K\"])",
            "(v:1 :v/major 1)",
        ]
    );
    Ok(())
}

/// A DID link with a suggested name, read and built.
#[dialog_common::test]
async fn it_reads_and_builds_a_link() -> Result<()> {
    let mut notebook = notebook(
        r##"
(concept :l/url :the app.l/url :as text)
(concept :l/did :the app.l/did :as entity)
(concept :l/name :the app.l/name :as text)
(concept :l/again :the app.l/again :as text)
(assert (l:1 :l/url "did:key:z6Mk?name=Ben%20B."))
(assert (l:2 :l/url "did:key:z6Mk?name=Ren%C3%a9"))
(assert (l:3 :l/url "did:key:z6Mk?name=%FF"))
(rule (deduce (?l :l/did ?did))
  (?l :l/url ?url)
  (text/is ?url #text/pattern (entity ?did)"?name="?encoded))
(rule (deduce (?l :l/name ?name))
  (?l :l/url ?url)
  (text/is ?url #text/pattern (entity ?did)"?name="?encoded)
  (?encoded text-percent ?name))
(rule (deduce (?l :l/again* ?url))
  (?l :l/did ?did) (?l :l/name ?name)
  (?encoded text-percent ?name)
  (text/is ?url #text/pattern (entity ?did)"?name="?encoded))"##,
    )
    .await?;
    assert_eq!(
        told(&mut notebook, &["l/did", "l/name", "l/again*"]).await?,
        [
            "(l:1 :l/did did:key:z6Mk)",
            "(l:2 :l/did did:key:z6Mk)",
            "(l:3 :l/did did:key:z6Mk)",
            "(l:1 :l/name \"Ben B.\")",
            "(l:2 :l/name \"René\")",
            "(l:1 :l/again* \"did:key:z6Mk?name=Ben%20B.\")",
            "(l:2 :l/again* \"did:key:z6Mk?name=Ren%C3%A9\")",
        ]
    );
    Ok(())
}

/// A pattern with a name, saved in one document, used by itself and inside a
/// second one in later documents. It is one macro, of the walk's word.
#[dialog_common::test]
async fn it_names_a_pattern_and_nests_it() -> Result<()> {
    let mut notebook = notebook(
        r##"
(rule (deduce (?f :syntax-expansion* `(text/walk ?text ?by ?is (natural ?a) "." (natural ?b) ... ?rest)))
  (?f :syntax-form `(text/walk ?text ?by ?is (version/number ?a ?b) ... ?rest)))"##,
    )
    .await?;
    notebook
        .submit(
            r##"
(rule (deduce (?f :syntax-expansion* `(text/walk ?text ?by ?is ?name "@" (version/number ?a ?b) ... ?rest)))
  (?f :syntax-form `(text/walk ?text ?by ?is (version/release ?name ?a ?b) ... ?rest)))"##,
        )
        .await?;
    notebook
        .submit(
            r##"
(concept :r/path :the app.r/path :as text)
(concept :r/parts :the app.r/parts :as any)
(concept :r/again :the app.r/again :as text)
(assert (r:1 :r/path "/packages/dialog@0.6"))
(rule (deduce (?r :r/parts [?name ?a ?b]))
  (?r :r/path ?path)
  (text/is ?path #text/pattern "/packages/"(version/release ?name ?a ?b)))
(rule (deduce (?r :r/again* ?path))
  (?r :r/parts [?name ?a ?b])
  (text/is ?path #text/pattern "/packages/"(version/release ?name ?a ?b)))"##,
        )
        .await?;
    assert_eq!(
        told(&mut notebook, &["r/parts", "r/again*"]).await?,
        [
            "(r:1 :r/parts [\"dialog\" 0 6])",
            "(r:1 :r/again* \"/packages/dialog@0.6\")",
        ]
    );
    Ok(())
}
