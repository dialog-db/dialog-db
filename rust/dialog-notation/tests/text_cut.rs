//! Trial: Sapling's selectors, DID links and names, and a route, said by
//! ordinary rules with `text-split`, `text-normalize` and `text-characters`.

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::{Notebook, renderers};

/// What `document` answers for each relation of `asked`.
async fn told(document: &str, asked: &[&str]) -> Result<Vec<String>> {
    let mut notebook = Notebook::open_with(renderers()).await?;
    notebook.submit(document).await?;
    let mut said = Vec::new();
    for relation in asked {
        let (mut rows, _) = notebook
            .submitted(&format!("(select (?a :{relation} ?is))"))
            .await?;
        rows.sort();
        said.extend(rows);
    }
    Ok(said)
}

/// A selector is a DID, a name and the ending of a key, or a name.
const SELECTOR: &str = r##"
(concept :ask/for :the app.ask/for :as text)
(concept :ask/did :the app.ask/did :as text)
(concept :ask/name :the app.ask/name :as text)
(concept :ask/ending :the app.ask/ending :as text)
(concept :ask/problem :the app.ask/problem :as text)
(assert (a:did :ask/for "did:key:z6Mk#x"))
(assert (a:both :ask/for "Ana#2doK#1"))
(assert (a:name :ask/for "Ana"))
(assert (a:short :ask/for "Ana#2do"))
(assert (a:empty :ask/for ""))
(rule (deduce (?a :ask/did ?text))
  (?a :ask/for ?text) ({:text ?text :pattern "did:*"} text-like _))
(rule (deduce (?a :ask/name ?name))
  (?a :ask/for ?text) (unless ({:text ?text :pattern "did:*"} text-like _))
  ({:of ?text :at ["#"]} text-split [?name ?end])
  ({:text ?end :pattern "????*"} text-like _))
(rule (deduce (?a :ask/ending ?end))
  (?a :ask/for ?text) (unless ({:text ?text :pattern "did:*"} text-like _))
  ({:of ?text :at ["#"]} text-split [_ ?end])
  ({:text ?end :pattern "????*"} text-like _))
(rule (deduce (?a :ask/name ?text))
  (?a :ask/for ?text) (unless ({:text ?text :pattern "did:*"} text-like _))
  (unless ({:text ?text :pattern "*#*"} text-like _))
  (unless (?text = "")))
(rule (deduce (?a :ask/problem "a selector must not be empty"))
  (?a :ask/for ""))
(rule (deduce (?a :ask/problem "the suffix after `#` must be 4 characters or longer"))
  (?a :ask/for ?text) (unless ({:text ?text :pattern "did:*"} text-like _))
  ({:of ?text :at ["#"]} text-split [_ ?end])
  (unless ({:text ?end :pattern "????*"} text-like _)))"##;

#[dialog_common::test]
async fn it_reads_a_selector() -> Result<()> {
    assert_eq!(
        told(
            SELECTOR,
            &["ask/did", "ask/name", "ask/ending", "ask/problem"]
        )
        .await?,
        [
            "(a:did :ask/did \"did:key:z6Mk#x\")",
            "(a:both :ask/name \"Ana\")",
            "(a:name :ask/name \"Ana\")",
            "(a:both :ask/ending \"2doK#1\")",
            "(a:empty :ask/problem \"a selector must not be empty\")",
            "(a:short :ask/problem \"the suffix after `#` must be 4 characters or longer\")",
        ]
    );
    Ok(())
}

/// The DID of a link, and the first `name` of its query.
const LINK: &str = r##"
(concept :link/url :the app.link/url :as text)
(concept :link/did :the app.link/did :as text)
(concept :link/name :the app.link/name :as text)
(concept :link/query :the app.link/query :as text)
(assert (l:bare :link/url "did:key:z6Mk"))
(assert (l:named :link/url "did:key:z6Mk?name=Ben%20B."))
(assert (l:late :link/url "did:key:z6Mk?x=1&surname=B&name=Ben&name=Al#name=C"))
(assert (l:none :link/url "did:key:z6Mk?x=1"))
(rule (deduce (?l :link/did ?did))
  (?l :link/url ?url)
  ({:first ?url :second "?"} text-concatenate ?ended)
  ({:of ?ended :at ["?"]} text-split [?did _]))
(rule (deduce (?l :link/query ?query))
  (?l :link/url ?url)
  ({:first ?url :second "#"} text-concatenate ?ended)
  ({:of ?ended :at ["?" "#"]} text-split [_ ?query _]))
(rule (deduce (?l :link/name ?name))
  (?raw text-percent-decode ?name)
  (?l :link/query ?query)
  ({:first "&" :second ?query} text-concatenate ?all)
  ({:first ?all :second "&"} text-concatenate ?ended)
  ({:of ?ended :at ["&name=" "&"]} text-split [_ ?raw _]))"##;

#[dialog_common::test]
async fn it_reads_a_link() -> Result<()> {
    assert_eq!(
        told(LINK, &["link/did", "link/name"]).await?,
        [
            "(l:bare :link/did \"did:key:z6Mk\")",
            "(l:late :link/did \"did:key:z6Mk\")",
            "(l:named :link/did \"did:key:z6Mk\")",
            "(l:none :link/did \"did:key:z6Mk\")",
            "(l:late :link/name \"Ben\")",
            "(l:named :link/name \"Ben B.\")",
        ]
    );
    Ok(())
}

/// One pattern, `#app/path "/"?entity"@"?model`, that `app/match` takes a text
/// apart with and `app/build` makes one with. The macros walk the parts of the
/// pattern and come to one premise.
const PATTERN: &str = r##"
(rule (deduce (?f :syntax-expansion* `(app/piece ?word ?text [] [] ... ?parts)))
  (?f :syntax-form `(?word ?text (app/path ... ?parts)))
  (?word = `app/match))
(rule (deduce (?f :syntax-expansion* `(app/piece ?word ?text [] [] ... ?parts)))
  (?f :syntax-form `(?word ?text (app/path ... ?parts)))
  (?word = `app/build))
(rule (deduce (?f :syntax-expansion* `(app/piece ?word ?text [... ?at ?part] [... ?is ""] ... ?rest)))
  (?f :syntax-form `(app/piece ?word ?text [... ?at] [... ?is] ?part ... ?rest))
  (text ?part))
(rule (deduce (?f :syntax-expansion* `(app/between ?word ?text [... ?at] [... ?is ?part] ... ?rest)))
  (?f :syntax-form `(app/piece ?word ?text [... ?at] [... ?is] ?part ... ?rest))
  (unless (text ?part)))
(rule (deduce (?f :syntax-expansion* `(app/done ?word ?text ?at [... ?is ""])))
  (?f :syntax-form `(app/piece ?word ?text ?at [... ?is])))
(rule (deduce (?f :syntax-expansion* `(app/piece ?word ?text [... ?at ?part] ?is ... ?rest)))
  (?f :syntax-form `(app/between ?word ?text [... ?at] ?is ?part ... ?rest))
  (text ?part))
(rule (deduce (?f :syntax-error "two variables of a pattern need a text between them"))
  (?f :syntax-form `(app/between ?word ?text ?at ?is ?part ... ?rest))
  (unless (text ?part)))
(rule (deduce (?f :syntax-expansion* `(app/done ?word ?text ?at ?is)))
  (?f :syntax-form `(app/between ?word ?text ?at ?is)))
(rule (deduce (?f :syntax-expansion* `({:of ?text :at ?at} text-split ?is)))
  (?f :syntax-form `(app/done app/match ?text ?at ?is)))
(rule (deduce (?f :syntax-expansion* `({:of ?is :at ?at} text-join ?text)))
  (?f :syntax-form `(app/done app/build ?text ?at ?is)))"##;

const ROUTE: &str = r##"
(concept :tab/address :the app.tab/address :as text)
(concept :tab/entity :the app.tab/entity :as text)
(concept :tab/model :the app.tab/model :as text)
(concept :tab/again :the app.tab/again :as text)
(concept :tab/problem :the app.tab/problem :as text)
(assert (t:1 :tab/address "/note:1/a@app/note@2"))
(assert (t:2 :tab/address "/note:1"))
(assert (t:3 :tab/address "x/note:1@app/note"))
(rule (deduce (?t :tab/entity ?entity))
  (?t :tab/address ?path)
  (app/match ?path #app/path "/"?entity"@"?model))
(rule (deduce (?t :tab/model ?model))
  (?t :tab/address ?path)
  (app/match ?path #app/path "/"?entity"@"?model))
(rule (deduce (?t :tab/again ?path))
  (?t :tab/entity ?entity) (?t :tab/model ?model)
  (app/build ?path #app/path "/"?entity"@"?model))
(rule (deduce (?t :tab/problem "an address is `/note@model`"))
  (?t :tab/address ?path)
  (unless (app/match ?path #app/path "/"_"@"_)))"##;

#[dialog_common::test]
async fn it_reads_and_builds_a_route() -> Result<()> {
    let mut notebook = Notebook::open_with(renderers()).await?;
    for form in PATTERN.split("\n(rule ").skip(1) {
        notebook.submit(&format!("(rule {form}")).await?;
    }
    notebook.submit(ROUTE).await?;
    let mut said = Vec::new();
    for relation in ["tab/entity", "tab/model", "tab/again", "tab/problem"] {
        let (mut rows, _) = notebook
            .submitted(&format!("(select (?a :{relation} ?is))"))
            .await?;
        rows.sort();
        said.extend(rows);
    }
    assert_eq!(
        said,
        [
            "(t:1 :tab/entity \"note:1/a\")",
            "(t:1 :tab/model \"app/note@2\")",
            "(t:1 :tab/again \"/note:1/a@app/note@2\")",
            "(t:2 :tab/problem \"an address is `/note@model`\")",
            "(t:3 :tab/problem \"an address is `/note@model`\")",
        ]
    );
    Ok(())
}

/// Sapling's rules 1 to 8 for a name, over the name in form C.
fn names() -> String {
    let mut document = r##"
(concept :name/given :the app.name/given :as text)
(concept :name/normal :the app.name/normal :as text)
(concept :name/broken* :the app.name/broken :as integer)
(concept :name/first :the app.name/first :as integer)
(rule (deduce (?n :name/normal ?is)) (?n :name/given ?given) (?given text-normalize ?is))
(rule (deduce (?n :name/broken* 1)) (?n :name/normal ""))
(rule (deduce (?n :name/broken* 2))
  (?n :name/normal ?is) (?is text-length ?bytes) (?bytes > 64))
(rule (deduce (?n :name/broken* 3))
  (?n :name/normal ?is) (?is text-characters {:category ?kind})
  (["Cc" "Cf" "Cn" "Co" "Cs" "Zl" "Zp"] collection-member ?kind))
(rule (deduce (?n :name/broken* 4))
  (?n :name/normal ?is) (?is text-characters {:ignorable true}))
(rule (deduce (?n :name/broken* 5))
  (?n :name/normal ?is) (?is text-characters {:category "Zs" :is ?space})
  (unless (?space = " ")))
(rule (deduce (?n :name/broken* 6))
  (?n :name/normal ?is) ({:text ?is :pattern " *"} text-like _))
(rule (deduce (?n :name/broken* 6))
  (?n :name/normal ?is) ({:text ?is :pattern "* "} text-like _))
(rule (deduce (?n :name/broken* 7))
  (?n :name/normal ?is) ({:text ?is :pattern "*#*"} text-like _))
(rule (deduce (?n :name/broken* 8))
  (?n :name/normal ?is) ({:text ?is :pattern "did:*"} text-like _))
(rule (deduce (?n :name/first ?rule)) (?n :name/broken* (min ?rule)))
"##
    .to_string();
    for (entity, name) in NAMES {
        document.push_str(&format!("(assert (n:{entity} :name/given \"{name}\"))\n"));
    }
    document
}

/// A name for each rule it breaks first, and one that breaks none, written
/// with a combining accent.
const NAMES: [(&str, &str); 10] = [
    ("0", "Ren\u{65}\u{301} B."),
    ("1", ""),
    (
        "2",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ),
    ("3", "a\u{200B}b"),
    ("4", "a\u{34F}b"),
    ("5", "a\u{A0}b"),
    ("6", " a"),
    ("7", "a#b"),
    ("8", "did:a"),
    ("9", "a "),
];

#[dialog_common::test]
async fn it_checks_a_name() -> Result<()> {
    let said = told(&names(), &["name/normal", "name/first"]).await?;
    assert_eq!(said[0], "(n:0 :name/normal \"Ren\u{E9} B.\")");
    assert_eq!(
        said[10..],
        [
            "(n:1 :name/first 1)",
            "(n:2 :name/first 2)",
            "(n:3 :name/first 3)",
            "(n:4 :name/first 4)",
            "(n:5 :name/first 5)",
            "(n:6 :name/first 6)",
            "(n:7 :name/first 7)",
            "(n:8 :name/first 8)",
            "(n:9 :name/first 6)",
        ]
    );
    Ok(())
}
