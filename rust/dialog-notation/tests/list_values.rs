//! A list and a tuple, `[1 2]`, are two values. Parentheses are not data
//! without a quote or a backtick, so where a value or a pattern stands they
//! are refused, with what to write. A list another writer stored is found and
//! answered as the quoted form it is.

use anyhow::Result;
use dialog_corpus::Composite;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Syntax};
use dialog_query::{AttributeStatement, Cardinality, Entity, Value, the};
use dialog_repository::CommitError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A notebook holding a relation of any value, and one that keeps what a
/// rule takes out of it, and the tuple `[1 2 3]`.
async fn open() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :t/pair :the xyz.t/pair :as any) (concept :t/first :the xyz.t/first :as any)",
        )
        .await?;
    notebook
        .submit("(assert (x:tuple :t/pair [1 2 3]))")
        .await?;
    Ok(notebook)
}

/// Unquoted parentheses are refused where a value and where a pattern
/// stand, nested in another value and in a rule too, and nothing is written.
#[dialog_common::test]
async fn it_refuses_unquoted_parentheses_as_data() -> Result<()> {
    let mut notebook = open().await?;
    for document in [
        "(assert (x:1 :t/pair (1 2)))",
        "(assert (x:1 :t/pair ((1 2) 3)))",
        "(assert (x:1 :t/pair [(1 2) 3]))",
        "(assert (x:1 :t/pair {:at (1 2)}))",
        "(assert (x:1 :t/pair (a:one b:two)))",
        "(assert (x:1 :t/pair (frob 1)))",
        "(select (?x :t/pair (?a ?b ?c)))",
        "(select (?x :t/pair (?a ... ?more)))",
        "(select (?x :t/pair (... ?all)))",
        "(select (?x :t/pair [(?a ?b) ?c]))",
        "(rule (deduce (?x :t/first ?more)) (?x :t/pair (_ ... ?more)))",
        "(rule (deduce (?x :t/first (?a ?b))) (?x :t/pair [?a ?b _]))",
    ] {
        let refusal = notebook
            .submit(document)
            .await
            .map_err(|error| error.downcast::<Error>());
        assert!(
            matches!(&refusal, Err(Ok(Error::Refused(why))) if why.contains("[1 2 3]")),
            "{document}: {refusal:?}"
        );
    }
    let (rows, _) = notebook.submit("(select (?x :t/pair _))").await?;
    assert_eq!(rows, vec!["(x:tuple :t/pair [1 2 3])"]);
    let (rows, _) = notebook.submit("(select (?x :t/first _))").await?;
    assert!(rows.is_empty(), "{rows:?}");
    Ok(())
}

/// A list stored through the API is found beside the tuple of the same
/// items, no tuple pattern takes it, and it is said as a quoted form.
#[dialog_common::test]
async fn it_answers_a_list_another_writer_stored() -> Result<()> {
    let mut notebook = open().await?;
    let list = Value::Composite(Composite::list([1u128, 2, 3].map(Value::UnsignedInt))?);
    let statement = AttributeStatement {
        the: the!("xyz.t/pair"),
        of: "x:list".parse::<Entity>()?,
        is: list.clone(),
        cardinality: Some(Cardinality::One),
    };
    notebook
        .branch
        .transact(|transaction| {
            let statement = statement.clone();
            async move { Ok::<_, CommitError>(transaction.assert(statement)) }
        })
        .perform(&notebook.operator)
        .await?;
    notebook.branch.refresh(&notebook.operator).await?;
    let tuple = "(x:tuple :t/pair [1 2 3])";
    for (select, expected) in [
        (
            "(select (?x :t/pair _))",
            vec!["(x:list :t/pair '(1 2 3))", tuple],
        ),
        ("(select (?x :t/pair [?a ?b ?c]))", vec![tuple]),
        ("(select (?x :t/pair [?a ... ?more]))", vec![tuple]),
        ("(select (?x :t/pair [1 2 3]))", vec![tuple]),
    ] {
        let (rows, said) = notebook.submit(select).await?;
        assert_eq!(rows, expected, "{select}: {said:?}");
    }
    assert_eq!(Syntax::Constant(list).printed()?, "'(1 2 3)");
    Ok(())
}

/// What a list of rows gives is a tuple, which is written back, and
/// matched, as the answer says it, whatever its first item is.
#[dialog_common::test]
async fn it_folds_into_a_tuple_that_reads_back() -> Result<()> {
    for (items, folded) in [
        (["[1 \"a\"]", "[2 \"b\"]"], "[[1 \"a\"] [2 \"b\"]]"),
        ([":done", ":todo"], "[:done :todo]"),
        (["1", "2"], "[1 2]"),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                "(concept :t/g :the xyz.t/g :as any) (concept :t/k :the xyz.t/k :as any) \
                 (concept :t/p :the xyz.t/p :as any) (concept :o/u :the xyz.o/u :as any) \
                 (rule (deduce (?g :o/u (list ?v :by ?k))) (_ :t/g ?g) (?x :t/g ?g) (?x :t/k ?k) (?x :t/p ?v))",
            )
            .await?;
        for (at, item) in items.iter().enumerate() {
            notebook
                .submit(&format!(
                    "(assert (x:{at} :t/g g:1)) (assert (x:{at} :t/k {at})) \
                     (assert (x:{at} :t/p {item}))"
                ))
                .await?;
        }
        let (rows, said) = notebook.submit("(select (?g :o/u _))").await?;
        assert_eq!(rows, vec![format!("(g:1 :o/u {folded})")], "{said:?}");
        let (rows, said) = notebook
            .submit(&format!("(select (?g :o/u {folded}))"))
            .await?;
        assert_eq!(rows, vec![format!("(g:1 :o/u {folded})")], "{said:?}");
        notebook
            .submit(&format!("(assert (x:back :t/p {folded}))"))
            .await?;
        let (rows, said) = notebook
            .submit(&format!("(select (?x :t/p {folded}))"))
            .await?;
        assert_eq!(rows, vec![format!("(x:back :t/p {folded})")], "{said:?}");
    }
    Ok(())
}

/// The claims of a list whose entries say an item, a position and a tag.
const ENTRIES: &str = "(concept :l/entry :the xyz.l/entry :as entity) (concept :l/name :the xyz.l/name :as text) \
     (concept :e/item :the xyz.e/item :as entity) (concept :e/at :the xyz.e/at :as natural) \
     (concept :i/title :the xyz.i/title :as text) (concept :i/tag :the xyz.i/tag :as text) \
     (concept :l/titles :the xyz.l/titles :as any)";

/// Two titles at position 1, one of them of two items; one title at 2 and at 3.
/// An item is found through each of its tags.
const HELD: &str = r#"(assert (l:1 :l/name "l")) (assert (l:1 :l/entry* e:1)) (assert (l:1 :l/entry* e:2))
    (assert (l:1 :l/entry* e:3)) (assert (l:1 :l/entry* e:4)) (assert (l:1 :l/entry* e:5))
    (assert (e:1 :e/item i:a :e/at 2)) (assert (e:2 :e/item i:b :e/at 1))
    (assert (e:3 :e/item i:a :e/at 3)) (assert (e:4 :e/item i:c :e/at 1))
    (assert (e:5 :e/item i:d :e/at 1))
    (assert (i:a :i/title "a")) (assert (i:b :i/title "b"))
    (assert (i:c :i/title "c")) (assert (i:d :i/title "b"))
    (assert (i:a :i/tag* "x")) (assert (i:a :i/tag* "y")) (assert (i:b :i/tag* "x"))
    (assert (i:c :i/tag* "x")) (assert (i:d :i/tag* "x"))"#;

/// The rule that concludes `value` of a list over its entries, beside `named`.
fn of_entries(value: &str, named: &str) -> String {
    format!(
        "(rule (deduce (?l :l/titles {value})) (?l :l/name _) (?l :l/entry* ?e) (?e :e/item ?i) (?e :e/at ?at) \
         (?i :i/title ?t) (?i :i/tag* _) {named})"
    )
}

/// A spread holds an item for each entry it is read of, in the order of the
/// key: a title of two items twice, and an item at two positions twice. What an
/// entry is found through besides, each tag of its item, adds none. It is there
/// for a list with entries where nothing else names the list, and empty for one
/// without where something does.
#[dialog_common::test]
async fn it_spreads_an_item_for_each_entry() -> Result<()> {
    let key = "(?key = [?at ?t])";
    for (value, beside, listed) in [
        ("(list ?t :by ?at)", "", r#"["b" "c" "b" "a" "a"]"#),
        (
            "{:all (list ?t :by ?at)}",
            "",
            r#"{:all ["b" "c" "b" "a" "a"]}"#,
        ),
        (
            "[0 ... (list ?t :by ?at)]",
            "",
            r#"[0 "b" "c" "b" "a" "a"]"#,
        ),
        ("(list ?i :by ?at)", "", "[i:b i:c i:d i:a i:a]"),
        ("(list ?i :by ?key)", key, "[i:b i:d i:c i:a i:a]"),
        ("{:n (count ?i)}", "", "{:n 4}"),
        (
            "{:n (count ?t) :all (distinct ?t)}",
            "",
            r#"{:all #{"a" "b" "c"} :n 3}"#,
        ),
    ] {
        for (named, of_none) in [("(?l :l/name _)", true), ("(?l :l/entry* _)", false)] {
            let mut notebook = Notebook::open().await?;
            let rule = of_entries(value, beside).replace("(?l :l/name _)", named);
            notebook.submit(&format!("{ENTRIES} {rule}")).await?;
            notebook.submit(HELD).await?;
            notebook.submit(r#"(assert (l:2 :l/name "none"))"#).await?;
            let (rows, said) = notebook.submit("(select (?l :l/titles _))").await?;
            assert_eq!(
                rows.first().map(String::as_str),
                Some(format!("(l:1 :l/titles {listed})").as_str()),
                "{rule}: {said:?}"
            );
            assert_eq!(rows.len(), 1 + usize::from(of_none), "{rule}: {rows:?}");
        }
    }
    Ok(())
}

/// An item that stands at two keys of a keyed collection is spread at each, and
/// two at one key both stand there. A set of the same rows holds each once.
#[dialog_common::test]
async fn it_spreads_an_item_at_each_key_it_stands_at() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(
            "(concept :l/slot :the xyz.l.slot :as {keyword keyword})
             (concept :l/all :the xyz.l/all :as {:list any :set any})
             (rule (deduce (?l :l/all {:list (list ?v :by ?k) :set [... (distinct ?v)]}))
               (?l :l/slot* {_ _}) (?l :l/slot* {?k ?v}))
             (assert (l:1 :l/slot* {:a :A})) (assert (l:1 :l/slot* {:a :B})) (assert (l:1 :l/slot* {:b :B}))",
        )
        .await?;
    let (rows, said) = notebook.submit("(select (?l :l/all ?all))").await?;
    assert_eq!(
        rows,
        ["(l:1 :l/all {:list [:A :B :B] :set [:A :B]})"],
        "{said:?}"
    );
    Ok(())
}

/// `list` is no word of a rule: each spelling of it is refused with the spread
/// that says it.
#[dialog_common::test]
fn it_refuses_a_list_with_the_spread_that_says_it() -> Result<()> {
    let spread = "`(list ?t :by ?at)`";
    for (value, beside, says) in [
        ("(list ?t :by ?at)", "", spread),
        ("(list {?at ?t})", "", spread),
        ("{:all (list {?at ?t})}", "", spread),
        ("(list {:of ?t :order ?at})", "", spread),
        ("(list ?t)", "", spread),
        ("?xs", "(?xs = (list {?at ?t}))", spread),
        ("?xs", "(?xs = (list {:of ?t :order ?at}))", spread),
    ] {
        let rule = of_entries(value, beside);
        let checked = check(&Analyzer::new()?, &format!("{ENTRIES} {rule}"));
        let said: Vec<_> = checked.refusals().map(|it| it.message.clone()).collect();
        assert!(
            matches!(said.as_slice(), [said] if said.contains(says)),
            "{value} {beside}: {said:?}"
        );
    }
    Ok(())
}
