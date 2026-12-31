//! A list and a tuple, `[1 2]`, are two values. Parentheses are not data
//! without a quote or a backtick, so where a value or a pattern stands they
//! are refused, with what to write. A list another writer stored is found and
//! answered as the quoted form it is.

use anyhow::Result;
use dialog_corpus::Composite;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step, Syntax};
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
                 (rule (deduce (?g :o/u ?vs)) (?x :t/g ?g) (?x :t/k ?k) (?x :t/p ?v) \
                  (?vs = (list {:of ?v :order ?k})))",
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

/// A list a rule names is the finished set of its pairs, in order: a pair found
/// through two matches is in it once, one title at two positions twice, and of
/// two at one position both, in the order of their values. A spread of the same
/// rows holds each entry's.
#[dialog_common::test]
async fn it_lists_each_pair_once_in_its_order() -> Result<()> {
    for (value, named, listed) in [
        (
            "?xs",
            "(?xs = (list {:of ?t :order ?at}))",
            r#"["b" "c" "a" "a"]"#,
        ),
        (
            "{:all ?xs}",
            "(?xs = (list {:of ?t :order ?at}))",
            r#"{:all ["b" "c" "a" "a"]}"#,
        ),
        (
            "[0 ... ?xs]",
            "(?xs = (list {:of ?t :order ?at}))",
            r#"[0 "b" "c" "a" "a"]"#,
        ),
        (
            "?xs",
            "(?xs = (list {:of ?i :order [?at ?t]}))",
            "[i:b i:d i:c i:a i:a]",
        ),
        (
            "?xs",
            "(?xs = (list {:of {:t ?t} :order ?t}))",
            r#"[{:t "a"} {:t "b"} {:t "c"}]"#,
        ),
        ("[... {?at ?t}]", "", r#"["b" "c" "b" "a" "a"]"#),
        ("?n", "(?n = (count ?i))", "4"),
        (
            "{:n ?n :all ?all}",
            "(?n = (count ?t)) (?all = (distinct ?t))",
            r#"{:all #{"a" "b" "c"} :n 3}"#,
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        let rule = of_entries(value, named);
        notebook.submit(&format!("{ENTRIES} {rule}")).await?;
        notebook.submit(HELD).await?;
        let (rows, said) = notebook.submit("(select (?l :l/titles _))").await?;
        assert_eq!(
            rows,
            [format!("(l:1 :l/titles {listed})")],
            "{rule}: {said:?}"
        );
    }
    Ok(())
}

/// A fold a rule names is stored as the one its head says, where a head can say
/// it, and a list of the entities its rows are read of as the spread of them.
#[dialog_common::test]
fn it_stores_a_fold_named_as_the_one_in_place() -> Result<()> {
    let stored = |rule: &str| -> Result<Vec<Value>> {
        let checked = check(&Analyzer::new()?, &format!("{ENTRIES} {rule}"));
        let said: Vec<_> = checked.refusals().map(|it| it.message.clone()).collect();
        assert!(said.is_empty(), "{rule}: {said:?}");
        let records = checked.steps().iter().flat_map(|step| match step {
            Step::Deduce(rule) => vec![rule.stored()],
            Step::Shaped(shaped) => shaped.stored.iter().map(|rule| rule.stored()).collect(),
            _ => Vec::new(),
        });
        Ok(records.collect())
    };
    let listed = "(?xs = (list {:of ?e :order ?at}))";
    for (named, in_place) in [
        (
            of_entries("?n", "(?n = (count ?i))"),
            of_entries("(count ?i)", ""),
        ),
        (
            of_entries("{:n ?n}", "(?n = (count ?i))"),
            of_entries("{:n (count ?i)}", ""),
        ),
        (
            of_entries("{:n ?n}", "(?n = (distinct ?i))"),
            of_entries("{:n (distinct ?i)}", ""),
        ),
        (
            of_entries("{:n ?xs}", listed),
            of_entries("{:n [... {?at ?e}]}", ""),
        ),
    ] {
        let named = stored(&named)?;
        assert_eq!(named.len(), 1);
        assert_eq!(named, stored(&in_place)?);
    }
    Ok(())
}

/// A list stands in no head, one without an order is none, and no premise reads
/// what a fold gives.
#[dialog_common::test]
fn it_refuses_a_list_out_of_its_place() -> Result<()> {
    let named = "(?xs = (list {:of ?t :order ?at}))";
    for (value, beside, says) in [
        ("(list ?t :by ?at)", "", named),
        ("{:all (list ?t :by ?at)}", "", named),
        ("[... (distinct (list ?t :by ?at))]", "", named),
        ("(list {:of ?t :order ?at})", "", named),
        ("(list ?t)", "", named),
        ("?xs", "(?xs = (list ?t :by ?at))", named),
        ("?xs", "(?xs = (list {:of ?t}))", "is no list"),
        ("?xs", "(?xs = (list {:of ?t :order 1}))", "is no list"),
        ("?xs", "(?xs = (list {:of ?t :order []}))", "is no list"),
        (
            "?n",
            "(?xs = (list {:of ?t :order ?at})) (?xs length ?n)",
            "only the head takes it",
        ),
        (
            "?xs",
            "(?xs = (count ?t)) (unless (?xs > 3))",
            "only the head takes it",
        ),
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
