//! A list and a tuple, `[1 2]`, are two values, and the notation writes the
//! tuple alone. Parentheses are not data without a quote, so where a value
//! or a pattern stands they are refused, with what to write. A list another
//! writer stored is found, answered as the value it is and shown as what
//! reads back as no value.

use anyhow::Result;
use dialog_corpus::Composite;
use dialog_notation::{Error, Syntax};
use dialog_query::attribute::Relation;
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
        .submit("(claim (:t/pair any) :xyz.t/pair) (claim (:t/first any) :xyz.t/first)")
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
        "(assert (x:1 :t/pair (:done 1)))",
        "(assert (x:1 :t/pair (frob 1)))",
        "(select (?x :t/pair (?a ?b ?c)))",
        "(select (?x :t/pair (?a ... ?more)))",
        "(select (?x :t/pair (... ?all)))",
        "(select (?x :t/pair [(?a ?b) ?c]))",
        "(deduce (?x :t/first ?more) (?x :t/pair (_ ... ?more)))",
        "(deduce (?x :t/first (?a ?b)) (?x :t/pair [?a ?b _]))",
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
/// items, no tuple pattern takes it, and its text is no value.
#[dialog_common::test]
async fn it_answers_a_list_another_writer_stored() -> Result<()> {
    let mut notebook = open().await?;
    let list = Value::Composite(Composite::list([1u128, 2, 3].map(Value::UnsignedInt))?);
    let statement = AttributeStatement {
        the: Relation::from(the!("xyz.t/pair")),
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
        ("(select (?x :t/pair _))", vec!["(x:list :t/pair …)", tuple]),
        ("(select (?x :t/pair [?a ?b ?c]))", vec![tuple]),
        ("(select (?x :t/pair [?a ... ?more]))", vec![tuple]),
        ("(select (?x :t/pair [1 2 3]))", vec![tuple]),
    ] {
        let (rows, said) = notebook.submit(select).await?;
        assert_eq!(rows, expected, "{select}: {said:?}");
    }
    assert!(matches!(
        Syntax::Constant(list).printed(),
        Err(Error::Unsupported(_))
    ));
    Ok(())
}

/// What the `list` aggregate gives is a tuple, which is written back, and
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
                "(claim (:t/g any) :xyz.t/g) (claim (:t/k any) :xyz.t/k) \
                 (claim (:t/p any) :xyz.t/p) (claim (:o/u any) :xyz.o/u) \
                 (deduce (?g :o/u (list ?v by: ?k)) (?x :t/g ?g) (?x :t/k ?k) (?x :t/p ?v))",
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
