//! A form as a value: a backtick before a form, `` `(app/greet ?who) ``,
//! where a value stands is the form as data, with the values of its variables
//! in it, and where a value is read it is a pattern. A quote, `'(app/greet
//! ?who)`, is the form with nothing filled in, which is how an answer says
//! one. A form is a list, and a tuple, `[1 2]`, is another value.

use anyhow::Result;
use dialog_corpus::Composite;
use dialog_notation::Error;
use dialog_query::{AttributeStatement, Cardinality, Entity, Value, the};
use dialog_repository::CommitError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(claim (:t/form any) :xyz.t/form) (claim (:t/who any) :xyz.t/who) \
     (claim (:t/word any) :xyz.t/word) (claim (:t/rest any) :xyz.t/rest)";

async fn open(documents: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for document in documents {
        notebook.submit(document).await?;
    }
    Ok(notebook)
}

async fn answers(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (mut rows, _) = notebook.submit(select).await?;
    rows.sort();
    Ok(rows)
}

async fn refusal(notebook: &mut Notebook, document: &str) -> Result<Error> {
    match notebook.submit(document).await {
        Ok(answered) => Err(anyhow::anyhow!("{document} is taken: {answered:?}")),
        Err(error) => error.downcast::<Error>(),
    }
}

/// A form with nothing to fill in is one value after a backtick and after a
/// quote, is answered as it reads back, and is found by what it is.
#[dialog_common::test]
async fn it_writes_a_form_and_answers_it_as_it_reads_back() -> Result<()> {
    for (form, answered) in [
        (r#"(app/greet person:ada "Hello")"#, None),
        ("(app/greet)", None),
        ("(1 2 3)", None),
        (
            "(app/say {:text \"Hi\" :to person:ada} #{1 2} [3 (f 4)])",
            None,
        ),
        ("((f 1) 2)", None),
        ("(app/pick :open true -1 1.5)", None),
        ("(?t :a/b 1 :c/d 2)", None),
        (
            "(f (count x) (option y) (distinct z) (text t) (assert a))",
            None,
        ),
        ("(unless (a b))", None),
        ("(f (max [:a :b]))", None),
        ("(f 2.0)", Some("(f 2)")),
    ] {
        if !form.contains('?') {
            let mut notebook = open(&[&format!("(assert (x:1 :t/form `{form}))")]).await?;
            let said = format!("(x:1 :t/form '{})", answered.unwrap_or(form));
            let rows = answers(&mut notebook, "(select (?x :t/form _))").await?;
            assert_eq!(rows, std::slice::from_ref(&said));
            for mark in ["`", "'"] {
                let select = format!("(select (?x :t/form {mark}{form}))");
                assert_eq!(
                    answers(&mut notebook, &select).await?,
                    std::slice::from_ref(&said)
                );
            }
        }
        let mut notebook = open(&[&format!("(assert (x:1 :t/form '{form}))")]).await?;
        let rows = answers(&mut notebook, "(select (?x :t/form _))").await?;
        assert_eq!(
            rows,
            [format!("(x:1 :t/form '{})", answered.unwrap_or(form))]
        );
        // What is answered is written back as the same value.
        notebook
            .submit(&format!("(assert {})", rows[0].replace("x:1", "x:2")))
            .await?;
        let rows = answers(&mut notebook, &format!("(select (?x :t/form '{form}))")).await?;
        assert_eq!(rows.len(), 2, "{form}: {rows:?}");
    }
    Ok(())
}

/// A list and a tuple of the same items are two values, and a pattern of one
/// takes no other.
#[dialog_common::test]
async fn it_tells_a_list_from_a_tuple() -> Result<()> {
    let mut notebook = open(&[
        "(assert (x:list :t/form `(1 2 3)))",
        "(assert (x:tuple :t/form [1 2 3]))",
    ])
    .await?;
    let (list, tuple) = ("(x:list :t/form '(1 2 3))", "(x:tuple :t/form [1 2 3])");
    for (pattern, found) in [
        ("_", vec![list, tuple]),
        ("`(1 2 3)", vec![list]),
        ("'(1 2 3)", vec![list]),
        ("[1 2 3]", vec![tuple]),
        ("`[1 2 3]", vec![tuple]),
        ("`(?a ?b ?c)", vec![list]),
        ("[?a ?b ?c]", vec![tuple]),
        ("`(1 ... ?more)", vec![list]),
        ("[1 ... ?more]", vec![tuple]),
        ("`(... ?all)", vec![list]),
        ("`(1 ... _ 3)", vec![list]),
        ("`(?a ?b)", vec![]),
        ("`(2 ... _)", vec![]),
    ] {
        let rows = answers(&mut notebook, &format!("(select (?x :t/form {pattern}))")).await?;
        assert_eq!(rows, found, "{pattern}");
    }
    Ok(())
}

/// A pattern of a form gives the parts its variables stand for: a run of a
/// list is a list, and one of a tuple a tuple.
#[dialog_common::test]
async fn it_takes_a_form_apart() -> Result<()> {
    let mut notebook = open(&[
        r#"(assert (x:1 :t/form `(app/greet person:ada "Hello" [1 2])))"#,
        "(assert (x:2 :t/form `(app/leave person:bob)))",
        "(concept (?x :t/who ?who) (?x :t/form `(app/greet ?who ... _)))",
        "(concept (?x :t/word ?word) (?x :t/form `(?word ... _)))",
        "(concept (?x :t/rest ?rest) (?x :t/form `(_ ... ?rest)))",
    ])
    .await?;
    for (select, found) in [
        ("(select (?x :t/who _))", vec!["(x:1 :t/who person:ada)"]),
        (
            "(select (?x :t/word _))",
            vec!["(x:1 :t/word app/greet)", "(x:2 :t/word app/leave)"],
        ),
        (
            "(select (?x :t/word app/leave))",
            vec!["(x:2 :t/word app/leave)"],
        ),
        (
            "(select (?x :t/rest _))",
            vec![
                r#"(x:1 :t/rest '(person:ada "Hello" [1 2]))"#,
                "(x:2 :t/rest '(person:bob))",
            ],
        ),
    ] {
        assert_eq!(answers(&mut notebook, select).await?, found, "{select}");
    }
    Ok(())
}

/// A rule, an effect and a write with premises put the value of a variable
/// where it stands in a form.
#[dialog_common::test]
async fn it_fills_in_the_variables_of_a_form() -> Result<()> {
    let greeting = r#"(person:ada :t/form '(app/greet person:ada [1 "Ada"] {:name "Ada"}))"#;
    let form = "`(app/greet ?p [1 ?name] {:name ?name})";
    for document in [
        format!("(concept (?p :t/form {form}) (?p :t/name ?name))"),
        format!("(deduce {{:when #{{(?p :t/name ?name)}} :assert #{{(?p :t/form {form})}}}})"),
        format!("(effect (?p :t/name ?name) (assert (?p :t/form {form})))"),
        format!("(induce {{:when #{{(?p :t/name ?name)}} :assert #{{(?p :t/form {form})}}}})"),
        format!("(concept (?p :t/form ?form) (?p :t/name ?name) (?form = {form}))"),
        format!("(concept (?p :t/form ?form) (?p :t/name ?name) ({form} = ?form))"),
    ] {
        let mut notebook = open(&[
            "(claim (:t/name text) :xyz.t/name)",
            &document,
            r#"(assert (person:ada :t/name "Ada"))"#,
        ])
        .await?;
        let rows = answers(&mut notebook, "(select (?p :t/form _))").await?;
        assert_eq!(rows, [greeting], "{document}");
        let rows = answers(&mut notebook, "(select (?p :t/form `(app/greet ?p ... _)))").await?;
        assert_eq!(rows, [greeting], "{document}");
    }
    Ok(())
}

/// A variable after a quote is the variable, one the rule binds under the
/// same name too, and `_` after one is itself.
#[dialog_common::test]
async fn it_fills_in_nothing_after_a_quote() -> Result<()> {
    let mut notebook = open(&[
        "(claim (:t/name text) :xyz.t/name)",
        "(concept (?p :t/form '(app/greet ?p ?name _)) (?p :t/name ?name))",
        "(concept (?p :t/rest `(app/then ?name '(app/greet ?p ?name))) (?p :t/name ?name))",
        r#"(assert (person:ada :t/name "Ada"))"#,
    ])
    .await?;
    let kept = "(person:ada :t/form '(app/greet ?p ?name _))";
    for (select, found) in [
        ("(select (?x :t/form _))", vec![kept]),
        ("(select (?x :t/form '(app/greet ?p ?name _)))", vec![kept]),
        ("(select (?x :t/form '(app/greet ?p ?other _)))", vec![]),
        ("(select (?x :t/form `(app/greet ?p ?other _)))", vec![kept]),
        (
            "(select (?x :t/rest _))",
            vec![r#"(person:ada :t/rest '(app/then "Ada" '(app/greet ?p ?name)))"#],
        ),
    ] {
        assert_eq!(answers(&mut notebook, select).await?, found, "{select}");
    }
    // A name only a quote says is bound by nothing.
    let error = refusal(
        &mut notebook,
        "(concept (?p :t/who ?who) (?p :t/form '(app/greet ?who)))",
    )
    .await?;
    assert!(matches!(&error, Error::Shape(_)), "{error:?}");
    Ok(())
}

/// A map in a pattern of a form holds what it says and no more, unless it
/// says `...`; `(option ?x)` under a key is an entry that may be missing.
#[dialog_common::test]
async fn it_matches_a_map_in_a_form_whole() -> Result<()> {
    let mut notebook = open(&[
        "(assert (x:1 :t/form `(f {:a 1})))",
        "(assert (x:2 :t/form `(f {:a 1 :b 2})))",
    ])
    .await?;
    let (one, two) = (
        "(x:1 :t/form '(f {:a 1}))",
        "(x:2 :t/form '(f {:a 1 :b 2}))",
    );
    for (pattern, found) in [
        ("`(f {:a ?a})", vec![one]),
        ("`(f {:a ?a ... _})", vec![one, two]),
        ("`(f {:a ?a ... ?rest})", vec![one, two]),
        ("`(f {:a ?a :b ?b})", vec![two]),
    ] {
        let rows = answers(&mut notebook, &format!("(select (?x :t/form {pattern}))")).await?;
        assert_eq!(rows, found, "{pattern}");
    }
    // A form inside a record is a value of it, and is read inside one.
    notebook
        .submit("(assert (x:3 :t/word {:form `(f 7) :n 1}))")
        .await?;
    let rows = answers(&mut notebook, "(select (?x :t/word {:form `(f ?n)}))").await?;
    assert_eq!(rows, ["(x:3 :t/word {:form '(f 7) :n 1})"]);
    Ok(())
}

/// What no form after a backtick says is refused where it is written, and
/// nothing is stored.
#[dialog_common::test]
async fn it_refuses_a_form_that_is_no_value() -> Result<()> {
    let mut notebook = open(&[]).await?;
    for document in [
        "(select (?x :t/form (quasiquote (a) (b))))",
        "(assert (x:1 :t/form (quasiquote)))",
        "(assert (x:1 :t/form `(f {:a 1 :a 2})))",
        "(assert (x:1 :t/form '(f #{1 1})))",
        "(assert (x:1 :t/form `(f {[1 2] 3})))",
        "(assert (x:1 :t/form (f 1)))",
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(matches!(&error, Error::Refused(_)), "{document}: {error:?}");
    }
    for document in [
        "(select (?x :t/form `(f {?k 1})))",
        "(select (?x :t/form `(f `(g ?x))))",
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(
            matches!(&error, Error::Unsupported(_)),
            "{document}: {error:?}"
        );
    }
    // Where nothing binds a variable, and in place of one, nothing is written.
    for document in [
        "(assert (x:1 :t/form `(f ?who)))",
        "(assert (x:1 :t/form `(f _)))",
        "(concept (?x :t/form `(f ?who)) (?x :t/word _))",
        "(concept (?x :t/form `(f _)) (?x :t/word _))",
    ] {
        let bracketed = document
            .replace("`(f ?who)", "[1 ?who]")
            .replace("`(f _)", "[1 _]");
        let error = refusal(&mut notebook, document).await?;
        let other = refusal(&mut notebook, &bracketed).await?;
        assert_eq!(
            std::mem::discriminant(&error),
            std::mem::discriminant(&other),
            "{document}: {error:?}, {other:?}"
        );
    }
    let rows = answers(&mut notebook, "(select (?x :t/form _))").await?;
    assert_eq!(rows, Vec::<String>::new());
    Ok(())
}

/// A list a peer stored that no text says is found and shown as what has no
/// written form, and what is beside it answers as before.
#[dialog_common::test]
async fn it_reads_a_list_no_form_is() -> Result<()> {
    let mut notebook = open(&["(assert (x:0 :t/form `(f 1)))"]).await?;
    let symbol = |name: &str| Value::Symbol(name.parse().expect("a symbol"));
    let dots = Composite::list([symbol("/f"), symbol("/...")])?;
    for (of, list) in [
        ("x:1", Composite::list(Vec::<Value>::new())?),
        ("x:2", Composite::list([Value::Bytes(vec![1])])?),
        ("x:3", dots),
    ] {
        let statement = AttributeStatement {
            the: the!("xyz.t/form"),
            of: of.parse::<Entity>()?,
            is: Value::Composite(list),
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
    }
    notebook.branch.refresh(&notebook.operator).await?;
    let rows = answers(&mut notebook, "(select (?x :t/form _))").await?;
    assert_eq!(
        rows,
        [
            "(x:0 :t/form '(f 1))",
            "(x:1 :t/form …)",
            "(x:2 :t/form …)",
            "(x:3 :t/form …)"
        ]
    );
    let rows = answers(&mut notebook, "(select (?x :t/form `(f ?n)))").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    Ok(())
}

/// The example of the guide's chapter on facts (`guide/src/facts.md`,
/// "Forms").
#[dialog_common::test]
async fn it_takes_the_example_of_the_guide() -> Result<()> {
    let mut notebook = open(&[
        "(claim (:shop/request any) :demo.shop/request)",
        "(assert (note:1 :shop/request `(shop/buy item:2 2)))",
        "(concept (?note :shop/wanted ?item) (?note :shop/request `(shop/buy ?item ... _)))",
    ])
    .await?;
    let rows = answers(&mut notebook, "(select (?n :shop/wanted _))").await?;
    assert_eq!(rows, ["(note:1 :shop/wanted item:2)"]);
    let rows = answers(&mut notebook, "(select (?n :shop/request _))").await?;
    assert_eq!(rows, ["(note:1 :shop/request '(shop/buy item:2 2))"]);
    Ok(())
}

/// A form as data is a value of its variables in every check that a tuple
/// is: of what is one value a subject, of what holds itself, of what is no
/// number, and of the type a claim asks of a part.
#[dialog_common::test]
async fn it_checks_a_form_as_it_checks_a_tuple() -> Result<()> {
    const CLAIMED: &str = "(claim (:t/tag* text) :xyz.t/tag) (claim (:t/size natural) :xyz.t/size)";
    let mut notebook = open(&[CLAIMED]).await?;
    for document in [
        "(concept (?x :t/form `(f ?tag)) (?x :t/tag* ?tag))",
        "(concept (?x :t/form ?form) (?x :t/tag* ?tag) (?form = `(f ?tag)))",
        "(concept (?x :t/form ?form) (?x :t/who ?who) (?form = `(f ?form)))",
        "(concept (?x :t/size ?n) (?x :t/who ?who) (?form = `(f ?who)) ({:augend ?form :addend 1} math-sum ?n))",
        "(concept (?x :t/word ?form) (?x :t/who ?who) (?form = `(f ?who)) (?form = 5))",
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(
            !matches!(&error, Error::Unsupported(_)),
            "{document}: {error:?}"
        );
    }
    let mut notebook = open(&[
        CLAIMED,
        "(claim (:t/named text) :xyz.t/named)",
        "(concept (?x :t/named ?name) (?x :t/form `(f [_ ?name] {:a _})))",
        r#"(assert (x:1 :t/form `(f [1 "one"] {:a 1})))"#,
        "(assert (x:2 :t/form `(f [2 2] {:a 1})))",
    ])
    .await?;
    let rows = answers(&mut notebook, "(select (?x :t/named _))").await?;
    assert_eq!(rows, [r#"(x:1 :t/named "one")"#]);
    Ok(())
}

/// A name in a quote is no variable of the rule beside a fold of one named
/// so. In what a rule about syntax makes it is a form like any other, whose
/// variables the rule fills in.
#[dialog_common::test]
async fn it_keeps_a_quote_beside_a_fold_and_in_what_a_macro_makes() -> Result<()> {
    let mut notebook = open(&[
        "(claim (:t/tag* text) :xyz.t/tag)",
        "(concept (?x :t/rest {:n (count ?tag) :as '(f ?tag)}) (?x :t/word _) (?x :t/tag* ?tag))",
        r#"(assert (x:1 :t/word 1)) (assert (x:1 :t/tag* "a")) (assert (x:1 :t/tag* "b"))"#,
        "(concept (?form :syntax-expansion* `(assert (?note :t/form '(todo ?x))))
           (?form :syntax-form `(app/keep ?note ?x)))",
        "(app/keep note:1 3)",
    ])
    .await?;
    let rows = answers(&mut notebook, "(select (?x :t/form _))").await?;
    assert_eq!(rows, ["(note:1 :t/form '(todo 3))"]);
    let rows = answers(&mut notebook, "(select (?x :t/rest _))").await?;
    assert_eq!(rows, ["(x:1 :t/rest {:n 2 :as '(f ?tag)})"]);
    Ok(())
}
