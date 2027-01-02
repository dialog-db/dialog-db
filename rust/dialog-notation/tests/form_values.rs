//! A form as a value: a backtick before a form, `` `(app/greet ?who) ``,
//! where a value stands is the form as data, with the values of its variables
//! in it, and where a value is read it is a pattern. A quote, `'(app/greet
//! ?who)`, is the form with nothing filled in, which is how an answer says
//! one. A form is a list, and a tuple, `[1 2]`, is another value.

use anyhow::Result;
use dialog_corpus::Composite;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};
use dialog_query::{AttributeStatement, Cardinality, Entity, Value, the};
use dialog_repository::CommitError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(concept :t/form :the xyz.t/form :as any) (concept :t/who :the xyz.t/who :as any) \
     (concept :t/word :the xyz.t/word :as any) (concept :t/rest :the xyz.t/rest :as any)";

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

/// Writes `value` past the notation, as a peer or an earlier build does.
async fn put(notebook: &mut Notebook, of: &str, value: Value) -> Result<()> {
    let statement = AttributeStatement {
        the: the!("xyz.t/form"),
        of: of.parse::<Entity>()?,
        is: value,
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
    Ok(())
}

/// The map an earlier build kept `'(greet ?who)` as.
fn kept_before() -> Result<Value> {
    let kind = |word: &str| Ok::<_, anyhow::Error>(Value::Entity(format!("{word}:").parse()?));
    let map = |fields: Vec<(&str, Value)>| {
        let fields = fields
            .into_iter()
            .map(|(key, value)| (Value::String(key.into()), value));
        Ok::<_, anyhow::Error>(Value::Composite(Composite::map(fields)?))
    };
    map(vec![
        ("type", kind("application")?),
        (
            "operator",
            map(vec![
                ("type", kind("reference")?),
                ("name", Value::Symbol("/greet".parse()?)),
            ])?,
        ),
        (
            "operand",
            Value::Composite(Composite::tuple([map(vec![
                ("type", kind("variable")?),
                ("name", Value::String("who".into())),
            ])?])?),
        ),
    ])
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
            let rows = answers(&mut notebook, "(?x :t/form _)").await?;
            assert_eq!(rows, std::slice::from_ref(&said));
            for mark in ["`", "'"] {
                let select = format!("(?x :t/form {mark}{form})");
                assert_eq!(
                    answers(&mut notebook, &select).await?,
                    std::slice::from_ref(&said)
                );
            }
        }
        let mut notebook = open(&[&format!("(assert (x:1 :t/form '{form}))")]).await?;
        let rows = answers(&mut notebook, "(?x :t/form _)").await?;
        assert_eq!(
            rows,
            [format!("(x:1 :t/form '{})", answered.unwrap_or(form))]
        );
        // What is answered is written back as the same value.
        notebook
            .submit(&format!("(assert {})", rows[0].replace("x:1", "x:2")))
            .await?;
        let rows = answers(&mut notebook, &format!("(?x :t/form '{form})")).await?;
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
        let rows = answers(&mut notebook, &format!("(?x :t/form {pattern})")).await?;
        assert_eq!(rows, found, "{pattern}");
    }
    Ok(())
}

/// A record in a call is met by one with its keys and no other, and by one with
/// more where the record says `...`.
#[dialog_common::test]
async fn it_reads_the_record_of_a_call_exactly_unless_dots_say_more() -> Result<()> {
    let mut notebook = open(&["(assert (f:1 :t/form '(app/buy {:item 1})))
         (assert (f:2 :t/form '(app/buy {:item 1 :note 2})))"])
    .await?;
    let (one, both) = (vec!["[f:1 1]"], vec!["[f:1 1]", "[f:2 1]"]);
    for (record, expected) in [
        ("{:item ?i}", &one),
        ("{:item ?i ...}", &both),
        ("{:item ?i ... _}", &both),
        ("{:item ?i ... ?rest}", &both),
    ] {
        let select =
            format!("(query (deduce (my:row :my/row* [?f ?i])) (?f :t/form `(app/buy {record})))");
        assert_eq!(
            &answers(&mut notebook, &select).await?,
            expected,
            "{select}"
        );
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
        "(rule (deduce (?x :t/who ?who)) (?x :t/form `(app/greet ?who ... _)))",
        "(rule (deduce (?x :t/word ?word)) (?x :t/form `(?word ... _)))",
        "(rule (deduce (?x :t/rest ?rest)) (?x :t/form `(_ ... ?rest)))",
    ])
    .await?;
    for (select, found) in [
        ("(?x :t/who _)", vec!["(x:1 :t/who person:ada)"]),
        (
            "(?x :t/word _)",
            vec!["(x:1 :t/word 'app/greet)", "(x:2 :t/word 'app/leave)"],
        ),
        ("(?x :t/word 'app/leave)", vec!["(x:2 :t/word 'app/leave)"]),
        (
            "(?x :t/rest _)",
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
        format!("(rule (deduce (?p :t/form {form})) (?p :t/name ?name))"),
        format!("(deduce {{:when #{{(?p :t/name ?name)}} :assert #{{(?p :t/form {form})}}}})"),
        format!("(rule (?p :t/name ?name) (unless (?p :t/form _)) (assert (?p :t/form {form})))"),
        format!("(induce {{:when #{{(?p :t/name ?name)}} :assert #{{(?p :t/form {form})}}}})"),
        format!("(rule (deduce (?p :t/form ?form)) (?p :t/name ?name) (?form = {form}))"),
        format!("(rule (deduce (?p :t/form ?form)) (?p :t/name ?name) ({form} = ?form))"),
    ] {
        let mut notebook = open(&[
            "(concept :t/name :the xyz.t/name :as text)",
            &document,
            r#"(assert (person:ada :t/name "Ada"))"#,
        ])
        .await?;
        let rows = answers(&mut notebook, "(?p :t/form _)").await?;
        assert_eq!(rows, [greeting], "{document}");
        let rows = answers(&mut notebook, "(?p :t/form `(app/greet ?p ... _))").await?;
        assert_eq!(rows, [greeting], "{document}");
    }
    Ok(())
}

/// A variable after a quote is the variable, one the rule binds under the
/// same name too, and `_` after one is itself.
#[dialog_common::test]
async fn it_fills_in_nothing_after_a_quote() -> Result<()> {
    let mut notebook = open(&[
        "(concept :t/name :the xyz.t/name :as text)",
        "(rule (deduce (?p :t/form '(app/greet ?p ?name _))) (?p :t/name ?name))",
        "(rule (deduce (?p :t/rest `(app/then ?name '(app/greet ?p ?name)))) (?p :t/name ?name))",
        r#"(assert (person:ada :t/name "Ada"))"#,
    ])
    .await?;
    let kept = "(person:ada :t/form '(app/greet ?p ?name _))";
    for (select, found) in [
        ("(?x :t/form _)", vec![kept]),
        ("(?x :t/form '(app/greet ?p ?name _))", vec![kept]),
        ("(?x :t/form '(app/greet ?p ?other _))", vec![]),
        ("(?x :t/form `(app/greet ?p ?other _))", vec![kept]),
        (
            "(?x :t/rest _)",
            vec![r#"(person:ada :t/rest '(app/then "Ada" '(app/greet ?p ?name)))"#],
        ),
    ] {
        assert_eq!(answers(&mut notebook, select).await?, found, "{select}");
    }
    // A name only a quote says is bound by nothing.
    let error = refusal(
        &mut notebook,
        "(rule (deduce (?p :t/who ?who)) (?p :t/form '(app/greet ?who)))",
    )
    .await?;
    assert!(
        matches!(&error, Error::Refused(said) if said.starts_with("?who is bound by nothing")),
        "{error:?}"
    );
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
        let rows = answers(&mut notebook, &format!("(?x :t/form {pattern})")).await?;
        assert_eq!(rows, found, "{pattern}");
    }
    // A form inside a record is a value of it, and is read inside one.
    notebook
        .submit("(assert (x:3 :t/word {:form `(f 7) :n 1}))")
        .await?;
    let rows = answers(&mut notebook, "(?x :t/word {:form `(f ?n) ... ?rest})").await?;
    assert_eq!(rows, ["(x:3 :t/word {:form '(f 7) :n 1})"]);
    Ok(())
}

/// What no form after a backtick says is refused where it is written, and
/// nothing is stored.
#[dialog_common::test]
async fn it_refuses_a_form_that_is_no_value() -> Result<()> {
    let mut notebook = open(&[]).await?;
    for document in [
        "(?x :t/form (quasiquote (a) (b)))",
        "(assert (x:1 :t/form (quasiquote)))",
        "(assert (x:1 :t/form `(f {:a 1 :a 2})))",
        "(assert (x:1 :t/form '(f #{1 1})))",
        "(assert (x:1 :t/form `(f {[1 2] 3})))",
        "(assert (x:1 :t/form (f 1)))",
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(matches!(&error, Error::Refused(_)), "{document}: {error:?}");
    }
    for document in ["(?x :t/form `(f {?k 1}))", "(?x :t/form `(f `(g ?x)))"] {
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
        "(rule (deduce (?x :t/form `(f ?who))) (?x :t/word _))",
        "(rule (deduce (?x :t/form `(f _))) (?x :t/word _))",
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
    let rows = answers(&mut notebook, "(?x :t/form _)").await?;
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
    let rows = answers(&mut notebook, "(?x :t/form _)").await?;
    assert_eq!(
        rows,
        [
            "(x:0 :t/form '(f 1))",
            "(x:1 :t/form …)",
            "(x:2 :t/form …)",
            "(x:3 :t/form …)"
        ]
    );
    let rows = answers(&mut notebook, "(?x :t/form `(f ?n))").await?;
    assert_eq!(rows.len(), 2, "{rows:?}");
    Ok(())
}

/// The example of the guide's chapter on facts (`guide/src/facts.md`,
/// "Forms").
#[dialog_common::test]
async fn it_takes_the_example_of_the_guide() -> Result<()> {
    let mut notebook = open(&[
        "(concept :shop/request :the demo.shop/request :as any)",
        "(assert (note:1 :shop/request `(shop/buy item:2 2)))",
        "(concept :shop/wanted :the demo.shop/wanted :as entity)",
        "(rule (deduce (?note :shop/wanted ?item)) (?note :shop/request `(shop/buy ?item ... _)))",
    ])
    .await?;
    let rows = answers(&mut notebook, "(?n :shop/wanted _)").await?;
    assert_eq!(rows, ["(note:1 :shop/wanted item:2)"]);
    let rows = answers(&mut notebook, "(?n :shop/request _)").await?;
    assert_eq!(rows, ["(note:1 :shop/request '(shop/buy item:2 2))"]);
    Ok(())
}

/// A form as data is a value of its variables in every check that a tuple
/// is: of what is one value a subject, of what holds itself, of what is no
/// number, and of the type a claim asks of a part.
#[dialog_common::test]
async fn it_checks_a_form_as_it_checks_a_tuple() -> Result<()> {
    const CLAIMED: &str =
        "(concept :t/tag :the xyz.t/tag :as text) (concept :t/size :the xyz.t/size :as natural)";
    let mut notebook = open(&[CLAIMED]).await?;
    for document in [
        "(rule (deduce (?x :t/form `(f ?tag))) (?x :t/tag* ?tag))",
        "(rule (deduce (?x :t/form ?form)) (?x :t/tag* ?tag) (?form = `(f ?tag)))",
        "(rule (deduce (?x :t/form ?form)) (?x :t/who ?who) (?form = `(f ?form)))",
        "(rule (deduce (?x :t/size ?n)) (?x :t/who ?who) (?form = `(f ?who)) ([?form 1] math-sum ?n))",
        "(rule (deduce (?x :t/word ?form)) (?x :t/who ?who) (?form = `(f ?who)) (?form = 5))",
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(
            !matches!(&error, Error::Unsupported(_)),
            "{document}: {error:?}"
        );
    }
    let mut notebook = open(&[
        CLAIMED,
        "(concept :t/named :the xyz.t/named :as text)",
        "(rule (deduce (?x :t/named ?name)) (?x :t/form `(f [_ ?name] {:a _})))",
        r#"(assert (x:1 :t/form `(f [1 "one"] {:a 1})))"#,
        "(assert (x:2 :t/form `(f [2 2] {:a 1})))",
    ])
    .await?;
    let rows = answers(&mut notebook, "(?x :t/named _)").await?;
    assert_eq!(rows, [r#"(x:1 :t/named "one")"#]);
    Ok(())
}

/// A name in a quote is no variable of the rule beside a fold of one named
/// so. In what a rule about syntax makes it is a form like any other, whose
/// variables the rule fills in.
#[dialog_common::test]
async fn it_keeps_a_quote_beside_a_fold_and_in_what_a_macro_makes() -> Result<()> {
    let mut notebook = open(&[
        "(concept :t/tag :the xyz.t/tag :as text)",
        "(rule (deduce (?x :t/rest {:n (count ?tag) :as '(f ?tag)})) (?x :t/word _) (?x :t/tag* ?tag))",
        r#"(assert (x:1 :t/word 1)) (assert (x:1 :t/tag* "a")) (assert (x:1 :t/tag* "b"))"#,
        "(rule (deduce (?form :syntax-expansion* `(assert (?note :t/form '(todo ?x)))))
           (?form :syntax-form `(app/keep ?note ?x)))",
        "(app/keep note:1 3)",
    ])
    .await?;
    let rows = answers(&mut notebook, "(?x :t/form _)").await?;
    assert_eq!(rows, ["(note:1 :t/form '(todo 3))"]);
    let rows = answers(&mut notebook, "(?x :t/rest _)").await?;
    assert_eq!(rows, ["(x:1 :t/rest {:as '(f ?tag) :n 2})"]);
    Ok(())
}

/// One text says one value whatever stands beside it: a quote under a key
/// keeps its form as it is, `(option ?x)` included, and a list `(option 1)`
/// there is that list.
#[dialog_common::test]
async fn it_says_one_value_beside_a_variable_and_beside_a_constant() -> Result<()> {
    for held in [
        "'(option 1)",
        "(option 1)",
        "'(option ?who)",
        "'(g ?who)",
        "'[1 ?who]",
    ] {
        let mut notebook = open(&[
            "(assert (x:1 :t/who 7))",
            &format!("(assert (x:2 :t/form `(f {{:a {held} :b 7}})))"),
            &format!("(rule (deduce (?x :t/word `(f {{:a {held} :b ?who}}))) (?x :t/who ?who))"),
        ])
        .await?;
        let said = format!("'(f {{:a {held} :b 7}})");
        let rows = answers(&mut notebook, "(?x :t/form _)").await?;
        assert_eq!(rows, [format!("(x:2 :t/form {said})")]);
        let rows = answers(&mut notebook, "(?x :t/word _)").await?;
        assert_eq!(rows, [format!("(x:1 :t/word {said})")]);
        let select = format!("(?x :t/form `(f {{:a {held} :b ?b}}))");
        let rows = answers(&mut notebook, &select).await?;
        assert_eq!(rows, [format!("(x:2 :t/form {said})")], "{select}");
    }
    Ok(())
}

/// A quoted struct is a struct as data: to a macro, in what a macro makes, and
/// in an answer.
#[dialog_common::test]
async fn it_takes_a_quoted_struct_through_a_macro() -> Result<()> {
    let mut notebook = open(&[
        "(rule (deduce (?form :syntax-expansion* `(assert (?note :t/form ?x))))
           (?form :syntax-form `(app/raw ?note ?x)))",
        "(rule (deduce (?form :syntax-expansion* `(assert (?note :t/form '{:a ?x}))))
           (?form :syntax-form `(app/made ?note ?x)))",
        "(app/raw n:1 '{:a 1})",
        "(app/raw n:2 `{:a 1})",
        "(app/made n:3 1)",
        "(assert (n:4 :t/form '(f '{:a 1})))",
    ])
    .await?;
    let rows = answers(&mut notebook, "(?x :t/form _)").await?;
    assert_eq!(
        rows,
        [
            "(n:1 :t/form {:a 1})",
            "(n:2 :t/form {:a 1})",
            "(n:3 :t/form {:a 1})",
            "(n:4 :t/form '(f '{:a 1}))",
        ]
    );
    Ok(())
}

/// A form beside a fold in a head is the value it is anywhere: a pattern
/// takes it apart, and an answer says it after a quote whatever its variable
/// is bound to.
#[dialog_common::test]
async fn it_reads_a_form_beside_a_fold() -> Result<()> {
    for (bound, said) in [
        ("7", "(f 7)"),
        ("'(g ?q 1)", "(f (g ?q 1))"),
        ("'?q", "(f ?q)"),
    ] {
        let mut notebook = open(&[
            "(concept :t/tag :the xyz.t/tag :as text)",
            r#"(assert (x:1 :t/tag* "a")) (assert (x:1 :t/tag* "b"))"#,
            &format!("(assert (x:1 :t/word {bound}))"),
            "(rule (deduce (?x :t/form {:n (count ?tag) :f `(f ?w)})) (?x :t/tag* ?tag) (?x :t/word ?w))",
        ])
        .await?;
        let row = format!("(x:1 :t/form {{:n 2 :f '{said}}})");
        for select in [
            "(?x :t/form _)",
            "(?x :t/form {:n ?n :f ?f})",
            "(?x :t/form {:n ?n :f `(f ?q)})",
            "(?x :t/form {:n ?n :f `(f ... ?rest)})",
            &format!("(?x :t/form {{:n ?n :f '{said}}})"),
        ] {
            let rows = answers(&mut notebook, select).await?;
            let sorted = |row: &str| {
                let mut parts: Vec<char> = row.chars().collect();
                parts.sort();
                parts
            };
            assert_eq!(rows.len(), 1, "{select}");
            assert_eq!(sorted(&rows[0]), sorted(&row), "{select}: {}", rows[0]);
        }
        for select in [
            "(?x :t/form {:n ?n :f `(g ?q)})",
            "(?x :t/form {:n ?n :f `[f ?q]})",
            "(?x :t/form {:n ?n :f `(f ?n)})",
        ] {
            let rows = answers(&mut notebook, select).await?;
            assert!(rows.is_empty(), "{select}: {rows:?}");
        }
    }
    Ok(())
}

/// A use of a macro may hold a struct with a key of several parts, where the
/// macro names a variable of its own as where it names none.
#[dialog_common::test]
async fn it_expands_a_struct_with_a_key_of_several_parts() -> Result<()> {
    let mut notebook = open(&[
        "(assert (z:1 :t/who 7))",
        "(rule (deduce (?form :syntax-expansion* `(assert (z:1 :t/word ?v))))
           (?form :syntax-form `(app/one {?k ?v})))",
        "(rule (deduce (?form :syntax-expansion* `(rule (deduce (?e :t/rest ?v)) (?e :t/who _))))
           (?form :syntax-form `(app/two {?k ?v})))",
        "(app/one {(f 1) 5})",
        "(app/two {(f 1) 5})",
    ])
    .await?;
    let rows = answers(&mut notebook, "(?x :t/word _)").await?;
    assert_eq!(rows, ["(z:1 :t/word 5)"]);
    let rows = answers(&mut notebook, "(?x :t/rest _)").await?;
    assert_eq!(rows, ["(z:1 :t/rest 5)"]);
    Ok(())
}

/// A page shows a form as an answer says it.
#[dialog_common::test]
async fn it_shows_a_form_in_a_page() -> Result<()> {
    let mut notebook = open(&[
        "(concept :t/page :the xyz.t/page :as {:html any})",
        "(assert (z:1 :t/form '(g ?q 1)))",
        "(rule (deduce (?x :t/page {:html [:p ?f]})) (?x :t/form ?f))",
    ])
    .await?;
    let mut page = notebook
        .page(
            "(z:1 :t/page {:html ?h})",
            dialog_html::StringHost::default(),
        )
        .await?;
    notebook.frame(&mut page).await?;
    let html = page.html.host().html();
    assert!(html.contains("(g ?q 1)"), "{html}");
    assert!(!html.contains("Composite"), "{html}");
    Ok(())
}

/// A name of no domain is one symbol, with its slash or without.
#[dialog_common::test]
async fn it_reads_a_symbol_of_no_domain_as_one() -> Result<()> {
    let mut notebook = open(&["(assert (x:1 :t/form [1 '/todo]))"]).await?;
    for select in [
        "(?x :t/form [1 '/todo])",
        "(?x :t/form `[1 /todo])",
        "(?x :t/form '[1 todo])",
    ] {
        let rows = answers(&mut notebook, select).await?;
        assert_eq!(rows, ["(x:1 :t/form [1 'todo])"], "{select}");
    }
    Ok(())
}

/// A form an earlier build kept is the map it is, written here or pulled from
/// a peer: it is answered as that map, no pattern of a form takes it, and
/// what else is read stays as it was. It is retracted as that map.
#[dialog_common::test]
async fn it_keeps_the_map_an_earlier_build_wrote() -> Result<()> {
    let (mut here, mut peer) = Notebook::open_two().await?;
    here.submit(CLAIMS).await?;
    peer.submit(CLAIMS).await?;
    here.submit("(rule (deduce (?x :t/word ?who)) (?x :t/form `(greet ?who)))")
        .await?;
    peer.submit("(assert (x:1 :t/form `(greet 1)))").await?;
    put(&mut peer, "x:2", kept_before()?).await?;
    here.branch
        .set_upstream(&peer.branch)
        .perform(&here.operator)
        .await?;
    here.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&here.operator)
        .await?;
    for notebook in [&mut here, &mut peer] {
        let rows = answers(notebook, "(?x :t/form `(greet ?who))").await?;
        assert_eq!(rows, ["(x:1 :t/form '(greet 1))"]);
        let rows = answers(notebook, "(?x :t/form '(greet ?who))").await?;
        assert!(rows.is_empty(), "{rows:?}");
        let rows = answers(notebook, "(?x :t/form {:type :application ... _})").await?;
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].starts_with("(x:2 :t/form {"), "{rows:?}");
    }
    let rows = answers(&mut here, "(?x :t/word _)").await?;
    assert_eq!(rows, ["(x:1 :t/word 1)"]);
    // The fact as it is answered, all of it asked for, names what is retracted.
    let kept = answers(&mut peer, "(?x :t/form {:type :application ... ?rest})").await?;
    peer.submit(&format!("(retract {})", kept[0])).await?;
    let rows = answers(&mut peer, "(?x :t/form _)").await?;
    assert_eq!(rows, ["(x:1 :t/form '(greet 1))"]);
    Ok(())
}

/// A backtick before a record or a tuple a premise reads by says nothing more:
/// the record takes a stored one that holds more, as it does without, and the
/// two are one rule.
#[dialog_common::test]
async fn it_reads_a_record_alike_with_a_backtick_and_without() -> Result<()> {
    let mut notebook = open(&[
        "(concept :t/record :the xyz.t/record :as {:a integer :b (option integer)})",
        "(assert (x:1 :t/form {:a 1}))",
        "(assert (x:2 :t/form {:a 1 :b 2}))",
        "(assert (x:3 :t/form [1 {:a 1 :b 2}]))",
        "(assert (x:4 :t/form {:in {:a 1 :b 2} :c 3}))",
        "(assert (x:5 :t/form {:a 'foo/bar :b `(f 1) :c 2}))",
        "(assert (x:6 :t/form #{{:a 1 :b 2}}))",
        "(assert (x:7 :t/form {:a 1 :b 2})) (assert (x:7 :t/word 7))",
        "(assert (x:1 :t/record {:a 1}))",
        "(assert (x:2 :t/record {:a 1 :b 2}))",
    ])
    .await?;
    for (marked, bare, found) in [
        ("(?x :t/form `{:a 1})", "(?x :t/form {:a 1})", 3),
        ("(?x :t/form `{:a ?a})", "(?x :t/form {:a ?a})", 4),
        ("(?x :t/form `{})", "(?x :t/form {})", 5),
        ("(?x :t/form `{\"a\" ?a})", "(?x :t/form {\"a\" ?a})", 4),
        ("(?x :t/form `[1 {:a ?a}])", "(?x :t/form [1 {:a ?a}])", 1),
        ("(?x :t/form [1 `{:a 1}])", "(?x :t/form [1 {:a 1}])", 1),
        (
            "(?x :t/form `{:in {:a ?a}})",
            "(?x :t/form {:in {:a ?a}})",
            1,
        ),
        ("(?x :t/form {:in `{:a 1}})", "(?x :t/form {:in {:a 1}})", 1),
        (
            "(?x :t/form `{:a foo/bar :b (f ?n)})",
            "(?x :t/form {:a 'foo/bar :b `(f ?n)})",
            1,
        ),
        (
            "(?x :t/form #{... `{:a ?a}})",
            "(?x :t/form #{... {:a ?a}})",
            1,
        ),
        (
            "(?x :t/form `{:a 1} :in :memory)",
            "(?x :t/form {:a 1} :in :memory)",
            3,
        ),
        (
            "(?x :t/word _ :t/form `{:a 1})",
            "(?x :t/word _ :t/form {:a 1})",
            1,
        ),
        ("(?x :t/record `{:a 1})", "(?x :t/record {:a 1})", 2),
        ("(?x :t/record `{:a ?a})", "(?x :t/record {:a ?a})", 2),
    ] {
        let rows = answers(&mut notebook, marked).await?;
        assert_eq!(rows.len(), found, "{marked}: {rows:?}");
        let same = answers(&mut notebook, bare).await?;
        assert_eq!(rows, same, "{marked}");
        let rule = |premise: &str| format!("(rule (deduce (?x :t/rest 1)) {premise})");
        assert_eq!(names(&rule(marked))?, names(&rule(bare))?, "{marked}");
    }
    // Under `unless` too, and in the record a formula gives.
    for (marked, bare, found) in [
        (
            "(unless (?x :t/form `{:a 1}))",
            "(unless (?x :t/form {:a 1}))",
            0,
        ),
        (
            "(?x :t/form ?all) (?all collection-member `{:a ?a})",
            "(?x :t/form ?all) (?all collection-member {:a ?a})",
            0,
        ),
    ] {
        let select = |premises: &str| {
            format!("(query (deduce (my:row :my/row* [?x])) (?x :t/word _) {premises})")
        };
        if marked.starts_with("(unless") {
            // A query is the rule it would be, which takes nothing apart there.
            for written in [marked, bare] {
                let refused = answers(&mut notebook, &select(written)).await;
                let refused = format!("{:#}", refused.expect_err("a refusal"));
                assert!(refused.contains("under `unless`"), "{refused}");
            }
            continue;
        }
        let rows = answers(&mut notebook, &select(marked)).await?;
        assert_eq!(rows.len(), found, "{marked}: {rows:?}");
        assert_eq!(rows, answers(&mut notebook, &select(bare)).await?);
    }
    Ok(())
}

/// The names of the rules `document` writes.
fn names(document: &str) -> Result<Vec<String>> {
    let analyzer = Analyzer::new()?;
    let claims = format!(
        "{CLAIMS} (concept :t/record :the xyz.t/record :as {{:a integer :b (option integer)}})"
    );
    let checked = check(&analyzer, &format!("{claims} {document}"));
    let names: Vec<String> = (checked.steps().iter())
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    anyhow::ensure!(names.len() == 1, "{document}: {:?}", checked.diagnostics());
    Ok(names)
}

/// A record is exactly what it says after a quote, beside `=`, and inside the
/// parentheses of a form, and with `...` it takes more in each but the quote.
#[dialog_common::test]
async fn it_reads_exactly_a_record_where_it_is_one() -> Result<()> {
    let mut notebook = open(&[
        "(assert (x:1 :t/form {:a 1}))",
        "(assert (x:2 :t/form {:a 1 :b 2}))",
        "(assert (x:3 :t/form `(f {:a 1})))",
        "(assert (x:4 :t/form `(f {:a 1 :b 2})))",
        // A key that is a number is one after a backtick alone.
        "(assert (x:5 :t/form `{1 2}))",
        "(assert (x:6 :t/form `{1 2 3 4}))",
    ])
    .await?;
    for (premises, found) in [
        ("(?x :t/form '{:a 1})", vec!["[x:1]"]),
        ("(?x :t/form ?r) (?r = {:a 1})", vec!["[x:1]"]),
        ("(?x :t/form ?r) (?r = `{:a 1})", vec!["[x:1]"]),
        ("(?x :t/form ?r) (?r = `{:a _})", vec!["[x:1]"]),
        (
            "(?x :t/form ?r) (?r = `{:a 1 ... _})",
            vec!["[x:1]", "[x:2]"],
        ),
        ("(?x :t/form `(f {:a _}))", vec!["[x:3]"]),
        ("(?x :t/form `(f {:a _ ... _}))", vec!["[x:3]", "[x:4]"]),
        ("(?x :t/form `{1 _})", vec!["[x:5]", "[x:6]"]),
        ("(?x :t/form `{1 2})", vec!["[x:5]", "[x:6]"]),
    ] {
        let rows = answers(
            &mut notebook,
            &format!("(query (deduce (my:row :my/row* [?x])) {premises})"),
        )
        .await?;
        assert_eq!(rows, found, "{premises}");
    }
    // What is written is the record it says and no more.
    notebook
        .submit("(rule (deduce (?x :t/word `{:n ?a})) (?x :t/form `{:a ?a}))")
        .await?;
    let rows = answers(&mut notebook, "(?x :t/word _)").await?;
    assert_eq!(rows, ["(x:1 :t/word {:n 1})", "(x:2 :t/word {:n 1})"]);
    Ok(())
}

/// A rule that is stored with a record it takes no more than, as an earlier
/// build stored one for a backtick, answers as it did. No text of a `rule` says
/// it, so it is shown as it is stored, and not as one that would take more.
#[dialog_common::test]
async fn it_keeps_a_stored_rule_that_reads_exactly_a_record() -> Result<()> {
    for record in ["`{:a ?a}", "`{:a 1}"] {
        let mut notebook = open(&[
            "(assert (x:1 :t/form {:a 1}))",
            "(assert (x:2 :t/form {:a 1 :b 2}))",
            &format!(
                "(deduce {{:when #{{(:memory claim-one {{:the :xyz.t/form :of ?x :is {record}}})}} \
                           :assert #{{(?x :t/word 1)}}}})"
            ),
        ])
        .await?;
        let rows = answers(&mut notebook, "(?x :t/word _)").await?;
        assert_eq!(rows, ["(x:1 :t/word 1)"], "{record}");
        let forms = answers(&mut notebook, "(_ :syntax ?form)").await?;
        let shown: Vec<&String> = (forms.iter())
            .filter(|form| form.contains("xyz.t/word") && !form.contains("'(concept"))
            .collect();
        assert_eq!(shown.len(), 1, "{forms:?}");
        assert!(shown[0].contains("can't be saved as shown"), "{shown:?}");
        assert!(!shown[0].contains("... _"), "{shown:?}");
    }
    Ok(())
}
