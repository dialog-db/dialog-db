//! A symbol as a value is written with a quote, `'app/greet`, or a backtick,
//! `` `app/greet ``. A name with neither refers to something, a relation, a
//! formula or a constraint, and is refused where a value stands.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};
use dialog_query::{AttributeStatement, Cardinality, Entity, Value, the};
use dialog_repository::CommitError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CLAIMS: &str = "(concept :t/any :the xyz.t/any :as any) \
     (concept :t/symbol :the xyz.t/symbol :as symbol) \
     (concept :t/entity :the xyz.t/entity :as entity) \
     (concept :t/text :the xyz.t/text :as text) \
     (concept :t/case :the xyz.t/case :as #[:open :done]) \
     (concept :t/record :the xyz.t/record :as {:word symbol :to entity}) \
     (concept :t/go :the xyz.t/go :as {:to entity})";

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

/// Writes the symbol `name` under `:t/entity` past the notation, as a build
/// that read a bare name as a symbol did.
async fn put(notebook: &mut Notebook, of: &str, name: &str) -> Result<()> {
    let statement = AttributeStatement {
        the: the!("xyz.t/entity"),
        of: of.parse::<Entity>()?,
        is: Value::Symbol(name.parse()?),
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

/// Both spellings are one value, and an answer says it so that it reads back.
#[dialog_common::test]
async fn it_reads_a_symbol_by_a_quote_or_a_backtick() -> Result<()> {
    for relation in ["any", "symbol"] {
        for (written, shown) in [
            ("'app/greet", "'app/greet"),
            ("`app/greet", "'app/greet"),
            ("'greet", "'greet"),
            ("'/greet", "'greet"),
            ("'+", "'+"),
            ("'?who", "'?who"),
            ("'_", "'_"),
            ("'/1", "'/1"),
        ] {
            let mut notebook = open(&[&format!("(assert (x:1 :t/{relation} {written}))")]).await?;
            let row = format!("(x:1 :t/{relation} {shown})");
            for asked in ["?x", written, shown] {
                let select = format!("(select (x:1 :t/{relation} {asked}))");
                assert_eq!(answers(&mut notebook, &select).await?, [&*row], "{select}");
            }
        }
    }
    Ok(())
}

/// Inside a tuple, a record and a set each symbol has its quote, and inside a
/// form that has one none does.
#[dialog_common::test]
async fn it_reads_and_shows_a_symbol_inside_a_value() -> Result<()> {
    for (written, shown) in [
        ("['app/greet 1]", "['app/greet 1]"),
        ("'[app/greet 1]", "['app/greet 1]"),
        ("{:word 'app/greet}", "{:word 'app/greet}"),
        ("#{'app/greet}", "#{'app/greet}"),
        ("'(app/greet [app/leave 1])", "'(app/greet [app/leave 1])"),
    ] {
        let mut notebook = open(&[&format!("(assert (x:1 :t/any {written}))")]).await?;
        let row = format!("(x:1 :t/any {shown})");
        for asked in ["?x", written, shown] {
            let select = format!("(select (x:1 :t/any {asked}))");
            assert_eq!(answers(&mut notebook, &select).await?, [&*row], "{select}");
        }
    }
    Ok(())
}

/// A bare name is no value wherever one stands, whatever the relation takes,
/// and nothing is written.
#[dialog_common::test]
async fn it_refuses_a_bare_name_where_a_value_stands() -> Result<()> {
    let mut notebook = open(&["(assert (x:1 :t/any 1))"]).await?;
    for document in [
        "(assert (x:1 :t/any app/greet))",
        "(assert (x:1 :t/symbol app/greet))",
        "(assert (x:1 :t/text app/greet))",
        "(assert (x:1 :t/any [app/greet 1]))",
        "(assert (x:1 :t/any {:word app/greet}))",
        "(assert (x:1 :t/any #{app/greet}))",
        "(assert (x:1 :t/record {:word app/greet :to x:2}))",
        "(retract (x:1 :t/any app/greet))",
        "(select (?x :t/any app/greet))",
        "(select [?x ?y] (?x :t/any ?y) (?y = app/greet))",
        "(select [?x ?y] (?x :t/any ?y) (unless (?y = app/greet)))",
        "(select [?x ?y] (?x :t/any ?y) (unless (?x :t/any app/greet)))",
        "(rule (deduce (?x :t/symbol app/greet)) (?x :t/any _))",
        "(rule (deduce (?x :t/text \"a\")) (?x :t/any app/greet))",
        "(rule (_ :t/go! {:to ?x}) (assert (?x :t/any app/greet)))",
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(
            matches!(&error, Error::Unquoted(name) if name == "app/greet"),
            "{document}: {error:?}"
        );
        let said = error.to_string();
        assert!(said.contains("`'app/greet`"), "{said}");
    }
    let error = refusal(&mut notebook, "(assert (x:1 :t/any greet))").await?;
    assert!(matches!(&error, Error::Unquoted(name) if name == "greet"));
    let rows = answers(&mut notebook, "(select (?x :t/any ?y))").await?;
    assert_eq!(rows, ["(x:1 :t/any 1)"]);
    Ok(())
}

/// Where an entity stands the refusal says the colon alone, and a symbol is
/// refused there as a text is.
#[dialog_common::test]
async fn it_refuses_a_name_and_a_symbol_where_an_entity_stands() -> Result<()> {
    let mut notebook = open(&[]).await?;
    for (document, forgotten) in [
        ("(assert (x:1 :t/entity app/home))", "app/home"),
        ("(select (?x :t/entity app/home))", "app/home"),
        ("(assert (x:1 :t/case open))", "open"),
        (
            "(assert (x:1 :t/record {:word 'a :to app/home}))",
            "app/home",
        ),
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(
            matches!(&error, Error::Uncoloned(name) if name == forgotten),
            "{document}: {error:?}"
        );
        let said = error.to_string();
        assert!(said.contains(&format!("`:{forgotten}`")), "{said}");
        assert!(!said.contains('\''), "{said}");
    }
    for value in ["'app/home", "`app/home", "\"app/home\""] {
        for document in [
            format!("(assert (x:1 :t/entity {value}))"),
            format!("(select (?x :t/entity {value}))"),
        ] {
            let error = refusal(&mut notebook, &document).await?;
            assert!(
                matches!(&error, Error::Refused(why) if why.contains("no entity")),
                "{document}: {error:?}"
            );
        }
    }
    Ok(())
}

/// A symbol stored where an entity stands, as a bare name was, still reads
/// as it did: no read by the entity finds it, the rest answers, and a retract
/// by its quoted name takes it back.
#[dialog_common::test]
async fn it_takes_back_a_symbol_stored_where_an_entity_stands() -> Result<()> {
    let mut notebook = open(&["(assert (x:1 :t/entity :app/home))"]).await?;
    put(&mut notebook, "x:2", "app/home").await?;
    let found = answers(&mut notebook, "(select (?x :t/entity _))").await?;
    assert_eq!(found, ["(x:1 :t/entity :app/home)"]);
    notebook
        .submit("(retract (x:2 :t/entity 'app/home)) (concept :t/raw :the xyz.t/entity :as symbol)")
        .await?;
    let left = answers(&mut notebook, "(select (?x :t/raw _))").await?;
    assert_eq!(left, [""; 0]);
    Ok(())
}

/// A rule reads, compares and concludes a symbol by its quoted name.
#[dialog_common::test]
async fn it_reads_and_concludes_a_symbol_in_a_rule() -> Result<()> {
    for premise in [
        "(?x :t/any 'app/greet)",
        "(?x :t/any `app/greet)",
        "(?x :t/any ?y) (?y = 'app/greet)",
        "('app/greet = ?y) (?x :t/any ?y)",
        "(?x :t/any (symbol ?y)) (?y = 'app/greet)",
    ] {
        let rule = format!("(rule (deduce (?x :t/symbol 'app/found)) {premise})");
        let mut notebook = open(&[
            "(assert (x:1 :t/any 'app/greet))",
            "(assert (x:2 :t/any :app/greet))",
            &rule,
        ])
        .await?;
        assert_eq!(
            answers(&mut notebook, "(select (?x :t/symbol ?y))").await?,
            ["(x:1 :t/symbol 'app/found)"],
            "{rule}"
        );
    }
    Ok(())
}

/// A name stays bare where it refers: after `:the`, as a type, as a formula,
/// as a macro and as a part of a macro's form. A macro that writes the part
/// where a value stands is refused there with the name, and takes it quoted.
#[dialog_common::test]
async fn it_refuses_the_bare_name_a_macro_writes_as_a_value() -> Result<()> {
    let mut notebook = open(&[
        "(rule (deduce (?f :syntax-expansion* `(assert (?x :t/any app/fixed))))
           (?f :syntax-form `(app/fix ?x)))",
        "(rule (deduce (?f :syntax-expansion* `(assert (?x :t/any ?y))))
           (?f :syntax-form `(app/set ?x ?y)))",
        "(rule (deduce (?f :syntax-expansion* `(concept ?name :the ?the :as text)))
           (?f :syntax-form `(app/text ?name ?the)))",
    ])
    .await?;
    for (document, bare) in [
        ("(app/fix x:1)", "app/fixed"),
        ("(app/set x:1 app/greet)", "app/greet"),
    ] {
        let error = refusal(&mut notebook, document).await?;
        assert!(
            matches!(&error, Error::Unquoted(name) if name == bare),
            "{document}: {error:?}"
        );
    }
    notebook.submit("(app/set x:1 'app/greet)").await?;
    notebook.submit("(app/text :t/title xyz.t/title)").await?;
    notebook.submit("(assert (x:1 :t/title \"a\"))").await?;
    let rows = answers(&mut notebook, "(select (x:1 :t/any ?y))").await?;
    assert_eq!(rows, ["(x:1 :t/any 'app/greet)"]);
    Ok(())
}

/// A variable a symbol is tied to after a backtick stays, since a bare name is
/// written there and `option` says something else: `(app/f ?w ?n)` beside
/// `(?w = 'option)` is a form that holds the symbol.
#[dialog_common::test]
async fn it_keeps_a_symbol_tied_to_a_part_of_a_form() -> Result<()> {
    let mut notebook = open(&[
        "(assert (x:1 :t/any '(app/f option 1)))",
        "(assert (x:2 :t/any '(app/f app/greet 1)))",
        "(assert (x:3 :t/any '(app/f \"option\" 1)))",
        "(rule (deduce (?x :t/symbol 'app/found)) (?x :t/any `(app/f ?w ?n)) (?w = 'option))",
        "(rule (deduce (?x :t/text \"greets\")) (?x :t/any `(app/f ?w ?n)) ('app/greet = ?w))",
    ])
    .await?;
    let found = answers(&mut notebook, "(select (?x :t/symbol ?y))").await?;
    assert_eq!(found, ["(x:1 :t/symbol 'app/found)"]);
    let greets = answers(&mut notebook, "(select (?x :t/text ?y))").await?;
    assert_eq!(greets, ["(x:2 :t/text \"greets\")"]);
    Ok(())
}

/// A symbol tied to a variable that holds something else, or two values, holds
/// of nothing and is refused, as a text there is.
#[dialog_common::test]
async fn it_refuses_a_symbol_tied_to_what_holds_none() -> Result<()> {
    let mut notebook = open(&[]).await?;
    for (premises, why) in [
        (
            "(?x :t/any (integer ?y)) (?y = 'app/greet)",
            "?y is a number, as integer says, and is tied to 'app/greet, which is a symbol",
        ),
        (
            "(?x :t/any (symbol ?y)) (?y = \"a\")",
            "?y is a symbol, as symbol says, and is tied to \"a\", which is text",
        ),
        (
            "(?x :t/any ?y) (?y = 'app/greet) (?y = 'app/leave)",
            "?y is tied to both 'app/greet and 'app/leave",
        ),
    ] {
        let rule = format!("(rule (deduce (?x :t/text \"a\")) {premises})");
        let error = refusal(&mut notebook, &rule).await?;
        assert!(
            matches!(&error, Error::Refused(said) if said.contains(why)),
            "{rule}: {error:?}"
        );
    }
    Ok(())
}

/// The example of the guide's chapter on facts (`guide/src/facts.md`,
/// "Symbols").
#[dialog_common::test]
async fn it_takes_the_example_of_the_guide() -> Result<()> {
    let mut notebook = open(&[
        "(concept :shop/sorted-by :the demo.shop/sorted-by :as symbol)",
        "(assert (list:1 :shop/sorted-by 'demo.grocery/quantity))",
    ])
    .await?;
    assert_eq!(
        answers(&mut notebook, "(select (?l :shop/sorted-by _))").await?,
        ["(list:1 :shop/sorted-by 'demo.grocery/quantity)"]
    );
    Ok(())
}

/// A rule that holds a symbol is one, and is stored under one name, whichever
/// quote its symbol is written with.
#[dialog_common::test]
fn it_names_a_rule_that_holds_a_symbol_the_same_under_either_quote() -> Result<()> {
    let claims = "(concept :p/any :the t.p/any :as any) (concept :o/any :the t.o/any :as any) \
         (concept :o/s :the t.o/s :as symbol) (concept :c/go :the t.c/go :as {:p entity})";
    let mut moved = Vec::new();
    let tied = "deduce:1:3JpeRa42Zz1opFbbcY7ds499wXcLx3Dp8UdsYh4wd1pt";
    for (rule, name) in [
        (
            "(rule (deduce (?p :o/any 'foo/bar)) (?p :p/any 1))",
            "deduce:1:4Rv4F1JCaEvjnmAuuRkBuVgvZHsXxymTSJU3nxhDkLqV",
        ),
        (
            "(rule (deduce (?p :o/s 'foo/bar)) (?p :p/any 1))",
            "deduce:1:2H8EUQ33LZxnPN5fntyUrwnQhd6XSV3Bgb4DDKSEB2N9",
        ),
        (
            "(rule (deduce (?p :o/any 1)) (?p :p/any 'foo/bar))",
            "deduce:1:B1kWRe8bYxCA3TkBbhha4jy4rPAv1FLVX9rhVGav3nmF",
        ),
        (
            "(rule (deduce (?p :o/any ?x)) (?p :p/any ?x) (?x = 'foo/bar))",
            tied,
        ),
        (
            "(rule (deduce (?p :o/any 'foo/bar)) (?p :p/any 'foo/bar))",
            tied,
        ),
        (
            "(rule (deduce (?p :o/any {:a 'foo/bar})) (?p :p/any ['foo/bar ?y]))",
            "deduce:1:A9mHYLcmKzHwTH7LrvFVW9h63ZrfpMJNhnbB18HCr3nJ",
        ),
        (
            "(rule (_ :c/go! {:p ?p}) (assert (?p :o/any 'foo/bar)))",
            "induce:1:7G7B2MPmP1hQQUzfexwpZcqkiGkrtqsZg76j94ykd7DR",
        ),
    ] {
        for rule in [rule.to_string(), rule.replace('\'', "`")] {
            let checked = check(&Analyzer::new()?, &format!("{claims} {rule}"));
            let refused = checked.refusals().next();
            assert!(refused.is_none(), "{rule}: {refused:?}");
            let names: Vec<String> = checked
                .steps()
                .iter()
                .filter_map(|step| match step {
                    Step::Deduce(rule) => Some(rule.this().to_string()),
                    Step::Induce(rule) => Some(rule.this().to_string()),
                    _ => None,
                })
                .collect();
            if names != [name] {
                moved.push(format!("{rule} {names:?}"));
            }
        }
    }
    assert!(moved.is_empty(), "{moved:#?}");
    Ok(())
}
