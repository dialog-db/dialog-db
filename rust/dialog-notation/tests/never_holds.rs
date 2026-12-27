//! A form whose premises no value meets, or whose `unless` leaves nothing
//! out, is refused where it is written, in every form and every order
//! (#1849, #1274).
use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};
use std::collections::BTreeSet;

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = "
    (claim :n/f :the xyz.n/f :as float)
    (claim :n/int :the xyz.n/int :as integer)
    (claim :n/nat :the xyz.n/nat :as natural)
    (claim :n/t :the xyz.n/t :as text)
    (claim :n/any :the xyz.n/any :as any)
    (claim :n/s :the xyz.n/s :as [:a :b])
    (claim :n/ab :the xyz.n/ab :as {:a text :b natural})
    (claim :n/ba :the xyz.n/ba :as {:a natural :b text})
    (claim :it/is :the xyz.it/is :as {:f float})
    (claim :out/f* :the xyz.out/f :as any)";

/// Each form that holds premises, `%` where they stand.
const FORMS: [&str; 8] = [
    "(select (?n :n/f ?f) %)",
    "(assert (?n :out/f* ?f) (?n :n/f ?f) %)",
    "(deduce {:when #{(?n :n/f ?f) %} :assert #{(?n :out/f* ?f)}})",
    "(induce {:when #{(?n :n/f ?f) %} :assert #{(?n :out/f* ?f)}})",
    "(assert (?n :it/is {:f ?f}) (?n :n/f ?f) %)",
    "(assert (?n :it/is {:f ?f}) (?n :n/f ?f) %)",
    "(view/html (?n :it/page [:p ?f]) (?n :n/f ?f) %)",
    "(effect (?n :n/f ?f) @name :app/effect % (assert (?n :out/f* ?f)))",
];

/// What the check refuses `document` for.
fn refused(document: &str) -> Result<Vec<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let claims = check(&analyzer, CLAIMS);
    let faults: Vec<_> = claims.refusals().collect();
    assert!(faults.is_empty(), "{faults:?}");
    analyzer.applied(&claims);
    Ok(check(&analyzer, document)
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect())
}

/// Each form over `premises`, in every order, is refused for as many
/// problems as `whys` has, each `Refused` and holding one of them, in the
/// same words in every order.
fn assert_refused(premises: &[&str], whys: &[&str]) -> Result<()> {
    let mut wrong = Vec::new();
    for form in FORMS {
        let mut first: Option<BTreeSet<String>> = None;
        for order in orders(premises) {
            let document = form.replace('%', &order.join(" "));
            let found = refused(&document)?;
            let said: BTreeSet<String> = found.iter().map(Error::to_string).collect();
            let each = found.iter().all(|error| matches!(error, Error::Refused(_)))
                && found.len() == whys.len()
                && whys
                    .iter()
                    .all(|why| said.iter().any(|said| said.contains(why)));
            if !each || &said != first.get_or_insert(said.clone()) {
                wrong.push(format!("{document}: {found:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Each form over `premises`, in every order, is accepted.
fn assert_accepted(premises: &[&str]) -> Result<()> {
    for form in FORMS {
        for order in orders(premises) {
            let document = form.replace('%', &order.join(" "));
            let found = refused(&document)?;
            assert!(found.is_empty(), "{document}: {found:?}");
        }
    }
    Ok(())
}

/// Equalities that tie a variable to two values, directly or through
/// others, are refused, each such variable by itself.
#[dialog_common::test]
fn it_refuses_equalities_no_value_meets() -> Result<()> {
    assert_refused(&["(?y = 1)", "(?y = 2)"], &["?y is tied to both 1 and 2"])?;
    assert_refused(&["(?y = \"a\")", "(?y = \"b\")"], &["?y is tied to both"])?;
    assert_refused(
        &["(?a = 1)", "(?a = ?b)", "(?b = 2)"],
        &["tied to both 1 and 2"],
    )?;
    assert_refused(
        &["(?a = 1)", "(?a = 2)", "(?b = 3)", "(?b = 4)"],
        &["?a is tied to both 1 and 2", "?b is tied to both 3 and 4"],
    )
}

/// One number written in two ways is one value.
#[dialog_common::test]
fn it_accepts_one_number_tied_twice() -> Result<()> {
    assert_accepted(&["(?y = 1)", "(?y = 1.0)"])
}

/// An `unless` whose read cannot hold what its variable is tied to never
/// matches, and is refused as the constant written into the read is.
#[dialog_common::test]
fn it_refuses_an_unless_that_leaves_nothing_out() -> Result<()> {
    for (read, constant, why) in [
        (":n/int", "3.5", "`3.5` is no integer"),
        (":n/nat", "-3", "`-3` is no natural"),
        (":n/nat", "1.5", "`1.5` is no natural"),
        (":n/nat", "\"u\"", "is no natural"),
        (":n/t", "3", "`3` is no text"),
        (":n/s", ":c", "`:c` is no "),
    ] {
        let unless = format!("(unless (?n {read} ?k))");
        let tie = format!("(?k = {constant})");
        assert_refused(&[&unless, &tie], &[why])?;
        let tie = format!("(?j = {constant})");
        assert_refused(&[&unless, "(?j = ?k)", &tie], &[why])?;
        let written = format!("(unless (?n {read} {constant}))");
        assert_refused(&[&written], &[why])?;
    }
    // Whatever else reads the variable.
    assert_refused(
        &["(?n :n/int ?k)", "(unless (?n :n/nat ?k))", "(?k = -3)"],
        &["`-3` is no natural"],
    )
}

/// So is one whose variable has a type written on it, by that type and by
/// what its claim holds, and a subject tied to what is no entity.
#[dialog_common::test]
fn it_refuses_a_typed_read_or_a_subject_no_tied_value_is() -> Result<()> {
    for (unless, constant, why) in [
        ("(?n :n/nat (natural ?k))", "3.5", "`3.5` is no natural"),
        ("(?n :n/int (natural ?k))", "3.5", "`3.5` is no integer"),
        ("(?n :n/any (natural ?k))", "3.5", "`3.5` is no natural"),
        ("(?n :n/any (natural8 ?k))", "300", "`300` is no natural8"),
        ("(?n :n/any (text ?k))", "3", "`3` is no text"),
        ("(?n :n/any (keyword ?k))", "3", "`3` is no keyword"),
        ("(?n :n/any ([:a :b] ?k))", ":c", "`:c` is no "),
        // A concept writes the constant in first, and says what it says of
        // `(4 :n/nat _)`: it is no fact.
        ("(?k :n/nat _)", "4", "4"),
        ("(?k :n/nat _)", "\"a\"", "\"a\""),
    ] {
        let unless = format!("(unless {unless})");
        assert_refused(&[&unless, &format!("(?k = {constant})")], &[why])?;
        let tie = format!("({constant} = ?j)");
        assert_refused(&[&unless, "(?j = ?k)", &tie], &[why])?;
    }
    Ok(())
}

/// An `unless` that may match is accepted.
#[dialog_common::test]
fn it_accepts_an_unless_that_may_match() -> Result<()> {
    assert_accepted(&["(unless (?n :n/int ?k))", "(?k = 3)"])?;
    assert_accepted(&["(unless (?n :n/int ?k))", "(?k = 3.0)"])?;
    assert_accepted(&["(unless (?n :n/s ?k))", "(?k = :a)"])?;
    for (kind, constant) in [
        ("natural", "3.0"),
        ("integer", "-3"),
        ("float", "3"),
        ("keyword", ":a"),
        ("entity", ":a"),
        ("[:a :b]", ":a"),
        ("any", "3"),
    ] {
        let unless = format!("(unless (?n :n/any ({kind} ?k)))");
        assert_accepted(&[&unless, &format!("(?k = {constant})")])?;
    }
    assert_accepted(&["(unless (?k :n/nat _))", "(?k = x:1)"])
}

/// Each member of a record tied to the constant is asked, whichever member
/// is named first and whichever of the tied variables it holds.
#[dialog_common::test]
fn it_refuses_a_record_with_a_member_no_tied_value_is() -> Result<()> {
    for read in [":n/ab", ":n/ba"] {
        for (constant, why) in [
            ("3", "`3` is no text"),
            ("\"u\"", "is no natural"),
            ("3.5", "`3.5` is no "),
        ] {
            let tie = format!("(?k = {constant})");
            let one = format!("(unless (?n {read} {{:a ?k :b ?k}}))");
            assert_refused(&[&one, &tie], &[why])?;
            let two = format!("(unless (?n {read} {{:a ?k :b ?j}}))");
            assert_refused(&[&two, "(?j = ?k)", &tie], &[why])?;
            let other = format!("(?j = {constant})");
            assert_refused(&[&two, "(?j = ?k)", &other], &[why])?;
        }
    }
    Ok(())
}

/// Two that leave nothing out over one constant are two problems, both
/// said in every form, whichever is written first.
#[dialog_common::test]
fn it_says_each_unless_over_one_constant() -> Result<()> {
    for (constant, natural, listed) in [
        ("3.5", "`3.5` is no natural", "`3.5` is no "),
        ("\"u\"", "is no natural", "`\"u\"` is no "),
    ] {
        let tie = format!("(?k = {constant})");
        let one = "(unless (?n :n/nat ?k))";
        for other in ["(unless (?n :n/s ?k))", "(unless (?n :n/s ?j)) (?j = ?k)"] {
            assert_refused(&[one, other, &tie], &[natural, listed])?;
        }
        // Beside one that may match, which is no problem.
        assert_refused(&[one, "(unless (?n :n/any ?k))", &tie], &[natural])?;
    }
    let text = "(unless (?n :n/t ?k))";
    assert_refused(
        &["(unless (?n :n/nat ?k))", text, "(?k = :c)"],
        &["`:c` is no natural", "`:c` is no text"],
    )
}
