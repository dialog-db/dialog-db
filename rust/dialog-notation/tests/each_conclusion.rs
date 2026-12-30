//! A `deduce` with several conclusions gives each of them what a rule of that
//! conclusion alone gives, whatever types they take one value as (#2365).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A concept of each type a number is read as, and of others, with an `any`
/// that holds one value of each.
const TYPED: &str = "(concept :n/any :the z.n/n :as any)
    (concept :w/any :the z.w/any :as any)
    (concept :w/a :the z.w/a :as natural8)
    (concept :w/b :the z.w/b :as natural)
    (concept :w/c :the z.w/c :as integer)
    (concept :w/d :the z.w/d :as float)
    (concept :w/text :the z.w/text :as text)
    (concept :w/ent :the z.w/ent :as entity)
    (concept :w/byte :the z.w/byte :as natural8)
    (concept :w/pair :the z.w/pair :as {:x natural8 :y any})
    (concept :w/state :the z.w/state :as [:done :todo])
    (concept :w/also :the z.w/also :as [:done :todo])
    (assert (p:1 :n/any* 4.3)) (assert (p:2 :n/any* 300)) (assert (p:3 :n/any* -4))
    (assert (p:4 :n/any* \"x\")) (assert (p:5 :n/any* e:1))";

/// Each conclusion, with what a rule of it alone answers.
const EACH: [(&str, &str, &str); 8] = [
    ("w/a", "(?p :w/a* ?n)", r#"(p:1 :w/a* 4)"#),
    ("w/b", "(?p :w/b* ?n)", r#"(p:1 :w/b* 4) (p:2 :w/b* 300)"#),
    (
        "w/c",
        "(?p :w/c* ?n)",
        r#"(p:1 :w/c* 4) (p:2 :w/c* 300) (p:3 :w/c* -4)"#,
    ),
    (
        "w/d",
        "(?p :w/d* ?n)",
        r#"(p:1 :w/d* 4.3) (p:2 :w/d* 300.0) (p:3 :w/d* -4.0)"#,
    ),
    ("w/text", "(?p :w/text* ?n)", r#"(p:4 :w/text* "x")"#),
    ("w/ent", "(?p :w/ent* ?n)", r#"(p:5 :w/ent* e:1)"#),
    (
        "w/any",
        "(?p :w/any* ?n)",
        r#"(p:1 :w/any* 4.3) (p:2 :w/any* 300) (p:3 :w/any* -4) (p:4 :w/any* "x") (p:5 :w/any* e:1)"#,
    ),
    (
        "w/any",
        "(?p :w/any* 1)",
        r#"(p:1 :w/any* 1) (p:2 :w/any* 1) (p:3 :w/any* 1) (p:4 :w/any* 1) (p:5 :w/any* 1)"#,
    ),
];

/// The rows of every relation in `names` once `rule` is installed.
async fn answers(rule: &str, names: &[&str]) -> Result<Vec<String>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(TYPED).await?;
    notebook.submit(rule).await?;
    let mut all = Vec::new();
    for name in names {
        let (mut rows, _) = notebook
            .submit(&format!("(select (?p :{name}* ?v))"))
            .await?;
        rows.sort();
        all.push(rows.join(" "));
    }
    Ok(all)
}

/// Each conclusion of a `deduce` answers what a rule of it alone does,
/// whatever type another concludes the same value as, in either order, and
/// with an equality between the read and the conclusions (#2365).
#[dialog_common::test]
async fn it_gives_each_conclusion_what_a_rule_of_its_own_gives() -> Result<()> {
    for when in [
        "(?p :n/any* ?n)",
        "(?p :n/any* ?m) (?m = ?n)",
        "(?m = ?n) (?p :n/any* ?m)",
    ] {
        for (at, (name, head, rows)) in EACH.iter().enumerate() {
            let alone = format!("(deduce {{:when #{{{when}}} :assert #{{{head}}}}})");
            assert_eq!(answers(&alone, &[name]).await?, [*rows], "{alone}");
            for (other, (beside, second, theirs)) in EACH.iter().enumerate() {
                if at == other || name == beside {
                    continue;
                }
                let both = format!("(deduce {{:when #{{{when}}} :assert #{{{head} {second}}}}})");
                let found = answers(&both, &[name, beside]).await?;
                assert_eq!(found, [*rows, *theirs], "{both}");
            }
        }
    }
    Ok(())
}

/// A value of one conclusion that its type does not hold takes no other
/// conclusion with it, where each has a variable of its own.
#[dialog_common::test]
async fn it_concludes_beside_a_number_that_does_not_fit() -> Result<()> {
    let rule = "(deduce {:when #{(?p :n/any* ?n) (?p :n/any* ?m)} \
         :assert #{(?p :w/a* ?n) (?p :w/any* ?m)}})";
    let (_, _, any) = EACH[6];
    assert_eq!(
        answers(rule, &["w/a", "w/any"]).await?,
        ["(p:1 :w/a* 4)", any]
    );
    Ok(())
}

/// A rule an older release stored from the same text, with the read typed by
/// the narrowest conclusion, stands beside the new one, and they answer
/// together what the new one does.
#[dialog_common::test]
async fn it_answers_beside_the_rule_an_older_release_stored() -> Result<()> {
    let rule = |read: &str| {
        format!(
            "(deduce {{:when #{{(?p :n/any* {read})}} :assert #{{(?p :w/a* ?n) (?p :w/b* ?n)}}}})"
        )
    };
    let both = format!("{} {}", rule("(natural8 ?n)"), rule("?n"));
    let found = answers(&both, &["w/a", "w/b"]).await?;
    assert_eq!(found, [EACH[0].2, EACH[1].2]);
    Ok(())
}

/// The refusals of `rule`, checked beside [`TYPED`], and the names of the
/// rules that are taken.
fn checked(rule: &str) -> Result<(Vec<Error>, Vec<String>)> {
    let checked = check(&Analyzer::new()?, &format!("{TYPED} {rule}"));
    let refused = checked
        .refusals()
        .filter_map(|said| said.refusal.clone())
        .collect();
    let names = checked.steps().iter().filter_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this().to_string()),
        _ => None,
    });
    Ok((refused, names.collect()))
}

/// A listing of cases and a member of a record are asked of the body that all
/// conclusions share, so a row that is not of them would be missing from the
/// others. A `deduce` that says so is refused, and each in a rule of its own
/// is taken.
#[dialog_common::test]
async fn it_refuses_a_conclusion_that_takes_rows_from_another() -> Result<()> {
    for (when, one, other) in [
        ("(?p :n/any* ?n)", "(?p :w/state* ?n)", "(?p :w/any* ?n)"),
        ("(?p :n/any* ?n)", "(?p :w/state* ?n)", "(?p :w/any* 1)"),
        (
            "(?p :n/any* ?n) (?p :n/any* ?m)",
            "(?p :w/state* ?n)",
            "(?p :w/any* ?m)",
        ),
        (
            "(?p :n/any* ?m) (?m = ?n)",
            "(?p :w/state* ?n)",
            "(?p :w/any* ?n)",
        ),
        (
            "(?p :n/any* ?n)",
            "(?p :w/pair* {:x ?n :y 1})",
            "(?p :w/any* ?n)",
        ),
    ] {
        for heads in [format!("{one} {other}"), format!("{other} {one}")] {
            let rule = format!("(deduce {{:when #{{{when}}} :assert #{{{heads}}}}})");
            let (refused, _) = checked(&rule)?;
            assert!(
                matches!(refused.as_slice(), [Error::Refused(why)]
                    if why.contains("write a rule for each of the two")
                        && why.starts_with(one) && why.contains(other)),
                "{rule}: {refused:?}"
            );
        }
        for head in [one, other] {
            let rule = format!("(deduce {{:when #{{{when}}} :assert #{{{head}}}}})");
            assert_eq!(checked(&rule)?.0, [], "{rule}");
        }
    }
    // Two that list the same cases take the same rows.
    let agree = "(deduce {:when #{(?p :n/any* ?n)} :assert #{(?p :w/state* ?n) (?p :w/also* ?n)}})";
    assert_eq!(checked(agree)?.0, []);
    Ok(())
}

/// A rule whose conclusions take a value as one type is stored as it was, and
/// one whose conclusions differ leaves the read as it is written.
#[dialog_common::test]
async fn it_names_a_rule_of_agreeing_conclusions_as_before() -> Result<()> {
    let named = |read: &str, heads: &str| {
        checked(&format!(
            "(deduce {{:when #{{(?p :n/any* {read})}} :assert #{{{heads}}}}})"
        ))
    };
    let agree = "(?p :w/a* ?n) (?p :w/byte* ?n)";
    let differ = "(?p :w/a* ?n) (?p :w/b* ?n)";
    assert_eq!(named("?n", agree)?, named("(natural8 ?n)", agree)?);
    assert_ne!(named("?n", differ)?.1, named("(natural8 ?n)", differ)?.1);
    assert_eq!(named("?n", differ)?.1.len(), 1);
    Ok(())
}
