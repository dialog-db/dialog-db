//! A type written on a variable the rule ties to a constant, `(text ?v)
//! (?v = "t")`: a value of that type equal to the constant. The type
//! chooses among the candidates before one is elected and the `=` compares
//! the one chosen, so neither may be written in place of the other.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/asking.rs"]
mod asking;
use asking::{as_facts, asking};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :c/one :the xyz.c/one :as any)
    (concept :c/any :the xyz.c/any :as any)
    (concept :c/two :the xyz.c/two :as keyword)
    (concept :c/two :the xyz.c/words :as text)
    (concept :c/r :the xyz.c/r :as {:m any})
    (concept :out/v :the xyz.out/v :as any)
    (concept :k/v :the xyz.k/v :as {:v any})";

/// What `text` is refused with beside [`CLAIMS`]; `None` where it is not.
fn refusal(text: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?;
    let claims = check(&analyzer, CLAIMS);
    if let Some(refused) = claims.refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    analyzer.applied(&claims);
    let checked = check(&analyzer, text);
    match checked.refusals().next() {
        None => Ok(None),
        Some(refused) => match &refused.refusal {
            Some(error) => Ok(Some(error.clone())),
            None => Err(anyhow!("{text}: {}", refused.message)),
        },
    }
}

/// Each type, and a constant of it as it is stored and compared.
const TYPED: [(&str, &str, &str); 7] = [
    ("(text ?v)", "\"t\"", "\"u\""),
    ("(keyword ?v)", ":done", ":todo"),
    ("(entity ?v)", "e:1", "e:2"),
    ("(boolean ?v)", "true", "false"),
    ("(natural ?v)", "3", "4"),
    ("(any ?v)", ":done", "\"u\""),
    ("(#[:done :todo] ?v)", ":done", ":todo"),
];

/// The value equal to the constant is answered and no other, in a rule, a
/// concept, an effect and a select, in either order of the premises. A
/// select and an effect open with the fact they read, so the `=` follows.
#[dialog_common::test]
async fn it_answers_the_value_equal_to_the_constant() -> Result<()> {
    for (typed, constant, other) in TYPED {
        for tie in [format!("(?v = {constant})"), format!("({constant} = ?v)")] {
            for turned in [false, true] {
                let pair = |read: &str| match turned {
                    false => format!("{read} {tie}"),
                    true => format!("{tie} {read}"),
                };
                let read = format!("(?t :c/any {typed})");
                let member = format!("(?t :c/r {{:m {typed}}})");
                let mut notebook = Notebook::open().await?;
                notebook.submit(CLAIMS).await?;
                for line in [
                    format!("(rule (deduce (?t :out/v* ?v)) {})", pair(&read)),
                    format!("(rule (deduce (?t :out/v* ?v)) {})", pair(&member)),
                    format!("(rule (deduce (?t :k/v {{:v ?v}})) {})", pair(&read)),
                    format!(
                        "(rule {read} @name :app/e {tie} (unless (?t :c/one ?v)) (assert (?t :c/one ?v)))"
                    ),
                    format!("(assert (t:1 :c/any {constant}))"),
                    format!("(assert (t:2 :c/any {other}))"),
                    format!("(assert (t:3 :c/r {{:m {constant}}}))"),
                    format!("(assert (t:4 :c/r {{:m {other}}}))"),
                ] {
                    notebook
                        .submit(&line)
                        .await
                        .map_err(|error| error.context(line.clone()))?;
                }
                for (asked, answers) in [
                    (
                        "(select (?t :out/v* ?v))".to_string(),
                        vec![
                            format!("(t:1 :out/v* {constant})"),
                            format!("(t:3 :out/v* {constant})"),
                        ],
                    ),
                    (
                        "(select (?t :k/v ?r))".to_string(),
                        vec![format!("(t:1 :k/v {{:v {constant}}})")],
                    ),
                    (
                        "(select (?t :c/one ?v))".to_string(),
                        vec![format!("(t:1 :c/one {constant})")],
                    ),
                    (
                        asking(&format!("{read} {tie}")),
                        vec![format!("(t:1 :c/any {constant})")],
                    ),
                ] {
                    let mut said = notebook
                        .submit(&asked)
                        .await
                        .map_err(|error| error.context(asked.clone()))?
                        .0;
                    said.sort();
                    let said = as_facts(said);
                    assert_eq!(said, answers, "{typed} {tie} {turned}: {asked}");
                }
            }
        }
    }
    Ok(())
}

/// The type chooses before the election and the constant is compared after
/// it. Two replicas each wrote a value of one relation: whichever is
/// elected, each is answered by its type and its constant, where the
/// constant written in the read is compared with the elected one alone.
#[dialog_common::test]
async fn it_chooses_by_the_type_and_then_compares() -> Result<()> {
    let (mut main, mut other) = Notebook::open_two().await?;
    other.submit(CLAIMS).await?;
    other.submit("(assert (t:1 :c/any :draft))").await?;
    main.submit(CLAIMS).await?;
    main.submit("(assert (t:1 :c/any :done))").await?;
    let values = [("#[:draft :todo]", ":draft"), ("#[:done :todo]", ":done")];
    for (at, (kind, value)) in values.iter().enumerate() {
        let rule = format!(
            "(deduce {{:when #{{(?t :c/any ({kind} ?v)) (?v = {value})}} :assert #{{(?t :out/v* [{at} ?v])}}}})"
        );
        main.submit(&rule).await?;
    }
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&main.operator)
        .await?;

    for (kind, value) in values {
        let body = format!("(?t :c/any ({kind} ?v)) (?v = {value})");
        let found = as_facts(main.submit(&asking(&body)).await?.0);
        assert_eq!(found, [format!("(t:1 :c/any {value})")], "{body}");
    }
    let mut written = 0;
    for value in [":draft", ":done"] {
        let asked = format!("(select (?t :c/any {value}))");
        written += main.submit(&asked).await?.0.len();
    }
    assert_eq!(written, 1, "a value written finds the elected one alone");
    let derived = main.submit("(select (?t :out/v* ?v))").await?.0;
    assert_eq!(derived.len(), 2, "{derived:?}");
    Ok(())
}

/// The type still chooses the claim, and the variable may be tied to the
/// constant through another, or be read again elsewhere.
#[dialog_common::test]
fn it_keeps_what_the_type_says_of_the_read() -> Result<()> {
    for body in [
        "(?t :c/two (keyword ?v)) (?v = :done)",
        "(?t :c/two (text ?v)) (?v = \"t\")",
        "(?t :c/any (text ?v)) (?v = ?w) (?w = \"t\")",
        "(?t :c/any (text ?v)) (?t :c/one ?v) (?v = \"t\")",
        "(?t :c/one ?v) (?v = \"t\") (unless (?t :c/any (text ?v)))",
        "(?t :c/one ?v) (?v = :done) (unless (?t :c/any (#[:done] ?v)))",
    ] {
        for text in [
            format!("(rule (deduce (?t :out/v* ?v)) {body})"),
            format!("(rule (deduce (?t :k/v {{:v ?v}})) {body})"),
            asking(body),
        ] {
            let refused = refusal(&text)?;
            assert!(refused.is_none(), "{text}: {refused:?}");
        }
    }
    Ok(())
}

/// A constant that is not of the type written is refused, saying both, and
/// in the same words whatever the order of the premises.
#[dialog_common::test]
fn it_refuses_a_constant_the_type_does_not_hold() -> Result<()> {
    for (typed, constant) in [
        ("(text ?v)", ":done"),
        ("(keyword ?v)", "\"t\""),
        ("(entity ?v)", "3"),
        ("(natural ?v)", "\"t\""),
        ("(#[:done :todo] ?v)", ":huge"),
        ("(#[:done :todo] ?v)", "\"t\""),
    ] {
        let read = format!("(?t :c/any {typed})");
        let tie = format!("(?v = {constant})");
        for form in [
            "(rule (deduce (?t :out/v* ?v)) ONE OTHER)",
            "(rule (deduce (?t :k/v {:v ?v})) ONE OTHER)",
            "(select [?t ?v] (?t :c/one ?v) ONE OTHER)",
            "(select [?t] (?t :c/one _) ONE OTHER)",
            "(rule (?t :c/one ?v) @name :app/e ONE OTHER (assert (?t :c/one ?v)))",
        ] {
            let mut said = Vec::new();
            for (one, other) in [(&read, &tie), (&tie, &read)] {
                let text = form.replace("ONE", one).replace("OTHER", other);
                match refusal(&text)? {
                    Some(Error::Refused(why)) => {
                        assert!(why.contains(constant), "{text}: {why}");
                        assert!(!why.contains("is not a term"), "{text}: {why}");
                        said.push(why);
                    }
                    other => panic!("{text}: {other:?}"),
                }
            }
            assert_eq!(said[0], said[1], "{form} {typed} {constant}");
        }
    }
    let twice = |first: &str, second: &str| {
        refusal(&format!(
            "(deduce {{:when #{{(?t :c/any ({first} ?v)) (?t :c/one ({second} ?v)) (?v = 3)}} :assert #{{(?t :out/v* ?v)}}}})"
        ))
    };
    let (one, other) = (twice("text", "keyword")?, twice("keyword", "text")?);
    assert!(one.is_some());
    assert_eq!(format!("{one:?}"), format!("{other:?}"));
    Ok(())
}

/// A constant has a type, so over a claim of `any` it asks for the value
/// elected among those of its type, as `(text ?v) (?v = "t")` does: a text
/// and a keyword do not compete, and two keywords do.
#[dialog_common::test]
async fn it_compares_a_constant_with_the_value_elected_among_its_type() -> Result<()> {
    for (ours, theirs, found) in [
        ("\"t\"", ":done", 2),
        (":done", "\"t\"", 2),
        ("true", "\"t\"", 2),
        (":done", ":draft", 1),
        ("\"t\"", "\"u\"", 1),
    ] {
        let (mut main, mut other) = Notebook::open_two().await?;
        for (notebook, value) in [(&mut main, ours), (&mut other, theirs)] {
            notebook.submit(CLAIMS).await?;
            notebook
                .submit(&format!("(assert (t:1 :c/any {value}))"))
                .await?;
        }
        for (at, value) in [ours, theirs].iter().enumerate() {
            let rule = format!("(rule (deduce (?t :out/v* [{at}])) (?t :c/any {value}))");
            main.submit(&rule).await?;
        }
        main.branch
            .set_upstream(&other.branch)
            .perform(&main.operator)
            .await?;
        main.branch
            .pull(dialog_repository::Download::MinimalRanges)
            .perform(&main.operator)
            .await?;
        let elected = main.submit("(select (?t :c/any ?v))").await?.0;
        assert_eq!(elected.len(), 1, "one is elected: {elected:?}");
        for form in ["(?t :c/any VALUE)", "(?t :c/any ?v) (?v = VALUE)"] {
            let mut selected = 0;
            for value in [ours, theirs] {
                let asked = asking(&form.replace("VALUE", value));
                selected += main.submit(&asked).await?.0.len();
            }
            assert_eq!(selected, found, "{form}: {ours} beside {theirs}");
        }
        let ruled = main.submit("(select (?t :out/v* ?v))").await?.0;
        assert_eq!(ruled.len(), found, "a rule, {ours} beside {theirs}");
    }
    Ok(())
}
