//! A read that fits several claims of one name is told apart by the type
//! its value is written under, `(text ?v)`: every type a claim declares by
//! a word can be written so (#1311), and chooses the claim of that type.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Each word a claim declares a type by, and a value of it.
const TYPES: [(&str, &str); 8] = [
    ("text", "\"t\""),
    ("boolean", "true"),
    ("natural", "1"),
    ("integer", "-1"),
    ("float", "1.5"),
    ("entity", "e:1"),
    ("keyword", ":done"),
    ("any", "\"a\""),
];

/// Two claims of one name, a value and a record's member, of the types
/// `one` and `other`.
fn claims(one: &str, other: &str) -> String {
    format!(
        "(concept :c/v :the xyz.c/one :as {one})
         (concept :c/v :the xyz.c/other :as {other})
         (concept :c/r :the xyz.r/one :as {{:m {one}}})
         (concept :c/r :the xyz.r/other :as {{:m {other}}})
         (concept :one/v :the xyz.c/one :as {one})
         (concept :one/r :the xyz.r/one :as {{:m {one}}})
         (concept :other/v :the xyz.c/other :as {other})
         (concept :out/v :the xyz.out/v :as any)
         (concept :out/w :the xyz.out/w :as any)"
    )
}

/// Whether a value written for a claim of `one` can be one of `other`, so that
/// a name is not claimed as both (`tests/overlapping_claims.rs`).
fn shares(one: &str, other: &str) -> bool {
    let kinds = [
        ["natural", "integer", "float"].as_slice(),
        &["entity", "keyword"],
    ];
    let alike = |kinds: &&[&str]| kinds.contains(&one) && kinds.contains(&other);
    [one, other].contains(&"any") || kinds.iter().any(alike)
}

/// The rules `text` compiles to beside `claims`, or what it is refused
/// with.
fn rules(claims: &str, text: &str) -> Result<Result<Vec<String>, Option<Error>>> {
    let mut analyzer = Analyzer::new()?;
    let declared = check(&analyzer, claims);
    if let Some(refused) = declared.refusals().next() {
        return Err(anyhow!("{claims}: {}", refused.message));
    }
    analyzer.applied(&declared);
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(Err(refused.refusal.clone()));
    }
    Ok(Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect()))
}

/// Of two claims of one name a bare read is refused, and one whose value
/// is written under either type reads the claim of it: the rule is the one
/// that reads that claim by a name of its own.
#[dialog_common::test]
fn it_reads_the_claim_of_the_type_written() -> Result<()> {
    for (one, _) in TYPES {
        for (other, _) in TYPES {
            if one == other {
                continue;
            }
            let claims = claims(one, other);
            if shares(one, other) {
                let declared = check(&Analyzer::new()?, &claims);
                let refused = declared.refusals().next();
                assert!(
                    matches!(
                        refused.and_then(|refused| refused.refusal.as_ref()),
                        Some(Error::Overlapping(..))
                    ),
                    "{one} {other}: {refused:?}"
                );
                continue;
            }
            for (bare, typed, named) in [
                (
                    "(rule (deduce (?t :out/v* ?v)) (?t :c/v* ?v))".to_string(),
                    format!("(rule (deduce (?t :out/v* ?v)) (?t :c/v* ({one} ?v)))"),
                    "(rule (deduce (?t :out/v* ?v)) (?t :one/v* ?v))",
                ),
                (
                    "(rule (deduce (?t :out/v* ?v)) (?t :c/r* {:m ?v}))".to_string(),
                    format!("(rule (deduce (?t :out/v* ?v)) (?t :c/r* {{:m ({one} ?v)}}))"),
                    "(rule (deduce (?t :out/v* ?v)) (?t :one/r* {:m ?v}))",
                ),
            ] {
                let refused = rules(&claims, &bare)?;
                assert!(
                    matches!(refused, Err(Some(Error::Several(..)))),
                    "{one} {other} {bare}: {refused:?}"
                );
                let read = rules(&claims, &typed)?;
                assert!(read.is_ok(), "{one} {other} {typed}: {read:?}");
                assert_eq!(read, rules(&claims, named)?, "{one} {other} {typed}");
            }
        }
    }
    Ok(())
}

/// Written so, a select, a rule, a concept and an effect answer what the
/// claim of the type holds, and nothing of the other.
#[dialog_common::test]
async fn it_answers_what_the_claim_of_the_type_holds() -> Result<()> {
    for (one, value) in TYPES {
        for (other, beside) in [("text", "\"x\""), ("natural", "7"), ("entity", "e:2")] {
            if one == other || shares(one, other) {
                continue;
            }
            let mut notebook = Notebook::open().await?;
            notebook.submit(&claims(one, other)).await?;
            notebook
                .submit(&format!(
                    "(concept :k/v :the xyz.k/v :as {{:a any}})
                     (rule (deduce (?x :k/v* {{:a ?v}})) (?x :c/v* ({one} ?v)))
                     (rule (deduce (?t :out/v* ?v)) (?t :c/v* ({one} ?v)))
                     (rule (?t :c/v* ({one} ?v)) @name :app/e
                       (unless (?t :out/w* ?v)) (assert (?t :out/w* ?v)))"
                ))
                .await
                .map_err(|error| error.context(format!("{one} {other}")))?;
            notebook
                .submit(&format!(
                    "(assert (c:1 :one/v* {value})) (assert (c:2 :other/v* {beside}))
                     (assert (c:1 :one/r* {{:m {value}}}))"
                ))
                .await?;
            for (read, answer) in [
                (
                    format!("(select (?t :c/v* ({one} ?v)))"),
                    format!("(c:1 :c/v* {value})"),
                ),
                (
                    format!("(select (?t :c/r* {{:m ({one} ?v)}}))"),
                    format!("(c:1 :c/r* {{:m {value}}})"),
                ),
                (
                    "(select (?t :k/v* ?v))".into(),
                    format!("(c:1 :k/v* {{:a {value}}})"),
                ),
                (
                    "(select (?t :out/v* ?v))".into(),
                    format!("(c:1 :out/v* {value})"),
                ),
                (
                    "(select (?t :out/w* ?v))".into(),
                    format!("(c:1 :out/w* {value})"),
                ),
            ] {
                let answers = notebook.submit(&read).await?.0;
                assert_eq!(answers.len(), 1, "{one} {other} {read}: {answers:?}");
                assert!(
                    answers[0].contains(value) && answers[0].starts_with("(c:1"),
                    "{one} {other} {read}: {answers:?}, not {answer}"
                );
            }
        }
    }
    Ok(())
}

/// The message `text` is refused with beside `claims`.
fn said(claims: &str, text: &str) -> Result<(Option<Error>, String)> {
    let mut analyzer = Analyzer::new()?;
    let declared = check(&analyzer, claims);
    analyzer.applied(&declared);
    let checked = check(&analyzer, text);
    let refused = checked.refusals().next();
    refused
        .map(|refused| (refused.refusal.clone(), refused.message.clone()))
        .ok_or_else(|| anyhow!("{text} is not refused"))
}

/// A refusal of a typed read says the type as it was written: `keyword`,
/// not the entity a keyword is, and `(option (any ?v))` whole.
#[dialog_common::test]
fn it_says_the_type_as_written() -> Result<()> {
    let claims = "(concept :s/v :the xyz.s/v :as text)
        (concept :s/r :the xyz.s/r :as {:n text :v (option any)})";
    let (refused, message) = said(claims, "(select (?t :s/v* (keyword ?v)))")?;
    assert!(matches!(refused, Some(Error::Refused(_))), "{refused:?}");
    assert!(message.contains("is typed keyword, and"), "{message}");
    let read = "(select (?t :s/r* {:n ?n :v (option (any ?v))}))";
    let (refused, message) = said(claims, read)?;
    assert!(
        matches!(refused, Some(Error::Unsupported(_))),
        "{refused:?}"
    );
    assert!(message.contains("(option (any ?v)): a member"), "{message}");

    // Where no record is read the word says nothing, as `(option ?v)`
    // says there: a head takes it, and an entry of a collection is
    // refused as the bare one is.
    let claims = "(concept :s/q :the xyz.s/q :as {:n text :v any})
        (concept :o/r :the xyz.o/r :as {:n text :v (option any)})
        (concept :s/k :the xyz.s.k :as {text any})
        (concept :out/v :the xyz.out/v :as any)";
    let head = |value: &str| {
        rules(
            claims,
            &format!(
                "(rule (deduce (?t :o/r* {{:n ?n :v (option {value})}})) (?t :s/q* {{:n ?n :v ?v}}))"
            ),
        )
    };
    assert!(head("?v")?.is_ok());
    assert_eq!(head("(any ?v)")?, head("?v")?);
    let entry = |value: &str| {
        said(
            claims,
            &format!("(rule (deduce (?t :out/v* ?v)) (?t :s/k* {{?k (option {value})}}))"),
        )
    };
    assert_eq!(entry("(any ?v)")?, entry("?v")?);
    Ok(())
}

/// A claim that takes the place of one taken back is the one the same text
/// reads: the rule installed before keeps the claim it was written with,
/// and the text written again is a second rule beside it.
#[dialog_common::test]
async fn it_keeps_an_installed_rule_beside_a_later_claim() -> Result<()> {
    let rule = "(rule (deduce (?t :out/v* ?v)) (?t :s/v* (text ?v)))";
    let read = "(select (?t :out/v* ?v))";
    let mut notebook = Notebook::open().await?;
    notebook
        .submit("(concept :s/v :the xyz.s/any :as any) (concept :out/v :the xyz.out/v :as any)")
        .await?;
    notebook.submit(rule).await?;
    notebook.submit("(assert (t:1 :s/v* \"any\"))").await?;
    let later = "(concept :s/v :the xyz.s/text :as text)";
    let refused = notebook.submit(later).await.err();
    let refused = refused.as_ref().and_then(|error| error.downcast_ref());
    let Some(Error::Overlapping(_, _, taking_back)) = refused else {
        return Err(anyhow!("{refused:?}"));
    };
    notebook
        .submit(&format!(
            "{} {later} (concept :s/text :the xyz.s/text :as text)",
            taking_back.before.join(" ")
        ))
        .await?;
    notebook.submit("(assert (t:1 :s/text* \"text\"))").await?;
    assert_eq!(notebook.submit(read).await?.0, ["(t:1 :out/v* \"any\")"]);
    notebook.submit(rule).await?;
    let mut both = notebook.submit(read).await?.0;
    both.sort();
    assert_eq!(both, ["(t:1 :out/v* \"any\")", "(t:1 :out/v* \"text\")"]);
    Ok(())
}

/// Over a concept no claim is written for, `(any ?v)` says nothing: a rule
/// that reads by it is the one that writes `?v`, with one verdict, and a
/// member read so is as much there. `(keyword ?v)` is a keyword to what it
/// is written into, and the entity a keyword is to the rule: it is judged as
/// `(entity ?v)` anywhere but into a `keyword`.
#[dialog_common::test]
fn it_types_the_value_of_a_concept_no_claim_is_written_for() -> Result<()> {
    const CONCEPTS: &str = "(concept :c/any :the xyz.c/any :as any) (concept :c/t :the xyz.c/t :as text)
        (concept :out/any :the xyz.out/any :as any) (concept :out/text :the xyz.out/text :as text)
        (concept :out/done :the xyz.out/done :as #[:done]) (concept :out/key :the xyz.out.key :as {text #[:done]})
        (concept :k/v :the xyz.k/v :as any)
        (rule (deduce (?t :k/v ?v)) (?t :c/any ?v))
        (concept :k/r :the xyz.k/r :as {:m any})
        (rule (deduce (?t :k/r {:m ?v})) (?t :c/any ?v))
        (concept :k/own :the xyz.k/own :as {:m any})
        (rule (deduce (?t :k/own {:m ?v})) (?t :c/any ?v))";
    let refusal =
        |text: &str| -> Result<Option<Error>> { Ok(rules(CONCEPTS, text)?.err().flatten()) };
    for read in ["(?t :k/v VALUE)", "(?t :k/r {:m VALUE})"] {
        for write in [
            "(rule (deduce (?t :out/any* ?v)) READ)",
            "(rule (deduce (?t :out/text* ?v)) READ)",
            "(rule (deduce (?t :out/done* ?v)) READ)",
            "(rule (deduce (?t :out/key {?k ?v})) (?t :c/t ?k) READ)",
            "(rule (?t :c/t ?k) @name :app/e READ (retract (?t :out/done* ?v)))",
            "(rule (?t :c/t ?k) @name :app/e READ (assert (?t :out/key {?k ?v})))",
            "(rule (deduce (?t :k/new {:m ?v})) READ)",
            "(rule (deduce (?t :k/own {:m ?v})) (?t :k/own {:m VALUE}) READ)",
        ] {
            let text = |value: &str| write.replace("READ", read).replace("VALUE", value);
            let judged = |value: &str| rules(CONCEPTS, &text(value));
            let (any, bare) = (judged("(any ?v)")?, judged("?v")?);
            match (&any, &bare) {
                (Err(any), Err(bare)) => assert_eq!(
                    any.as_ref().map(std::mem::discriminant),
                    bare.as_ref().map(std::mem::discriminant),
                    "{}: {any:?}, {bare:?}",
                    text("(any ?v)")
                ),
                _ => assert_eq!(any, bare, "{}", text("(any ?v)")),
            }
            let (keyword, entity) = (judged("(keyword ?v)")?, judged("(entity ?v)")?);
            assert_eq!(keyword.is_ok(), entity.is_ok(), "{keyword:?} {entity:?}");
            if keyword.is_ok() {
                assert_eq!(keyword, entity, "{}", text("(keyword ?v)"));
            }
        }
        let into =
            format!("(rule (deduce (?t :out/text* ?v)) {read})").replace("VALUE", "(keyword ?v)");
        assert!(
            matches!(refusal(&into)?, Some(Error::Mistyped(_))),
            "{into}"
        );
        let listed =
            format!("(rule (?t :c/t! ?k) @name :app/e {read} (retract (?t :out/done* ?v)))")
                .replace("VALUE", "(any ?v)");
        assert!(
            matches!(refusal(&listed)?, Some(Error::Unlisted(_))),
            "{listed}"
        );
    }
    Ok(())
}

/// A value written `(keyword ?v)` is taken into a claim of `keyword`, read
/// of a concept no claim is written for or of a claim of `any`, whole or by
/// member, and answers as `?v` does.
#[dialog_common::test]
async fn it_takes_a_value_written_a_keyword_into_a_claim_of_keyword() -> Result<()> {
    const BASE: &str =
        "(concept :c/k :the xyz.c/k :as keyword) (concept :c/any :the xyz.c/k :as any)
        (concept :c/r :the xyz.c/r :as {:m any}) (concept :c/go :the xyz.c/go :as text)
        (concept :out/k :the xyz.out/k :as keyword) (concept :k/z :the xyz.k/z :as {:m keyword})
        (concept :k/p :the xyz.k/p :as any) (concept :k/r :the xyz.k/r :as {:m any})
        (rule (deduce (?x :k/p* ?v)) (?x :c/k* ?v)) (rule (deduce (?x :k/r* {:m ?v})) (?x :c/k* ?v))
        (assert (c:1 :c/k* :done)) (assert (c:1 :c/r* {:m :done})) (assert (c:1 :c/go \"go\"))";
    for read in [
        "(?x :k/p* VALUE)",
        "(?x :k/r* {:m VALUE})",
        "(?x :c/any* VALUE)",
        "(?x :c/r* {:m VALUE})",
    ] {
        for (write, select, row) in [
            (
                "(rule (deduce (?x :out/k* ?v)) READ)",
                "(select (?x :out/k* ?v))",
                "(c:1 :out/k* :done)",
            ),
            (
                "(rule (deduce (?x :k/z* {:m ?v})) READ)",
                "(select (?x :k/z* ?v))",
                "(c:1 :k/z* {:m :done})",
            ),
        ] {
            for value in ["?v", "(any ?v)", "(keyword ?v)"] {
                let text = write.replace("READ", read).replace("VALUE", value);
                let mut notebook = Notebook::open().await?;
                notebook.submit(BASE).await?;
                notebook
                    .submit(&text)
                    .await
                    .map_err(|error| anyhow!("{text}: {error:#}"))?;
                assert_eq!(notebook.submit(select).await?.0, [row], "{text}");
            }
        }
        for form in ["assert", "retract"] {
            let text =
                format!("(rule (?x :c/go! ?g) @name :app/e {read} ({form} (?x :out/k* ?v)))")
                    .replace("VALUE", "(keyword ?v)");
            assert!(
                rules(BASE, &text)?.is_ok(),
                "{text}: {:?}",
                rules(BASE, &text)?
            );
        }
    }
    Ok(())
}

/// What a refusal of a value that several claims of one name hold tells its
/// author to do is accepted (#1187). A value with a variable in it can be
/// typed as the one meant is. One without a variable cannot, since each
/// claim holds the constant however it is typed: its author is told to
/// claim the attribute meant under a name of its own, and is not told to
/// type anything. Such claims are refused beside each other, and stand where
/// two documents read apart each made one.
#[dialog_common::test]
async fn it_advises_what_tells_claims_of_one_name_apart() -> Result<()> {
    for (mine, other, read, typed, written, typed_too) in [
        (
            "natural",
            "integer",
            "?x",
            "(natural ?x)",
            "1",
            "(natural 1)",
        ),
        ("natural", "any", "?x", "(natural ?x)", "1", "(natural 1)"),
        (
            "{:x natural}",
            "{:x any}",
            "{:x ?x}",
            "{:x (natural ?x)}",
            "{:x 1}",
            "{:x (natural 1)}",
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        let mut analyzer = Analyzer::new()?;
        let claims = [
            format!("(concept :k/a :the xyz.k/a :as {mine})"),
            format!("(concept :k/a :the abc.k/a :as {other})"),
        ];
        notebook.submit(&claims[0]).await?;
        for declared in claims.map(|claim| check(&analyzer, &claim)) {
            analyzer.applied(&declared);
        }
        let refused = |text: String| match check(&analyzer, &text)
            .refusals()
            .next()
            .and_then(|refused| refused.refusal.clone())
        {
            Some(Error::Several(_, claims, advice)) => Ok((claims, advice)),
            said => Err(anyhow::anyhow!("{text}: {said:?}")),
        };
        for value in [written, typed_too] {
            let (claims, advice) = refused(format!("(assert (c:1 :k/a {value}))"))?;
            assert_eq!(
                advice, "declare the attribute meant under a name of its own, and use that name",
                "{value}"
            );
            assert_eq!(
                claims,
                [
                    format!("(concept :k/a :the abc.k/a :as {other})"),
                    format!("(concept :k/a :the xyz.k/a :as {mine})"),
                ],
                "each with the attribute it is claimed for"
            );
        }
        let (_, advice) = refused(format!("(select (?t :k/a {read}))"))?;
        assert!(
            advice.starts_with("type a variable of its value")
                && advice.contains("name of its own"),
            "{advice}"
        );

        notebook
            .submit(&format!("(concept :mine/a :the xyz.k/a :as {mine})"))
            .await?;
        notebook
            .submit(&format!("(assert (c:1 :mine/a {written}))"))
            .await?;
        let own = notebook
            .submit(&format!("(select (?t :mine/a {read}))"))
            .await?
            .0;
        assert_eq!(own, [format!("(c:1 :mine/a {written})")]);
        let typed = format!("(select (?t :k/a {typed}))");
        assert_eq!(check(&analyzer, &typed).refusals().next(), None, "{typed}");
        let read = notebook.submit(&typed).await?.0;
        assert_eq!(read, [format!("(c:1 :k/a {written})")]);
    }
    Ok(())
}
