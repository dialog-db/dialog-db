//! What is written into a claim that lists its cases is checked by the
//! cases, not by how a listing is written (#1253): a listing within the
//! claim's is taken, whatever order either lists its cases in, and one
//! that lists a case the claim does not is refused.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

/// Every order of `cases`, each written as a listing.
fn listings(cases: &[&str]) -> Vec<String> {
    orders(cases)
        .iter()
        .map(|order| format!("[{}]", order.join(" ")))
        .collect()
}

/// The claims every program here is checked beside: a value and a record's
/// member that list `from`, and what is written into, which lists `into`.
fn claims(from: &str, into: &str) -> String {
    format!(
        "(concept :app/button :the xyz.app/button :as {{:html any}})
         (concept :c/label :the xyz.c/label :as text)
         (concept :c/v :the xyz.c/v :as {from})
         (concept :c/r :the xyz.c/r :as {{:m {from}}})
         (concept :out/v :the xyz.out/v :as {into})
         (concept :out/r :the xyz.out/r :as {{:m {into}}})
         (concept :send/v :the xyz.send/v :as {{:x {into}}})"
    )
}

/// Each way to write a value into the claim, by name.
const WRITES: [(&str, &str); 7] = [
    ("rule", "(rule (deduce (?t :out/v* ?v)) (?t :c/v ?v))"),
    (
        "tied",
        "(rule (deduce (?t :out/v* ?v)) (?t :c/v ?w) (?v = ?w))",
    ),
    (
        "member",
        "(rule (deduce (?t :out/v* ?v)) (?t :c/r {:m ?v}))",
    ),
    ("into", "(rule (deduce (?t :out/r* {:m ?v})) (?t :c/v ?v))"),
    (
        "effect",
        "(rule (?t :c/v ?v) @name :app/e (assert (?t :out/v* ?v)))",
    ),
    (
        "retract",
        "(rule (?t :c/v ?v) @name :app/e (retract (?t :out/v* ?v)))",
    ),
    (
        "send",
        "(view/html (?c :app/button [:button {:onclick (:send/v! {:x ?v})} ?l])
           (?c :c/label ?l) (?c :c/v ?v))",
    ),
];

/// What `write` is refused with beside `claims`; `None` where it is taken.
fn refusal(claims: &str, write: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let declared = check(&analyzer, claims);
    if let Some(refused) = declared.refusals().next() {
        return Err(anyhow!("{claims}: {}", refused.message));
    }
    analyzer.applied(&declared);
    let checked = check(&analyzer, write);
    checked
        .refusals()
        .next()
        .map(|refused| {
            refused
                .refusal
                .clone()
                .ok_or_else(|| anyhow!("{write}: {}", refused.message))
        })
        .transpose()
}

/// A listing of the claim's cases, or of some of them, is taken in every
/// order of both.
#[dialog_common::test]
fn it_takes_a_listing_within_the_claims_in_any_order() -> Result<()> {
    let into = listings(&[":done", ":huge", ":todo"]);
    for cases in [
        &[":done"][..],
        &[":todo", ":done"],
        &[":todo", ":huge", ":done"],
    ] {
        for from in listings(cases) {
            for into in &into {
                for (name, write) in WRITES {
                    let refused = refusal(&claims(&from, into), write)?;
                    assert!(refused.is_none(), "{name} {from} {into}: {refused:?}");
                }
            }
        }
    }
    Ok(())
}

/// A listing with a case the concept does not list is refused in every
/// order of both: `Error::Unlisted`
/// where a definition asserts it, and `Error::Mistyped` where a page sends
/// it or an effect retracts it.
#[dialog_common::test]
fn it_refuses_a_case_the_claim_does_not_list_in_any_order() -> Result<()> {
    for cases in [&[":done", ":other"][..], &[":other"], &[":a", ":b"]] {
        for from in listings(cases) {
            for into in listings(&[":done", ":todo"]) {
                let claims = claims(&from, &into);
                for (name, write) in WRITES {
                    let refused = refusal(&claims, write)?;
                    let unlisted = matches!(name, "rule" | "tied" | "member" | "into" | "effect");
                    assert!(
                        match &refused {
                            Some(Error::Unlisted(refused)) =>
                                unlisted && refused.bound == from && refused.listing == into,
                            Some(Error::Mistyped(refused)) => {
                                !unlisted && refused.bound == from && refused.declared == into
                            }
                            _ => false,
                        },
                        "{name} {from} {into}: {refused:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A rule reads what it reads and is one rule however the listing it
/// reads is written, read through a concept's member as well.
#[dialog_common::test]
fn it_makes_one_rule_however_a_listing_is_written() -> Result<()> {
    let concept = |from: &str| {
        format!(
            "(concept :k/r :the xyz.k/r :as {{:a {from}}}) (rule (deduce (?x :k/r* {{:a ?v}})) (?x :c/v ?v))"
        )
    };
    for write in [
        "(rule (deduce (?t :out/v* ?v)) (?t :c/v ?v))",
        "(rule (deduce (?t :out/v* ?v)) (?t :k/r* {:a ?v}))",
    ] {
        let mut names = Vec::new();
        for from in listings(&[":done", ":todo"]) {
            for into in listings(&[":done", ":todo"]) {
                let mut analyzer = Analyzer::new()?;
                analyzer.applied(&check(&analyzer, &claims(&from, &into)));
                analyzer.applied(&check(&analyzer, &concept(&from)));
                let checked = check(&analyzer, write);
                assert_eq!(checked.refusals().count(), 0, "{write} {from} {into}");
                let rules: Vec<String> = checked
                    .steps()
                    .iter()
                    .filter_map(|step| match step {
                        Step::Deduce(rule) => Some(rule.this().to_string()),
                        _ => None,
                    })
                    .collect();
                assert!(!rules.is_empty(), "{write}");
                names.push(rules);
            }
        }
        names.dedup();
        assert_eq!(names.len(), 1, "{write}: {names:?}");
    }
    Ok(())
}

/// What is taken concludes: directly, and through a concept and a concept's
/// member whose claims list the cases, in every order of both listings.
#[dialog_common::test]
async fn it_concludes_a_case_of_a_listing_within_the_claims() -> Result<()> {
    for from in [&[":done"][..], &[":todo", ":done"]]
        .iter()
        .flat_map(|cases| listings(cases))
    {
        for into in listings(&[":done", ":todo"]) {
            for forms in [
                "(rule (deduce (?t :out/v* ?v)) (?t :c/v ?v))",
                "(rule (deduce (?x :k/w* ?v)) (?x :c/v ?v)) (rule (deduce (?t :out/v* ?v)) (?t :k/w* ?v))",
                "(rule (deduce (?x :k/r* {:a ?v})) (?x :c/v ?v))
                 (rule (deduce (?t :out/v* ?v)) (?t :k/r* {:a ?v}))",
            ] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(&claims(&from, &into)).await?;
                notebook
                    .submit(&format!(
                        "(concept :k/w :the xyz.k/w :as {from}) (concept :k/r :the xyz.k/r :as {{:a {from}}})
                         (assert (c:1 :c/v :done))"
                    ))
                    .await?;
                notebook.submit(forms).await?;
                assert_eq!(
                    notebook.submit("(select (?t :out/v* ?v))").await?.0,
                    ["(c:1 :out/v* :done)"],
                    "{from} {into} {forms}"
                );
            }
        }
    }
    Ok(())
}

/// Whether `bounds`, what each order of one program's premises is refused
/// with, is one text, which lists `:done` and `:todo`.
fn one_bound(bounds: &[String]) -> bool {
    bounds.windows(2).all(|pair| pair[0] == pair[1])
        && bounds
            .iter()
            .all(|bound| listings(&[":done", ":todo"]).contains(bound))
}

/// The claims a concept of several reads is checked beside, `listing` one
/// with the cases `:done` and `:todo` in the order it writes them.
fn read_claims(listing: &str) -> String {
    format!(
        "(concept :c/v :the xyz.c/v :as {listing})
         (concept :c/again :the xyz.c/again :as [:todo :done])
         (concept :c/done :the xyz.c/done :as [:done])
         (concept :c/over :the xyz.c/over :as [:other :done :todo])
         (concept :c/side :the xyz.c/side :as [:done :other])
         (concept :c/k :the xyz.c/k :as keyword)
         (concept :c/e :the xyz.c/e :as entity)
         (concept :c/huge :the xyz.c/huge :as [:huge])
         (concept :out/v :the xyz.out/v :as [:todo :done])
         (concept :out/done :the xyz.out/done :as [:done])
         (concept :out/huge :the xyz.out/huge :as [:huge])"
    )
}

/// A concept's member that several premises read is of the cases every one
/// of them lists, whatever order the premises and the cases are in: it
/// derives into a claim that lists every one of those cases and into no
/// other, and a rule may write it into a listing of those cases and no
/// narrower one.
#[dialog_common::test]
fn it_types_a_member_by_the_cases_every_read_of_it_lists() -> Result<()> {
    let into = |claim: &str| format!("(rule (deduce (?t :out/{claim}* ?v)) (?t :k/r* {{:a ?v}}))");
    for listing in listings(&[":done", ":todo"]) {
        let claims = read_claims(&listing);
        for (reads, narrow) in [
            (vec!["(?x :c/v* ?v)", "(?x :c/done* ?v)"], true),
            (vec!["(?x :c/v* ?v)", "(?x :c/again* ?v)"], false),
            (vec!["(?x :c/v* ?v)", "(?x :c/over* ?v)"], false),
            (vec!["(?x :c/v* ?v)", "(?x :c/side* ?v)"], true),
            (vec!["(?x :c/v* ?v)", "(?x :c/k* ?v)"], false),
            (vec!["(?x :c/v* ?v)", "(?x :c/e* ?v)"], false),
            (
                vec!["(?x :c/v* ?v)", "(?x :c/over* ?v)", "(?x :c/side* ?v)"],
                true,
            ),
        ] {
            let mut bounds = Vec::new();
            for order in orders(&reads) {
                let rule = format!("(rule (deduce (?x :k/r* {{:a ?v}})) {})", order.join(" "));
                let beside =
                    |cases: &str| format!("(concept :k/r :the xyz.k/r :as {{:a {cases}}}) {rule}");
                let (cases, others) = match narrow {
                    true => ("[:done]", "[:done :todo]"),
                    false => ("[:done :todo]", "[:done]"),
                };
                let refused = refusal(&claims, &beside(others))?;
                assert!(
                    match &refused {
                        None => narrow,
                        Some(Error::Unlisted(unlisted)) => {
                            !narrow && unlisted.listing == others && unlisted.claim.is_none()
                        }
                        _ => false,
                    },
                    "{listing} {rule} {others}: {refused:?}"
                );
                let concept = beside(cases);
                let refused = refusal(&claims, &format!("{concept} {}", into("v")))?;
                assert!(refused.is_none(), "{listing} {concept}: {refused:?}");
                let refused = refusal(&claims, &format!("{concept} {}", into("done")))?;
                match &refused {
                    None => assert!(narrow, "{listing} {concept}"),
                    Some(Error::Unlisted(refused)) if !narrow => {
                        bounds.push(refused.bound.clone());
                    }
                    refused => panic!("{listing} {concept}: {refused:?}"),
                }
            }
            assert!(one_bound(&bounds), "{listing} {reads:?}: {bounds:?}");
        }
    }
    Ok(())
}

/// A member whose reads list no case in common can hold no value, so the
/// concept is refused saying so, the same in every order of its premises.
#[dialog_common::test]
fn it_refuses_a_member_whose_reads_list_no_common_case() -> Result<()> {
    for listing in listings(&[":done", ":todo"]) {
        let claims = read_claims(&listing);
        for order in orders(&["(?x :c/v* ?v)", "(?x :c/huge* ?v)"]) {
            let concept = format!("(rule (deduce (?x :k/r* {{:a ?v}})) {})", order.join(" "));
            let refused = refusal(&claims, &concept)?;
            assert!(
                matches!(
                    &refused,
                    Some(Error::Disjoint(_, member, read))
                        if member == ":a" && *read == ["[:done :todo]", "[:huge]"]
                ),
                "{concept}: {refused:?}"
            );
        }
    }
    Ok(())
}

/// A variable read through two concepts whose listings share no case can hold
/// no value either: the rule is refused at the read, naming the variable and
/// both listings, in every order of its premises. Where one of the two may be
/// missing, or a case is in both, there is something to match.
#[dialog_common::test]
fn it_refuses_a_variable_two_concepts_list_no_common_case_for() -> Result<()> {
    for listing in listings(&[":done", ":todo"]) {
        let claims = format!(
            "{} (concept :out/any :the xyz.out/any :as any)",
            read_claims(&listing)
        );
        for order in orders(&["(?x :c/v* ?v)", "(?x :c/huge* ?v)"]) {
            let rule = format!("(rule (deduce (?x :out/any* ?v)) {})", order.join(" "));
            let refused = refusal(&claims, &rule)?;
            assert!(
                matches!(
                    &refused,
                    Some(Error::Disjoint(read, name, listings))
                        if read == "(?x :c/huge* ?v)"
                            && name == "?v"
                            && *listings == ["[:done :todo]", "[:huge]"]
                ),
                "{rule}: {refused:?}"
            );
        }
        for order in orders(&["(?x :c/v* ?v)", "(?x :c/again* ?v)"]) {
            let rule = format!("(rule (deduce (?x :out/any* ?v)) {})", order.join(" "));
            let refused = refusal(&claims, &rule)?;
            assert!(refused.is_none(), "{rule}: {refused:?}");
        }
    }
    Ok(())
}

/// Two definitions whose members list the same cases in other orders derive
/// into one claim of them, in either order and in one document or two.
#[dialog_common::test]
fn it_takes_two_definitions_of_the_same_cases_in_any_order() -> Result<()> {
    let definitions = [
        "(rule (deduce (?x :k/r* {:a ?v})) (?x :c/v* ?v))",
        "(rule (deduce (?x :k/r* {:a ?v})) (?x :c/again* ?v))",
        "(rule (deduce (?x :k/r* {:a ?v})) (?x :c/again* ?v) (?x :c/over* ?v))",
    ];
    let write = "(rule (deduce (?t :out/v* ?v)) (?t :k/r* {:a ?v}))";
    for listing in listings(&[":done", ":todo"]) {
        let claims = format!(
            "{} (concept :k/r :the xyz.k/r :as {{:a [:done :todo]}})",
            read_claims(&listing)
        );
        for order in orders(&definitions) {
            let refused = refusal(&claims, &format!("{} {write}", order.join(" ")))?;
            assert!(refused.is_none(), "{listing} {order:?}: {refused:?}");
            let mut analyzer = Analyzer::new()?;
            for document in [claims.as_str()]
                .into_iter()
                .chain(order.iter().map(String::as_str))
                .chain([write])
            {
                let checked = check(&analyzer, document);
                analyzer.applied(&checked);
                let refused = checked.refusals().next().map(|refused| &refused.message);
                assert!(
                    refused.is_none(),
                    "{listing} {order:?} {document}: {refused:?}"
                );
            }
        }
    }
    Ok(())
}

/// A concept that reads a listing derives into a claim declared for it that
/// lists the same cases in another order.
#[dialog_common::test]
fn it_derives_into_a_declared_claim_of_the_same_cases() -> Result<()> {
    let concept = "(rule (deduce (?x :k/r* {:a ?v})) (?x :c/v* ?v))";
    for listing in listings(&[":done", ":todo"]) {
        for declared in listings(&[":done", ":todo"]) {
            let claims = format!(
                "{} (concept :k/r :the xyz.k/r :as {{:a {declared}}})",
                read_claims(&listing)
            );
            let refused = refusal(&claims, concept)?;
            assert!(refused.is_none(), "{listing} {declared}: {refused:?}");
        }
    }
    Ok(())
}

/// A concept whose member two premises read answers the value both hold,
/// and a rule stores it, in either order of the premises.
#[dialog_common::test]
async fn it_answers_a_member_of_the_cases_every_read_lists() -> Result<()> {
    for listing in listings(&[":done", ":todo"]) {
        for order in orders(&["(?x :c/v* ?v)", "(?x :c/done* ?v)"]) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&read_claims(&listing)).await?;
            notebook
                .submit("(concept :k/r :the xyz.k/r :as {:a [:done]})")
                .await?;
            notebook
                .submit(&format!(
                    "(rule (deduce (?x :k/r* {{:a ?v}})) {})
                     (rule (deduce (?t :out/done* ?v)) (?t :k/r* {{:a ?v}}))",
                    order.join(" ")
                ))
                .await?;
            notebook
                .submit(
                    "(assert (c:1 :c/v* :todo)) (assert (c:1 :c/v* :done))
                     (assert (c:1 :c/done* :done))",
                )
                .await?;
            for (read, expected) in [
                ("(select (?t :k/r* {:a ?v}))", "(c:1 :k/r* {:a :done})"),
                ("(select (?t :out/done* ?v))", "(c:1 :out/done* :done)"),
            ] {
                assert_eq!(
                    notebook.submit(read).await?.0,
                    [expected],
                    "{listing} {order:?}"
                );
            }
        }
    }
    Ok(())
}

/// A rule that writes a value several premises read is checked by the cases
/// they have in common, directly as through a concept, and is refused in
/// the same words in every order of the premises.
#[dialog_common::test]
fn it_checks_a_write_by_the_cases_every_read_lists() -> Result<()> {
    for listing in listings(&[":done", ":todo"]) {
        let claims = read_claims(&listing);
        for (reads, narrow) in [
            (["(?t :c/v* ?v)", "(?t :c/done* ?v)"], true),
            (["(?t :c/v* ?v)", "(?t :c/side* ?v)"], true),
            (["(?t :c/v* ?v)", "(?t :c/again* ?v)"], false),
            (["(?t :c/v* ?v)", "(?t :c/over* ?v)"], false),
        ] {
            let mut bounds = Vec::new();
            for order in orders(&reads) {
                let write = format!("(rule (deduce (?t :out/done* ?v)) {})", order.join(" "));
                let refused = refusal(&claims, &write)?;
                match &refused {
                    None => assert!(narrow, "{listing} {write}"),
                    Some(Error::Unlisted(refused)) if !narrow => {
                        bounds.push(refused.bound.clone());
                    }
                    refused => panic!("{listing} {write}: {refused:?}"),
                }
            }
            assert!(one_bound(&bounds), "{listing} {reads:?}: {bounds:?}");
        }
    }
    Ok(())
}

/// Two claims of one attribute are two of what it may store, not two reads
/// of one value: a case only one of them lists is refused still.
#[dialog_common::test]
fn it_does_not_take_two_claims_of_one_attribute_for_two_reads() -> Result<()> {
    let claims = "(concept :c/v :the xyz.c/v :as [:done :todo])
         (concept :c/w :the xyz.c/v :as [:done :huge])
         (concept :out/done :the xyz.out/done :as [:done])";
    for name in ["v", "w"] {
        let write = format!("(rule (deduce (?t :out/done* ?v)) (?t :c/{name}* ?v))");
        let refused = refusal(claims, &write)?;
        assert!(
            matches!(&refused, Some(Error::Unlisted(_))),
            "{write}: {refused:?}"
        );
    }
    Ok(())
}

/// A concept that derives into a claim a document declares has one verdict
/// in either order of the premises that read its member, whatever types
/// they read it as and whatever the claim types it.
#[dialog_common::test]
fn it_judges_a_concept_of_a_declared_claim_alike_in_any_order() -> Result<()> {
    let names = ["v", "again", "done", "over", "side", "huge", "k", "e"];
    let listed = listings(&[":done", ":todo"]);
    for declared in ["any", "[:done]", "[:huge]", "keyword", "entity"]
        .into_iter()
        .chain(listed.iter().map(String::as_str))
    {
        let claims = format!(
            "{} (concept :k/r :the xyz.k/r :as {{:a {declared}}})",
            read_claims("[:done :todo]")
        );
        for (at, one) in names.iter().enumerate() {
            for other in &names[at + 1..] {
                let [first, second] = [(one, other), (other, one)].map(|(one, other)| {
                    refusal(
                        &claims,
                        &format!(
                            "(rule (deduce (?x :k/r* {{:a ?v}})) (?x :c/{one}* ?v) (?x :c/{other}* ?v))"
                        ),
                    )
                });
                let (first, second) = (first?, second?);
                assert_eq!(
                    first.as_ref().map(std::mem::discriminant),
                    second.as_ref().map(std::mem::discriminant),
                    "{declared} {one} {other}: {first:?} {second:?}"
                );
            }
        }
    }
    Ok(())
}

/// A member one of whose reads may be missing and another requires is there
/// (#1077), so a concept of both is taken in either order, inferring its
/// claim or deriving into a declared one, and is one record.
#[dialog_common::test]
fn it_requires_a_member_a_read_requires_in_any_order() -> Result<()> {
    let write = "(concept :k/r :the xyz.k/r :as {:a [:done]})
                 (rule (deduce (?x :k/r* {:a ?v})) (?x :c/done* ?v))";
    for declared in ["", "(concept :k/r :the xyz.k/r :as {:a [:done]})"] {
        let claims = format!("{} {declared}", read_claims("[:done :todo]"));
        for reads in [
            ["(?x :c/v* (option ?v))", "(?x :c/done* ?v)"],
            ["(?x :c/v* ?v)", "(?x :c/done* (option ?v))"],
            ["(?x :c/k* (option ?v))", "(?x :c/done* ?v)"],
        ] {
            for order in orders(&reads) {
                let concept = format!("(rule (deduce (?x :k/r* {{:a ?v}})) {})", order.join(" "));
                let refused = refusal(&claims, &format!("{concept} {write}"))?;
                assert!(refused.is_none(), "{declared} {concept}: {refused:?}");
            }
        }
    }
    Ok(())
}

/// A case is a keyword and a keyword is an entity, so what is read as the
/// narrower is taken by a claim of the wider, each way it is written; what
/// is read as the wider is refused by the narrower, and none of them is
/// text.
#[dialog_common::test]
fn it_takes_a_case_as_a_keyword_and_a_keyword_as_an_entity() -> Result<()> {
    for (from, into, taken) in [
        ("[:done :todo]", "keyword", true),
        ("[:done :todo]", "entity", true),
        ("keyword", "entity", true),
        ("entity", "keyword", false),
        ("keyword", "[:done :todo]", false),
        ("entity", "[:done :todo]", false),
        ("[:done :todo]", "text", false),
        ("keyword", "text", false),
        ("text", "keyword", false),
    ] {
        for (name, write) in WRITES {
            let refused = refusal(&claims(from, into), write)?;
            let unlisted = into.starts_with('[');
            assert!(
                match &refused {
                    None => taken,
                    Some(Error::Mistyped(refused)) =>
                        !taken && refused.bound == from && refused.declared == into,
                    Some(Error::Unlisted(refused)) =>
                        !taken && unlisted && refused.bound == from && refused.listing == into,
                    _ => false,
                },
                "{name} {from} {into}: {refused:?}"
            );
        }
    }
    Ok(())
}

/// A rule that writes a value read as a listing and as a `keyword` or an
/// `entity` into a claim of either concludes, directly and through a
/// concept, in every order of the premises.
#[dialog_common::test]
async fn it_concludes_a_case_read_beside_a_keyword_or_an_entity() -> Result<()> {
    for wide in ["keyword", "entity"] {
        for into in ["keyword", "entity"] {
            for order in orders(&["(?x :c/a ?v)", "(?x :c/b ?v)"]) {
                let reads = order.join(" ");
                for forms in [
                    format!("(rule (deduce (?x :o/v* ?v)) {reads})"),
                    format!(
                        "(rule (deduce (?x :app.k/w ?v)) {reads}) (rule (deduce (?x :o/v* ?v)) (?x :app.k/w ?v))"
                    ),
                    format!(
                        "(rule (deduce (?x :app.k/r {{:m ?v}})) {reads})
                         (rule (deduce (?x :o/v* ?v)) (?x :app.k/r {{:m ?v}}))"
                    ),
                ] {
                    let mut notebook = Notebook::open().await?;
                    notebook
                        .submit(&format!(
                            "(concept :c/a :the xyz.c/a :as [:done :todo]) (concept :c/b :the xyz.c/b :as {wide})
                             (concept :o/v :the xyz.o/v :as {into})"
                        ))
                        .await?;
                    notebook
                        .submit("(assert (x:1 :c/a :done)) (assert (x:1 :c/b :done))")
                        .await?;
                    notebook.submit(&forms).await?;
                    assert_eq!(
                        notebook.submit("(select (?x :o/v* ?v))").await?.0,
                        ["(x:1 :o/v* :done)"],
                        "{wide} {into} {forms}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A rule that reads a member of a concept, itself read as records none of
/// which holds the rest, is taken and is one rule: whichever record is read
/// first, and as where the concept reads one of them alone (#1295).
#[dialog_common::test]
fn it_reads_a_member_read_as_several_records_alike_in_any_order() -> Result<()> {
    let claims = "(concept :c/both :the xyz.c/both :as {:m text :n text})
         (concept :c/any :the xyz.c/any :as {:m any})
         (concept :c/maybe :the xyz.c/maybe :as {:m (option text)})
         (concept :o/v :the xyz.o/v :as any)";
    let names = ["both", "any", "maybe"];
    for record in ["{:m ?w}", "{:m ?w :n _}"] {
        let rule = |reads: &str| -> Result<Option<String>> {
            let document = format!(
                "{claims} (rule (deduce (?x :app.k/r {{:a ?v}})) {reads})
                 (rule (deduce (?x :o/v* ?w)) (?x :app.k/r {{:a {record}}}))"
            );
            let checked = check(&Analyzer::new()?, &document);
            assert_eq!(checked.refusals().count(), 0, "{document}");
            Ok(checked
                .steps()
                .iter()
                .filter_map(|step| match step {
                    Step::Deduce(rule) => Some(rule.this().to_string()),
                    _ => None,
                })
                .next_back())
        };
        let alone = rule("(?x :c/both ?v)")?;
        assert!(alone.is_some(), "{record}");
        for first in names {
            assert_eq!(rule(&format!("(?x :c/{first} ?v)"))?, alone, "{first}");
            for second in names.iter().filter(|name| **name != first) {
                let reads = format!("(?x :c/{first} ?v) (?x :c/{second} ?v)");
                assert_eq!(rule(&reads)?, alone, "{reads} {record}");
            }
        }
    }
    Ok(())
}

/// A write refused for a case the concept does not list names what the value
/// is read as in the same words in every order of the premises. Where two
/// listings have no case in common there is no value to write, and a wider
/// listing would not help: the reads are what is refused.
#[dialog_common::test]
fn it_names_what_an_unlisted_value_is_read_as_in_any_order() -> Result<()> {
    let claims = read_claims("[:done :todo]");
    for (reads, bound) in [
        (["(?t :c/k* ?v)", "(?t :c/e* ?v)"], "entity and keyword"),
        (
            ["(?t :c/v* ?v)", "(?t :c/k* ?v)"],
            "[:done :todo] and keyword",
        ),
    ] {
        for order in orders(&reads) {
            let write = format!("(rule (deduce (?t :out/done* ?v)) {})", order.join(" "));
            let refused = refusal(&claims, &write)?;
            assert!(
                matches!(&refused, Some(Error::Unlisted(refused)) if refused.bound == bound),
                "{write}: {refused:?}"
            );
        }
    }
    for order in orders(&["(?t :c/v* ?v)", "(?t :c/huge* ?v)"]) {
        let write = format!("(rule (deduce (?t :out/done* ?v)) {})", order.join(" "));
        let refused = refusal(&claims, &write)?;
        assert!(
            matches!(
                &refused,
                Some(Error::Disjoint(_, name, read))
                    if name == "?v" && *read == ["[:done :todo]", "[:huge]"]
            ),
            "{write}: {refused:?}"
        );
    }
    Ok(())
}

/// A concept of a plain value read as a `keyword` and as a listing or an
/// `entity` is of the narrower type, so where its claim says so a write of it
/// is refused as the same write without the concept is, in every order of the
/// premises. Where no claim is written for it, a write into a listing is
/// refused still, and one into a `text` is taken, which concludes nothing.
#[dialog_common::test]
fn it_checks_a_write_through_a_plain_concept_as_a_direct_one() -> Result<()> {
    for (one, other, into, bound) in [
        ("[:done :todo]", "keyword", "text", "[:done :todo]"),
        ("[:done :todo]", "entity", "text", "[:done :todo]"),
        ("keyword", "entity", "text", "keyword"),
        ("[:done :todo]", "keyword", "[:done]", "[:done :todo]"),
        ("keyword", "entity", "[:done]", "keyword"),
    ] {
        let claims = format!(
            "(concept :c/a :the xyz.c/a :as {one}) (concept :c/b :the xyz.c/b :as {other})
             (concept :o/v :the xyz.o/v :as {into})"
        );
        for order in orders(&["(?x :c/a ?v)", "(?x :c/b ?v)"]) {
            let concept = format!("(rule (deduce (?x :app.k/w ?v)) {})", order.join(" "));
            let retract = "(rule (?x :app.k/w ?v) @name :app/e (retract (?x :o/v* ?v)))";
            let refused = refusal(&claims, &format!("{concept} {retract}"))?;
            assert!(
                match &refused {
                    None => into == "text",
                    Some(Error::Unlisted(refused)) => refused.listing == into,
                    _ => false,
                },
                "{concept} {into}: {refused:?}"
            );
            let [concept, retract] =
                [&*concept, retract].map(|text| text.replace(":app.k/", ":k/"));
            let concept = format!("(concept :k/w :the xyz.k/w :as {bound}) {concept}");
            let refused = refusal(&claims, &format!("{concept} {retract}"))?;
            assert!(
                matches!(&refused, Some(Error::Mistyped(refused))
                    if refused.bound == bound && refused.declared == into),
                "{concept} {into}: {refused:?}"
            );
            if into == "text" {
                for write in [
                    format!("{concept} (rule (deduce (?x :o/v* ?v)) (?x :k/w ?v))"),
                    format!("(rule (deduce (?x :o/v* ?v)) {})", order.join(" ")),
                ] {
                    let refused = refusal(&claims, &write)?;
                    assert!(
                        matches!(&refused, Some(Error::Mistyped(_))),
                        "{write}: {refused:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// The refusal of a write says what is true of it: where some values read
/// are of the claim's type, what the others are, the cases the claim does
/// not list by name; and that the rule would conclude nothing only where
/// no value read is of it.
#[dialog_common::test]
fn it_says_why_a_retraction_is_refused() -> Result<()> {
    let nothing = "the rule would conclude nothing";
    for (from, into, said) in [
        (
            "[:done :todo]",
            "[:done]",
            "the concept does not list `:todo`",
        ),
        (
            "[:todo :done :huge]",
            "[:done]",
            "the concept does not list `:todo`, `:huge`",
        ),
        (
            "[:todo :todo :done]",
            "[:done]",
            "the concept does not list `:todo`, which",
        ),
        ("keyword", "[:done]", "need not be a case the concept lists"),
        ("entity", "keyword", "need not be a keyword"),
        ("[:huge]", "[:done]", nothing),
        ("[:done]", "text", nothing),
    ] {
        let refused = refusal(
            &claims(from, into),
            "(rule (?t :c/v ?v) @name :app/e (retract (?t :out/v* ?v)))",
        )?;
        let Some(refused @ Error::Mistyped(_)) = refused else {
            panic!("{from} {into}: {refused:?}");
        };
        let message = refused.to_string();
        assert!(message.contains(said), "{from} {into}: {message}");
        assert_eq!(message.contains(nothing), said == nothing, "{message}");
        assert_eq!(
            message.contains(&match into.starts_with('[') {
                true => format!("read ?v as the cases where it is read, `({into} ?v)`"),
                false => format!("read ?v through a concept of `{into}` over"),
            }),
            said != nothing,
            "{message}"
        );
    }
    Ok(())
}

/// A retraction from a claim that does not list every case of the value is
/// refused, through a concept too, whether a claim is written for it or
/// not. Read by a claim of the listing over the attribute the value is
/// read from as well, in the effect or in its concept, it retracts the case
/// the claim lists when the value is asserted, and leaves the claim alone for
/// another case. One told to fire on that value alone keeps what is asserted
/// into the claim later; one that fires on all it reads retracts it too.
#[dialog_common::test]
async fn it_retracts_a_case_read_through_a_narrower_claim() -> Result<()> {
    let claims =
        "(concept :c/a :the xyz.c/a :as [:done :todo]) (concept :c/b :the xyz.c/b :as keyword)
         (concept :c/done :the xyz.c/a :as [:done]) (concept :o/v :the xyz.o/v :as [:done])";
    let claim = "(assert (x:1 :o/v* :done))";
    let kept = &["(x:1 :o/v* :done)"][..];
    let program = |concept: Option<&str>, premise: &str| {
        let effect = |on: &str| {
            format!(
                "(induce {{:on {on} :when #{{(?x {on} ?v) {premise} (?x :o/v* _)}}
                          :retract #{{(?x :o/v* ?v)}}}} @name :app/e)"
            )
        };
        match concept {
            None => effect(":c/a"),
            Some(read) => format!(
                "(rule (deduce (?x :k/w* ?v)) (?x :c/a ?v) (?x :c/b ?v) {read})
                 {}",
                effect(":k/w*")
            ),
        }
    };
    for concept in [None, Some("")] {
        for written in ["", "(concept :k/w :the xyz.k/w :as [:done :todo])"] {
            let program = program(concept, "");
            // Without a claim the concept is named in full.
            let program = match written.is_empty() {
                true => program.replace(":k/w*", ":app.k/w"),
                false => program,
            };
            let refused = refusal(claims, &format!("{written} {program}"))?;
            // Of a concept no claim is written for, no type is known.
            let unsaid = concept.is_some() && written.is_empty();
            let Some(refused) = refused.filter(|refused| match refused {
                Error::Unlisted(unlisted) => unsaid && unlisted.bound == "any",
                Error::Mistyped(_) => !unsaid,
                _ => false,
            }) else {
                panic!("{concept:?} {written}: not refused so");
            };
            let message = refused.to_string();
            assert!(
                message.contains("read ?v as the cases where it is read, `([:done] ?v)`"),
                "{message}"
            );
            assert!(!message.contains("premise `"), "{message}");
        }
    }
    let narrower = "(?x :c/done ?v)";
    for effect in [
        program(None, narrower),
        // As the refusal says to read it.
        "(rule (?x :c/a ([:done] ?v)) (?x :o/v* _) @name :app/e (retract (?x :o/v* ?v)))"
            .to_string(),
        program(Some(""), narrower).replace(":k/w*", ":app.k/w"),
        // The claim is the one a refusal without it says to write.
        format!(
            "(concept :k/w :the app.k/w :as [:done]) {}",
            program(Some(narrower), "").replace(":k/w*", ":k/w")
        ),
    ] {
        let told = effect.contains(":on ");
        for (case, claim_first, left) in [
            (":done", true, &[][..]),
            (":done", false, if told { kept } else { &[] }),
            (":todo", true, kept),
            (":todo", false, kept),
        ] {
            let source = format!("(assert (x:1 :c/a {case})) (assert (x:1 :c/b {case}))");
            let [first, second] = match claim_first {
                true => [claim, &source],
                false => [&source, claim],
            };
            let mut notebook = Notebook::open().await?;
            for document in [claims, &effect, first, second] {
                notebook.submit(document).await?;
            }
            assert_eq!(
                notebook.submit("(select (?x :o/v* ?v))").await?.0,
                left,
                "{case} {claim_first} {effect}"
            );
        }
    }
    Ok(())
}

/// A value of a concept no claim is written for is taken into a listing where
/// it is asserted, as it is read by the cases (#1257), and refused where it is
/// retracted or sent by a page, whole or a member, from a member or by an equality, where the
/// definitions read a wider listing or the same one. It is taken once the
/// claim is written, or the value is read through a claim of the listing or
/// given a case of it.
#[dialog_common::test]
fn it_judges_every_write_of_an_unclaimed_concept_alike() -> Result<()> {
    let claims = "(concept :app/button :the xyz.app/button :as {:html any})
         (concept :c/label :the xyz.c/label :as text)
         (concept :c/wide :the xyz.c/v :as [:done :todo :huge])
         (concept :c/v :the xyz.c/v :as [:done :todo])
         (concept :out/v :the xyz.out/v :as [:done :todo])
         (concept :out/r :the xyz.out/r :as {:m [:done :todo]})
         (concept :out/k :the xyz.out.k :as {text [:done :todo]})
         (concept :send/v :the xyz.send/v :as {:x [:done :todo]})";
    let of_w = "(concept :k/w :the app.k/w :as [:done :todo])";
    let of_r = "(concept :k/r :the app.k/r :as {:a [:done :todo]})";
    let write = |to: &str, read: &str| match to {
        "send" => format!(
            "(view/html (?t :app/button [:button {{:onclick (:send/v! {{:x ?v}})}} ?l])
               (?t :c/label ?l) {read})"
        ),
        to => format!("(rule (?t :c/label! ?l) @name :app/e {read} ({to}))"),
    };
    for to in [
        "assert (?t :out/v* ?v)",
        "assert (?t :out/r* {:m ?v})",
        "assert (?t :out/k {?l ?v})",
        "retract (?t :out/v* ?v)",
        "retract (?t :out/r* {:m ?v})",
        "send",
    ] {
        for (head, read, claim) in [
            ("(?x :app.k/w ?v)", "(?t :app.k/w ?v)", of_w),
            ("(?x :app.k/w ?v)", "(?t :app.k/w ?w) (?v = ?w)", of_w),
            ("(?x :app.k/r {:a ?v})", "(?t :app.k/r {:a ?v})", of_r),
        ] {
            for (source, said) in [(":c/v", Some(claim)), (":c/wide", None)] {
                let concept = format!("(rule (deduce {head}) (?x {source} ?v))");
                let program = format!("{concept} {}", write(to, read));
                let refused = refusal(claims, &program)?;
                if to.starts_with("assert") {
                    assert!(refused.is_none(), "{program}: {refused:?}");
                    continue;
                }
                assert!(
                    matches!(&refused, Some(Error::Unlisted(unlisted))
                        if unlisted.claim.as_deref() == said
                            && unlisted.listing == "[:done :todo]"),
                    "{program}: {refused:?}"
                );
                // A premise in the concept alone changes nothing here.
                let message = refused.map(|refused| refused.to_string());
                assert_eq!(
                    message.is_some_and(|message| message
                        .ends_with("read ?v as the cases where it is read, `([:done :todo] ?v)`")),
                    said.is_none(),
                    "{program}"
                );
                for listed in [
                    format!("{read} (?t :c/v ?v)"),
                    // As the refusal says, where a fact reads it.
                    read.replace(":app.k/w ?v", ":app.k/w ([:done :todo] ?v)")
                        .replace(":app.k/w ?w", ":app.k/w ([:done :todo] ?w)")
                        .replace("{:a ?v}", "{:a ([:done :todo] ?v)}"),
                    format!("{read} (?v = :done)"),
                    format!("(?u = :done) (?v = ?u) {read}"),
                ] {
                    let taken = refusal(claims, &format!("{concept} {}", write(to, &listed)))?;
                    assert!(taken.is_none(), "{to} {listed}: {taken:?}");
                }
                if said.is_some() {
                    // Read by the name the claim gives it.
                    let program = program.replace(":app.k/", ":k/");
                    let taken = refusal(claims, &format!("{claim} {program}"))?;
                    assert!(taken.is_none(), "{claim} {program}: {taken:?}");
                }
            }
        }
    }
    Ok(())
}

/// A value read through a claim of `any` is read by the cases of the listing
/// it is asserted into (#1257), and refused where it is retracted or sent by
/// a page, as one of a concept no claim is written for is (#1368). It
/// is taken where it is read through a claim of the listing as
/// well, or given a case of it. The attribute read through the listing holds
/// listed cases only here: a read does not leave out another claim's.
#[dialog_common::test]
async fn it_stores_no_unlisted_case_of_a_value_of_any() -> Result<()> {
    let claims = "(concept :app/button :the xyz.app/button :as {:html any})
         (concept :c/label :the xyz.c/label :as text)
         (concept :c/any :the xyz.c/any :as any)
         (concept :c/many :the xyz.c/many :as any)
         (concept :c/r :the xyz.c/r :as {:m any})
         (concept :c/done :the xyz.c/done :as [:done])
         (concept :out/v :the xyz.out/v :as [:done])
         (concept :out/k :the xyz.out.k :as {text [:done]})
         (concept :raw/v :the xyz.out/v :as any)
         (concept :raw/k :the xyz.out.k :as {text any})
         (concept :send/v :the xyz.send/v :as {:x [:done]})";
    let facts =
        "(assert (x:1 :c/any :huge)) (assert (x:1 :c/r {:m :huge})) (assert (x:1 :c/label \"k\")) (assert (x:1 :c/label! \"k\"))
         (assert (x:2 :c/any :done)) (assert (x:2 :c/r {:m :done})) (assert (x:2 :c/label \"k\")) (assert (x:2 :c/label! \"k\"))
         (assert (x:2 :c/done :done)) (assert (x:1 :c/many* :huge))
         (assert (x:2 :c/many* :done)) (assert (x:2 :c/many* :huge))";
    for read in [
        "(?t :c/any ?v)",
        "(?t :c/r {:m ?v})",
        "(?t :c/any ?w) (?v = ?w)",
        "(?t :c/many* ?v-each) (?v = (max ?v-each))",
    ] {
        for write in [
            "(rule (?t :c/label! ?l) @name :app/e READ (assert (?t :out/v* ?v)))",
            "(rule (?t :c/label! ?l) @name :app/e READ (retract (?t :out/v* ?v)))",
            "(rule (?t :c/label! ?l) @name :app/e READ (assert (?t :out/k {?l ?v})))",
            "(rule (deduce (?t :out/v* ?v)) (?t :c/label ?l) READ)",
            "(rule (deduce (?t :out/k {?l ?v})) (?t :c/label ?l) READ)",
            "(view/html (?t :app/button [:button {:onclick (:send/v! {:x ?v})} ?l])
               (?t :c/label ?l) READ)",
        ] {
            let program = write.replace("READ", read);
            let refused = refusal(claims, &program)?;
            if write.contains("retract") || write.contains("view/html") {
                assert!(
                    matches!(&refused, Some(Error::Unlisted(unlisted))
                        if unlisted.bound == "any" && unlisted.listing == "[:done]"),
                    "{program}: {refused:?}"
                );
            } else {
                assert!(refused.is_none(), "{program}: {refused:?}");
                let mut notebook = Notebook::open().await?;
                for document in [claims, &program, facts] {
                    notebook.submit(document).await?;
                }
                let mut stored = Vec::new();
                for select in ["(select (?t :raw/v* ?v))", "(select (?t :raw/k {?k ?v}))"] {
                    stored.extend(notebook.submit(select).await?.0);
                }
                assert!(
                    matches!(stored.as_slice(), [row] if row.contains("x:2") && row.contains(":done")),
                    "{program}: {stored:?}"
                );
            }
            // A fold's output is read by no premise beside it.
            if read.contains("max") {
                continue;
            }
            for beside in ["(?t :c/done ?v)", "(?v = :done)"] {
                let program = write.replace("READ", &format!("{read} {beside}"));
                let taken = refusal(claims, &program)?;
                assert!(taken.is_none(), "{program}: {taken:?}");
                let mut notebook = Notebook::open().await?;
                for document in [claims, &program, facts] {
                    notebook.submit(document).await?;
                }
                for select in ["(select (?t :raw/v* ?v))", "(select (?t :raw/k {?k ?v}))"] {
                    let stored = notebook.submit(select).await?.0;
                    assert!(
                        stored.iter().all(|row| !row.contains(":huge")),
                        "{program}: {stored:?}"
                    );
                }
            }
        }
    }
    Ok(())
}
