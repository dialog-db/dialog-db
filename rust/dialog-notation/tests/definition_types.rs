//! What a rule is depends on its own text and on the claims written, never
//! on a definition of a concept it reads or on which came first (#1295).

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Statement as _};
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Checked, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const BASE: &str = r#"
    (claim (:c/any any) :xyz.c/any)
    (claim (:c/n natural) :xyz.c/n)
    (claim (:c/i integer) :xyz.c/i)
    (claim (:c/k keyword) :xyz.c/k)
    (claim (:c/t text) :xyz.c/t)
    (claim (:c/e entity) :xyz.c/e)
    (claim (:c/go entity) :xyz.c/go)
    (claim (:c/r {:m [:done :todo]}) :xyz.c/r)
    (claim (:rule/quarantined* entity) :dialog.rule/quarantined)
    (claim (:out/a* any) :xyz.out/a)
    (claim (:out/f* any) :xyz.out/f)
    (assert (c:1 :c/any 7.5))
    (assert (c:2 :c/any 7))
    (assert (c:4 :c/any "text"))
    (assert (c:1 :c/i 1))
    (assert (c:2 :c/k :kk))
    (assert (c:5 :c/n 5))
    (assert (c:6 :c/t "tt"))
    (assert (c:3 :c/e c:2))"#;

const FIRES: &str = "(assert (c:9 :c/go c:1)) (assert (c:8 :c/go c:2)) (assert (c:7 :c/go c:4))";

/// Each set of definitions, and of rules that read them.
const SETS: [&[&str]; 13] = [
    // A definition that reads its own concept, beside one that does not.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/e ?y) (?y :k/b* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/b* {:m ?v}) (?x :c/k ?v))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/r {:m ?v}))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :k/r* {:m ?v}))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
    ],
    &[
        "(concept (?x :k/b* ?v) (?x :c/e ?y) (?y :k/b* ?v))",
        "(concept (?x :k/b* ?v) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* ?v))",
    ],
    // Two definitions of two types, read by a concept.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/i ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/t ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* ?v) (?x :c/any ?v))",
        "(concept (?x :k/b* ?v) (?x :c/i ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* ?v))",
    ],
    // By a rule, by an effect, and with a type or an option written.
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(deduce (?x :out/a* ?v) (?x :k/b* {:m ?v}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(effect (_ :c/go ?y) :name :app.k/fires
           (?y :k/b* {:m ?v})
           (assert (?y :out/f* ?v)))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/k ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m (option ?v)}))",
    ],
    &[
        "(concept (?x :k/b* {:m ?v}) (?x :c/any ?v))",
        "(concept (?x :k/b* {:m ?v}) (?x :c/n ?v))",
        "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m (natural ?v)}))",
    ],
];

/// The identity of each rule `checked` installs, in the order written.
fn identities(checked: &Checked) -> Vec<String> {
    checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect()
}

/// Every order of `0..count`.
fn orders(count: usize) -> Vec<Vec<usize>> {
    (0..count).fold(vec![Vec::new()], |orders, next| {
        orders
            .into_iter()
            .flat_map(|order| {
                (0..=order.len()).map(move |at| {
                    let mut order = order.clone();
                    order.insert(at, next);
                    order
                })
            })
            .collect()
    })
}

/// Every way to give `count` definitions: each order, and each split of it
/// into documents.
fn arrivals(count: usize) -> Vec<Vec<Vec<usize>>> {
    let mut arrivals = Vec::new();
    for order in orders(count) {
        for split in 0..(1_usize << (count - 1)) {
            let mut documents: Vec<Vec<usize>> = Vec::new();
            for (at, definition) in order.iter().enumerate() {
                match documents.last_mut() {
                    Some(document) if split & (1 << (at - 1)) == 0 => document.push(*definition),
                    _ => documents.push(vec![*definition]),
                }
            }
            arrivals.push(documents);
        }
    }
    arrivals
}

/// What the definitions of `set` come to where they arrive as `documents`:
/// the identity of each, which is also the one it has when written again,
/// and what is answered. `None` where a rule arrives in a document before
/// any that defines what it reads, which is refused, `Error::Undeclared`.
async fn outcome(
    set: &[String],
    documents: &[Vec<usize>],
) -> Result<Option<(Vec<String>, Vec<String>)>> {
    let mut analyzer = Analyzer::new()?;
    assert_eq!(check(&mut analyzer, BASE).refusals().count(), 0);
    let mut notebook = Notebook::open().await?;
    notebook.submit(BASE).await?;
    let mut held = vec![String::new(); set.len()];
    for document in documents {
        let written: Vec<&str> = document.iter().map(|at| set[*at].as_str()).collect();
        let text = written.join("\n");
        let checked = check(&mut analyzer, &text);
        if let Some(refused) = checked.refusals().next() {
            let refused = &refused.refusal;
            assert!(
                matches!(refused, Some(Error::Undeclared(..))),
                "{refused:?}"
            );
            return Ok(None);
        }
        let found = identities(&checked);
        assert_eq!(found.len(), document.len(), "{documents:?}: {text}");
        for (at, identity) in document.iter().zip(found) {
            held[*at] = identity;
        }
        notebook.submit(&text).await?;
    }
    for (definition, identity) in set.iter().zip(&held) {
        let again = identities(&check(&mut analyzer.clone(), definition));
        assert_eq!(&again, std::slice::from_ref(identity), "{definition}");
    }
    notebook.submit(FIRES).await?;
    let mut answers = Vec::new();
    for relation in [":k/b", ":k/b*", ":k/r", ":k/r*", ":out/a*", ":out/f*"] {
        if !set
            .iter()
            .any(|text| text.contains(&format!("{relation} ")))
        {
            continue;
        }
        let member = set
            .iter()
            .any(|text| text.starts_with(&format!("(concept (?x {relation} {{")));
        let value = if member { "{:m ?v}" } else { "?v" };
        let select = format!("(select (?t {relation} {value}))");
        answers.extend(notebook.submit(&select).await?.0);
    }
    // Dialog-DB sets aside a rule of a cycle through concepts that hold one
    // value and reports it. Of two concepts that read each other it is
    // chosen by the order of the commits, so what they answer is not
    // compared; anywhere else it is the same rule in every arrival.
    let aside = "(select (?r :rule/quarantined* ?v))";
    let aside = notebook.submit(aside).await?.0;
    let mutual = set
        .iter()
        .any(|text| text.starts_with("(concept (?x :k/b {:m ?v}) (?x :k/r "));
    if mutual {
        assert_eq!(aside.len(), 1, "{set:?}: {aside:?}");
        answers.clear();
    } else {
        answers.extend(aside);
    }
    Ok(Some((held, answers)))
}

/// Every order and every split into documents of a set of definitions gives
/// each one identity, the same when it is written again, and the same
/// answers, whether the concepts hold many values or one.
#[dialog_common::test]
async fn it_gives_a_rule_one_identity_and_one_answer_in_every_arrival() -> Result<()> {
    for set in SETS {
        for one in [false, true] {
            let set: Vec<String> = set
                .iter()
                .map(|text| match one {
                    true => text.replace(":k/b* ", ":k/b ").replace(":k/r* ", ":k/r "),
                    false => text.to_string(),
                })
                .collect();
            let mut outcomes = BTreeSet::new();
            for documents in arrivals(set.len()) {
                outcomes.extend(outcome(&set, &documents).await?);
            }
            assert_eq!(outcomes.len(), 1, "{set:?}: {outcomes:#?}");
        }
    }
    Ok(())
}

/// A value of `any` read through a concept is answered as it is stored,
/// whatever number type another definition of the concept reads.
#[dialog_common::test]
async fn it_answers_a_stored_number_as_it_is_beside_a_definition_of_integers() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(BASE).await?;
    for definition in SETS[5] {
        let definition = definition.replace(":c/k", ":c/i");
        notebook.submit(&definition).await?;
    }
    assert_eq!(
        notebook.submit("(select (?t :k/r* {:m ?v}))").await?.0,
        [
            "(c:1 :k/r* {:m 1})",
            "(c:1 :k/r* {:m 7.5})",
            "(c:2 :k/r* {:m 7})",
            r#"(c:4 :k/r* {:m "text"})"#,
        ]
    );
    Ok(())
}

const TYPES: [&str; 11] = [
    "any",
    "text",
    "keyword",
    "entity",
    "natural",
    "natural16",
    "integer",
    "float",
    "float32",
    "[:done :todo]",
    "[:done]",
];

/// What `text` comes to after `before`: its identities, or its refusals'
/// kinds.
fn verdict(before: &Analyzer, text: &str) -> Vec<String> {
    let checked = check(&mut before.clone(), text);
    let mut refused: Vec<String> = checked
        .refusals()
        .map(|diagnostic| match &diagnostic.refusal {
            Some(Error::Mistyped(_)) => "mistyped".to_string(),
            Some(Error::Unlisted(_)) => "unlisted".to_string(),
            Some(Error::Unlike(..)) => "unlike".to_string(),
            Some(Error::Refused(_)) => "refused".to_string(),
            other => format!("{other:?}"),
        })
        .collect();
    if refused.is_empty() {
        refused = identities(&checked);
    }
    refused
}

/// Two premises that read one variable give the concept over them one
/// identity or one refusal in either order: of any two types, read whole,
/// as a member or as an optional one, with a claim of the concept written
/// or none. Each of the two tests that call this takes the claims
/// `declared`, so neither outlasts a test's time in a browser.
fn types_a_member_alike_in_either_order_of_its_premises(declared: [&str; 4]) -> Result<()> {
    let mut base = Analyzer::new()?;
    let claims: String = TYPES
        .iter()
        .enumerate()
        .map(|(at, kind)| {
            format!(
                "(claim (:c/t{at}* {kind}) :xyz.c/t{at})
                 (claim (:c/r{at}* {{:m {kind}}}) :xyz.c/r{at})
                 (claim (:c/p{at}* {{:m (option {kind})}}) :xyz.c/p{at})
                 (claim (:c/o{at}* {{:n natural :m (option {kind})}}) :xyz.c/o{at})\n"
            )
        })
        .collect();
    let concepts = "(concept (?x :k/g* {:m ?v}) (?x :c/t1* ?v))";
    assert!(!verdict(&base, &format!("{claims}{concepts}")).contains(&"refused".to_string()));
    check(&mut base, &format!("{claims}{concepts}"));

    type Read = fn(usize) -> String;
    let whole: Read = |at| format!("(?x :c/t{at}* ?v)");
    let member: Read = |at| format!("(?x :c/r{at}* {{:m ?v}})");
    let optional: Read = |at| format!("(?x :c/o{at}* {{:m (option ?v)}})");
    let record: Read = |at| format!("(?x :c/r{at}* ?v)");
    let partial: Read = |at| format!("(?x :c/p{at}* ?v)");
    let generic: Read = |_| "(?x :k/g* {:m ?v})".to_string();
    let absent: Read = |_| "(?x :k/g* {:m (option ?v)})".to_string();
    let reads = [
        (whole, whole),
        (optional, whole),
        (optional, member),
        (optional, optional),
        (optional, generic),
        (absent, whole),
        (absent, optional),
        (record, record),
        (record, partial),
    ];
    for kind in declared {
        let mut analyzer = base.clone();
        if !kind.is_empty() {
            let claim = format!("(claim (:k/p* {{:m {kind}}}) :xyz.k/p)");
            assert_eq!(check(&mut analyzer, &claim).refusals().count(), 0);
        }
        for (first, second) in reads {
            for left in 0..TYPES.len() {
                for right in 0..TYPES.len() {
                    let (left, right) = (first(left), second(right));
                    let head = "(concept (?x :k/p* {:m ?v})";
                    assert_eq!(
                        verdict(&analyzer, &format!("{head} {left} {right})")),
                        verdict(&analyzer, &format!("{head} {right} {left})")),
                        "claimed {kind:?}: {left} {right}"
                    );
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
fn it_types_a_member_alike_in_either_order_of_its_premises() -> Result<()> {
    types_a_member_alike_in_either_order_of_its_premises(["", "any", "(option any)", "text"])
}

#[dialog_common::test]
fn it_types_a_member_alike_under_a_narrower_claim() -> Result<()> {
    let declared = ["natural", "keyword", "[:done :todo]", "[:done]"];
    types_a_member_alike_in_either_order_of_its_premises(declared)
}

/// A rule of an earlier build, which typed what it reads of a concept by
/// one definition, arrives from a peer beside the rule this one writes. A
/// type written in the read gives the same rule, `(text ?v)`. Both are
/// held, both answer, and a read of anything else answers as before.
async fn reads_beside_a_typed_rule_of_a_peer<E: Writer>(mut notebook: Notebook<E>) -> Result<()> {
    const DEFINED: &str = "(concept (?x :k/b* {:m ?v}) (?x :c/t ?v))
        (concept (?x :k/b* {:m ?v}) (?x :c/i ?v))";
    const NEW: &str = "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m ?v}))";
    const OLD: &str = "(concept (?x :k/r* {:m ?v}) (?x :k/b* {:m (text ?v)}))";
    notebook.submit(BASE).await?;
    notebook.submit(DEFINED).await?;
    notebook.submit(NEW).await?;
    let rows = [r#"(c:1 :k/r* {:m 1})"#, r#"(c:6 :k/r* {:m "tt"})"#];
    let select = "(select (?t :k/r* {:m ?v}))";
    assert_eq!(notebook.submit(select).await?.0, rows);

    let mut theirs = Analyzer::new()?;
    check(&mut theirs, BASE);
    check(&mut theirs, DEFINED);
    let new = identities(&check(&mut theirs.clone(), NEW));
    let checked = check(&mut theirs, OLD);
    assert_eq!(checked.refusals().count(), 0);
    assert_ne!(identities(&checked), new, "two rules");
    let mut changes = Changes::new();
    for step in checked.steps() {
        if let Step::Deduce(rule) = step {
            (**rule).clone().assert(&mut changes);
        }
    }
    dialog_repository::helpers::arrive(&notebook.branch, &notebook.operator, changes).await?;
    notebook.branch.refresh(&notebook.operator).await?;

    assert_eq!(notebook.submit(select).await?.0, rows);
    notebook.submit("(assert (c:8 :c/i 8))").await?;
    assert_eq!(notebook.submit(select).await?.0.len(), 3);
    assert_eq!(
        notebook.submit("(select (?t :c/n ?v))").await?.0,
        ["(c:5 :c/n 5)"]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_beside_a_typed_rule_of_a_peer_on_a_volatile_branch() -> Result<()> {
    reads_beside_a_typed_rule_of_a_peer(Notebook::open().await?).await
}

/// On the filesystem provider, which is native; the volatile test covers
/// the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_beside_a_typed_rule_of_a_peer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    reads_beside_a_typed_rule_of_a_peer(Notebook::on(operator, branch)?).await
}

/// A value computed by `coalesce` is asked of its source as the type it is
/// written into: a value of another type is not stored, whether the source
/// is read through a claim of `any`, a concept, or a member of one.
#[dialog_common::test]
async fn it_stores_only_values_of_the_type_through_a_coalesce() -> Result<()> {
    for read in ["(?x :c/any ?u)", "(?x :k/p* ?u)", "(?x :k/m* {:m ?u})"] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(BASE).await?;
        notebook
            .submit(&format!(
                r#"(claim (:out/w* text) :xyz.out/w)
                   (claim (:raw/w* any) :xyz.out/w)
                   (concept (?x :k/p* ?v) (?x :c/any ?v))
                   (concept (?x :k/m* {{:m ?v}}) (?x :c/any ?v))
                   (deduce (?x :out/w* ?v) {read}
                     ({{:source ?u :fallback "none"}} coalesce ?v))"#
            ))
            .await?;
        assert_eq!(
            notebook.submit("(select (?x :raw/w* ?v))").await?.0,
            [r#"(c:4 :raw/w* "text")"#],
            "{read}"
        );
    }
    Ok(())
}

/// A concept whose claim is written takes the claim's type for what its
/// body leaves generic, as a `deduce` does, and where two claims of the
/// name would fit it is refused.
#[dialog_common::test]
fn it_types_a_generic_member_by_the_claim_written() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    check(&mut analyzer, BASE);
    check(
        &mut analyzer,
        "(concept (?x :k/b* {:m ?v}) (?x :c/t ?v)) (claim (:k/w* {:m text}) :app.k/w)",
    );
    let concept = "(concept (?x :k/w* {:m ?v}) (?x :k/b* {:m ?v}))";
    assert_eq!(check(&mut analyzer.clone(), concept).refusals().count(), 0);
    let second = check(&mut analyzer, "(claim (:k/w* {:m natural}) :app.k/other)");
    assert_eq!(second.refusals().count(), 0);
    let checked = check(&mut analyzer, concept);
    let refused: Vec<_> = checked.refusals().collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert!(checked.steps().is_empty());
    Ok(())
}
