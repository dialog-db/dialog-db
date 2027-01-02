//! The identity of the rule each written form of the prelude compiles
//! to, recorded on the build before `unless`, `assert`, `retract` and a
//! fact with no subject came to be read by the core rather than by rules
//! about syntax (#1232). A rule is stored under its identity, so one that
//! moved would leave a replica holding two rules where its author wrote
//! one: each is what it was. The two that keep the greatest and the least
//! were recorded again when a concluded relation came to need a concept:
//! the type the concept gives the member is part of the rule.
//!
//! Every shape is written several ways, its premises in another order
//! and its variables by other names, and every way is one rule.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_repository::CommitError;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The claims every shape reads and writes.
const CLAIMS: &str = r#"
(concept :n/a :the xyz.n/a :as text)
(concept :n/b :the xyz.n/b :as text)
(concept :n/c :the xyz.n/c :as text)
(concept :n/out :the xyz.n/out :as text)
(concept :n/more :the xyz.n/more :as text)
(concept :n/heard :the xyz.n/heard :as text)
(concept :n/rank :the xyz.n/rank :as natural)
(concept :n/pair :the xyz.n/pair :as {:x text :y text})
(concept :n/go :the xyz.n/go :as {:x text})
(concept :n/say :the xyz.n/say :as text)
(concept :n/note :the xyz.n/note :as {:x text})
"#;

/// A shape: what it is called, the ways it is written, and the rules
/// each way compiles to.
type Shape = (
    &'static str,
    &'static [&'static str],
    &'static [&'static str],
);

const SHAPES: &[Shape] = &[
    (
        "an effect that asserts",
        &[
            "(rule (?t :n/go! {:x ?x}) @name :app/set (?t :n/a ?y) (assert (?t :n/out ?x)))",
            "(rule (?e :n/go! {:x ?v}) @name :app/set (assert (?e :n/out ?v)) (?e :n/a ?w))",
        ],
        &["induce induce:1:EYi9wYDEy1DDLfHLmoJtKJCxKxZVJHCN3CqWxCx75BuR"],
    ),
    (
        "an effect that retracts",
        &[
            "(rule (?t :n/go! {:x ?x}) @name :app/drop (?s :n/a ?x) (retract (?s :n/a ?x)))",
            "(rule (?p :n/go! {:x ?q}) @name :app/drop (retract (?r :n/a ?q)) (?r :n/a ?q))",
        ],
        &["induce induce:1:7DdFcR6NJUZua1pq1UPyGUaBMqLTcgXCr2VHnokVCGuB"],
    ),
    (
        "an effect that does both, and negates",
        &[
            "(rule (?t :n/go! {:x ?x}) @name :app/swap
               (?s :n/a ?x) (unless (?s :n/b ?x)) (unless (?s :n/c ?x))
               (retract (?s :n/a ?x)) (assert (?s :n/out ?x)) (assert (?s :n/more ?x)))",
            "(rule (?z :n/go! {:x ?b}) @name :app/swap
               (assert (?a :n/more ?b)) (unless (?a :n/c ?b)) (assert (?a :n/out ?b))
               (retract (?a :n/a ?b)) (unless (?a :n/b ?b)) (?a :n/a ?b))",
        ],
        &["induce induce:1:2daZZWrgbL83y2s848dt9QSgAwoZMZe2umPc1vRAeV5B"],
    ),
    (
        "an effect that sends",
        &[
            "(rule (?t :n/a ?x) @name :app/send (assert (:n/go! {:x ?x})))",
            "(rule (?invocation :n/a ?y) @name :app/send (assert (:n/go! {:x ?y})))",
        ],
        &["induce induce:1:Gtu6RovrDWnzc6zYUrCNNB6oui3ykk7mQkNd3mLMrj4v"],
    ),
    (
        "an effect that sends twice",
        &[
            "(rule (?t :n/a ?x) @name :app/twice (assert (:n/go! {:x ?x})) (assert (:n/say! ?x)))",
            "(rule (?u :n/a ?y) @name :app/twice (assert (:n/say! ?y)) (assert (:n/go! {:x ?y})))",
        ],
        &["induce induce:1:BhDEBjZQBoeU3PRg7C39x2BN2pDqKCrmNehfZ4qU1rdT"],
    ),
    (
        "an effect that sends a constant",
        &["(rule (?t :n/a ?x) @name :app/hello (assert (:n/say! \"hello\")))"],
        &["induce induce:1:E8qYdsPViY3Xt7nEboQgMvobCDU3uuZkTRmiGisrbDD2"],
    ),
    (
        "a short deduce",
        &[
            "(rule (deduce (?t :n/out ?x)) (?t :n/a ?x) (?t :n/b ?y))",
            "(rule (deduce (?u :n/out ?a)) (?u :n/b ?b) (?u :n/a ?a))",
            "(deduce {:when #{(?t :n/a ?x) (?t :n/b ?y)} :assert #{(?t :n/out ?x)}})",
        ],
        &["deduce deduce:1:CouxpRPbERh9qiYVSefTzisvcYrKH2fpp9K9GMNXYqtb"],
    ),
    (
        "a short deduce that negates",
        &[
            "(rule (deduce (?t :n/out ?x)) (?t :n/a ?x) (unless (?t :n/b ?x)) (unless (?t :n/c ?x)))",
            "(rule (deduce (?u :n/out ?y)) (unless (?u :n/c ?y)) (unless (?u :n/b ?y)) (?u :n/a ?y))",
            "(deduce {:when #{(unless (?t :n/b ?x)) (?t :n/a ?x) (unless (?t :n/c ?x))}
                      :assert #{(?t :n/out ?x)}})",
        ],
        &["deduce deduce:1:ruBSNrf6mm9uH2S1uKedBep7uofNBacDvWh5YXRqTDa"],
    ),
    (
        "one unless of two premises",
        &[
            "(rule (deduce (?t :n/out ?x)) (?t :n/a ?x) (unless (?t :n/b ?x) (?t :n/c ?x)))",
            "(rule (deduce (?u :n/out ?y)) (unless (?u :n/c ?y) (?u :n/b ?y)) (?u :n/a ?y))",
        ],
        &["deduce deduce:1:ruBSNrf6mm9uH2S1uKedBep7uofNBacDvWh5YXRqTDa"],
    ),
    (
        "a deduce of two facts",
        &[
            "(deduce {:when #{(?t :n/a ?x) (unless (?t :n/b ?x))} :assert #{(?t :n/out ?x) (?t :n/more ?x)}})",
            "(deduce {:when #{(unless (?u :n/b ?y)) (?u :n/a ?y)} :assert #{(?u :n/more ?y) (?u :n/out ?y)}})",
        ],
        &["deduce deduce:1:9CowLuJNZoUxV97hu1RjmFkJJWfQPoxi2iwey8AsXa29"],
    ),
    (
        "a deduce of a fact with no subject, its value a record",
        &[
            "(deduce {:when #{(?t :n/a ?x)} :assert #{(:n/note {:x ?x})}})",
            "(deduce {:when #{(?invocation :n/a ?y)} :assert #{(:n/note {:x ?y})}})",
            "(deduce {:when #{(?t :n/a ?x)} :assert #{(:n/note {:x ?x})}})",
        ],
        &["deduce deduce:1:DMnqK7anHia7THbsjBBcfUt6hFvcvo116GBqPrfwSsrF"],
    ),
    (
        "a deduce of a fact with no subject, its value a variable",
        &[
            "(deduce {:when #{(?t :n/a ?x)} :assert #{(:n/out ?x)}})",
            "(deduce {:when #{(?invocation :n/a ?y)} :assert #{(:n/out ?y)}})",
        ],
        &["deduce deduce:1:BkV9XjTZgpwSUGFsknUeKe5MqVUZoSisTqKtY1zHN4Ku"],
    ),
    (
        "a deduce of a fact with no subject, its value a constant",
        &["(deduce {:when #{(?t :n/a ?x)} :assert #{(:n/out \"some\")}})"],
        &["deduce deduce:1:GqiiNcR5QBEzU6bciezZd4iXWhYjHoogTSru5JcVbznC"],
    ),
    (
        "a deduce of two facts with no subject",
        &[
            "(deduce {:when #{(?t :n/a ?x)} :assert #{(:n/out ?x) (:n/note {:x ?x})}})",
            "(deduce {:when #{(?t :n/a ?y)} :assert #{(:n/note {:x ?y}) (:n/out ?y)}})",
        ],
        &["deduce deduce:1:8aaNPK4a8rpSB1ktWvfLATUHjaHBxcd6vZJ3M3Zw7xrk"],
    ),
    (
        "an induce that negates",
        &[
            "(induce {:when #{(?t :n/a ?x) (unless (?t :n/b ?x))}
                      :assert #{(?t :n/out ?x)} :retract #{(?t :n/a ?x)}})",
            "(induce {:retract #{(?u :n/a ?y)} :assert #{(?u :n/out ?y)}
                      :when #{(unless (?u :n/b ?y)) (?u :n/a ?y)}})",
        ],
        &["induce induce:1:2dke3evRo2RVytiyLj4gXeLVZ8QzarytGze9RniU3Jfh"],
    ),
    (
        "an induce that sends",
        &[
            "(induce {:when #{(?t :n/a ?x)} :assert #{(:n/go! {:x ?x}) (?t :n/out ?x)}})",
            "(induce {:when #{(?u :n/a ?y)} :assert #{(?u :n/out ?y) (:n/go! {:x ?y})}})",
        ],
        &["induce induce:1:G2LGF6LPTxTTXT68RPr83ZuJAzmTb2hZqDVLu94g66xa"],
    ),
    (
        "a concept of a declared claim",
        &[
            "(rule (deduce (?t :n/pair {:x ?x :y ?y})) (?t :n/a ?x) (?t :n/b ?y) (unless (?t :n/c ?x)))",
            "(rule (deduce (?u :n/pair {:y ?b :x ?a})) (unless (?u :n/c ?a)) (?u :n/b ?b) (?u :n/a ?a))",
        ],
        &["deduce deduce:1:AdvL8i3zPTnB5apyWWDsSYo2NuhefZkVcy8aosrtuXMF"],
    ),
    (
        "a concept of an inferred claim",
        &[
            "(concept :n/fresh :the concept.n/fresh :as {:x text :y text})
           (rule (deduce (?t :n/fresh {:x ?x :y ?y})) (?t :n/a ?x) (?t :n/b ?y))",
        ],
        &["deduce deduce:1:F1NEqaoahf8LyTvWYNWrpfQu31TSdRXz25iqgF3ex8rt"],
    ),
    (
        "a concept named in full",
        &["(concept :n/full :the xyz.n/full :as {:x any}) (rule (deduce (?t :n/full {:x ?x})) (?t :n/a ?x) (unless (?t :n/b ?x)))"],
        &["deduce deduce:1:BSRM2hZtGJogZgwkzCexvwzH6K9jZf4XqVAnx4QkMboe"],
    ),
    (
        "a concept whose field is bound to a list",
        &["(concept :n/listed :the concept.n/listed :as {:x any})
           (rule (deduce (?t :n/listed {:x ?l})) (?t :n/a ?x) (?t :n/b ?y) (?l = [?x ?y]))"],
        &["deduce deduce:1:Fk6TyHdYdXyw44pP56rZzb9gwMHXEeHATtXAspUAJ4Rs"],
    ),
    (
        "a concept of the greatest",
        &["(concept :n/best :the xyz.n/best :as {:x text :rank natural}) (rule (deduce (?t :n/best {:x ?x :rank (max ?r)}))
             (?t :n/a ?x) (?t :n/rank ?r) (unless (?t :n/b ?x)))"],
        &["deduce deduce:1:4tfuXkcc3oqMpPECqD9jKzbAFaJi9t2WN6CERBvvAzr3"],
    ),
    (
        "a concept of the least",
        &["(concept :n/best :the xyz.n/best :as {:x text :rank natural}) (rule (deduce (?t :n/best {:x ?x :rank (min ?r)}))
             (?t :n/a ?x) (?t :n/rank ?r) (unless (?t :n/b ?x)))"],
        &["deduce deduce:1:DZzUN9hYZRyjwgvkWHzBZ3p1sZY2bsPjLUbaqo55mb3X"],
    ),
];

/// The rules `text` compiles to beside [`CLAIMS`], in order, each line
/// `deduce rule:…` or `induce rule:…`; or what refused it.
fn identities(text: &str) -> Result<Vec<String>> {
    // Two of them pick among what a name with no star gives, which a person's
    // text is refused for (`gathers_one`) and a rule stored before is not.
    let analyzer = Analyzer::new()?.for_migration();
    let checked = check(&analyzer, &format!("{CLAIMS}\n{text}"));
    if let Some(refused) = checked.refusals().next() {
        return Ok(vec![format!("refused: {}", refused.message)]);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(format!("deduce {}", rule.this())),
            Step::Induce(rule) => Some(format!("induce {}", rule.this())),
            _ => None,
        })
        .collect())
}

#[dialog_common::test]
fn it_keeps_the_identity_of_a_rule_of_each_prelude_shape() -> Result<()> {
    let mut moved = Vec::new();
    for (shape, ways, recorded) in SHAPES {
        for way in *ways {
            let now = identities(way)?;
            if now != *recorded {
                moved.push(format!("{shape}\n  {way}\n  {now:#?}"));
            }
        }
    }
    assert!(moved.is_empty(), "{}", moved.join("\n"));
    Ok(())
}

/// Rules as the build before this change stored them, the two effects as
/// they are stored since their names left their bodies (#1481): what each is
/// written as (a member that names no layer in the body is written `:in _`),
/// and its body, the bytes under `dialog.rule/source`, in
/// hexadecimal.
const STORED: &[(&str, &str)] = &[
    (
        "(rule (deduce (?t :n/out ?x)) (?t :n/a ?x :in _) (unless (?t :n/b ?x :in _)) (unless (?t :n/c ?x :in _)))",
        "a26472756c65a3647768656e81a2657768657265a2626973a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa2646e616d6564746869736474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6778797a2e6e2f616b63617264696e616c697479636f6e6566646564756365a1627e30a1637468656978797a2e6e2f6f757466756e6c65737382a2657768657265a2626973a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa2646e616d6564746869736474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6778797a2e6e2f626b63617264696e616c697479636f6e65a2657768657265a2626973a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa2646e616d6564746869736474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6778797a2e6e2f636b63617264696e616c697479636f6e6566666f726d617406",
    ),
    (
        "(deduce {:when #{(?t :n/a ?x :in _)} :assert #{(:n/note {:x ?x})}})",
        "a26472756c65a2647768656e82a2657768657265a2626973a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa16474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6778797a2e6e2f616b63617264696e616c697479636f6e65a2657768657265a2626973a1613fa2646e616d65627e316474797065a16474797065a166656e74697479a0626f66a1656d61746368a1636d61708282a165746578743a677061796c6f6164a1636d61708182a165746578743a6178a1613fa1646e616d65627e3082a165746578743a6872656c6174696f6ea167656e746974793a6b78797a2e6e2f6e6f74653a666173736572746b656e746974792f66726f6d6664656475636581a3626973a1656d61746368a1636d61708182a165746578743a6178a1613fa1646e616d65627e30626f66a1613fa1646e616d65627e3169617474726962757465a1637468656a78797a2e6e2f6e6f746566666f726d617406",
    ),
    (
        "(rule (?t :n/go! {:x ?x}) @name :app/swap
           (?s :n/a ?x) (unless (?s :n/b ?x))
           (retract (?s :n/a ?x)) (assert (?s :n/more ?x)) (assert (:n/say! ?x)))",
        "a26472756c65a4647768656e83a2657768657265a362696ea167656e746974793a676d656d6f72793a626973a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa2646e616d65627e316474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6778797a2e6e2f616b63617264696e616c697479636f6e65a2657768657265a2626973a1613fa2646e616d65627e326474797065a16474797065a166656e74697479a0626f66a1656d61746368a1636d61708282a165746578743a677061796c6f6164a1613fa1646e616d65627e3082a165746578743a6872656c6174696f6ea167656e746974793a6a78797a2e6e2f7361793a666173736572746b656e746974792f66726f6da2657768657265a362696ea167656e746974793a686368616e6e656c3a626973a1656d61746368a2632e2e2ea1613fa0636d61708182a165746578743a6178a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa16474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6878797a2e6e2f676f6b63617264696e616c697479636f6e6566696e64756365a26661737365727482a3626973a1613fa1646e616d65627e30626f66a1613fa1646e616d65627e3169617474726962757465a262696ea167656e746974793a676d656d6f72793a637468656a78797a2e6e2f6d6f7265a3626973a1613fa1646e616d65627e30626f66a1613fa1646e616d65627e3269617474726962757465a262696ea167656e746974793a686368616e6e656c3a637468656978797a2e6e2f736179677265747261637481a3626973a1613fa1646e616d65627e30626f66a1613fa1646e616d65627e3169617474726962757465a262696ea167656e746974793a676d656d6f72793a637468656778797a2e6e2f6166756e6c65737381a2657768657265a362696ea167656e746974793a676d656d6f72793a626973a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa2646e616d65627e316474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6778797a2e6e2f626b63617264696e616c697479636f6e6567747269676765726878797a2e6e2f676f66666f726d617406",
    ),
    (
        "(rule (_ :n/say! ?x) @name :app/heard (assert (heard:it :n/heard ?x)))",
        "a26472756c65a3647768656e81a2657768657265a362696ea167656e746974793a686368616e6e656c3a626973a1613fa2646e616d65627e306474797065a16474797065a16474657874a0626f66a1613fa16474797065a16474797065a166656e74697479a066617373657274a263746865a16773796d626f6c3a6978797a2e6e2f7361796b63617264696e616c697479636f6e6566696e64756365a16661737365727481a3626973a1613fa1646e616d65627e30626f66a167656e746974793a6868656172643a697469617474726962757465a262696ea167656e746974793a676d656d6f72793a637468656b78797a2e6e2f686561726467747269676765726978797a2e6e2f73617966666f726d617406",
    ),
];

/// A rule read from the bytes it is stored as.
#[derive(Clone)]
#[allow(clippy::large_enum_variant)]
enum Stored {
    Deduces(DeductiveRule),
    Induces(InductiveRule),
}

/// The one rule `text` compiles to.
fn rule(text: &str) -> Result<Step> {
    let checked = check(&Analyzer::new()?, &format!("{CLAIMS}\n{text}"));
    anyhow::ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    let mut rules = checked
        .steps()
        .iter()
        .filter(|step| matches!(step, Step::Deduce(_) | Step::Induce(_)));
    match (rules.next(), rules.next()) {
        (Some(rule), None) => Ok(rule.clone()),
        _ => Err(anyhow::anyhow!("{text} is not one rule")),
    }
}

/// The body of a rule is what it was to the byte, so writing a rule
/// again beside one an older build stored stores nothing more.
#[dialog_common::test]
fn it_encodes_a_rule_as_the_older_build_stored_it() -> Result<()> {
    let mut moved = Vec::new();
    for (written, stored) in STORED {
        let body = match rule(written)? {
            Step::Deduce(rule) => rule.encode(),
            Step::Induce(rule) => rule.encode(),
            other => anyhow::bail!("{other:?} is no rule"),
        };
        let body: String = body.iter().map(|byte| format!("{byte:02x}")).collect();
        if body != *stored {
            moved.push(format!("{written}\n  {body}"));
        }
    }
    assert!(moved.is_empty(), "{}", moved.join("\n"));
    Ok(())
}

/// A rule an older build stored, installed from its bytes and written
/// nowhere this build reads it, answers: what it negates is left out,
/// what it writes is written, and what it sends is received.
#[dialog_common::test]
async fn it_answers_through_the_rules_an_older_build_stored() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let mut rules = Vec::new();
    for (written, stored) in STORED {
        let body = (0..stored.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&stored[at..at + 2], 16))
            .collect::<Result<Vec<u8>, _>>()?;
        rules.push(
            match written.starts_with("(deduce") || written.starts_with("(rule (deduce") {
                true => Stored::Deduces(DeductiveRule::decode(&body).map_err(anyhow::Error::msg)?),
                false => Stored::Induces(InductiveRule::decode(&body).map_err(anyhow::Error::msg)?),
            },
        );
    }
    notebook
        .branch
        .transact(|mut transaction| {
            let rules = rules.clone();
            async move {
                for rule in rules {
                    transaction = match rule {
                        Stored::Deduces(rule) => transaction.assert(rule),
                        Stored::Induces(rule) => transaction.assert(rule),
                    };
                }
                Ok::<_, CommitError>(transaction)
            }
        })
        .perform(&notebook.operator)
        .await?;

    notebook.submit(CLAIMS).await?;
    notebook
        .submit(
            r#"(assert (n:1 :n/a "one"))
               (assert (n:2 :n/a "two"))
               (assert (n:2 :n/b "two"))
               (assert (n:3 :n/a "three"))
               (assert (n:3 :n/c "three"))"#,
        )
        .await?;
    assert_eq!(
        notebook.submit("(select (?t :n/out ?x))").await?.0,
        [r#"(n:1 :n/out "one")"#]
    );
    assert_eq!(
        notebook
            .submit("(select (?t :n/note {:x ?x}))")
            .await?
            .0
            .len(),
        3
    );
    notebook.submit(r#"(assert (:n/go! {:x "one"}))"#).await?;
    assert_eq!(
        notebook.submit("(select (?t :n/more ?x))").await?.0,
        [r#"(n:1 :n/more "one")"#]
    );
    assert_eq!(
        notebook.submit("(select (?t :n/heard ?x))").await?.0,
        [r#"(heard:it :n/heard "one")"#]
    );

    // Written again by this build, each is the rule that is stored.
    let stored = "(select (?rule :rule/source* ?body))";
    notebook
        .submit("(concept :rule/source :the dialog.rule/source :as any)")
        .await?;
    let before = notebook.submit(stored).await?.0;
    assert_eq!(before.len(), STORED.len());
    for (written, _) in STORED {
        notebook.submit(written).await?;
    }
    assert_eq!(notebook.submit(stored).await?.0, before);
    Ok(())
}
