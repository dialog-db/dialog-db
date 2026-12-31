//! A commit refuses a rule body that does not compile here.
//!
//! A rule installed through the API compiles before it is written. A
//! transaction can also write `dialog.rule/source` as a plain fact, and
//! such a body, when it is no rule this release reads as it stands under
//! its entity, is refused at commit with
//! [`CommitError::InvalidRule`](crate::CommitError::InvalidRule), and the
//! commit writes nothing. A body that arrives from elsewhere (a replica on
//! another release, another implementation) is not refused: it is inert
//! where it is read, and answered under `dialog.rule/error`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError, RuleError};
use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, Composite, Entity, Fact, Instruction, Selector, Statement as _,
    Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::definition::NamedDefinition;
use dialog_query::definition::text::named;
use dialog_query::query::Output as _;
use dialog_query::rule::body::TERMS_FORMAT;
use dialog_query::rule::{DeduceDescriptor, DeductiveRuleDescriptor, InduceDescriptor};
use dialog_query::{ConceptDescriptor, DeductiveRule, Parameters, Term, TypeError};
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

type Operator = Peer<VolatileSpace, Session>;

/// `doc/tag(x) := label :- doc/label(x) = label`, compiled.
fn body() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "tag": { "the": "doc/tag", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "label": { "the": "doc/label", "as": "text:" } } },
            "where": { "this": { "?": { "name": "this" } }, "label": { "?": { "name": "tag" } } }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A definition that reads and does not compile: an `integer:` head whose
/// variable the body binds from a text.
fn ill_typed() -> NamedDefinition {
    named(
        "(deduce {:when #{(_ dialog/claim-one {:the :doc/label :of ?0 :is (text ?1)})}
                  :assert #{(_ dialog/claim-one {:the :org/n :of ?0 :is (integer ?1)})}})",
    )
}

/// A branch holding one plain fact.
async fn branch() -> Result<(Operator, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/label")
                .of("doc:1".parse::<Entity>()?)
                .is("draft".to_string()),
        )
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    Ok((operator, branch))
}

/// Commits `body` as the body of `rule` beside a plain fact, through a
/// transaction.
async fn write(
    branch: &Branch,
    operator: &Operator,
    rule: &Entity,
    body: Value,
) -> Result<(), CommitError> {
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse().expect("an attribute"),
        rule.clone(),
        body,
        Cardinality::Many,
    );
    changes.associate(
        "doc/label".parse().expect("an attribute"),
        "doc:2".parse().expect("an entity"),
        Value::String("final".into()),
        Cardinality::Many,
    );
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(operator)
        .await
        .map(|_| ())
}

/// The bodies `branch` stores, and whether `doc:2` was written.
async fn written(branch: &Branch, operator: &Operator) -> Result<(usize, bool)> {
    branch.refresh(operator).await?;
    let count = |selector| async move {
        let rows: Vec<_> = branch
            .claims()
            .select(selector)
            .perform(operator)
            .await?
            .collect()
            .await;
        Ok::<_, anyhow::Error>(rows.len())
    };
    let bodies = count(Selector::new().the("dialog.rule/source".parse()?)).await?;
    let beside = count(Selector::new().of("doc:2".parse()?)).await?;
    Ok((bodies, beside > 0))
}

/// Bytes that are no body are refused as undecodable, and nothing of the
/// commit is written.
#[dialog_common::test]
async fn it_refuses_bytes_that_are_no_rule_body() -> Result<()> {
    let (operator, branch) = branch().await?;
    let before = branch.revision();
    let refused = write(
        &branch,
        &operator,
        &"rule:garbage".parse()?,
        Value::Bytes(vec![0xff, 0x00]),
    )
    .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                reason: RuleError::Undecodable { .. },
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before, "no revision is published");
    assert_eq!(
        written(&branch, &operator).await?,
        (0, false),
        "nothing is written"
    );
    Ok(())
}

/// A rule's body stored under an entity it does not hash to is refused
/// as forged, and nothing of the commit is written.
#[dialog_common::test]
async fn it_refuses_a_forged_rule_body() -> Result<()> {
    let (operator, branch) = branch().await?;
    let forged: Entity = "rule:forged".parse()?;
    let refused = write(&branch, &operator, &forged, body()?.stored()).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { rule, reason: RuleError::Forged }) if *rule == forged
        ),
        "{refused:?}"
    );
    assert_eq!(
        written(&branch, &operator).await?,
        (0, false),
        "nothing is written"
    );
    Ok(())
}

/// A body that decodes and does not type-check is refused as ill-typed,
/// and nothing of the commit is written.
#[dialog_common::test]
async fn it_refuses_an_ill_typed_rule_body() -> Result<()> {
    let (operator, branch) = branch().await?;
    let refused = write(
        &branch,
        &operator,
        ill_typed().entity(),
        ill_typed().value().clone(),
    )
    .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                reason: RuleError::IllTyped { .. },
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(
        written(&branch, &operator).await?,
        (0, false),
        "nothing is written"
    );
    Ok(())
}

/// A body whose spelling does not plan, a sum of a variable nothing binds, is refused as ill-typed with the planner's reason, and
/// nothing of the commit is written. Every rule body a commit writes,
/// through the API or as a plain fact, is read back and planned so.
#[dialog_common::test]
async fn it_refuses_a_rule_body_whose_spelling_does_not_plan() -> Result<()> {
    let (operator, branch) = branch().await?;
    let unplannable = named(
        "(deduce {:when #{(_ dialog/claim-one {:the :doc/label :of ?0 :is (text ?1)})
                          ({:of ?2 :with 1} dialog/math-sum ?3)}
                  :assert #{(_ dialog/claim-one {:the :doc/tag :of ?0 :is (text ?1)})}})",
    );
    let refused = write(
        &branch,
        &operator,
        unplannable.entity(),
        unplannable.value().clone(),
    )
    .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                reason: RuleError::IllTyped { reason },
                ..
            }) if reason.contains(r#"Required binding "of" can not be blank"#)
        ),
        "{refused:?}"
    );
    assert_eq!(
        written(&branch, &operator).await?,
        (0, false),
        "nothing is written"
    );
    Ok(())
}

/// A body in a format newer than this release reads is refused, and
/// nothing of the commit is written.
#[dialog_common::test]
async fn it_refuses_a_rule_body_in_a_newer_format() -> Result<()> {
    let (operator, branch) = branch().await?;
    let newer = serde_ipld_dagcbor::to_vec(&json!({ "format": 99 }))?;
    let refused = write(
        &branch,
        &operator,
        &"rule:newer".parse()?,
        Value::Bytes(newer),
    )
    .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                reason: RuleError::Newer { format: 99 },
                ..
            })
        ),
        "{refused:?}"
    );
    assert_eq!(
        written(&branch, &operator).await?,
        (0, false),
        "nothing is written"
    );
    Ok(())
}

/// A rule's own body under its own entity, written as an application's
/// plain fact, is refused all the same: a rule's storage is the engine's
/// to write, when a rule is installed through its API (R39). Nothing of
/// the commit is written.
#[dialog_common::test]
async fn it_refuses_a_rule_body_an_application_writes_as_a_fact() -> Result<()> {
    let (operator, branch) = branch().await?;
    let rule = body()?;
    let refused = write(&branch, &operator, &rule.this(), rule.stored()).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::Fact(dialog_corpus::DialogCorpusError::ReservedRelation(said)))
                if said == "dialog.rule/source"
        ),
        "{refused:?}"
    );
    assert_eq!(written(&branch, &operator).await?, (0, false));
    Ok(())
}

/// What a commit judged is tied to the value it judged, not only to the
/// entity: once a rule is installed through the API, and its body judged
/// and remembered, another value written under the same entity is judged
/// again and refused, alone or beside the rule staged in one transaction,
/// and nothing of either commit is written.
#[dialog_common::test]
async fn it_refuses_other_bytes_under_an_entity_a_rule_was_installed_under() -> Result<()> {
    let (operator, branch) = branch().await?;
    let rule = body()?;
    branch
        .transaction()
        .assert(rule.clone())
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert_eq!(written(&branch, &operator).await?, (1, false));

    let refused = write(
        &branch,
        &operator,
        &rule.this(),
        Value::Bytes(vec![0xff, 0x00]),
    )
    .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule { rule: refused, reason: RuleError::Undecodable { .. } })
                if *refused == rule.this()
        ),
        "{refused:?}"
    );
    assert_eq!(
        written(&branch, &operator).await?,
        (1, false),
        "nothing more is written"
    );

    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.this(),
        ill_typed().value().clone(),
        Cardinality::Many,
    );
    changes.associate(
        "doc/label".parse()?,
        "doc:2".parse()?,
        Value::String("final".into()),
        Cardinality::Many,
    );
    let staged = branch
        .transaction()
        .assert(rule.clone())
        .assert(changes)
        .commit()
        .publish()
        .perform(&operator)
        .await;
    assert!(
        matches!(
            &staged,
            Err(CommitError::InvalidRule { rule: refused, reason: RuleError::Forged })
                if *refused == rule.this()
        ),
        "{staged:?}"
    );
    assert_eq!(
        written(&branch, &operator).await?,
        (1, false),
        "nothing of the transaction is written"
    );
    Ok(())
}

/// The rules `branch` holds and does not read, as `dialog.rule/invalid`
/// answers.
async fn set_aside(branch: &Branch, operator: &Operator) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let predicate = serde_json::from_value(json!({
        "with": { "reason": { "the": "dialog.rule/invalid", "as": "text:" } }
    }))?;
    let rows = branch
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows.iter().map(|row| row.entity().clone()).collect())
}

/// The rules the engine builds to read a concept by whose bodies
/// [`DeductiveRule::decode`] refuses: one that folds a field by its
/// `pick`, one that folds by `top`, and one that reads a relation into two
/// fields.
fn unreadable() -> Result<[(&'static str, DeductiveRule); 3]> {
    let reading = |fields: Json| -> Result<DeductiveRule> {
        let concept: ConceptDescriptor = serde_json::from_value(json!({ "with": fields }))?;
        Ok(DeductiveRule::selecting(&concept, &|field| {
            Some(field.the().clone())
        })?)
    };
    let label = json!({ "the": "doc/label", "as": "text:" });
    Ok([
        (
            "stored",
            reading(json!({ "n": { "the": "doc/n", "as": "natural:", "pick": "max" } }))?,
        ),
        (
            "no definition",
            reading(json!({ "state": {
                "the": "doc/state",
                "as": [{ "text:": "final" }, { "text:": "draft" }],
                "pick": "top"
            } }))?,
        ),
        ("ill-typed", reading(json!({ "a": label, "b": label }))?),
    ])
}

/// A rule the engine builds to read by, whose body no release reads back,
/// is stored by nobody: a commit asserting one is refused as ill-typed, and
/// nothing of it is written. One that ranks what it reads is a definition
/// like any other. One a peer stored is set
/// aside and reported, and the branch reads and commits as before.
#[dialog_common::test]
async fn it_stores_no_rule_whose_body_does_not_read_back() -> Result<()> {
    for (kind, rule) in unreadable()? {
        assert!(DeductiveRule::decode(&rule.encode()).is_err());
        let (operator, branch) = branch().await?;
        let refused = branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(&operator)
            .await;
        if kind == "stored" {
            refused?;
            assert!(set_aside(&branch, &operator).await?.is_empty());
            assert_eq!(DeductiveRule::restore(&rule.stored())?.this(), rule.this());
            continue;
        }
        let Err(CommitError::InvalidRule {
            rule: named,
            reason,
        }) = &refused
        else {
            panic!("{refused:?}");
        };
        assert_eq!(*named, rule.this());
        assert!(matches!(reason, RuleError::IllTyped { .. }), "{reason:?}");
        assert_eq!(written(&branch, &operator).await?, (0, false));

        let mut peer = Changes::new();
        (&rule).assert(&mut peer);
        arrive(&branch, &operator, peer).await?;
        assert_eq!(written(&branch, &operator).await?, (1, false));
        assert_eq!(
            set_aside(&branch, &operator).await?,
            [rule.this()],
            "it is reported, and no other"
        );
        let mut plain = Changes::new();
        plain.associate(
            "doc/label".parse()?,
            "doc:2".parse()?,
            Value::String("final".into()),
            Cardinality::Many,
        );
        branch
            .transaction()
            .assert(plain)
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        assert_eq!(written(&branch, &operator).await?, (1, true));
    }
    Ok(())
}

/// `rule`, a stored rule that reads one entry of a keyed collection by a named
/// key, with a premise that says the key is an entity: what no release writes,
/// and a peer can.
fn keyed_by_an_entity(rule: &Value) -> Result<Value> {
    let parts = |value: &Value| match value {
        Value::Composite(held) => held.items().collect(),
        _ => Vec::new(),
    };
    let entries = |value: &Value| match value {
        Value::Composite(held) => held.entries().collect(),
        _ => Vec::new(),
    };
    let at = |value: &Value, name: &str| {
        let name = Value::String(name.into());
        let mut entries: Vec<(Value, Value)> = entries(value);
        entries.retain(|(key, _)| *key == name);
        entries.pop().map(|(_, held)| held)
    };
    let said: Vec<Value> = parts(rule);
    let [kind, body] = said.as_slice() else {
        panic!("a rule is a word and a record: {rule:?}");
    };
    let mut when: Vec<Value> = at(body, "when").iter().flat_map(parts).collect();
    let keys = when.iter().filter_map(|premise| {
        let said: Vec<Value> = parts(premise);
        at(&at(said.last()?, "the")?, "name")
    });
    let keys: Vec<Value> = keys.collect();
    let [key] = keys.as_slice() else {
        panic!("one entry read by its key: {rule:?}");
    };
    let entity = Value::Symbol("/entity".parse()?);
    when.push(Value::Composite(Composite::list([entity, key.clone()])?));
    let when = Value::Composite(Composite::set(when)?);
    let body = entries(body).into_iter().map(|(key, held)| match key {
        Value::String(name) if name == "when" => (Value::String(name), when.clone()),
        key => (key, held),
    });
    let body = Value::Composite(Composite::map(body)?);
    Ok(Value::Composite(Composite::list([kind.clone(), body])?))
}

/// A rule and an effect whose named key says it is an entity (#2712), as a
/// peer stores them: a commit writing such a body is refused as ill-typed
/// and writes nothing. One that arrived is set aside and reported, and the
/// relation it derives, the write it would fire on and every other read
/// answer without it.
#[dialog_common::test]
async fn it_sets_aside_a_rule_whose_key_says_it_is_an_entity() -> Result<()> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let entry = json!({
        "assert": { "the": { "domain": "doc.part", "keyed": "dictionary" }, "cardinality": "many" },
        "where": {
            "of": var("e"),
            "is": var("v"),
            "key": { "?": { "name": "k", "type": { "type": { "text": {} } } } }
        }
    });
    let label = json!({
        "assert": { "the": { "symbol:": "doc/label" }, "cardinality": "many" },
        "where": { "of": var("e"), "is": var("l") }
    });
    let head = json!([{
        "attribute": { "the": "out/f0", "cardinality": "many" }, "of": var("e"), "is": var("k")
    }]);
    let deduced: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": head, "when": [entry] }))?;
    let induced: InduceDescriptor =
        serde_json::from_value(json!({ "induce": { "assert": head }, "when": [entry, label] }))?;
    let (deduced, induced) = (deduced.compile()?, induced.compile()?);
    let mut stored = [Changes::new(), Changes::new()];
    deduced.clone().assert(&mut stored[0]);
    induced.clone().assert(&mut stored[1]);
    let rules = [
        (deduced.this(), deduced.stored()),
        (induced.this(), induced.stored()),
    ];

    for ((written_as, body), stored) in rules.into_iter().zip(stored) {
        let body = keyed_by_an_entity(&body)?;
        // The name its body has: under another it would be no rule at all.
        let rule = NamedDefinition::of(&body)?.entity().clone();
        let (operator, branch) = branch().await?;
        let refused = write(&branch, &operator, &rule, body.clone()).await;
        assert!(
            matches!(
                &refused,
                Err(CommitError::InvalidRule { rule: named, reason: RuleError::IllTyped { .. } })
                    if *named == rule
            ),
            "{refused:?}"
        );
        assert_eq!(written(&branch, &operator).await?, (0, false));

        // Its index entries as they were, under its name, and the other body.
        let mut peer = Changes::from_iter(stored.into_iter().map(|instruction| {
            let named = |mut fact: Fact| {
                if fact.of == written_as {
                    fact.of = rule.clone();
                }
                fact
            };
            match instruction {
                Instruction::Assert(fact, cardinality) => {
                    Instruction::Assert(named(fact), cardinality)
                }
                other => other,
            }
        }));
        peer.associate(
            "dialog.rule/source".parse()?,
            rule.clone(),
            body,
            Cardinality::One,
        );
        peer.associate(
            "doc.part/first".parse()?,
            "doc:1".parse()?,
            Value::String("one".into()),
            Cardinality::One,
        );
        arrive(&branch, &operator, peer).await?;
        assert_eq!(written(&branch, &operator).await?, (1, false));
        let read = async |the: &str| -> Result<usize> {
            let mut terms = Parameters::new();
            terms.insert("this".into(), Term::var("this"));
            terms.insert("is".into(), Term::var("is"));
            let predicate = serde_json::from_value(json!({
                "with": { "is": { "the": the, "as": "text:", "cardinality": "many" } }
            }))?;
            let rows = branch
                .query()
                .select(ConceptQuery { predicate, terms })
                .perform(&operator)
                .try_vec()
                .await?;
            Ok(rows.len())
        };
        assert_eq!(read("out/f0").await?, 0, "it derives nothing");
        assert_eq!(read("doc/label").await?, 1);
        assert_eq!(set_aside(&branch, &operator).await?, [rule]);

        // What the effect waits on, on the entity that has a part.
        branch
            .transaction()
            .assert(
                dialog_query::the!("doc/label")
                    .of("doc:1".parse::<Entity>()?)
                    .is("final".to_string()),
            )
            .commit()
            .publish()
            .perform(&operator)
            .await?;
        branch.refresh(&operator).await?;
        assert_eq!(read("out/f0").await?, 0, "it writes nothing");
        assert!(read("doc/label").await? > 0);
    }
    Ok(())
}

/// An inductive rule copying a payload into `dialog.rule/source` is
/// refused where this replica installs it, `ReservedRelation`, and
/// nothing is written: no rule writes a rule's storage (R39). A peer's,
/// arriving already written, fires on a transaction that stages only the
/// payload: the commit lands with what it staged, the firing is set aside
/// whole, no body is written, and the branch's `session:` says why under
/// `dialog.rule/set-aside` of the rule.
#[dialog_common::test]
async fn it_sets_aside_a_rule_body_an_inductive_rule_derives() -> Result<()> {
    let (operator, branch) = branch().await?;
    let planter: dialog_query::InductiveRule = serde_json::from_value(json!({
        "assert!": {
            "with": { "body": { "the": "dialog.rule/source", "as": "bytes:", "cardinality": "many" } }
        },
        "when": [{
            "assert": { "with": { "payload": { "the": "doc/payload", "as": "bytes:" } } },
            "where": { "this": { "?": { "name": "this" } }, "payload": { "?": { "name": "body" } } }
        }]
    }))?;
    let rule = planter.this();
    let refused = branch
        .transaction()
        .assert(&planter)
        .commit()
        .publish()
        .perform(&operator)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::Fact(dialog_corpus::DialogCorpusError::ReservedRelation(said)))
                if said.contains("dialog.rule/source")
        ),
        "{refused:?}"
    );
    assert_eq!(written(&branch, &operator).await?, (0, false));
    let mut peer = Changes::new();
    planter.assert(&mut peer);
    arrive(&branch, &operator, peer).await?;
    assert_eq!(written(&branch, &operator).await?, (1, false));

    let planted: Entity = "rule:planted".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        "doc/payload".parse()?,
        planted.clone(),
        Value::Bytes(vec![0xff, 0x00]),
        Cardinality::Many,
    );
    branch
        .transaction()
        .assert(changes)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    branch.refresh(&operator).await?;
    let payloads: Vec<_> = branch
        .claims()
        .select(Selector::new().of(planted.clone()))
        .perform(&operator)
        .await?
        .collect()
        .await;
    assert_eq!(
        payloads.len(),
        1,
        "the payload the commit staged is written"
    );
    assert_eq!(
        written(&branch, &operator).await?,
        (1, false),
        "no body is written"
    );
    let reasons = branch.overlay().scan(
        &Selector::new()
            .the("dialog.rule/set-aside".parse()?)
            .of(rule.clone()),
    );
    assert_eq!(reasons.len(), 1, "{reasons:?}");
    assert!(
        matches!(&reasons[0].is, Value::String(why) if why.contains(&planted.to_string())),
        "{reasons:?}"
    );
    Ok(())
}

/// Every two of 27 points in exactly one triple: three letters each, `a` to
/// `{`.
const TRIPLES: &str = "abwacradmaepafkaguahvaioajxalnaqyastaz{bcgbdhbenbfqbimbjobkyblpbrvbszbtubx\
     {cdqcetcfzchpcikcjmcl{cnycoucsvcwxde{dfydgidjtdkudlvdnwdordpsdxzefoegmehkeilejreqxesuevweyz\
     fgvfhxfijflwfmnfptfrufs{ghzgjygklgnsgoxgpwgq{grthiyhjqhlthm{hnrhoshuwinvip{iqrisxitwiuzjks\
     jlujnpjvzjw{kmxknokpzkqvkrwkt{lmolqslrzlxympvmqtmrsmuymwznqzntxnu{opyoqwotzov{pquprxry{swy\
     tvyuvx";

/// A body too symmetric to name canonically: `out/n(this) := n` from
/// `g/root(this) = n` beside 27 variables, every two of them read together by
/// exactly one premise ([`TRIPLES`]). They look alike until several are told
/// apart, and few renamings keep the body, so telling them apart takes more
/// steps than the canonical labelling has (#1219).
fn too_symmetric() -> Json {
    let var = |name: String| json!({ "?": { "name": name } });
    let mut when = vec![json!({
        "assert": { "with": { "n": { "the": "g/root", "as": "entity:" } } },
        "where": { "this": var("this".into()), "n": var("n".into()) }
    })];
    let field = json!({ "the": "g/point", "as": "entity:" });
    let points: Vec<char> = TRIPLES.chars().collect();
    assert_eq!(points.len(), 117 * 3);
    when.extend(points.chunks(3).map(|points| {
        let [a, b, c] = [points[0], points[1], points[2]];
        json!({
            "assert": { "with": { "a": field, "b": field, "c": field } },
            "where": {
                "this": { "?": {} },
                "a": var(format!("p{a}")),
                "b": var(format!("p{b}")),
                "c": var(format!("p{c}"))
            }
        })
    }));
    json!({
        "deduce": { "with": { "n": { "the": "out/n", "as": "entity:" } } },
        "when": when
    })
}

/// What `branch` answers under the rule report `attribute`: each rule's
/// entity and its text.
async fn reported(
    branch: &Branch,
    operator: &Operator,
    attribute: &str,
) -> Result<Vec<(Entity, String)>> {
    let mut terms = dialog_query::Parameters::new();
    terms.insert("this".into(), dialog_query::Term::var("this"));
    terms.insert("text".into(), dialog_query::Term::var("text"));
    let rows = branch
        .query()
        .select(dialog_query::ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "text": { "the": attribute, "as": "text:" }
            }}))?,
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| match row.source().value_of("text")? {
            Value::String(text) => Some((row.entity().clone(), text.clone())),
            _ => None,
        })
        .collect())
}

/// `out/x(this)` is the set of 400 variables, each some `log/kept`. No
/// structure tells one from another.
fn four_hundred_alike() -> Result<DeductiveRule> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let reads = |the: &str, of: Json, is: Json| {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": of, "is": is }
        })
    };
    let names: Vec<String> = (0..400).map(|at| format!("a{at}")).collect();
    let members: Vec<Json> = names.iter().map(|name| var(name)).collect();
    let kept = members
        .iter()
        .map(|member| reads("log/kept", json!({ "?": {} }), member.clone()));
    let mut when = vec![reads("log/v", var("this"), var("v"))];
    when.extend(kept);
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": "out/x", "cardinality": "many" },
            "of": var("this"),
            "is": { "match": { "members": members } }
        }],
        "when": when
    }))?;
    Ok(descriptor.compile()?)
}

/// A rule a peer wrote that holds 400 variables nothing tells apart leaves the
/// branch working: it opens, the rule is read and not set aside, and the fact
/// beside it reads as before. The search for the names of its variables went
/// one call deeper for each, which ended the process at some 390 of them on
/// the 2 MiB a thread has, a test's included. A branch can't set aside a rule
/// that ends the process.
#[dialog_common::test]
async fn it_opens_a_branch_holding_a_peers_rule_of_four_hundred_alike_variables() -> Result<()> {
    let (operator, branch) = branch().await?;
    let rule = four_hundred_alike()?;
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.this(),
        rule.stored(),
        Cardinality::Many,
    );
    arrive(&branch, &operator, changes).await?;
    assert_eq!(written(&branch, &operator).await?, (1, false));
    for attribute in ["dialog.rule/invalid", "dialog.rule/error"] {
        let reported = reported(&branch, &operator, attribute).await?;
        assert!(reported.is_empty(), "{reported:?}");
    }
    let label: Vec<_> = branch
        .claims()
        .select(Selector::new().of("doc:1".parse()?))
        .perform(&operator)
        .await?
        .collect()
        .await;
    assert_eq!(label.len(), 1, "the fact beside it reads as before");
    Ok(())
}

/// A rule too symmetric to name is refused where its author compiles it, saying
/// so, so there is nothing to commit. A body of the same rule that a peer of an
/// earlier release stored is set aside: the branch opens, the body is reported
/// under `dialog.rule/invalid` and `dialog.rule/error`, and the fact beside it
/// reads as before.
#[dialog_common::test]
async fn it_refuses_a_rule_too_symmetric_to_name_and_sets_aside_a_peers() -> Result<()> {
    let (operator, branch) = branch().await?;
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(too_symmetric())?;
    let refused = descriptor.compile();
    assert!(
        matches!(&refused, Err(TypeError::Unlabellable { .. })),
        "{refused:?}"
    );

    let rule: Entity = "rule:too-symmetric".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.clone(),
        Value::Bytes(serde_ipld_dagcbor::to_vec(&json!({
            "format": TERMS_FORMAT,
            "rule": too_symmetric()
        }))?),
        Cardinality::Many,
    );
    arrive(&branch, &operator, changes).await?;
    assert_eq!(
        written(&branch, &operator).await?,
        (1, false),
        "the peer's body is held"
    );
    let invalid = reported(&branch, &operator, "dialog.rule/invalid").await?;
    assert!(
        invalid
            .iter()
            .any(|(entity, why)| *entity == rule && why.contains("too symmetric to name")),
        "{invalid:?}"
    );
    let error = reported(&branch, &operator, "dialog.rule/error").await?;
    assert!(
        error
            .iter()
            .any(|(entity, why)| *entity == rule && why.starts_with("older:")),
        "{error:?}"
    );
    let label: Vec<_> = branch
        .claims()
        .select(Selector::new().of("doc:1".parse()?))
        .perform(&operator)
        .await?
        .collect()
        .await;
    assert_eq!(label.len(), 1, "the fact beside it reads as before");
    Ok(())
}
