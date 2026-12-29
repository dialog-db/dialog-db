use serde_json::{Value as Json, json};

use super::*;
use crate::error::TypeError;
use crate::rule::body::{TERMS_FORMAT, WRITES_FORMAT, encode_as, format_of};
use crate::rule::{DeductiveRule, DeductiveRuleDescriptor, InductiveRule, RuleKind};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn write(the: &str, kind: &str, of: Json, is: Json) -> Json {
    json!({ "attribute": { "the": the, "as": kind }, "of": of, "is": is })
}

/// `(read ?of ?is)` as a concept premise.
fn read(the: &str, kind: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { "value": { "the": the, "as": kind } } },
        "where": { "this": variable(of), "value": variable(is) }
    })
}

fn deduce(assert: Vec<Json>, when: Vec<Json>) -> Result<DeductiveRule, TypeError> {
    let descriptor: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": assert, "when": when })).expect("a descriptor");
    descriptor.compile()
}

fn induce(assert: Vec<Json>, retract: Vec<Json>, when: Vec<Json>) -> InductiveRule {
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": assert, "retract": retract }, "when": when
    }))
    .expect("a descriptor");
    descriptor.compile().expect("the rule compiles")
}

/// The toggle's body: the item's `done`, negated.
fn toggle_body(item: &str) -> Vec<Json> {
    vec![
        read("demo.grocery.toggle/item", "entity:", "command", item),
        read("demo.grocery/done", "boolean:", item, "done"),
        json!({ "assert": "boolean/not", "where": { "value": variable("done"), "is": variable("flipped") } }),
    ]
}

/// A head writing into a variable layer is split into a head writing into
/// that variable as its body binds it: the value's own operand `is` when
/// the layer is the value itself (`hint in ?hint`), a variable of its own
/// when the body binds it apart. Left unrenamed, the first names a
/// variable its body no longer binds, and the split is refused.
#[dialog_common::test]
fn it_splits_a_head_in_a_variable_layer_into_the_layer_its_body_binds() -> anyhow::Result<()> {
    for layer in ["w", "hint"] {
        let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
            "deduce": { "with": {
                "hint": { "the": "log/hint", "as": "entity:", "in": variable(layer) }
            } },
            "when": [
                read("cmd/hint", "entity:", "this", "hint"),
                read("cmd/mark", "entity:", "this", "w")
            ]
        }))?;
        let rule = rule.compile()?;
        let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
        for (spelled, rule) in [("written", &rule), ("stored", &stored)] {
            let heads = rule.heads()?;
            assert_eq!(heads.len(), 1, "{layer} {spelled}");
            let into: Vec<String> = heads[0]
                .rule
                .conclusion()
                .with()
                .iter()
                .filter_map(|(_, field)| field.descriptor().layer().and_then(Term::name))
                .map(String::from)
                .collect();
            assert_eq!(into.len(), 1, "{layer} {spelled}: the head keeps its layer");
            match layer {
                "hint" => assert_eq!(into[0], "is", "{spelled}: the value's layer"),
                _ => assert!(
                    into[0] != "is" && into[0] != "this",
                    "{spelled}: a layer of its own, {into:?}"
                ),
            }
        }
    }
    Ok(())
}

/// The writes are a set: given in another order, or under other
/// variable names, they make one rule, of one identity and one body.
#[dialog_common::test]
fn it_identifies_a_rule_regardless_of_the_order_of_its_writes() {
    let done =
        |of: &str, is: &str| write("demo.grocery/done", "boolean:", variable(of), variable(is));
    let seen = |of: &str| write("demo.grocery/seen", "boolean:", variable(of), json!(true));
    let forward = induce(
        vec![done("item", "flipped"), seen("item")],
        vec![done("item", "done")],
        toggle_body("item"),
    );
    let backward = induce(
        vec![seen("thing"), done("thing", "flipped")],
        vec![done("thing", "done")],
        toggle_body("thing"),
    );
    assert_eq!(forward.this(), backward.this());
    assert_eq!(forward.encode(), backward.encode());
    assert_eq!(format_of(&forward.encode()), Some(WRITES_FORMAT));
    let decoded = InductiveRule::decode(&forward.encode()).expect("the body reads back");
    assert_eq!(decoded.this(), forward.this());
    assert_eq!(decoded.encode(), forward.encode());

    // An assertion is not a retraction: moving a write from one set to
    // the other is another rule.
    let swapped = induce(
        vec![done("item", "done"), seen("item")],
        vec![done("item", "flipped")],
        toggle_body("item"),
    );
    assert_ne!(swapped.this(), forward.this());
}

/// A deductive rule of two writes about two entities is one rule
/// whichever order its writes come in.
#[dialog_common::test]
fn it_identifies_a_deduction_of_two_entities_regardless_of_order() -> anyhow::Result<()> {
    let body = vec![read("org/manager", "entity:", "employee", "manager")];
    let reports = write(
        "org/reports-to",
        "entity:",
        variable("employee"),
        variable("manager"),
    );
    let manages = write(
        "org/manages",
        "entity:",
        variable("manager"),
        variable("employee"),
    );
    let one = deduce(vec![reports.clone(), manages.clone()], body.clone())?;
    let other = deduce(vec![manages, reports], body)?;
    assert_eq!(one.this(), other.this());
    assert_eq!(one.encode(), other.encode());
    assert!(!one.is_shaped(), "two entities are no concept's head");
    let decoded = DeductiveRule::decode(&one.encode()).expect("the body reads back");
    assert_eq!(decoded.this(), one.this());
    let heads = one.heads()?;
    assert_eq!(heads.len(), 2, "a head per write");
    let entities: Vec<Option<&str>> = heads
        .iter()
        .map(|head| head.rule.origin().and_then(|origin| origin.entity.name()))
        .collect();
    assert!(entities.contains(&Some("employee")) && entities.contains(&Some("manager")));
    Ok(())
}

/// A rule written against a concept is the set of writes of its fields
/// about one entity: spelled either way, and whatever the entity is
/// called, it is one rule.
#[dialog_common::test]
fn it_identifies_a_concept_head_with_its_writes() -> anyhow::Result<()> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "name": { "the": "org/employee-name", "as": "text:" },
            "role": { "the": "org/employee-role", "as": "text:" }
        } },
        "when": [
            read("org/name", "text:", "this", "name"),
            read("org/title", "text:", "this", "role")
        ]
    }))?;
    let concept = descriptor.compile()?;
    let writes = deduce(
        vec![
            write(
                "org/employee-role",
                "text:",
                variable("person"),
                variable("r"),
            ),
            write(
                "org/employee-name",
                "text:",
                variable("person"),
                variable("n"),
            ),
        ],
        vec![
            read("org/title", "text:", "person", "r"),
            read("org/name", "text:", "person", "n"),
        ],
    )?;
    assert!(concept.is_shaped() && writes.is_shaped());
    assert_eq!(concept.this(), writes.this());
    assert_eq!(concept.encode(), writes.encode());
    Ok(())
}

/// A concept's writes are stored as its fields: a map from each value's
/// variable to its attribute, the entity `this` and the value said once,
/// by the name, so the body is smaller than the format 4 body the same
/// rule was stored in. A head that is no concept's is a list of writes.
/// Both read back as the rule they are.
#[dialog_common::test]
fn it_spells_a_concepts_writes_as_its_fields() -> anyhow::Result<()> {
    let concept: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "name": { "the": "org/employee-name", "as": "text:" },
            "role": { "the": "org/employee-role", "as": "text:", "optional": true }
        } },
        "when": [
            read("org/name", "text:", "this", "name"),
            read("org/title", "text:", "this", "role")
        ]
    }))?;
    let concept = concept.compile()?;
    let stored = concept.encode();
    let canonical = concept.canonical_descriptor().expect("a rule of writes");
    // The same canonical spelling, its head the concept of its fields, as
    // format 4 stored it.
    let as_concept = DeductiveRuleDescriptor {
        description: None,
        deduce: Writes::asserting(canonical.deduce.assert.clone())
            .concept()
            .expect("a head of one subject")
            .expect("a concept's head"),
        when: canonical.deduce.when.clone(),
        unless: canonical.deduce.unless.clone(),
        reduce: BTreeMap::default(),
    };
    let format_4 = encode_as(TERMS_FORMAT, &as_concept).expect("a body");
    let spelled = serde_json::to_value(&canonical)?;
    let fields = spelled["deduce"].as_object().expect("spelled as fields");
    assert_eq!(fields.len(), 2);
    assert!(
        fields
            .values()
            .any(|field| field["optional"] == json!(true))
    );
    assert!(
        stored.len() < format_4.len(),
        "{} bytes in format 6, {} in format 4",
        stored.len(),
        format_4.len()
    );
    let read_back = DeductiveRule::decode(&stored).expect("the body reads back");
    assert_eq!(read_back.this(), concept.this());
    assert_eq!(read_back.encode(), stored);

    let constant = deduce(
        vec![write(
            "org/employee-name",
            "text:",
            variable("person"),
            json!({ "text:": "anonymous" }),
        )],
        vec![read("org/name", "text:", "person", "n")],
    )?;
    let spelled = serde_json::to_value(constant.canonical_descriptor())?;
    assert!(spelled["deduce"].is_array(), "a constant value: {spelled}");
    let read_back = DeductiveRule::decode(&constant.encode()).expect("the body reads back");
    assert_eq!(read_back.this(), constant.this());
    assert_eq!(read_back.encode(), constant.encode());
    Ok(())
}

/// A head is refused where no rule can have it: empty, retracting in a
/// deduction, about something no entity is, or a collection's entry with
/// no key.
#[dialog_common::test]
fn it_refuses_a_head_no_rule_can_have() {
    let body = vec![read("org/name", "text:", "this", "name")];
    assert!(matches!(
        deduce(vec![], body.clone()),
        Err(TypeError::NoWrites)
    ));
    let retracting = Writes::retracting([Write::new(
        serde_json::from_value(json!({ "the": "org/name", "as": "text:" })).expect("an attribute"),
        Term::<Any>::var("this"),
        Term::<Any>::var("name"),
    )]);
    assert!(matches!(
        retracting.check(RuleKind::Deductive),
        Err(TypeError::RetractInDeduction)
    ));
    assert!(retracting.check(RuleKind::Inductive).is_ok());
    let about_text = deduce(
        vec![write(
            "org/label",
            "text:",
            json!("not an entity"),
            variable("name"),
        )],
        body.clone(),
    );
    assert!(
        matches!(&about_text, Err(TypeError::WriteTerm { slot, .. }) if slot == "of"),
        "{about_text:?}"
    );
    let unkeyed = deduce(
        vec![json!({
            "attribute": { "the": { "domain": "org.tag", "keyed": "dictionary" }, "as": "text:" },
            "of": variable("this"),
            "is": variable("name")
        })],
        body,
    );
    assert!(
        matches!(&unkeyed, Err(TypeError::WriteKey { .. })),
        "{unkeyed:?}"
    );
}

/// Two assertions of one head that write one cell of cardinality one
/// (one relation, entity term and layer) with values that are not one
/// term are refused, in a deduction and in an induction alike, as is a
/// concept's head of two fields over one such attribute. Writes the cell
/// cannot be proven one for are accepted: about two entity variables,
/// in two layers, under cardinality many, or of one value term.
#[dialog_common::test]
fn it_refuses_two_values_for_one_cell_of_cardinality_one() {
    let body = || {
        vec![
            read("org/name", "text:", "this", "name"),
            read("org/other", "entity:", "this", "other"),
        ]
    };
    let label = |of: &str, is: Json| write("org/label", "text:", variable(of), is);
    let constants = deduce(
        vec![label("this", json!("alpha")), label("this", json!("beta"))],
        body(),
    );
    assert!(
        matches!(&constants, Err(TypeError::ConflictingWrites { the, .. }) if the == "org/label"),
        "{constants:?}"
    );
    let variables = deduce(
        vec![
            label("this", variable("name")),
            label("this", json!("beta")),
        ],
        body(),
    );
    assert!(
        matches!(&variables, Err(TypeError::ConflictingWrites { .. })),
        "{variables:?}"
    );
    let induced: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": [label("this", json!("alpha")), label("this", json!("beta"))] },
        "when": body()
    }))
    .expect("a descriptor");
    let induced = induced.compile();
    assert!(
        matches!(&induced, Err(TypeError::ConflictingWrites { .. })),
        "{induced:?}"
    );
    let concept: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "name": { "the": "org/label", "as": "text:" },
            "alias": { "the": "org/label", "as": "text:" }
        } },
        "when": [
            read("org/name", "text:", "this", "name"),
            read("org/alias", "text:", "this", "alias")
        ]
    }))
    .expect("a descriptor");
    let concept = concept.compile();
    assert!(
        matches!(&concept, Err(TypeError::ConflictingWrites { .. })),
        "{concept:?}"
    );

    // Not provably one cell, or one value: accepted.
    assert!(
        deduce(
            vec![label("this", json!("alpha")), label("other", json!("beta"))],
            body()
        )
        .is_ok(),
        "two entity variables"
    );
    let layered = |layer: &str, is: &str| {
        json!({
            "attribute": { "the": "org/label", "as": "text:", "in": layer },
            "of": variable("this"), "is": json!(is)
        })
    };
    assert!(
        deduce(
            vec![layered("memory:", "alpha"), layered("session:x", "beta")],
            body()
        )
        .is_ok(),
        "two layers"
    );
    let many = |is: &str| {
        json!({
            "attribute": { "the": "org/label", "as": "text:", "cardinality": "many" },
            "of": variable("this"), "is": json!(is)
        })
    };
    assert!(
        deduce(vec![many("alpha"), many("beta")], body()).is_ok(),
        "cardinality many"
    );
    assert!(
        deduce(
            vec![
                label("this", variable("name")),
                label("this", variable("name"))
            ],
            body()
        )
        .is_ok(),
        "one value term"
    );
}

/// A write's entity and value are bound by the body, or the rule is
/// refused, as a concept's head field was.
#[dialog_common::test]
fn it_refuses_a_write_the_body_does_not_bind() {
    let unbound = deduce(
        vec![
            write("org/a", "text:", variable("x"), variable("name")),
            write("org/b", "text:", variable("y"), variable("name")),
        ],
        vec![read("org/name", "text:", "x", "name")],
    );
    assert!(
        matches!(&unbound, Err(TypeError::UnboundVariable { variable, .. }) if variable == "y"),
        "{unbound:?}"
    );
}

/// A head of one entity whose writes make no concept, every write
/// optional or an optional write into a collection, is refused with the
/// reason, never a panic, wherever it is read: compiled from JSON, read
/// from JSON as a rule, and read from a stored body, a deduction and an
/// induction alike. Such a head reaches a replica from a peer's synced
/// rule or a commit writing the body as a fact as readily as from its
/// author.
#[dialog_common::test]
fn it_refuses_a_head_of_one_entity_whose_writes_make_no_concept() {
    use crate::rule::body::BodyError;
    let when = vec![
        read("org/name", "text:", "this", "name"),
        read("org/nick", "text:", "this", "nick"),
        read("org/tag", "text:", "this", "tag"),
    ];
    let every_optional = json!({
        "nick": { "the": "org/label", "as": "text:", "optional": true }
    });
    let optional_collection = json!([
        {
            "attribute": { "the": "org/label", "as": "text:" },
            "of": variable("this"),
            "is": variable("name")
        },
        {
            "attribute": { "the": { "domain": "org.tag", "keyed": "dictionary" }, "as": "text:" },
            "of": variable("this"),
            "is": variable("nick"),
            "key": variable("tag"),
            "optional": true
        }
    ]);
    let refused = |error: &TypeError, empty: bool| {
        if empty {
            matches!(error, TypeError::EmptyConcept)
        } else {
            matches!(error, TypeError::OptionalCollection { domain } if domain == "org.tag")
        }
    };
    for (head, empty) in [(every_optional, true), (optional_collection, false)] {
        let reason = if empty {
            TypeError::EmptyConcept.to_string()
        } else {
            TypeError::OptionalCollection {
                domain: "org.tag".into(),
            }
            .to_string()
        };

        let deduction = json!({ "deduce": head, "when": when });
        let descriptor: DeduceDescriptor =
            serde_json::from_value(deduction.clone()).expect("a descriptor");
        let compiled = descriptor.compile();
        assert!(
            matches!(&compiled, Err(error) if refused(error, empty)),
            "compiled from JSON: {compiled:?}"
        );
        let read = serde_json::from_value::<DeductiveRule>(deduction.clone());
        assert!(
            matches!(&read, Err(error) if error.to_string().contains(&reason)),
            "read from JSON as a rule: {:?}",
            read.map(|_| ())
        );
        let stored = DeductiveRule::read(&encode_as(WRITES_FORMAT, &deduction).expect("a body"));
        assert!(
            matches!(&stored, Err(BodyError::IllTyped(error)) if *error == reason),
            "read from a stored body: {:?}",
            stored.map(|_| ())
        );

        let induction = json!({ "induce": { "assert": head }, "when": when });
        let descriptor: InduceDescriptor =
            serde_json::from_value(induction.clone()).expect("a descriptor");
        let compiled = descriptor.compile();
        assert!(
            matches!(&compiled, Err(error) if refused(error, empty)),
            "an induction compiled from JSON: {:?}",
            compiled.map(|_| ())
        );
        let read = serde_json::from_value::<InductiveRule>(induction.clone());
        assert!(
            matches!(&read, Err(error) if error.to_string().contains(&reason)),
            "an induction read from JSON as a rule: {:?}",
            read.map(|_| ())
        );
        let stored = InductiveRule::read(&encode_as(WRITES_FORMAT, &induction).expect("a body"));
        assert!(
            matches!(&stored, Err(BodyError::IllTyped(error)) if *error == reason),
            "an induction read from a stored body: {:?}",
            stored.map(|_| ())
        );
    }
}

/// A retraction of a blank reads the cell in the layer it retracts from:
/// the layer it names, a constant or the variable the body binds, and
/// every layer only where it names none. Read from every layer, a cell
/// would be retracted in the bound layer of values another layer holds.
#[dialog_common::test]
fn it_reads_the_cell_a_blank_retracts_in_the_layer_it_retracts_from() -> anyhow::Result<()> {
    let layer_of = |layer: Option<Json>| -> anyhow::Result<Json> {
        let mut attribute = json!({ "the": "probe/tag", "as": "text:", "cardinality": "many" });
        if let Some(layer) = layer {
            attribute["in"] = layer;
        }
        let retract: Write = serde_json::from_value(
            json!({ "attribute": attribute, "of": variable("x"), "is": { "?": {} } }),
        )?;
        let writes = Writes {
            assert: Vec::new(),
            retract: vec![retract],
        };
        let Some((_, premises)) = writes.lowered(&mut 0) else {
            anyhow::bail!("a blank retraction lowers");
        };
        let [Premise::Assert(read @ Proposition::OptionalAttribute(_))] = premises.as_slice()
        else {
            anyhow::bail!("one optional read: {premises:?}");
        };
        Ok(serde_json::to_value(read)?["where"]["in"].clone())
    };
    assert_eq!(layer_of(Some(variable("layer")))?["?"]["name"], "layer");
    assert_eq!(
        layer_of(Some(json!({ "entity:": "session:state" })))?,
        json!("session:state")
    );
    assert_eq!(layer_of(None)?, Json::Null, "no layer named: every layer");
    Ok(())
}

/// What a rule needs derived (`DeductiveRule::needing`) is part of its
/// body and its identity: a rule needing a relation is another rule than
/// the one needing none, its body names the relation under `needs`, and
/// the body read back is the rule, needing it still. A rule needing none
/// writes no `needs`, byte for byte the body it wrote before; needing a
/// relation twice is needing it once, in any order; a name that is no
/// relation is refused, `InvalidAttributeSyntax`.
#[dialog_common::test]
fn it_keeps_what_a_rule_needs_derived_in_its_body_and_identity() -> anyhow::Result<()> {
    let plain = deduce(
        vec![write("app/seen", "boolean:", variable("x"), json!(true))],
        vec![read("app/count", "natural:", "x", "n")],
    )?;
    // A definition says a need of a fold's relation, by reading it, and of no
    // other.
    let unsaid = plain.clone().needing(vec!["app/count".into()]);
    assert!(
        matches!(unsaid, Err(TypeError::NoDefinition { .. })),
        "{unsaid:?}"
    );
    let plain = plain.laid();
    let body = plain.encode();
    let needing = plain
        .clone()
        .needing(vec!["app/count".into(), "app/count".into()])?;
    assert_eq!(needing.needs(), ["app/count".to_string()]);
    assert_ne!(needing.this(), plain.this());
    assert_eq!(plain.clone().needing(Vec::new())?.encode(), body);
    let both = plain
        .clone()
        .needing(vec!["b/x".into(), "app/count".into()])?;
    let swapped = plain
        .clone()
        .needing(vec!["app/count".into(), "b/x".into()])?;
    assert_eq!(both.this(), swapped.this());
    assert_eq!(both.encode(), swapped.encode());

    let stored = needing.encode();
    assert_eq!(format_of(&stored), Some(WRITES_FORMAT));
    let read = DeductiveRule::read_unstored(&stored).expect("it reads back");
    assert_eq!(read.needs(), ["app/count".to_string()]);
    assert!(read.stored_as(&needing.this()));
    assert!(DeductiveRule::read(&body)?.needs().is_empty());

    let refused = plain.clone().needing(vec!["no relation".into()]);
    assert!(
        matches!(refused, Err(TypeError::InvalidAttributeSyntax { ref actual }) if actual == "no relation"),
        "{refused:?}"
    );
    Ok(())
}

/// What a rule needs derived is kept wherever the rule is written out: a
/// rule read back from its JSON, or compiled again from its descriptor or
/// its canonical one, is the rule, under its identity, needing what it
/// needed. So is one named as an effect, whose name and trigger are kept
/// beside it. A deduction of one concept, written as that concept's
/// descriptor, which has no place for a need, is written as its set of
/// writes when it needs anything, and as it always was when it does not.
#[dialog_common::test]
fn it_keeps_what_a_rule_needs_derived_through_serde() -> anyhow::Result<()> {
    const COUNT: &str = "dialog.n.f.a/count";
    let needs = || vec!["dialog.n.f.b/count".to_string(), COUNT.to_string()];
    let premises = || {
        vec![
            read(COUNT, "natural:", "this", "n"),
            read("dialog.n.f.b/count", "natural:", "this", "m"),
        ]
    };
    let when = || {
        json!(
            [(COUNT, "n"), ("dialog.n.f.b/count", "m")].map(|(the, is)| json!({
                "assert": { "with": { "value": { "the": the, "as": "natural:" } } },
                "where": { "this": variable("this"), "value": variable(is) }
            }))
        )
    };
    let write_seen = || write("app/seen", "boolean:", variable("this"), json!(true));
    let inductions = [
        induce(vec![write_seen()], vec![], premises()),
        induce(vec![], vec![write_seen()], premises()),
        serde_json::from_value(json!({
            "assert!": { "with": { "n": { "the": "app/seen", "as": "natural:" } } },
            "when": when()
        }))?,
    ];
    for plain in inductions {
        let label = Label {
            trigger: Some(COUNT.into()),
        };
        let needing = plain.clone().needing(needs())?;
        // Its definition reads the relations, which says that it needs them.
        assert_eq!(needing.this(), plain.this());
        assert_ne!(needing.encode(), plain.encode());
        let labeled = needing.clone().labeled(label)?;
        assert_ne!(labeled.this(), plain.this());
        for rule in [needing, labeled] {
            let back: InductiveRule = serde_json::from_value(serde_json::to_value(&rule)?)?;
            for again in [
                back,
                rule.descriptor().compile()?,
                rule.canonical_descriptor().compile()?,
            ] {
                assert_eq!(again.this(), rule.this());
                assert_eq!(again.needs(), rule.needs());
                assert_eq!(again.label(), rule.label());
                assert_eq!(again.encode(), rule.encode());
            }
            assert!(
                rule.concept_descriptor().is_none(),
                "no earlier spelling holds a need"
            );
        }
    }

    let concept: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "n": { "the": "app/seen", "as": "natural:" } } },
        "when": when()
    }))?;
    assert_eq!(
        serde_json::to_value(&concept)?,
        serde_json::to_value(concept.descriptor())?
    );
    for plain in [deduce(vec![write_seen()], premises())?, concept] {
        let rule = plain.clone().needing(needs())?;
        assert_eq!(rule.this(), plain.this());
        assert_ne!(rule.encode(), plain.encode());
        let back: DeductiveRule = serde_json::from_value(serde_json::to_value(&rule)?)?;
        let spelled = [rule.definition(), rule.canonical_descriptor()];
        for again in spelled
            .into_iter()
            .flatten()
            .map(DeduceDescriptor::compile)
            .chain([Ok(back)])
        {
            let again = again?;
            assert_eq!(again.this(), rule.this());
            assert_eq!(again.needs(), rule.needs());
            assert_eq!(again.encode(), rule.encode());
        }
    }
    Ok(())
}
