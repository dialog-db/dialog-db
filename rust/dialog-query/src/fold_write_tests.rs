//! A deduction whose write folds its value: `count`, and `list` ordered
//! by a position. The fold is a member of the write it folds, stored in
//! format 6 beside the value, and part of the rule's identity, which is
//! keyed by the rule's structure: two rules differing only in their
//! variables' names and the order of their members are one rule. A rule
//! with no fold keeps the body and the identity it had.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use serde_json::{Value as Json, json};

use crate::Term;
use crate::error::TypeError;
use crate::reduce::Aggregator;
use crate::rule::body::{WRITES_FORMAT, format_of};
use crate::rule::write::Fold;
use crate::rule::{DeduceDescriptor, DeductiveRule, InduceDescriptor};
use dialog_number::Rounding;

const LIST: &str = "probe.entry/list";
const POSITION: &str = "probe.entry/position";
const TITLE: &str = "probe.entry/title";
const TITLES: &str = "probe.list/titles";
const SIZE: &str = "probe.list/size";
const NAME: &str = "probe.list/name";

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// `(the ?of ?is)` as an attribute premise.
fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "one" },
        "where": { "of": variable(of), "is": variable(is) }
    })
}

/// A write of `the` about `of` holding `is`, folded by `fold` when given.
fn write(the: &str, of: &str, is: &str, fold: Option<Json>) -> Json {
    let mut write = json!({
        "attribute": { "the": the, "cardinality": "one" },
        "of": variable(of),
        "is": variable(is)
    });
    if let Some(fold) = fold {
        write["fold"] = fold;
    }
    write
}

fn list(by: &str) -> Json {
    json!({ "apply": "list", "by": variable(by) })
}

fn count() -> Json {
    json!({ "apply": "count" })
}

fn deduce(assert: Vec<Json>, when: Vec<Json>) -> Result<DeductiveRule, TypeError> {
    let descriptor: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": assert, "when": when })).expect("a descriptor");
    descriptor.compile()
}

/// The body every rule here reads: each entry's list, position and
/// title, under the names given.
fn body(entry: &str, list: &str, position: &str, title: &str) -> Vec<Json> {
    vec![
        read(LIST, entry, list),
        read(POSITION, entry, position),
        read(TITLE, entry, title),
    ]
}

/// The titles of each list in the order of their positions, and how many
/// entries each has.
fn listing() -> DeductiveRule {
    deduce(
        vec![
            write(TITLES, "list", "title", Some(list("position"))),
            write(SIZE, "list", "entry", Some(count())),
        ],
        body("entry", "list", "position", "title"),
    )
    .expect("a deduction folds its writes")
}

/// A fold is stored as written: beside the value it folds, in format 6,
/// and read back into the rule it was.
#[dialog_common::test]
fn it_stores_a_fold_beside_the_value_it_folds() {
    let rule = listing();
    let body = rule.encode();
    assert_eq!(format_of(&body), Some(WRITES_FORMAT));
    let read = DeductiveRule::decode(&body).expect("the body reads back");
    assert_eq!(read.this(), rule.this());
    assert_eq!(read.encode(), body);
    let definition = serde_json::to_value(rule.definition().expect("a set of writes"))
        .expect("a definition encodes");
    let folds: Vec<&Json> = definition["deduce"]
        .as_array()
        .expect("a list of writes")
        .iter()
        .filter_map(|write| write.get("fold"))
        .collect();
    assert_eq!(folds.len(), 2, "{definition}");
    assert_eq!(rule.reduce().len(), 2, "it runs as two folds");
}

/// A fold in the layer the body binds folds each layer by itself, and is
/// stored and read back as any other.
#[dialog_common::test]
fn it_folds_each_layer_a_write_is_bound_to_by_itself() {
    let mut size = write(SIZE, "list", "entry", Some(count()));
    size["attribute"]["in"] = variable("layer");
    let mut entry = read(LIST, "entry", "list");
    entry["where"]["in"] = variable("layer");
    let rule = deduce(vec![size], vec![entry]).expect("a fold in a layer");
    let read = DeductiveRule::decode(&rule.encode()).expect("the body reads back");
    assert_eq!(read.this(), rule.this());
    for rule in [rule, read] {
        let groups = rule.reducer().expect("a fold").groups;
        let layer = rule.write_layer().and_then(Term::name).expect("a variable");
        assert!(groups.iter().any(|group| group == layer), "{groups:?}");
        assert_eq!(groups.len(), 2, "{groups:?}");
    }
}

/// Every fold is either read back from the body it is stored in, as the
/// same rule, or refused where the rule is compiled: no fold compiles
/// into a body [`DeductiveRule::decode`] refuses.
#[dialog_common::test]
fn it_reads_back_every_fold_it_compiles() {
    let unfolded: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [write(TITLES, "list", "title", None)],
        "when": body("entry", "list", "position", "title")
    }))
    .expect("a descriptor");
    let mut taken = Vec::new();
    for apply in [
        Aggregator::Count,
        Aggregator::CountDistinct,
        Aggregator::Sum,
        Aggregator::Min,
        Aggregator::Max,
        Aggregator::Avg,
        Aggregator::DecimalAvg {
            places: 2,
            round: Rounding::Nearest,
        },
        Aggregator::Last,
        Aggregator::Top,
        Aggregator::Distinct,
        Aggregator::List,
    ] {
        let by = (apply == Aggregator::List).then(|| Term::var("position"));
        let mut descriptor = unfolded.clone();
        descriptor.deduce.assert[0].fold = Some(Fold {
            apply,
            by,
            fits: None,
        });
        match descriptor.compile() {
            Ok(rule) => {
                let read = DeductiveRule::decode(&rule.encode()).expect("the body reads back");
                assert_eq!(read.this(), rule.this(), "{apply}");
                assert_eq!(read.encode(), rule.encode(), "{apply}");
                taken.push(apply);
            }
            Err(error) => assert!(
                matches!(error, TypeError::WriteFold { .. }),
                "{apply}: {error}"
            ),
        }
    }
    assert_eq!(
        taken,
        [
            Aggregator::Count,
            Aggregator::Min,
            Aggregator::Max,
            Aggregator::Distinct,
            Aggregator::List
        ]
    );
}

/// Two folds into one cell of one value are refused as two values are: the
/// greatest and the least of one variable, or the greatest of it by two
/// ranks. One fold written twice is one write.
#[dialog_common::test]
fn it_refuses_two_folds_into_one_cell() {
    let pick = |fold: &str, by: Option<&str>| {
        let fold = match by {
            Some(by) => json!({ "apply": fold, "by": variable(by) }),
            None => json!({ "apply": fold }),
        };
        write(NAME, "list", "title", Some(fold))
    };
    let compiled = |one: Json, other: Json| {
        deduce(vec![one, other], body("entry", "list", "position", "title"))
    };
    for (one, other) in [
        (pick("max", None), pick("min", None)),
        (pick("max", Some("position")), pick("max", Some("entry"))),
        (pick("count", None), pick("distinct", None)),
    ] {
        let refused = compiled(one, other);
        assert!(
            matches!(&refused, Err(TypeError::ConflictingWrites { the, .. }) if the == NAME),
            "{refused:?}"
        );
    }
    compiled(pick("max", None), pick("max", Some("title")))
        .expect("the greatest title, picked by itself as it is with nothing said");
}

/// The fold is part of the identity: a count and a list of one value are
/// two rules, and a list by one position another than by a second.
#[dialog_common::test]
fn it_identifies_a_fold_by_what_it_folds_and_how() {
    let titles = |fold: Json, by: &str| {
        let mut when = body("entry", "list", "position", "title");
        when.push(read(NAME, "entry", by));
        deduce(vec![write(TITLES, "list", "title", Some(fold))], when).expect("a fold")
    };
    let by_position = titles(list("position"), "name");
    let by_name = titles(list("name"), "name");
    let counted = titles(count(), "name");
    let plain = deduce(
        vec![write(TITLES, "list", "title", None)],
        body("entry", "list", "position", "title"),
    )
    .expect("a plain rule");
    let identities = [
        by_position.this(),
        by_name.this(),
        counted.this(),
        plain.this(),
    ];
    for (at, identity) in identities.iter().enumerate() {
        for other in &identities[at + 1..] {
            assert_ne!(identity, other);
        }
    }
}

/// A small deterministic generator: the same seed gives the same cases.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for at in (1..items.len()).rev() {
            let other = (self.next() as usize) % (at + 1);
            items.swap(at, other);
        }
    }
}

/// Property: over many renamings of every variable and orderings of the
/// writes and the premises, a folding rule has one identity and one body.
#[dialog_common::test]
fn it_identifies_a_folding_rule_by_its_structure_under_every_renaming_and_order() {
    let rule = listing();
    let mut random = Lcg(0x5eed);
    for case in 0..64 {
        let mut names: Vec<String> = ["entry", "list", "position", "title"]
            .iter()
            .map(|name| format!("{name}{}", random.next() % 1000))
            .collect();
        // Distinct names, whatever the draw.
        for (at, name) in names.iter_mut().enumerate() {
            name.push_str(&format!("_{at}"));
        }
        random.shuffle(&mut names);
        let [entry, list_, position, title] = [&names[0], &names[1], &names[2], &names[3]];
        let mut writes = vec![
            write(TITLES, list_, title, Some(list(position))),
            write(SIZE, list_, entry, Some(count())),
        ];
        let mut when = body(entry, list_, position, title);
        random.shuffle(&mut writes);
        random.shuffle(&mut when);
        let respelled = deduce(writes, when).expect("a respelled fold");
        assert_eq!(respelled.this(), rule.this(), "case {case}: {names:?}");
        assert_eq!(respelled.encode(), rule.encode(), "case {case}");
    }
}

/// Folds the engine cannot make are refused where the rule is made, by
/// what each is: an induction folds nothing, a list needs a position, a
/// count takes none, and a fold's head is about one entity.
#[dialog_common::test]
fn it_refuses_a_fold_it_cannot_make() {
    let refused = |result: Result<DeductiveRule, TypeError>| {
        assert!(
            matches!(result, Err(TypeError::WriteFold { .. })),
            "{result:?}"
        );
    };
    refused(deduce(
        vec![write(
            TITLES,
            "list",
            "title",
            Some(json!({ "apply": "list" })),
        )],
        body("entry", "list", "position", "title"),
    ));
    refused(deduce(
        vec![write(
            SIZE,
            "list",
            "entry",
            Some(json!({ "apply": "count", "by": variable("position") })),
        )],
        body("entry", "list", "position", "title"),
    ));
    refused(deduce(
        vec![
            write(SIZE, "list", "entry", Some(count())),
            write(NAME, "entry", "title", None),
        ],
        body("entry", "list", "position", "title"),
    ));
    let induction: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": [write(SIZE, "list", "entry", Some(count()))] },
        "when": body("entry", "list", "position", "title")
    }))
    .expect("a descriptor");
    let result = induction.compile();
    assert!(
        matches!(result, Err(TypeError::WriteFold { .. })),
        "{result:?}"
    );
}

/// A rule with no fold is spelled, stored and identified as it was
/// before folds: its body names no fold, and its identity and body are
/// the ones the engine gave it before this change (pinned from
/// `feat/rule-value-patterns`, a8ba3614).
#[dialog_common::test]
fn it_keeps_the_body_and_identity_of_a_rule_that_folds_nothing() {
    let rule = deduce(
        vec![
            write(TITLES, "list", "title", None),
            write(SIZE, "list", "position", None),
        ],
        body("entry", "list", "position", "title"),
    )
    .expect("a plain rule");
    let body = rule.encode();
    assert!(
        !String::from_utf8_lossy(&body).contains("fold"),
        "a plain body names no fold"
    );
    assert_eq!(rule.this().to_string(), PLAIN_IDENTITY);
    assert_eq!(blake3::hash(&body).to_hex().to_string(), PLAIN_BODY);
}

/// The identity of the plain rule above: the name of its definition.
const PLAIN_IDENTITY: &str = "deduce:1:BzNR1uXPnheY4hWV2GjWPVCLicVfifQFzFBnQ2yE3Ti3";
/// The hash of its body, before folds.
const PLAIN_BODY: &str = "13bbea7b4c42ffe55682085263ac28b0639afdf95624bce103220f5ee31b0541";
