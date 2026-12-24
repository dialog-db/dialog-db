//! Spellings an author writes, compiled by the notation, named by the
//! engine today and by the value of their canonical body: the two agree
//! on which spellings are one rule.

use std::collections::{BTreeMap, BTreeSet};
use std::slice;

use anyhow::{Result, anyhow, bail};
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_notation::{Analyzer, Step, check};

use super::value::{Layout, bytes, shown};
use super::write::Writer;
use super::{Outcome, Stored, entity_of, outcome};

/// The claims of the review's ordinary rule (`form_value_review.rs`).
const CLAIMS: &str = "(claim (:thing/size integer) :xyz.thing/size)\n\
                      (claim (:thing/kind entity) :xyz.thing/kind)\n\
                      (claim (:thing/other entity) :xyz.thing/other)\n\
                      (claim (:thing/big boolean) :xyz.thing/big)\n\
                      (claim (:thing/code any) :xyz.thing/code)\n\
                      (claim (:thing/label text) :xyz.thing/label)\n";

/// The claims the port's rules about syntax are lowered under
/// (`form_value.rs`).
const PORT_CLAIMS: &str = "(claim (:app.do/assert* any) :app.do.form/assert)\n\
                           (claim (:app.do/retract* any) :app.do.form/retract)\n\
                           (claim (:app.do/derive* any) :app.do.form/derive)\n\
                           (claim (:app.do/writes* boolean) :app.do.form/writes)\n\
                           (claim (:app.do/derives* boolean) :app.do.form/derives)\n";

const ORDINARY: &str = "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind :small))";

/// The rules a document compiles to.
fn rules(document: &str) -> Result<Vec<Stored>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&mut analyzer, document);
    if let Some(refused) = checked.refusals().next() {
        bail!("refused: {}", refused.message);
    }
    Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(Stored {
                kind: "deduce".into(),
                entity: rule.this().to_string(),
                body: rule.encode(),
            }),
            Step::Induce(rule) => Some(Stored {
                kind: "induce".into(),
                entity: rule.this().to_string(),
                body: rule.encode(),
            }),
            _ => None,
        })
        .collect())
}

/// The rules today's lowering compiles a rule about syntax to.
fn lowered(text: &str) -> Result<Vec<Stored>> {
    let rules = Rules::read_by(&format!("{PORT_CLAIMS}\n{text}"), Eval::Engine)
        .map_err(|error| anyhow!("{error}"))?;
    Ok(rules
        .compiled()
        .map(|rule| Stored {
            kind: "deduce".into(),
            entity: rule.this().to_string(),
            body: rule.encode(),
        })
        .collect())
}

/// How a spelling is named: by the engine today, and by the value of
/// its canonical body under each layout. A spelling that defines
/// several rules is named by all of them, in order.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Names {
    today: Vec<String>,
    proposed: Vec<String>,
    listed: Vec<String>,
}

fn names(rules: &[Stored]) -> Result<Names> {
    if rules.is_empty() {
        bail!("no rule is defined");
    }
    let by = |layout: Layout| -> Result<Vec<String>> {
        rules
            .iter()
            .map(|rule| match outcome(rule, layout) {
                Outcome::Kept(entity, ..) => Ok(entity),
                Outcome::Unread(why) | Outcome::Unwritten(why) | Outcome::Lost(why) => {
                    bail!("{layout:?}: does not round trip: {why}")
                }
            })
            .collect()
    };
    Ok(Names {
        today: rules.iter().map(|rule| rule.entity.clone()).collect(),
        proposed: by(Layout::Proposed)?,
        listed: by(Layout::TwoKinds)?,
    })
}

/// Asserts that the value parts the spellings exactly as the engine
/// does today, and gives how many rules they are.
fn parted(label: &str, spellings: &[Names]) -> usize {
    let mut today: BTreeMap<&Vec<String>, BTreeSet<&Vec<String>>> = BTreeMap::new();
    let mut proposed: BTreeMap<&Vec<String>, BTreeSet<&Vec<String>>> = BTreeMap::new();
    let mut listed: BTreeMap<&Vec<String>, BTreeSet<&Vec<String>>> = BTreeMap::new();
    for names in spellings {
        today
            .entry(&names.today)
            .or_default()
            .insert(&names.proposed);
        proposed
            .entry(&names.proposed)
            .or_default()
            .insert(&names.today);
        listed
            .entry(&names.listed)
            .or_default()
            .insert(&names.today);
    }
    assert!(
        today.values().all(|values| values.len() == 1),
        "{label}: one rule today, several values"
    );
    assert!(
        proposed.values().all(|rules| rules.len() == 1),
        "{label}: one value, several rules today"
    );
    assert_eq!(today.len(), proposed.len(), "{label}");
    assert_eq!(
        today.len(),
        listed.len(),
        "{label}: a call as the plain list"
    );
    today.len()
}

fn ordinary(label: &str, spellings: &[&str]) -> Result<usize> {
    let named: Vec<Names> = spellings
        .iter()
        .map(|text| {
            names(&rules(&format!("{CLAIMS}{text}"))?).map_err(|error| anyhow!("{text}: {error:#}"))
        })
        .collect::<Result<_>>()?;
    Ok(parted(label, &named))
}

/// The review's spellings of one rule that are one entity today
/// (`spellings_of_one_rule_that_are_one_entity_today`), with part 6's
/// rows of one: each group is one rule today and one value.
#[test]
fn spellings_that_are_one_rule_today_are_one_value() -> Result<()> {
    for (label, spellings) in [
        (
            "the ordinary rule",
            vec![
                ORDINARY,
                "(deduce (?thing :thing/big true) (?thing :thing/kind :small) (?thing :thing/size ?size))",
                "(deduce {:when #{(?x :thing/size ?n) (?x :thing/kind :small)} :assert #{(?x :thing/big true)}})",
                "(deduce {:assert #{(?t :thing/big true)} :when #{(?t :thing/kind :small) (?t :thing/size ?s)}})",
                "(deduce (?1 :thing/big true) (?1 :thing/size ?0) (?1 :thing/kind :small))",
                "(deduce (?~1 :thing/big true) (?~1 :thing/size ?~0) (?~1 :thing/kind :small))",
                "(deduce (?this :thing/big true) (?this :thing/size ?n) (?this :thing/kind :small))",
                "(deduce (?x :thing/big true) (?x :thing/size _) (?x :thing/kind :small))",
                "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/size ?m) (?x :thing/kind :small))",
                "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind ?k) (?k = :small))",
                "(deduce (?x :thing/big true) (?x :thing/size ?n) (?x :thing/kind ?k) (:small = ?k))",
                "(deduce (?x :thing/big ?b) (?x :thing/size ?n) (?x :thing/kind :small) (?b = true))",
            ],
        ),
        (
            "premises under `unless`, exchanged",
            vec![
                "(deduce (?x :thing/big true) (?x :thing/size ?n) (unless (?x :thing/kind :small)) (unless (?x :thing/other :o)))",
                "(deduce (?y :thing/big true) (unless (?y :thing/other :o)) (unless (?y :thing/kind :small)) (?y :thing/size ?m))",
            ],
        ),
        (
            "two variables tied by an equality",
            vec![
                "(deduce (?x :thing/big true) (?x :thing/kind ?k) (?x :thing/other ?k))",
                "(deduce (?x :thing/big true) (?x :thing/kind ?k) (?x :thing/other ?j) (?k = ?j))",
                "(deduce (?x :thing/big true) (?x :thing/kind ?k) (?x :thing/other ?j) (?j = ?k))",
            ],
        ),
        (
            "the entity a constant by an equality",
            vec![
                "(deduce (thing:1 :thing/big true) (thing:1 :thing/size ?n) (?n > 3))",
                "(deduce (?x :thing/big true) (?x :thing/size ?n) (?n > 3) (?x = thing:1))",
            ],
        ),
        (
            "a number written two ways",
            vec![
                "(deduce (?x :thing/big true) (?x :thing/size 1))",
                "(deduce (?x :thing/big true) (?x :thing/size 1.0))",
            ],
        ),
        (
            "inside a pattern: a variable used once, a rest, the order of fields",
            vec![
                "(deduce (?x :thing/big true) (?x :thing/code {:a ?a :b 1 ... _}))",
                "(deduce (?x :thing/big true) (?x :thing/code {:b 1 :a _ ... ?rest}))",
                "(deduce (?x :thing/big true) (?x :thing/code {:a _ :b 1}))",
            ],
        ),
        (
            "a keyword inside a pattern, written and tied by an equality",
            vec![
                "(deduce (?x :thing/big true) (?x :thing/code {:a :open}))",
                "(deduce (?x :thing/big true) (?x :thing/code {:a ?a}) (?a = :open))",
            ],
        ),
    ] {
        assert_eq!(ordinary(label, &spellings)?, 1, "{label}");
    }
    Ok(())
}

/// Spellings that say one thing and are two rules today (the review's,
/// and part 6's rows of two): they are two values as well. The value is
/// of the engine's canonical rule, so it makes nothing one that the
/// engine does not.
#[test]
fn spellings_that_are_two_rules_today_are_two_values() -> Result<()> {
    for (label, spellings, rules) in [
        (
            "a comparison read from its other side",
            vec![
                "(deduce (?x :thing/big true) (?x :thing/size ?n) (?n > 3))",
                "(deduce (?x :thing/big true) (?x :thing/size ?n) (3 < ?n))",
            ],
            2,
        ),
        (
            "the inputs of a sum exchanged",
            vec![
                "(deduce (?x :thing/size ?m) (?x :thing/size ?n) ({:of ?n :with 1} math/sum ?m))",
                "(deduce (?x :thing/size ?m) (?x :thing/size ?n) ({:of 1 :with ?n} math/sum ?m))",
            ],
            2,
        ),
        (
            "a number inside a pattern, written and tied by an equality",
            vec![
                "(deduce (?x :thing/big true) (?x :thing/code {:a 1}))",
                "(deduce (?x :thing/big true) (?x :thing/code {:a ?a}) (?a = 1))",
            ],
            2,
        ),
        (
            "a constant by an equality, in the core form's shape",
            vec![
                "(deduce {:when #{(?x :thing/size ?n) (?x :thing/kind :small)} :assert #{(?x :thing/big true)}})",
                "(deduce {:when #{(?x :thing/size ?n) (?x :thing/kind ?k) (?k = :small)} :assert #{(?x :thing/big true)}})",
                "(deduce {:when #{(?x :thing/size ?n) (?x :thing/kind ?k) (:small = ?k)} :assert #{(?x :thing/big true)}})",
            ],
            0,
        ),
    ] {
        let found = ordinary(label, &spellings)?;
        println!("SPIKE pairs, {label}: {found} rules today and by the value");
        if rules > 0 {
            assert_eq!(found, rules, "{label}");
        } else {
            assert!(found > 1, "{label}");
        }
    }
    Ok(())
}

/// Part 6's rows over rules about syntax, as today's lowering compiles
/// them: where the lowered rules are the same rules today they are the
/// same values, and where they are not (#1480, #1481) the values part
/// with them.
#[test]
fn rules_about_syntax_part_by_the_value_as_they_part_today() -> Result<()> {
    for (label, one, other, same) in [
        (
            "rule (a) with a name, other names",
            "(deduce (?f :syntax/expansion `(?t :todo/overdue true)) :name :app/overdue\n  \
             (?f :syntax/form `(app/overdue ?t)))",
            "(deduce (?form :syntax/expansion `(?todo :todo/overdue true)) :name :app/overdue\n  \
             (?form :syntax/form `(app/overdue ?todo)))",
            true,
        ),
        (
            "rule (a) with no name, other names",
            "(deduce (?f :syntax/expansion `(?t :todo/overdue true))\n  \
             (?f :syntax/form `(app/overdue ?t)))",
            "(deduce (?form :syntax/expansion `(?todo :todo/overdue true))\n  \
             (?form :syntax/form `(app/overdue ?todo)))",
            false,
        ),
        (
            "rule (b) with a name, other names and its struct in another order",
            "(deduce (?f :syntax/expansion `(app/do {:effect #{... (assert ?fact)} \
             :when #{... ?premise}})) :name :app/assert-each\n  \
             (?f :syntax/form `(app/assert-each #{... ?fact} ... ?premise)))",
            "(deduce (?g :syntax/expansion `(app/do {:when #{... ?p} \
             :effect #{... (assert ?each)}})) :name :app/assert-each\n  \
             (?g :syntax/form `(app/assert-each #{... ?each} ... ?p)))",
            true,
        ),
        (
            "a set pattern naming two members, in two orders",
            "(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/pair\n  \
             (?f :syntax/form `(app/pair #{(first ?a) (second ?b)})))",
            "(deduce (?f :syntax/expansion `(app/both ?a ?b)) :name :app/pair\n  \
             (?f :syntax/form `(app/pair #{(second ?b) (first ?a)})))",
            false,
        ),
    ] {
        let (one, other) = (names(&lowered(one)?)?, names(&lowered(other)?)?);
        assert_eq!(one.today == other.today, same, "{label}: today");
        assert_eq!(
            one.proposed == other.proposed,
            same,
            "{label}: by the value"
        );
        assert_eq!(
            one.listed == other.listed,
            same,
            "{label}: a call as the plain list"
        );
    }
    Ok(())
}

fn only(document: &str) -> Result<(Stored, String)> {
    let rule = rules(document)?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("no rule"))?;
    let value = Writer {
        layout: Layout::Proposed,
    }
    .rule(&rule.body)?;
    assert_eq!(
        names(slice::from_ref(&rule))?.proposed,
        vec![entity_of(&value)]
    );
    Ok((rule, shown(&value)))
}

/// What the value holds of the type a claim gives, and whether one text
/// under two claims is one value or two: in every case what the engine
/// says today. A type is in the value where a variable or a blank
/// stands at the relation, and for each member of a record a premise
/// reads; it is not there where a constant stands, where a record is
/// written, for a member not read, or for an enum's cases.
#[test]
fn one_text_under_two_claims_is_two_values_exactly_where_it_is_two_rules() -> Result<()> {
    let big = "(claim (:thing/big boolean) :xyz.thing/big)\n";
    let kind = "(claim (:thing/kind entity) :xyz.thing/kind)\n";
    let size = |of: &str| format!("(claim (:thing/size {of}) :xyz.thing/size)\n");
    let sized = |record: &str| format!("(claim (:thing/sized {record}) :xyz.thing/sized)\n");
    let state = |cases: &str| format!("(claim (:thing/state {cases}) :xyz.thing/state)\n");

    // A variable at the relation: two rules, two values, and the value
    // says the type at the read.
    let (typed, typed_value) = only(&format!("{big}{kind}{}{ORDINARY}", size("integer")))?;
    let (untyped, untyped_value) = only(&format!("{big}{kind}{}{ORDINARY}", size("any")))?;
    println!("SPIKE types, claimed integer: {typed_value}");
    println!("SPIKE types, claimed any: {untyped_value}");
    assert_ne!(typed.entity, untyped.entity);
    assert_ne!(typed_value, untyped_value);
    // The ordinary rule of the design's part 7: its stored body and its
    // value, in bytes, under each layout.
    let weighed = |layout: Layout| -> Result<usize> {
        Ok(bytes(&Writer { layout }.rule(&typed.body)?).len())
    };
    assert_eq!(
        (
            typed.body.len(),
            weighed(Layout::Proposed)?,
            weighed(Layout::TwoKinds)?
        ),
        (333, 219, 183)
    );
    assert!(
        typed_value.contains(":xyz.thing/size (int "),
        "{typed_value}"
    );
    assert!(!untyped_value.contains("int"), "{untyped_value}");
    // The value holds the relation the claim resolved the short name
    // to, and nothing of the short name.
    assert!(!typed_value.contains(":thing/size"), "{typed_value}");

    let same = |label: &str, one: String, other: String, expected: bool| -> Result<()> {
        let ((one, one_value), (other, other_value)) = (only(&one)?, only(&other)?);
        assert_eq!(one.entity == other.entity, expected, "{label}: today");
        assert_eq!(one_value == other_value, expected, "{label}: by the value");
        Ok(())
    };
    let constant = "(deduce (?x :thing/big true) (?x :thing/kind :small))";
    same(
        "a constant under a claim of `entity` and of `any`",
        format!("{big}(claim (:thing/kind entity) :xyz.thing/kind)\n{constant}"),
        format!("{big}(claim (:thing/kind any) :xyz.thing/kind)\n{constant}"),
        true,
    )?;
    let written = "(deduce (?c :thing/sized {:size ?n}) (?c :thing/size ?n))";
    same(
        "a record written under two types of its member",
        format!("{}{}{written}", size("integer"), sized("{:size integer}")),
        format!("{}{}{written}", size("integer"), sized("{:size any}")),
        true,
    )?;
    let read = "(deduce (?c :thing/big true) (?c :thing/sized {:size ?n}) (?n > 3))";
    same(
        "a record read, with a member the premise does not read",
        format!("{big}{}{read}", sized("{:size integer}")),
        format!("{big}{}{read}", sized("{:size integer :label text}")),
        true,
    )?;
    same(
        "a record read under two types of the member read",
        format!("{big}{}{read}", sized("{:size integer}")),
        format!("{big}{}{read}", sized("{:size any}")),
        false,
    )?;
    let cases = "(deduce (?x :thing/big true) (?x :thing/state ?s) (?y :thing/state ?s))";
    same(
        "an enum of other cases",
        format!("{big}{}{cases}", state("[:todo :done]")),
        format!("{big}{}{cases}", state("[:open :shut :ajar]")),
        true,
    )?;
    same(
        "an enum and no enum",
        format!("{big}{}{cases}", state("[:todo :done]")),
        format!("{big}{}{cases}", state("entity")),
        true,
    )?;
    Ok(())
}

/// Which of the spellings the writer gives the notation reads today, as
/// a rule: the construct table's third column. A spelling read is
/// checked no further here; the round trip does not go through the
/// notation.
#[test]
fn which_of_the_spellings_the_notation_reads_today() -> Result<()> {
    let reads = |text: &str| -> bool {
        rules(&format!("{CLAIMS}{text}")).is_ok_and(|rules| rules.len() == 1)
    };
    let mut wrong = Vec::new();
    for (label, text, expected) in [
        (
            "a rule as a call of one struct, keyword keys",
            "(deduce {:when #{(?x :thing/size ?n) (?x :thing/kind :small)} :assert #{(?x :thing/big true)}})",
            true,
        ),
        (
            "the same with text keys, as the value has them",
            "(deduce {\"when\" #{(?x :thing/size ?n) (?x :thing/kind :small)} \"assert\" #{(?x :thing/big true)}})",
            false,
        ),
        (
            "variables named by numbers",
            "(deduce {:when #{(?0 :thing/size ?1) (?0 :thing/kind :small)} :assert #{(?0 :thing/big true)}})",
            true,
        ),
        (
            "a relation by its full name",
            "(deduce {:when #{(?0 :xyz.thing/kind :small)} :assert #{(?0 :xyz.thing/big true)}})",
            false,
        ),
        (
            "a type with the value it types, as a claim's head gives it",
            "(deduce {:when #{(?0 :xyz.thing/size (int _))} :assert #{(?0 :xyz.thing/big (boolean true))}})",
            false,
        ),
        (
            "`unless` among the premises of the struct",
            "(deduce {:when #{(?0 :thing/size ?1) (unless (?0 :thing/kind :small))} :assert #{(?0 :thing/big true)}})",
            true,
        ),
        (
            "a struct pattern with a rest",
            "(deduce {:when #{(?0 :thing/code {:a ?1 ... _})} :assert #{(?0 :thing/big true)}})",
            true,
        ),
        (
            "a formula as its word and one struct of its cells",
            "(deduce {:when #{(?0 :thing/size ?1) (math/sum {:of ?1 :with 1 :is ?2})} :assert #{(?0 :thing/size ?2)}})",
            false,
        ),
        (
            "a formula as the notation writes it",
            "(deduce {:when #{(?0 :thing/size ?1) ({:of ?1 :with 1} math/sum ?2)} :assert #{(?0 :thing/size ?2)}})",
            true,
        ),
        (
            "a constraint as its word and one struct of its cells",
            "(deduce {:when #{(?0 :thing/size ?1) (> {:of ?1 :with 3})} :assert #{(?0 :thing/big true)}})",
            false,
        ),
        (
            "a constraint as the notation writes it",
            "(deduce {:when #{(?0 :thing/size ?1) (?1 > 3)} :assert #{(?0 :thing/big true)}})",
            true,
        ),
        (
            "a variable with its type",
            "(deduce {:when #{((entity ?0) :thing/size ?1)} :assert #{(?0 :thing/size ?1)}})",
            false,
        ),
        (
            "a read's options as a struct",
            "(deduce {:when #{(?0 :thing/size ?1 {:in :session})} :assert #{(?0 :thing/size ?1)}})",
            false,
        ),
        (
            "a read's layer as the notation writes it",
            "(deduce {:when #{(?0 :thing/size ?1 :in :session)} :assert #{(?0 :thing/size ?1)}})",
            true,
        ),
        (
            "a concept premise as `match`",
            "(deduce {:when #{(match {:with {:#0 {:the \"xyz.thing/size\"}}} {:#0 ?1 :this ?0})} :assert #{(?0 :thing/size ?1)}})",
            false,
        ),
    ] {
        println!("SPIKE the notation reads {label}: {}", reads(text));
        if reads(text) != expected {
            wrong.push(label);
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
    Ok(())
}
