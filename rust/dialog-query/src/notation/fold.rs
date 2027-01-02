//! The name of the relation a fold's rule concludes, made from the rule
//! itself, so whoever holds the rule can tell whether the name is its own.
//!
//! The notation stores the fold a premise reads, `(?b :board/score*
//! (count ?n))`, as a rule of its own under `dialog.n.f.<hash>/count`,
//! and every premise folding one read alike reads that relation. The rows
//! a head holds, `(?l :app/list {:items [... (distinct ?t)]})`, are stored so too,
//! as the list or the set of them under each row above. The hash
//! is of the rule's body with the name itself held out ([`name`]): what
//! it reads, by which attribute, member, key, layer and type, and how it
//! folds. A rule that says anything else has another name, so a rule
//! stored under a fold's name that is not that fold is told from its
//! bytes alone ([`names`]), whoever wrote it.

use dialog_corpus::{Composite, Value};

use super::FOLDED;
use crate::DeductiveRule;
use crate::attribute::{AttributeDescriptor, The};
use crate::rule::DeduceDescriptor;

/// The words a fold folds by, each the name of its relation. A view that
/// shows the greatest or the least of what several reads find lays the rule
/// that gathers it, `dialog.n.f.<hash>/max`.
const WORDS: [&str; 5] = ["count", "distinct", "list", "max", "min"];

/// The relation that stands for the fold's own in what is hashed.
const HELD_OUT: &str = "dialog.n.f/own";

/// Whether `attribute` is of the family of the folds the notation stores,
/// `dialog.n.f.<hash>/count`.
pub fn is_fold(attribute: &str) -> bool {
    attribute
        .strip_prefix(FOLDED)
        .is_some_and(|rest| rest.starts_with('.') && rest.contains('/'))
}

/// The relation the fold `rule` is concludes, `dialog.n.f.<hash>/count`,
/// made from its body with whatever relation it concludes held out.
/// `None` for a rule that is no fold of one relation by a word of
/// [`WORDS`].
///
/// A stored format: a branch refuses a fold under any other name
/// ([`names`]), so one that names folds otherwise has to go on taking the
/// names this gives, or every count, set and list stored before answers
/// nothing.
pub fn name(rule: &DeductiveRule) -> Option<String> {
    Fold::of(rule)?.name()
}

/// Whether `rule` concludes the relation named for it, the one [`name`]
/// gives.
pub fn names(rule: &DeductiveRule) -> bool {
    let Some(fold) = Fold::of(rule) else {
        return false;
    };
    let concludes = fold.concludes.clone();
    fold.name() == Some(concludes)
}

/// `family` and the first 128 bits of `hash` in lowercase base 32, no
/// padding: `dialog.n.f.<26 characters>`.
pub fn domain(family: &str, hash: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut domain = format!("{family}.");
    let mut held: u32 = 0;
    let mut bits = 0;
    for byte in hash.iter().take(16) {
        held = (held << 8) | u32::from(*byte);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            domain.push(char::from(ALPHABET[((held >> bits) & 31) as usize]));
        }
    }
    if bits > 0 {
        domain.push(char::from(ALPHABET[((held << (5 - bits)) & 31) as usize]));
    }
    domain
}

/// A rule that folds one relation, as its head says it.
struct Fold {
    /// The relation it concludes.
    concludes: String,
    /// The word it folds by.
    word: String,
    /// The rule, [`HELD_OUT`] concluded in place of its own relation.
    held_out: DeduceDescriptor,
}

impl Fold {
    /// `rule` as a fold: one conclusion, folded by a word of [`WORDS`].
    fn of(rule: &DeductiveRule) -> Option<Fold> {
        let mut held_out = rule.definition()?;
        let [write] = held_out.deduce.assert.as_mut_slice() else {
            return None;
        };
        let word = write.fold.as_ref()?.apply.to_string();
        if !WORDS.contains(&word.as_str()) {
            return None;
        }
        let The::Relation(concludes) = write.attribute.the() else {
            return None;
        };
        let concludes = concludes.to_string();
        let mut attribute = AttributeDescriptor::new(
            HELD_OUT.parse().ok()?,
            "",
            write.attribute.cardinality(),
            write.attribute.content_type(),
        );
        if let Some(layer) = write.attribute.layer() {
            attribute = attribute.in_layer(layer.clone());
        }
        write.attribute = attribute;
        Some(Fold {
            concludes,
            word,
            held_out,
        })
    }

    /// The relation named for it: by its definition, which tells apart
    /// whatever answers differently, and is one for every order its premises
    /// are written in and whatever its variables are called.
    fn name(self) -> Option<String> {
        let rule = self.held_out.compile().ok()?;
        let body = rule.stored().reference().as_bytes().to_vec();
        let framed = [Value::String("fold rule".to_string()), Value::Bytes(body)];
        let reference = Value::from(Composite::tuple(framed).ok()?).reference();
        let domain = domain(FOLDED, reference.as_bytes().as_slice());
        Some(format!("{domain}/{}", self.word))
    }
}

#[cfg(test)]
mod tests {
    use super::{is_fold, name, names};
    use crate::DeductiveRule;
    use crate::rule::DeduceDescriptor;
    use anyhow::Result;
    use serde_json::{Value as Json, json};
    use std::collections::BTreeSet;

    /// The fold concluding `the` of what `premises` read, by `word`.
    fn folding(the: &str, word: &str, premises: Json) -> Result<DeductiveRule> {
        Ok(serde_json::from_value::<DeduceDescriptor>(json!({
            "deduce": [{
                "attribute": {"the": the, "cardinality": "one"},
                "of": {"?": {"name": "this"}},
                "is": {"?": {"name": "v"}},
                "fold": {"apply": word}
            }],
            "when": premises
        }))?
        .compile()?)
    }

    /// A read of `attribute` by `value`.
    fn read(attribute: &str, cardinality: &str, value: Json) -> Json {
        json!({
            "assert": {"the": {"symbol:": attribute}, "cardinality": cardinality},
            "where": {"of": {"?": {"name": "this", "type": {"type": {"entity": {}}}}}, "is": value}
        })
    }

    fn typed(kind: &str) -> Json {
        json!({"?": {"name": "v", "type": {"type": {kind: {}}}}})
    }

    const ANY: &str = "dialog.n.f.a/count";

    /// The fold `premises` make by `count`, under the name made from it.
    fn own(premises: Json) -> Result<DeductiveRule> {
        let the = name(&folding(ANY, "count", premises.clone())?).expect("it is a fold");
        folding(&the, "count", premises)
    }

    /// A variable that stands in one place alone, the key of a read of a
    /// whole collection, is stored with no name: the rule read back is the
    /// fold its name says all the same.
    #[dialog_common::test]
    fn it_names_a_fold_alike_before_it_is_stored_and_after() -> Result<()> {
        let whole = |key: Json| {
            json!([{
                "assert": {"the": {"domain": "app.w", "keyed": "dictionary"}, "cardinality": "many"},
                "where": {
                    "of": {"?": {"name": "this", "type": {"type": {"entity": {}}}}},
                    "is": typed("text"),
                    "key": key
                }
            }])
        };
        let rule = own(whole(json!({"?": {"name": "k"}})))?;
        let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
        assert_ne!(
            rule.descriptor(),
            stored.descriptor(),
            "the key's variable loses its name"
        );
        assert!(names(&rule) && names(&stored));
        assert_eq!(
            name(&own(whole(json!({"?": {}})))?),
            name(&rule),
            "it is `_`"
        );
        // Bound to the value it is another read.
        assert_ne!(name(&own(whole(typed("text")))?), name(&rule));
        Ok(())
    }

    #[dialog_common::test]
    fn it_names_a_fold_by_its_rule_and_by_nothing_else() -> Result<()> {
        let text = json!([read("app.w/v", "many", typed("text"))]);
        let rule = own(text.clone())?;
        assert!(names(&rule));
        assert!(
            !names(&folding(ANY, "count", text.clone())?),
            "another name"
        );
        // The name is part of what a replica stores: it never moves.
        assert_eq!(
            name(&rule).as_deref(),
            Some("dialog.n.f.tt7ww3igf3izhjcm2h73kswjiq/count"),
            "a stored fold keeps its name"
        );
        // A stored body keeps no name its author wrote.
        let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
        assert!(names(&stored));
        assert_eq!(name(&stored), name(&rule));
        // What is read, by which type and how it is folded each make
        // another fold.
        let mut folds = vec![name(&rule)];
        for premises in [
            json!([read("app.w/v", "many", json!({"?": {"name": "v"}}))]),
            json!([read("app.w/v", "many", typed("int"))]),
            json!([read("app.w/v", "one", typed("text"))]),
            json!([read("app.w/u", "many", typed("text"))]),
            json!([
                read("app.w/v", "many", typed("text")),
                read("app.w/z", "one", json!({"?": {"name": "z"}}))
            ]),
        ] {
            folds.push(name(&folding(ANY, "count", premises)?));
        }
        // Which variable the head is about, too.
        let (this, other) = (json!({"?": {"name": "this"}}), json!({"?": {"name": "o"}}));
        for (subject, beside) in [(&this, &other), (&other, &this)] {
            let mut of = read("app.w/v", "many", json!({"?": {"name": "v"}}));
            of["where"]["of"] = subject.clone();
            let mut to = read("app.w/z", "many", beside.clone());
            to["where"]["of"] = subject.clone();
            folds.push(name(&folding(ANY, "count", json!([of, to]))?));
        }
        let several = folds.len();
        folds.sort();
        folds.dedup();
        assert_eq!(folds.len(), several, "{folds:?}");
        Ok(())
    }

    /// What is gathered by another word is another fold, and a rule that
    /// answers another thing under its name is none.
    #[dialog_common::test]
    fn it_names_a_fold_by_each_of_its_words() -> Result<()> {
        let read = |the: &str| json!([read(the, "many", typed("int"))]);
        let mut given = BTreeSet::new();
        for word in super::WORDS.into_iter().filter(|word| *word != "list") {
            let the = name(&folding(ANY, word, read("app.w/v"))?).expect("it is a fold");
            assert!(is_fold(&the) && the.ends_with(&format!("/{word}")), "{the}");
            let rule = folding(&the, word, read("app.w/v"))?;
            let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
            assert!(names(&rule) && names(&stored), "{the}");
            assert!(!names(&folding(&the, word, read("app.w/u"))?), "{the}");
            given.insert(the);
        }
        assert_eq!(given.len(), 4, "{given:?}");
        Ok(())
    }

    /// Two pairs of variables, each pair one equality of a typed side and an
    /// untyped one, are told apart by which is typed alone: whichever
    /// variable is called what, the fold has one name, and its body read back
    /// has it. With one key for both sides, which side is typed was lost, and
    /// the writings had several names, some refused by the branch that stored
    /// them.
    #[dialog_common::test]
    fn it_names_a_fold_of_a_typed_and_an_untyped_side_one_way() -> Result<()> {
        let var = |name: &str| json!({"?": {"name": name}});
        let entity = |name: &str| json!({"?": {"name": name, "type": {"type": {"entity": {}}}}});
        let reads = |the: &str, of: Json, is: Json| {
            json!({
                "assert": {"the": {"symbol:": the}, "cardinality": "many"},
                "where": {"of": of, "is": is}
            })
        };
        let all = ["a", "b", "c", "d"];
        let mut orders: Vec<Vec<&str>> = vec![Vec::new()];
        for name in all {
            orders = orders
                .iter()
                .flat_map(|order| {
                    (0..=order.len()).map(move |at| {
                        let mut order = order.clone();
                        order.insert(at, name);
                        order
                    })
                })
                .collect();
        }
        assert_eq!(orders.len(), 24);
        for relation in 0..20 {
            let mut given = BTreeSet::new();
            for order in &orders {
                let mut when = vec![read("log/v", "many", var("v"))];
                for (one, other) in [(0, 2), (2, 0), (1, 3), (3, 1)] {
                    let the = format!("log/to{relation}");
                    when.push(reads(&the, var(order[one]), var(order[other])));
                }
                for (at, number) in [json!(1), json!(1), json!(1.0), json!(1.0)]
                    .into_iter()
                    .enumerate()
                {
                    when.push(reads("log/n", var(order[at]), number));
                }
                for (one, other) in [(0, 1), (2, 3)] {
                    when.push(json!({
                        "assert": "==",
                        "where": {"this": entity(order[one]), "is": var(order[other])}
                    }));
                }
                let rule = own(json!(when))?;
                let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
                assert!(names(&stored), "log/to{relation}, {order:?}");
                given.insert(name(&rule));
            }
            assert_eq!(given.len(), 1, "log/to{relation}: {given:?}");
        }
        Ok(())
    }

    /// A fold whose body holds an equality of one variable, or of two that
    /// nothing tells apart, keeps its name: a branch takes a stored fold under
    /// no other.
    #[dialog_common::test]
    fn it_names_a_fold_with_an_equality_as_it_did() -> Result<()> {
        let var = |name: &str| json!({"?": {"name": name}});
        let equal = |is: Json| json!({"assert": "==", "where": {"this": var("b"), "is": is}});
        let mut given = Vec::new();
        for is in [json!(1), json!("a"), var("v")] {
            let read = read("app.w/v", "many", var("v"));
            given.push(name(&own(json!([read, equal(is)]))?).unwrap_or_default());
        }
        assert_eq!(
            given,
            [
                "dialog.n.f.43heb37fvl5c6yasldev2b4764/count",
                "dialog.n.f.mziucnkra4tcxs4m72ckpsm3aq/count",
                "dialog.n.f.asvahvs4za2ly4podioi2725au/count",
            ]
        );
        Ok(())
    }

    #[dialog_common::test]
    fn it_tells_the_family_by_whole_segments() {
        assert!(is_fold("dialog.n.f.abc/count"));
        for other in [
            "dialog.n.f/count",
            "dialog.n.fx.abc/count",
            "dialog.n.c.abc/rank",
            "app.w/v",
        ] {
            assert!(!is_fold(other), "{other}");
        }
    }
}
