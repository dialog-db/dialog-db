//! A rule that says a number is one rule however the number was written, and
//! rules that say different numbers are different ones (#1006, #1045).

use super::*;
use std::collections::BTreeMap;

/// Stands where a number is put, in the text of a rule.
const HERE: u128 = 424_242;

/// Every place a rule may say a number in.
const PLACES: [(&str, &str); 17] = [
    (
        "a value read",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is 424242})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "in a record read",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is {:n 424242 ... _}})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "a key of a record read",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is {424242 ?1 ... _}})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is ?1})}})",
    ),
    (
        "in a tuple read",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is [424242 ?1]})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is ?1})}})",
    ),
    (
        "in a list read",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is `(424242 ?1)})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is ?1})}})",
    ),
    (
        "in a set, a constant",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is '#{1000 424242}})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "in a constant deeper",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is '(f [{:a 424242}])})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "an optional value",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is (option 424242)})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "what a variable equals",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/= 424242)} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "a bound above",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/<= 424242)} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "a bound below, first",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1}) (424242 dialog/< ?1)} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "an operand",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1}) ({:of ?1 :with 424242} dialog/math-sum ?2)} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is ?2})}})",
    ),
    (
        "what a formula gives",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1}) (?1 dialog/text-length 424242)} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "under unless",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is ?1}) (unless (?1 dialog/= 424242))} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is true})}})",
    ),
    (
        "a value concluded",
        "(deduce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is true})} :assert #{(_ dialog/claim-one {:the :c/d :of ?0 :is 424242})}})",
    ),
    (
        "a value asserted",
        "(induce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is true})} :assert #{(:memory dialog/claim-one {:the :c/d :of ?0 :is 424242})} :on :a/b})",
    ),
    (
        "a value retracted",
        "(induce {:when #{(:memory dialog/claim-one {:the :a/b :of ?0 :is true})} :retract #{(:memory dialog/claim-one {:the :c/d :of ?0 :is {:n 424242}})} :on :a/b})",
    ),
];

/// Numbers, each by its exact value: what is said of it in one line of digits,
/// and the values that spell it. Those next to 2^53 are where a number
/// read as a float is rounded to its neighbour, and those next to 2^24 where the
/// `float:32` of an earlier release did.
fn numbers() -> BTreeMap<String, Vec<Value>> {
    let mut numbers: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    let whole = [
        0,
        1,
        5,
        (1 << 24) - 1,
        1 << 24,
        (1 << 24) + 1,
        (1 << 53) - 1,
        1 << 53,
        (1 << 53) + 1,
        (1 << 53) + 2,
        i128::from(u64::MAX),
        i128::MAX,
    ];
    for number in whole {
        for signed in [number, -number] {
            let spelt = numbers.entry(signed.to_string()).or_default();
            spelt.push(Value::SignedInt(signed));
            if let Ok(natural) = u128::try_from(signed) {
                spelt.push(Value::UnsignedInt(natural));
            }
        }
    }
    let large = u128::MAX;
    numbers.insert(large.to_string(), vec![Value::UnsignedInt(large)]);
    let floats = [
        0.0,
        -0.0,
        1.0,
        -1.0,
        5.0,
        5.5,
        -5.5,
        0.1,
        f64::from(0.1_f32),
        16_777_215.0,
        16_777_216.0,
        16_777_217.0,
        9_007_199_254_740_991.0,
        9_007_199_254_740_992.0,
        9_007_199_254_740_994.0,
        -9_007_199_254_740_992.0,
        1e300,
        f64::MIN_POSITIVE,
    ];
    for float in floats {
        // Rust writes every digit of a float, and the sign of a zero.
        let digits = match float == 0.0 {
            true => "0".to_string(),
            false => format!("{float}"),
        };
        numbers.entry(digits).or_default().push(Value::Float(float));
    }
    numbers
}

/// `rule` with `number` where [`HERE`] stands.
fn saying(rule: &Value, number: &Value) -> Value {
    let mut parts = Vec::new();
    collect(rule, &mut parts);
    let here = Value::UnsignedInt(HERE);
    let mut at = parts
        .iter()
        .position(|part| *part == here)
        .expect("a place");
    replaced(rule, number, &mut at).expect("a rule")
}

/// In every place a number may stand, two rules have one body and one
/// identity where their numbers are one by exact value, and else neither. A
/// rule read back says the number, and is the same rule again.
#[dialog_common::test]
fn it_is_one_rule_for_one_number_and_another_for_another() {
    let numbers = numbers();
    let spelt: usize = numbers.values().map(Vec::len).sum();
    assert!(
        spelt > numbers.len() + 20,
        "several spellings of one number"
    );
    for (place, text) in PLACES {
        let rule = value(text);
        let mut bodies: BTreeMap<Vec<u8>, &str> = BTreeMap::new();
        let mut identities = BTreeSet::new();
        for (digits, spellings) in &numbers {
            let mut said: Option<Value> = None;
            for number in spellings {
                let definition = Definition::read(&saying(&rule, number))
                    .unwrap_or_else(|error| panic!("{place}, {number:?}: {error}"));
                let canonical = definition.canonical().expect("a canonical value");
                let Value::Composite(body) = &canonical else {
                    panic!("a composite");
                };
                // What was stored is read by its bytes.
                let bytes = body.to_bytes().to_vec();
                let stored = Composite::from_bytes(&bytes).expect("a value");
                let read = Definition::read(&Value::Composite(stored)).expect("a definition");
                assert_eq!(
                    read.canonical().as_ref(),
                    Ok(&canonical),
                    "{place}, {number:?}"
                );
                match &said {
                    None => {
                        let other = bodies.insert(bytes, digits);
                        assert_eq!(other, None, "{place}: {digits} is another number");
                        identities.insert(canonical.reference().to_string());
                        said = Some(canonical);
                    }
                    Some(first) => {
                        assert!(
                            bodies.contains_key(&bytes),
                            "{place}: {number:?} of {digits}"
                        );
                        assert_eq!(&canonical, first, "{place}: {number:?} of {digits}");
                        assert_eq!(canonical.reference(), first.reference());
                    }
                }
            }
        }
        assert_eq!(identities.len(), numbers.len(), "{place}");
    }
}

/// A definition says a number as it was given and rounds none: it does not
/// know that the field it concludes is a `float`, which holds 2^53 + 1 as
/// 2^53. The two are one rule where who builds the definition rounds first.
#[dialog_common::test]
fn it_leaves_the_rounding_to_who_knows_the_field() {
    let concluded = PLACES
        .iter()
        .find(|(place, _)| *place == "a value concluded")
        .map(|(_, text)| value(text))
        .expect("a place");
    let of = |number: Value| {
        Definition::read(&saying(&concluded, &number))
            .expect("a definition")
            .canonical()
            .expect("a canonical value")
    };
    let (held, written) = (1u128 << 53, (1u128 << 53) + 1);
    assert_ne!(
        of(Value::UnsignedInt(written)),
        of(Value::UnsignedInt(held))
    );
    let rounded = Value::Float(written as f64);
    assert_eq!(of(rounded), of(Value::UnsignedInt(held)));
}
