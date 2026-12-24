//! The version of the canonical core form, as decided on 2026-12-24
//! (`design-clauses.md`, "Where the version stands"): it stands inside
//! what is hashed, it is readable in the identifier in a lexical
//! encoding, and a definition's version is the lowest that can say it.
//!
//! As confirmed with the maintainer on 2026-12-24:
//!
//! - In the form, the entry `"version"` of the definition's struct, the
//!   text the identifier spells it by:
//!   `(deduce {"version" "1" "assert" #{…} "when" #{…}})`.
//! - The identifier is the word the form opens with, the version and
//!   the reference of the form, with `:` between: `deduce:1:4i6w1q…`,
//!   `induce:1:…`, `claim:1:…`.
//! - The version is written in `0` to `9` and `a` to `y`, in the order
//!   of their bytes, and `z` says another character follows: `y`, then
//!   `z0`, and after `zy`, `zz0`. No spelling is the beginning of
//!   another, so the versions sort as bytes whatever follows them, and
//!   there is no highest. The first version is `1`; `0` is not used.
//! - An entity sits in the entity index as its bytes, so the
//!   definitions of one kind and one version are one range.
//! - The lowest version that can say a definition is the highest of the
//!   versions its constructs came in ([`lowest`]). A construct added
//!   later raises the version of the definitions that use it and of no
//!   other, so an older replica reads off the identifier that it cannot
//!   read the definition.

use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::str::FromStr;

use anyhow::{Result, anyhow, bail};
use base58::ToBase58;
use dialog_corpus::{Composite, Entity, Value};

use ipld_core::ipld::Ipld;

use super::read::Reader;
use super::value::{Form, Layout, bytes, call, form, map, set, shown, text, word};
use super::write::Writer;
use super::{Outcome, corpus, outcome};

/// The first version of the canonical core form.
pub const FIRST: u64 = 1;

/// The characters a version is spelled in, in the order of their bytes.
/// `z`, which follows them all, says another character follows.
const DIGITS: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxy";

/// A version as the identifier and the form spell it.
pub fn spelled(version: u64) -> String {
    let base = DIGITS.len() as u64;
    let mut spelled = "z".repeat((version / base) as usize);
    spelled.push(DIGITS[(version % base) as usize] as char);
    spelled
}

/// The version a spelling says, where it is one.
pub fn version(spelled: &str) -> Option<u64> {
    let last = spelled.trim_start_matches('z');
    let more = (spelled.len() - last.len()) as u64;
    let [digit] = last.as_bytes() else {
        return None;
    };
    let at = DIGITS.iter().position(|known| known == digit)? as u64;
    Some(more * DIGITS.len() as u64 + at)
}

/// The version each construct that is not of the first version came in:
/// the option of a read it is spelled by. `by` is the one construct
/// added since the spike began (`feat/syntax-rule-told-by-entity`), and
/// stands here for any addition.
const ADDED: [(&str, u64); 1] = [("by", 2)];

/// Why a definition is not read.
#[derive(Debug, PartialEq)]
pub enum Refusal {
    /// The form holds no version.
    Unversioned,
    /// The form is of a version this reader does not know. The
    /// definition is kept and not run.
    Unknown { version: u64 },
    /// The identifier says one version and the form holds another.
    Forged { named: u64, held: u64 },
    /// The identifier is not the reference of the form.
    Misnamed,
    /// The text is no identifier of a definition.
    Unreadable,
}

impl Display for Refusal {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        write!(f, "{self:?}")
    }
}

impl Error for Refusal {}

fn parts(layout: Layout, rule: &Value) -> Result<(Value, Vec<(Value, Value)>)> {
    let Form::Call(parts) = form(layout, rule) else {
        bail!("a definition is a call");
    };
    let [operator, held] = parts.as_slice() else {
        bail!("a definition is a word and a struct");
    };
    let Form::Map(entries) = form(layout, held) else {
        bail!("a definition holds a struct");
    };
    Ok((operator.clone(), entries))
}

/// `rule` with `version` in its struct.
pub fn stamped(layout: Layout, rule: &Value, version: u64) -> Result<Value> {
    let (operator, mut entries) = parts(layout, rule)?;
    entries.retain(|(key, _)| key != &text("version"));
    entries.push((text("version"), text(&spelled(version))));
    call(layout, vec![operator, map(entries)?])
}

/// The version `rule` holds.
pub fn held(layout: Layout, rule: &Value) -> Result<u64, Refusal> {
    let (_, entries) = parts(layout, rule).map_err(|_| Refusal::Unversioned)?;
    entries
        .iter()
        .find_map(|(key, value)| match value {
            Value::String(spelled) if key == &text("version") => version(spelled),
            _ => None,
        })
        .ok_or(Refusal::Unversioned)
}

/// The identifier of a definition: the word its form opens with, the
/// version its form holds, and the reference of the form.
pub fn identifier(layout: Layout, stamped: &Value) -> Result<String> {
    let (operator, _) = parts(layout, stamped)?;
    let scheme = word(&operator).ok_or_else(|| anyhow!("a definition opens with a word"))?;
    Ok(format!(
        "{scheme}:{}:{}",
        spelled(held(layout, stamped)?),
        stamped.reference().as_bytes().to_base58()
    ))
}

/// The kind, the version and the reference's digits an identifier
/// names, read from its text alone.
pub fn named(identifier: &str) -> Result<(&str, u64, &str), Refusal> {
    let mut parts = identifier.splitn(3, ':');
    let (Some(scheme), Some(spelled), Some(digits)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(Refusal::Unreadable);
    };
    let version = version(spelled).ok_or(Refusal::Unreadable)?;
    Ok((scheme, version, digits))
}

/// Whether a reader that knows the versions up to `known` reads the
/// definition `form` stored under `identifier`. A definition of a later
/// version is refused as [`Refusal::Unknown`] once its identifier is
/// seen to be its form's own, so what is kept is known to be whole.
pub fn checked(layout: Layout, identifier: &str, form: &Value, known: u64) -> Result<(), Refusal> {
    let (_, named_version, _) = named(identifier)?;
    let held = held(layout, form)?;
    if named_version != held {
        return Err(Refusal::Forged {
            named: named_version,
            held,
        });
    }
    if self::identifier(layout, form).ok().as_deref() != Some(identifier) {
        return Err(Refusal::Misnamed);
    }
    if held < FIRST || held > known {
        return Err(Refusal::Unknown { version: held });
    }
    Ok(())
}

/// The premises of a rule, those under `unless` among them.
fn premises(layout: Layout, rule: &Value) -> Result<Vec<Value>> {
    let (_, entries) = parts(layout, rule)?;
    let mut premises = Vec::new();
    for (key, value) in entries {
        if key != text("when") {
            continue;
        }
        let Form::Set(members) = form(layout, &value) else {
            bail!("`when` is a set");
        };
        for member in members {
            match form(layout, &member) {
                Form::Call(parts) if word(&parts[0]) == Some("unless") && parts.len() == 2 => {
                    premises.push(parts[1].clone())
                }
                _ => premises.push(member),
            }
        }
    }
    Ok(premises)
}

/// The options a read says, where `premise` is a read that says any.
fn options(layout: Layout, premise: &Value) -> Vec<(Value, Value)> {
    match form(layout, premise) {
        Form::Call(parts) if parts.len() == 4 => match form(layout, &parts[3]) {
            Form::Map(entries) => entries,
            _ => Vec::new(),
        },
        _ => Vec::new(),
    }
}

/// The lowest version that can say `rule`: the first, or the version
/// the latest of its constructs came in. A function of the form alone,
/// so every writer finds the same.
pub fn lowest(layout: Layout, rule: &Value) -> Result<u64> {
    let mut version = FIRST;
    for premise in premises(layout, rule)? {
        for (key, _) in options(layout, &premise) {
            for (option, came) in ADDED {
                if key == text(option) {
                    version = version.max(came);
                }
            }
        }
    }
    Ok(version)
}

/// Whether `premise` ties a variable to a number by an equality, which
/// the decision of 2026-12-24 ("Through the type") lifts into the read.
fn ties_a_number(layout: Layout, premise: &Value) -> bool {
    let Form::Call(parts) = form(layout, premise) else {
        return false;
    };
    let [operator, cells] = parts.as_slice() else {
        return false;
    };
    if word(operator) != Some("==") {
        return false;
    }
    let Form::Map(cells) = form(layout, cells) else {
        return false;
    };
    let number = |value: &Value| {
        matches!(
            value,
            Value::UnsignedInt(_) | Value::SignedInt(_) | Value::Float(_)
        )
    };
    let variable = |value: &Value| word(value).is_some_and(|word| word.starts_with('?'));
    cells.iter().any(|(_, value)| number(value)) && cells.iter().any(|(_, value)| variable(value))
}

/// The values of the corpus under the decided layout, each with the
/// kind of its rule.
pub fn values() -> Result<Vec<(String, Value)>> {
    let layout = Layout::TwoKinds;
    Ok(corpus()?
        .iter()
        .filter_map(|rule| match outcome(rule, layout) {
            Outcome::Kept(_, value, _) => Some((rule.kind.clone(), value)),
            _ => None,
        })
        .collect())
}

/// One reference over every value of the corpus: it moves when any
/// value does.
fn digest(values: &[(String, Value)]) -> Result<String> {
    let mut entities: Vec<Value> = values
        .iter()
        .map(|(_, value)| text(&value.reference().as_bytes().to_base58()))
        .collect();
    entities.sort_by_key(bytes);
    entities.dedup();
    Ok(set(entities)?.reference().as_bytes().to_base58())
}

/// The digest of the corpus's values as they were before any construct
/// was added to the writer. A spelling that is added moves it only if
/// it moves a value a rule already had.
const CORPUS: &str = "6CDt2WXxYjPJrgKH3NxqdrNpQSAshwLukr5nJr4oFujt";

/// The version is in the value and in the identifier: every rule of
/// the corpus is of the first version; its identifier opens with the
/// word its form opens with and says the version in its text, is an
/// entity, and is its form's own; the same rule under two versions is
/// two identifiers that differ in the version and in the reference;
/// and the identifiers of one kind and one version are one range of
/// bytes, below every identifier of that kind's next version.
#[test]
fn the_version_is_in_the_value_and_readable_in_the_identifier() -> Result<()> {
    let layout = Layout::TwoKinds;
    let values = values()?;
    let mut ranges: std::collections::BTreeMap<String, (Vec<String>, Vec<String>)> =
        std::collections::BTreeMap::new();
    let mut plain = std::collections::BTreeSet::new();
    for (kind, value) in &values {
        assert_eq!(lowest(layout, value)?, FIRST);
        plain.insert(value.reference().as_bytes().to_base58());
        let one = stamped(layout, value, 1)?;
        let two = stamped(layout, value, 2)?;
        let (named_one, named_two) = (identifier(layout, &one)?, identifier(layout, &two)?);
        Entity::from_str(&named_one).map_err(|error| anyhow!("{named_one}: {error}"))?;
        let (scheme, version, digits) = named(&named_one)?;
        assert_eq!((scheme, version), (kind.as_str(), 1));
        assert!(named_one.starts_with(&format!("{kind}:1:")));
        assert_eq!(held(layout, &one), Ok(1));
        assert_eq!(checked(layout, &named_one, &one, FIRST), Ok(()));
        assert_ne!(digits, named(&named_two)?.2, "the version is hashed");
        let (first, second) = ranges.entry(kind.clone()).or_default();
        first.push(named_one);
        second.push(named_two);
    }
    let mut identifiers = 0;
    let mut example = String::new();
    for (kind, (first, second)) in &mut ranges {
        first.sort();
        second.sort();
        assert!(
            first.last() < second.first(),
            "{kind}: one version, one range"
        );
        first.dedup();
        identifiers += first.len();
        example = first[0].clone();
    }
    assert_eq!(
        ranges.keys().map(String::as_str).collect::<Vec<_>>(),
        ["deduce", "induce"]
    );
    assert_eq!(
        identifiers,
        plain.len(),
        "a version parts no two values and joins none"
    );
    println!(
        "SPIKE version: {} rules, {identifiers} identifiers, e.g. {example}",
        values.len()
    );
    Ok(())
}

/// A version is spelled in `0` to `9` and `a` to `y`, and `z` says
/// another character follows. The spellings sort as bytes in the order
/// of the versions, with whatever follows them, across each place a
/// character is added; no spelling is the beginning of another; each is
/// read back as the version it spells, and nothing else is read.
#[test]
fn a_version_sorts_as_bytes_and_has_no_highest() -> Result<()> {
    assert_eq!(
        [1, 9, 10, 34, 35, 69, 70, 105].map(spelled),
        ["1", "9", "a", "y", "z0", "zy", "zz0", "zzz0"]
    );
    let layout = Layout::TwoKinds;
    let (_, value) = &values()?[0];
    let mut before: Option<(String, String)> = None;
    for at in 0..=1500 {
        let spelling = spelled(at);
        assert_eq!(version(&spelling), Some(at));
        // The reference differs from version to version, so the order
        // of two identifiers is the order of their versions only if
        // the version decides it before the reference is reached.
        let name = identifier(layout, &stamped(layout, value, at)?)?;
        if let Some((earlier, named_earlier)) = &before {
            assert!(earlier.as_bytes() < spelling.as_bytes());
            assert!(
                named_earlier.as_bytes() < name.as_bytes(),
                "{named_earlier} {name}"
            );
            assert!(!spelling.starts_with(earlier.as_str()));
            assert!(!earlier.starts_with(spelling.as_str()));
        }
        before = Some((spelling, name));
    }
    for unread in ["", "z", "10", "A", "zz", "1z", "z-", "é"] {
        assert_eq!(version(unread), None, "{unread}");
    }
    assert!(matches!(named("deduce:10:abc"), Err(Refusal::Unreadable)));
    assert!(matches!(named("deduce:1"), Err(Refusal::Unreadable)));
    assert_eq!(named("deduce:z0:abc"), Ok(("deduce", 35, "abc")));
    Ok(())
}

/// A replica that knows the first version and meets a definition of the
/// second: it reads the version off the identifier without the form;
/// with the form it finds the identifier is the form's own, so what it
/// keeps is whole, and it is refused as [`Refusal::Unknown`], so it is
/// not run. The bytes kept are the definition again. An identifier
/// that says another version than its form is [`Refusal::Forged`], and
/// one that is not the form's reference is [`Refusal::Misnamed`].
#[test]
fn a_replica_keeps_a_definition_of_a_version_it_does_not_know_and_does_not_read_it() -> Result<()> {
    let layout = Layout::TwoKinds;
    let values = values()?;
    let (_, value) = &values[0];
    let (_, other) = &values[1];
    let later = stamped(layout, value, 2)?;
    let name = identifier(layout, &later)?;
    assert_eq!(named(&name).map(|(_, version, _)| version), Ok(2));
    assert!(matches!(
        checked(layout, &name, &later, FIRST),
        Err(Refusal::Unknown { version: 2 })
    ));
    assert_eq!(checked(layout, &name, &later, 2), Ok(()));
    let kept =
        Value::from(Composite::from_bytes(&bytes(&later)).map_err(|error| anyhow!("{error}"))?);
    assert_eq!(identifier(layout, &kept)?, name);

    let first = stamped(layout, value, 1)?;
    let forged = name.replacen(":2:", ":1:", 1);
    assert!(matches!(
        checked(layout, &forged, &later, 2),
        Err(Refusal::Forged { named: 1, held: 2 })
    ));
    assert!(matches!(
        checked(layout, &name, &stamped(layout, other, 2)?, 2),
        Err(Refusal::Misnamed)
    ));
    assert!(matches!(
        checked(layout, &name, value, 2),
        Err(Refusal::Unversioned)
    ));
    assert!(matches!(named("rule:001.abc"), Err(Refusal::Unreadable)));
    // An identifier that says another kind than its form opens with.
    let another_kind = match name.strip_prefix("deduce:") {
        Some(rest) => format!("induce:{rest}"),
        None => name.replacen("induce:", "deduce:", 1),
    };
    assert_ne!(another_kind, name);
    assert!(matches!(
        checked(layout, &another_kind, &later, 2),
        Err(Refusal::Misnamed)
    ));
    // No definition is of a version below the first.
    let zero = stamped(layout, value, 0)?;
    assert!(matches!(
        checked(layout, &identifier(layout, &zero)?, &zero, 2),
        Err(Refusal::Unknown { version: 0 })
    ));
    assert_eq!(
        checked(layout, &identifier(layout, &first)?, &first, FIRST),
        Ok(())
    );
    Ok(())
}

/// A number tied to a variable by an equality, `(?x = 4)`, is kept as a
/// premise today and is to be lifted into the read under the decision
/// "Through the type". These are the rules of the corpus that hold one:
/// what moves if the lifting is built after the first version, and what
/// keeps its identifier under "the lowest version that can say it".
#[test]
fn the_rules_a_lifted_number_would_move() -> Result<()> {
    let layout = Layout::TwoKinds;
    let values = values()?;
    let mut tied = 0;
    for (_, value) in &values {
        if premises(layout, value)?
            .iter()
            .any(|premise| ties_a_number(layout, premise))
        {
            tied += 1;
        }
    }
    println!(
        "SPIKE a number tied by an equality: {tied} of {} rules",
        values.len()
    );
    assert_eq!((tied, values.len()), (180, 24896));
    Ok(())
}

/// An added construct raises nothing: with `by` spelled by the writer
/// and the reader, every value of the corpus is the value it was
/// ([`CORPUS`], pinned before `by` was added). A rule that asks `by` is
/// written, read back to the body it was, and is of the version `by`
/// came in; the same rule without it is of the first.
#[test]
fn an_added_construct_moves_no_value() -> Result<()> {
    let layout = Layout::TwoKinds;
    assert_eq!(digest(&values()?)?, CORPUS);

    let rule = |by: bool| -> Result<Value> {
        let mut cells = serde_json::json!({
            "of": { "?": { "name": "this", "type": { "type": { "entity": {} } } } },
            "is": { "?": { "name": "~0" } }
        });
        if by {
            cells["by"] = serde_json::json!({ "?": { "name": "~1" } });
        }
        let body = body(serde_json::json!({
            "deduce": { "~0": { "the": "x.doc/found" } },
            "when": [{
                "assert": { "the": { "symbol:": "x.doc/meta" }, "cardinality": "one" },
                "where": cells
            }]
        }))?;
        let value = Writer { layout }.rule(&body)?;
        // The engine of this branch does not know `by`, so the body
        // read back is held to the body written, not to the engine:
        // its premises are the premises written (the reader spells a
        // head as the list of its writes, which the engine reads as
        // the same head).
        let back = Reader::new(layout).rule(&value)?;
        assert_eq!(Writer { layout }.rule(&back.body)?, value);
        let when = |body: &[u8]| -> Result<Option<Ipld>> {
            let ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
            Ok(ipld
                .get("rule")?
                .and_then(|rule| rule.get("when").ok().flatten())
                .cloned())
        };
        assert_eq!(when(&back.body)?, when(&body)?);
        assert!(when(&body)?.is_some());
        Ok(value)
    };
    let (asks, plain) = (rule(true)?, rule(false)?);
    assert_ne!(asks, plain);
    assert!(shown(&asks).contains("{:by ?1}"), "{}", shown(&asks));
    assert_eq!(
        (lowest(layout, &asks)?, lowest(layout, &plain)?),
        (2, FIRST)
    );
    let name = |value: &Value| -> Result<String> {
        identifier(layout, &stamped(layout, value, lowest(layout, value)?)?)
    };
    assert!(name(&asks)?.starts_with("deduce:2:"));
    assert!(name(&plain)?.starts_with("deduce:1:"));
    // A reader of the first version alone is told by the identifier.
    assert_eq!(named(&name(&asks)?).map(|(_, version, _)| version), Ok(2));
    Ok(())
}

/// A body in format 6 from its JSON.
pub fn body(rule: serde_json::Value) -> Result<Vec<u8>> {
    Ok(serde_ipld_dagcbor::to_vec(
        &serde_json::json!({ "format": 6, "rule": rule }),
    )?)
}
