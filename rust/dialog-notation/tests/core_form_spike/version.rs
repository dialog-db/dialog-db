//! The version of the canonical core form, as decided on 2026-12-24
//! (`design-clauses.md`, "Where the version stands"): it stands inside
//! what is hashed, it is readable in the identifier in a lexical
//! encoding, and a definition's version is the lowest that can say it.
//!
//! Proposed here, to confirm:
//!
//! - In the form, the entry `"version"` of the definition's struct, a
//!   natural: `(deduce {"version" 1 "assert" #{…} "when" #{…}})`.
//! - In the identifier, three decimal digits and a point between the
//!   scheme and the reference: `rule:001.4i6w1q…`. Fixed width, the
//!   most significant digit first, is what `dialog-corpus`'s `ordkey`
//!   does for a number in a key, in text; an entity sits in the entity
//!   index as its bytes, so one version's definitions are one range.
//! - The lowest version that can say a definition is the highest of the
//!   versions its constructs came in ([`lowest`]). A construct added
//!   later raises the version of the definitions that use it and of no
//!   other, so an older replica reads off the identifier that it cannot
//!   read the definition. The decision as recorded raises nothing for
//!   an addition; under it [`lowest`] is 1 until a meaning changes, and
//!   an older replica learns only from the body that it holds a word it
//!   does not know.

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

/// The highest version the identifier's three digits hold.
const WIDEST: u64 = 999;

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
    entries.push((text("version"), Value::UnsignedInt(version.into())));
    call(layout, vec![operator, map(entries)?])
}

/// The version `rule` holds.
pub fn held(layout: Layout, rule: &Value) -> Result<u64, Refusal> {
    let (_, entries) = parts(layout, rule).map_err(|_| Refusal::Unversioned)?;
    entries
        .iter()
        .find_map(|(key, value)| match value {
            Value::UnsignedInt(version) if key == &text("version") => u64::try_from(*version).ok(),
            _ => None,
        })
        .ok_or(Refusal::Unversioned)
}

/// The identifier of a definition: its scheme, the version its form
/// holds, and the reference of the form.
pub fn identifier(layout: Layout, scheme: &str, stamped: &Value) -> Result<String> {
    let version = held(layout, stamped)?;
    if version > WIDEST {
        bail!("a version past {WIDEST} has no spelling in an identifier");
    }
    Ok(format!(
        "{scheme}:{version:03}.{}",
        stamped.reference().as_bytes().to_base58()
    ))
}

/// The scheme, the version and the reference's digits an identifier
/// names, read from its text alone.
pub fn named(identifier: &str) -> Result<(&str, u64, &str), Refusal> {
    let (scheme, rest) = identifier.split_once(':').ok_or(Refusal::Unreadable)?;
    let (version, digits) = rest.split_once('.').ok_or(Refusal::Unreadable)?;
    if version.len() != 3 || !version.bytes().all(|digit| digit.is_ascii_digit()) {
        return Err(Refusal::Unreadable);
    }
    let version = version.parse().map_err(|_| Refusal::Unreadable)?;
    Ok((scheme, version, digits))
}

/// Whether a reader that knows the versions up to `known` reads the
/// definition `form` stored under `identifier`. A definition of a later
/// version is refused as [`Refusal::Unknown`] once its identifier is
/// seen to be its form's own, so what is kept is known to be whole.
pub fn checked(layout: Layout, identifier: &str, form: &Value, known: u64) -> Result<(), Refusal> {
    let (scheme, named_version, _) = named(identifier)?;
    let held = held(layout, form)?;
    if named_version != held {
        return Err(Refusal::Forged {
            named: named_version,
            held,
        });
    }
    if self::identifier(layout, scheme, form).ok().as_deref() != Some(identifier) {
        return Err(Refusal::Misnamed);
    }
    if held > known {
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
const CORPUS: &str = "H7ZetLKU9pBCGsuXMGutdrg87cQ9AE6HN3vGeZ6JJy2o";

/// The version is in the value and in the identifier: every rule of
/// the corpus is of the first version; its identifier says so in its
/// text, is an entity, and is its form's own; the same rule under two
/// versions is two identifiers that differ in the version and in the
/// reference; and the identifiers of one version are one range of
/// bytes, below every identifier of the next.
#[test]
fn the_version_is_in_the_value_and_readable_in_the_identifier() -> Result<()> {
    let layout = Layout::TwoKinds;
    let values = values()?;
    let (mut first, mut second) = (Vec::new(), Vec::new());
    let mut plain = std::collections::BTreeSet::new();
    for (_, value) in &values {
        assert_eq!(lowest(layout, value)?, FIRST);
        plain.insert(value.reference().as_bytes().to_base58());
        let one = stamped(layout, value, 1)?;
        let two = stamped(layout, value, 2)?;
        let (named_one, named_two) = (
            identifier(layout, "rule", &one)?,
            identifier(layout, "rule", &two)?,
        );
        Entity::from_str(&named_one).map_err(|error| anyhow!("{named_one}: {error}"))?;
        let (scheme, version, digits) = named(&named_one)?;
        assert_eq!((scheme, version), ("rule", 1));
        assert_eq!(held(layout, &one), Ok(1));
        assert_eq!(checked(layout, &named_one, &one, FIRST), Ok(()));
        assert_ne!(digits, named(&named_two)?.2, "the version is hashed");
        first.push(named_one);
        second.push(named_two);
    }
    first.sort();
    second.sort();
    assert!(first.last() < second.first(), "one version, one range");
    first.dedup();
    assert_eq!(
        first.len(),
        plain.len(),
        "a version parts no two values and joins none"
    );
    // Fixed width: the tenth version sorts after the ninth.
    let (_, value) = &values[0];
    assert!(
        identifier(layout, "rule", &stamped(layout, value, 9)?)?
            < identifier(layout, "rule", &stamped(layout, value, 10)?)?
    );
    println!(
        "SPIKE version: {} rules, {} identifiers, e.g. {}",
        values.len(),
        first.len(),
        first[0]
    );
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
    let name = identifier(layout, "rule", &later)?;
    assert_eq!(named(&name).map(|(_, version, _)| version), Ok(2));
    assert!(matches!(
        checked(layout, &name, &later, FIRST),
        Err(Refusal::Unknown { version: 2 })
    ));
    assert_eq!(checked(layout, &name, &later, 2), Ok(()));
    let kept =
        Value::from(Composite::from_bytes(&bytes(&later)).map_err(|error| anyhow!("{error}"))?);
    assert_eq!(identifier(layout, "rule", &kept)?, name);

    let first = stamped(layout, value, 1)?;
    let forged = name.replacen(":002.", ":001.", 1);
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
    assert!(matches!(named("rule:1.abc"), Err(Refusal::Unreadable)));
    assert_eq!(
        checked(layout, &identifier(layout, "rule", &first)?, &first, FIRST),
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
        identifier(
            layout,
            "rule",
            &stamped(layout, value, lowest(layout, value)?)?,
        )
    };
    assert!(name(&asks)?.starts_with("rule:002."));
    assert!(name(&plain)?.starts_with("rule:001."));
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
