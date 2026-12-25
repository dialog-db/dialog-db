//! The stored form of a rule body: the dag-cbor of its descriptor in an
//! envelope that names the format it is written in.
//!
//! ```text
//! { "format": 6, "rule": { "deduce": writes, "when": [...] } }
//! ```
//!
//! Format 6 holds a rule whose head is a set of writes (see
//! [`write`](crate::rule::write)): `{"deduce": writes, when, unless}` or
//! `{"induce": {assert, retract}, when, unless}`, a concept's writes
//! spelled as its fields. Every rule an author
//! compiles is written in it, a rule that holds a pattern or not, and it
//! is read strictly, as formats 4 and 5 are. A release before it refuses
//! such a body by the number of its format, and the rule is inert there.
//! A format 6 body may hold a pattern in an attribute premise's `is`, a
//! formula's cell and a write's `is`, a blank as a retraction's value,
//! and a `key` in an attribute premise over a keyed collection (see
//! [`shaped`](crate::proposition::shaped)): format 6 is unreleased, so
//! it holds them in place, and a build of it from before refuses each.
//!
//! Formats 4 and 5 held a rule whose head was one concept of one
//! entity, `this`, under `deduce`, `assert!` or `retract!`. Both are
//! still read and mean what they meant: such a rule is a set of writes
//! of one entity, one write per field of the concept. Its identity is
//! that of the set of writes, which is not the entity the earlier
//! release stored it under, so it is inert until `Branch::upgrade_rules`
//! reinstalls it, in format 6, under its identity. The rest of this
//! documentation tells formats 0 to 5 apart.
//!
//! Format 5 is format 4 with a pattern where a parameter stands: a map
//! or a list of terms, written under `match` (see
//! [`Pattern`](crate::Pattern)). A body is written in the lowest format
//! that can say it, so a rule that holds a pattern is written in format
//! 5 and every other rule in format 4 ([`TERMS_FORMAT`]), byte for byte
//! as the release before wrote it. A stored rule then keeps its body,
//! is found and retracted by encoding the rule, and is read by a
//! release that reads up to format 4. Only a rule that holds a pattern
//! is refused by such a release, by the number of its format, and is
//! inert there. A body in a format below 5 that holds a pattern is not
//! one any release wrote, and is refused when it is decoded.
//!
//! A type, of a typed variable or of the `type` constraint, is written
//! by the names of its members (see
//! [`wire`](crate::type_system::wire)), in formats 4 and 5 alike. The
//! release before wrote it there as the bit mask of the query's type
//! lattice, `{"primitive": {"bits": 2}}`, and that spelling is still
//! read, in every format, as the type it was. No format number tells the
//! two apart, and none needs to: the spelling is part of the rule's
//! identity, so a body holding bits is under an entity that is not its
//! identity now, and is inert until `Branch::upgrade_rules` reinstalls
//! it; and the release before refuses the named spelling as a type it
//! does not know, so a body this release writes is inert there, as a
//! body in a later format would be.
//!
//! Format 4 writes the rule's canonical spelling with each attribute
//! under its cardinality (`one`, unwritten, or `many`). Format 3 wrote the
//! same spelling with each attribute under a `pick`, which this release
//! refuses by name (see
//! [`AttributeDescriptor`](crate::attribute::AttributeDescriptor)), so a
//! format 3 body spelling one decodes to an error and the rule is inert
//! until `Branch::upgrade_rules` rewrites it. A format 3 body spelling no
//! pick decodes as it was written.
//!
//! Format 3 wrote the rule's canonical spelling, as formats 4 and 5 do
//! (see [`canonical`](crate::rule::canonical)): the locals and the
//! head's fields renamed by the labeling, a premise's fields named by
//! what they read, the premises sorted, and no descriptions. The body
//! then holds exactly what the rule's identity holds, so every spelling
//! of one rule stores the same bytes, and a rule's body is found by
//! encoding the rule. What the author wrote is not stored.
//!
//! Format 2 wrote the authored descriptor, with every constant tagged
//! by the entity naming its type (`{"text:": "foo:"}`), so a constant
//! decodes as the type it was written as. Format 1 (0.2.0) and format
//! 0 (the bare descriptor the release before formats wrote) wrote
//! constants bare, and a bare constant reads as the first type its
//! payload fits. All three are still read, as format 3 is, and
//! `Branch::upgrade_rules` rewrites them in format 4. A body in a later
//! format than this release reads is refused by name rather than read
//! as something it is not.
//!
//! dag-cbor holds integers of at most 64 bits and finite floats, so a
//! rule whose constants exceed that is refused when it compiles (see
//! [`TypeError::UnencodableConstant`](crate::error::TypeError::UnencodableConstant)),
//! never when it is stored.
//!
//! How a body is read depends on its format, and the deserializers deep
//! in a descriptor (a concept application, a proposition, a term) learn
//! it from two thread-locals rather than from an argument serde cannot
//! pass: `EARLIER`, set while a body in a format before 4 is read, and
//! `STRICT`, set while a format 4 or 5 body is read strictly. A strict
//! read watches first (see [`watch`]): it notes that a key it does not
//! know was skipped, and allocates nothing for it. Only a body that
//! skipped one is read again, through `serde_ignored`, to name it.
//! Each is set only around one synchronous decode, in
//! [`decode_stamped`], and restored to what it held before when that
//! decode ends, by a guard that restores it when dropped: when the
//! decode returns, an error included, and when a panic unwinds out of
//! it. A flag left set would make every later decode on that thread read
//! a body as another format, which answers wrongly rather than refuses.
//! A decode holds no await, so neither is ever held across one, and a
//! task that moves between threads finds them as they were.

use ipld_core::ipld::Ipld;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_ipld_dagcbor::de::Deserializer;
use std::cell::{Cell, RefCell};
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::type_system::wire::is_any_before_tuples;

mod watch;

/// The latest rule body format this release reads and writes: a rule
/// whose head is a set of writes.
pub const FORMAT: u64 = 6;

/// The format of a rule whose head is a set of writes.
pub const WRITES_FORMAT: u64 = 6;

/// The format a rule of one concept's head that holds a pattern was
/// written in.
pub const PATTERN_FORMAT: u64 = 5;

/// The format a rule of one concept's head that holds no pattern was
/// written in, and the earliest this release reads strictly.
pub const TERMS_FORMAT: u64 = 4;

#[derive(Serialize)]
struct Envelope<'a, T> {
    format: u64,
    rule: &'a T,
}

#[derive(Deserialize)]
struct Enveloped<T> {
    /// The stamp, read by [`Stamp`] before the body is; a known key, so
    /// a strict read does not count it as one it ignored.
    #[serde(rename = "format")]
    _format: u64,
    rule: T,
}

/// Only the stamp of a body: every other key is skipped.
#[derive(Deserialize)]
struct StampField {
    #[serde(default)]
    format: Option<u64>,
}

/// A stored body with its stamp, read once: whether the bytes are a
/// dag-cbor map, and the format it names if it names one. Reading the
/// stamp skips the whole rule, which dag-cbor orders before the `format`
/// key, so a reader that needs it more than once reads it here and
/// passes this on. The stamp is held with the bytes it was read from, so
/// no reader can check one body by another's format.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp<'a> {
    bytes: &'a [u8],
    format: Option<Option<u64>>,
}

impl<'a> Stamp<'a> {
    /// `bytes` with the stamp they carry.
    pub fn of(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            format: serde_ipld_dagcbor::from_slice::<StampField>(bytes)
                .ok()
                .map(|stamp| stamp.format),
        }
    }

    /// The bytes the stamp was read from.
    pub fn bytes(self) -> &'a [u8] {
        self.bytes
    }

    /// The format the body names, `0` for the bare descriptor the
    /// release before formats wrote, or `None` when the bytes are no
    /// dag-cbor map.
    pub fn format(self) -> Option<u64> {
        self.format.map(|format| format.unwrap_or(0))
    }

    /// The format the body's envelope names: `None` for a bare
    /// descriptor and for bytes that are no dag-cbor map, which decode
    /// as a bare descriptor or not at all.
    fn enveloped(self) -> Option<u64> {
        self.format.flatten()
    }
}

/// The format a stored body names, `0` for the bare descriptor the
/// release before formats wrote, or `None` when the bytes are no
/// dag-cbor map.
pub fn format_of(bytes: &[u8]) -> Option<u64> {
    Stamp::of(bytes).format()
}

/// Whether the stored body `bytes` says `list`: of a pattern, of a member
/// of a type, or of the type an attribute declares.
///
/// Builds of 0.6 before a tuple and a list were two values wrote a tuple
/// so. Read by its words such a body is another rule, one that takes lists,
/// and nothing in it says which build wrote it. So one stored under an
/// entity that is not its identity is not to be installed as the rule it
/// now reads as (see `Branch::upgrade_rules`). No release wrote the word in
/// any of the three places.
pub fn says_list(bytes: &[u8]) -> bool {
    fn said(value: &Ipld) -> bool {
        match value {
            // Any type was written as every type, `list` among them, and
            // is read so still.
            Ipld::Map(entries) if is_any_before_tuples(entries.keys().map(String::as_str)) => false,
            Ipld::Map(entries) => entries.iter().any(|(key, value)| match key.as_str() {
                "list" => matches!(value, Ipld::List(_)) || is_member(value) || said(value),
                "as" => *value == Ipld::String("composite:list".into()) || said(value),
                _ => said(value),
            }),
            Ipld::List(items) => items.iter().any(said),
            _ => false,
        }
    }
    // A type's member is written as its name over an empty map.
    fn is_member(value: &Ipld) -> bool {
        matches!(value, Ipld::Map(entries) if entries.is_empty())
    }
    format_of(bytes).is_some_and(|format| format >= PATTERN_FORMAT)
        && serde_ipld_dagcbor::from_slice::<Ipld>(bytes).is_ok_and(|body| said(&body))
}

/// The format a body of one concept's head is written in:
/// [`PATTERN_FORMAT`] when the rule holds a pattern, and [`TERMS_FORMAT`]
/// when it holds none. Only a folding rule, which the engine writes for
/// itself, is still written so.
pub fn format_for(holds_pattern: bool) -> u64 {
    if holds_pattern {
        PATTERN_FORMAT
    } else {
        TERMS_FORMAT
    }
}

/// `rule`, a canonical descriptor of a set of writes, as a stored body
/// in [`WRITES_FORMAT`].
pub(crate) fn encode_writes<T: Serialize>(rule: &T) -> Option<Vec<u8>> {
    // Sized for a body of a few premises and writes up front, so the
    // encoding rarely grows the buffer as it writes.
    let mut bytes = Vec::with_capacity(BODY_CAPACITY);
    serde_ipld_dagcbor::to_writer(
        &mut bytes,
        &Envelope {
            format: WRITES_FORMAT,
            rule,
        },
    )
    .ok()?;
    Some(bytes)
}

/// The bytes a body's buffer starts with.
const BODY_CAPACITY: usize = 512;

/// `rule`, a canonical descriptor, as a stored body in the format
/// [`format_for`] gives.
pub(crate) fn encode<T: Serialize>(holds_pattern: bool, rule: &T) -> Option<Vec<u8>> {
    serde_ipld_dagcbor::to_vec(&Envelope {
        format: format_for(holds_pattern),
        rule,
    })
    .ok()
}

/// `rule` in `format`, as a release that wrote it stored it.
#[cfg(test)]
pub(crate) fn encode_as<T: Serialize>(format: u64, rule: &T) -> Option<Vec<u8>> {
    serde_ipld_dagcbor::to_vec(&Envelope { format, rule }).ok()
}

/// Refuses a body that holds a pattern in a format that has none: only
/// format 5 writes one. `held` names the pattern the rule holds, and is
/// asked only of a body in an earlier format.
pub(crate) fn check_pattern(
    stamp: Stamp<'_>,
    held: impl FnOnce() -> Option<String>,
) -> Result<(), String> {
    match stamp.format() {
        Some(format) if format < PATTERN_FORMAT => match held() {
            Some(pattern) => Err(format!(
                "the rule body is in format {format}, which writes no pattern, and holds the pattern {pattern}"
            )),
            None => Ok(()),
        },
        _ => Ok(()),
    }
}

/// Refuses a body in a format before the one of a set of writes that
/// holds a shaped premise (see [`shaped`](crate::proposition::shaped)):
/// only format 6 writes one.
pub(crate) fn check_shaped<'a>(
    stamp: Stamp<'_>,
    premises: impl IntoIterator<Item = &'a crate::Proposition>,
) -> Result<(), String> {
    if stamp.format() == Some(WRITES_FORMAT) {
        return Ok(());
    }
    match premises
        .into_iter()
        .find(|premise| matches!(premise, crate::Proposition::Shaped(_)))
    {
        Some(premise) => Err(format!(
            "the rule body is in format {}, which holds no pattern in a cell and no read by key, \
             and holds {premise}",
            stamp.format().unwrap_or_default()
        )),
        None => Ok(()),
    }
}

/// Why a stored body gives no rule: its bytes are no body this release
/// reads, or they are one whose descriptor does not compile.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BodyError {
    /// The bytes decode to no descriptor: not dag-cbor, a format this
    /// release does not read, a spelling it refuses, or a pattern the
    /// body's format does not write.
    Undecodable(String),
    /// The descriptor decodes and does not compile: the analysis refuses
    /// it, for a type error or a binding it cannot make.
    IllTyped(String),
}

impl Display for BodyError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            BodyError::Undecodable(reason) | BodyError::IllTyped(reason) => f.write_str(reason),
        }
    }
}

impl Error for BodyError {}

/// The descriptor a stored body holds, in [`FORMAT`] or any earlier.
#[cfg(test)]
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, String> {
    decode_stamped(Stamp::of(bytes))
}

/// [`decode`] of a body whose stamp is read.
pub(crate) fn decode_stamped<T: DeserializeOwned>(stamp: Stamp<'_>) -> Result<T, String> {
    decode_up_to(FORMAT, stamp)
}

/// [`decode_stamped`] by a release that reads up to format `latest`: a
/// body in a later format is refused by its number, before any of it is
/// read, as the release before this one, which read up to format 5,
/// refuses a body in format 6.
fn decode_up_to<T: DeserializeOwned>(latest: u64, stamp: Stamp<'_>) -> Result<T, String> {
    let bytes = stamp.bytes();
    match stamp.enveloped() {
        None => earlier(|| serde_ipld_dagcbor::from_slice::<T>(bytes)),
        Some(format) if format > latest => {
            return Err(format!(
                "the rule body is in format {format}, and this release reads up to {latest}"
            ));
        }
        Some(format) if format >= TERMS_FORMAT => return read_strictly(format, bytes),
        Some(_) => {
            earlier(|| serde_ipld_dagcbor::from_slice::<Enveloped<T>>(bytes).map(|body| body.rule))
        }
    }
    .map_err(|error| format!("dag-cbor decode failed: {error}"))
}

thread_local! {
    /// Whether a body in a format earlier than this release writes is
    /// being read.
    static EARLIER: Cell<bool> = const { Cell::new(false) };
}

/// Runs its restore when it is dropped: when the scope it guards ends,
/// and when a panic unwinds out of it.
struct Restore<F: FnOnce()>(Option<F>);

impl<F: FnOnce()> Drop for Restore<F> {
    fn drop(&mut self) {
        if let Some(restore) = self.0.take() {
            restore();
        }
    }
}

/// `read` with [`reading_earlier`] true: a body an earlier release wrote.
fn earlier<R>(read: impl FnOnce() -> R) -> R {
    let outer = EARLIER.with(|earlier| earlier.replace(true));
    let _restore = Restore(Some(move || EARLIER.with(|earlier| earlier.set(outer))));
    read()
}

/// Whether a body an earlier release wrote is being read. Such a body
/// may bind a name its concept does not have: a release before this one
/// dropped an optional field its premise left blank, and kept the
/// blank's binding. The binding reads nothing, and is read as absent.
pub(crate) fn reading_earlier() -> bool {
    EARLIER.with(Cell::get)
}

/// How a body in a format this release writes is being read.
enum Strict {
    /// No such body is being read.
    Off,
    /// The first read: a key skipped is noted, not named, and nothing is
    /// allocated for it.
    Watching {
        /// Whether a key this release does not know was skipped.
        skipped: bool,
    },
    /// The second read, of a body the first saw skip a key: each key
    /// skipped is named by its path.
    Naming(Vec<String>),
}

thread_local! {
    /// How a body in a format this release writes is being read.
    static STRICT: RefCell<Strict> = const { RefCell::new(Strict::Off) };
}

/// Whether a body in a format this release writes is being read: one
/// that holds only the keys this release knows.
#[cfg(test)]
pub(crate) fn strict() -> bool {
    STRICT.with(|strict| !matches!(*strict.borrow(), Strict::Off))
}

/// Note a key a strict read does not know, at the path `path` spells,
/// which is spelled only when the key is to be named.
pub(crate) fn unknown(path: impl FnOnce() -> String) {
    STRICT.with(|strict| match &mut *strict.borrow_mut() {
        Strict::Off => {}
        Strict::Watching { skipped } => *skipped = true,
        Strict::Naming(paths) => paths.push(path()),
    });
}

/// Note that a watched decode skipped a key (see [`watch`]).
fn skipped() {
    unknown(String::new);
}

/// Whether the read watching for skipped keys has seen one, and what to
/// set it back to: a decode tried and given up for another notes
/// nothing.
fn seen() -> bool {
    STRICT.with(|strict| matches!(*strict.borrow(), Strict::Watching { skipped: true }))
}

fn unsee(seen: bool) {
    STRICT.with(|strict| {
        if let Strict::Watching { skipped } = &mut *strict.borrow_mut() {
            *skipped = seen;
        }
    });
}

/// `T` from `value`, as `serde_json::from_value` reads it. During a
/// strict read, the keys it skips are noted, and only when it succeeds:
/// a decode tried and given up for another notes nothing.
pub(crate) fn from_value<T: DeserializeOwned>(
    value: serde_json::Value,
) -> Result<T, serde_json::Error> {
    enum Mode {
        Off,
        Watching,
        Naming,
    }
    let mode = STRICT.with(|strict| match *strict.borrow() {
        Strict::Off => Mode::Off,
        Strict::Watching { .. } => Mode::Watching,
        Strict::Naming(_) => Mode::Naming,
    });
    match mode {
        Mode::Off => serde_json::from_value(value),
        Mode::Watching => {
            let before = seen();
            let decoded = T::deserialize(watch::Watch(value));
            if decoded.is_err() {
                unsee(before);
            }
            decoded
        }
        Mode::Naming => {
            let mut keys = Vec::new();
            let decoded = serde_ignored::deserialize(value, |path| keys.push(path.to_string()))?;
            for key in keys {
                unknown(|| key);
            }
            Ok(decoded)
        }
    }
}

/// A body in `format`, one this release writes, read strictly: a key
/// anywhere in it this release does not know refuses it, named. The
/// first read only watches for one, allocating nothing for it; a body
/// that holds one is read again to name it.
fn read_strictly<T: DeserializeOwned>(format: u64, bytes: &[u8]) -> Result<T, String> {
    let outer = STRICT.with(|strict| strict.replace(Strict::Watching { skipped: false }));
    let _restore = Restore(Some(move || {
        STRICT.with(|strict| strict.replace(outer));
    }));
    let mut deserializer = Deserializer::from_slice(bytes);
    let decoded = Enveloped::<T>::deserialize(watch::Watch(&mut deserializer))
        .and_then(|body| deserializer.end().map(|()| body.rule));
    if !seen() {
        return decoded.map_err(|error| format!("dag-cbor decode failed: {error}"));
    }
    STRICT.with(|strict| strict.replace(Strict::Naming(Vec::new())));
    let mut deserializer = Deserializer::from_slice(bytes);
    let decoded = serde_ignored::deserialize(&mut deserializer, |path| {
        let path = path.to_string();
        unknown(|| path);
    })
    .and_then(|body: Enveloped<T>| deserializer.end().map(|()| body.rule));
    let keys = STRICT.with(|strict| match strict.replace(Strict::Off) {
        Strict::Naming(keys) => keys,
        _ => Vec::new(),
    });
    let rule = decoded.map_err(|error| format!("dag-cbor decode failed: {error}"))?;
    match keys.first() {
        Some(path) => {
            let key = path.rsplit('.').next().unwrap_or(path);
            Err(format!(
                "unknown field `{key}` in a format {format} rule body, at `{path}`"
            ))
        }
        None => Ok(rule),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Body {
        when: Vec<String>,
    }

    fn body() -> Body {
        Body {
            when: vec!["a".into()],
        }
    }

    /// A body is written in format 5 when its rule holds a pattern and
    /// in format 4 when it holds none, both are read back, and the
    /// bodies earlier releases wrote are still read: the envelopes of
    /// formats 3 and 2 and the bare descriptor of format 0.
    #[dialog_common::test]
    fn it_reads_every_format_up_to_its_own() {
        for (holds_pattern, format) in [(true, PATTERN_FORMAT), (false, TERMS_FORMAT)] {
            let current = encode(holds_pattern, &body()).expect("encodes");
            assert_eq!(format_of(&current), Some(format));
            assert_eq!(decode::<Body>(&current), Ok(body()));
        }
        assert_eq!((FORMAT, PATTERN_FORMAT, TERMS_FORMAT), (6, 5, 4));
        let writes = encode_writes(&body()).expect("encodes");
        assert_eq!(format_of(&writes), Some(WRITES_FORMAT));
        assert_eq!(decode::<Body>(&writes), Ok(body()));

        for earlier in [3, 2] {
            let earlier = encode_as(earlier, &body()).expect("encodes");
            assert_eq!(decode::<Body>(&earlier), Ok(body()));
        }

        let bare = serde_ipld_dagcbor::to_vec(&body()).expect("encodes");
        assert_eq!(decode::<Body>(&bare), Ok(body()));
    }

    /// A body in a later format is refused by name.
    #[dialog_common::test]
    fn it_refuses_a_later_format() {
        let later = serde_ipld_dagcbor::to_vec(&Envelope {
            format: FORMAT + 1,
            rule: &Body { when: Vec::new() },
        })
        .expect("encodes");
        let error = decode::<Body>(&later).expect_err("a later format is refused");
        assert!(error.contains(&format!("format {}", FORMAT + 1)), "{error}");
    }

    /// A body of a set of writes, in format 6, read by a release that
    /// reads up to format 5, as the release before this one does, is
    /// refused by the number of its format, deductive and inductive
    /// alike, and not read as a rule of the earlier spelling: the rule is
    /// inert there.
    #[dialog_common::test]
    fn a_body_of_writes_is_refused_by_a_release_that_reads_up_to_format_5() {
        use crate::rule::InductiveRuleDescriptor;
        use crate::rule::deductive::descriptor::DeductiveRuleDescriptor;
        use crate::rule::{DeduceDescriptor, InduceDescriptor};
        let deduction: DeduceDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "friend": { "the": "social/friend", "as": "entity:" } },
            "when": [{
                "assert": { "with": { "knows": { "the": "social/knows", "as": "entity:" } } },
                "where": { "this": { "?": { "name": "this" } }, "knows": { "?": { "name": "friend" } } }
            }]
        }))
        .expect("a deduction");
        let deduction = deduction.compile().expect("it compiles").encode();
        let induction: InduceDescriptor = serde_json::from_value(serde_json::json!({
            "induce": { "assert": { "seen": { "the": "social/seen", "as": "entity:" } } },
            "when": [{
                "assert": { "with": { "knows": { "the": "social/knows", "as": "entity:" } } },
                "where": { "this": { "?": { "name": "this" } }, "knows": { "?": { "name": "seen" } } }
            }]
        }))
        .expect("an induction");
        let induction = induction.compile().expect("it compiles").encode();
        let refusal = format!(
            "the rule body is in format {WRITES_FORMAT}, and this release reads up to {PATTERN_FORMAT}"
        );
        for (kind, body) in [("deductive", &deduction), ("inductive", &induction)] {
            assert_eq!(format_of(body), Some(WRITES_FORMAT), "{kind}");
        }
        assert!(decode::<DeduceDescriptor>(&deduction).is_ok());
        assert!(decode::<InduceDescriptor>(&induction).is_ok());
        let read = decode_up_to::<DeductiveRuleDescriptor>(PATTERN_FORMAT, Stamp::of(&deduction));
        assert_eq!(read.map(|_| ()), Err(refusal.clone()), "deductive");
        let read = decode_up_to::<InductiveRuleDescriptor>(PATTERN_FORMAT, Stamp::of(&induction));
        assert_eq!(read.map(|_| ()), Err(refusal), "inductive");
    }

    /// A body whose decode panics.
    #[derive(Debug)]
    struct Panics;

    impl<'de> Deserialize<'de> for Panics {
        fn deserialize<D: serde::Deserializer<'de>>(_: D) -> Result<Self, D::Error> {
            panic!("a decoder panics");
        }
    }

    /// A decode that panics leaves the read mode as it was before it:
    /// the flags are restored as the panic unwinds, so no later decode
    /// on the thread reads a body as another format.
    ///
    /// Native only: wasm32 builds abort on a panic rather than unwind, so
    /// no later decode runs on that instance and there is nothing left to
    /// restore.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn a_panic_in_a_decode_leaves_the_read_mode_as_it_was() {
        use std::panic::catch_unwind;
        for format in [3, TERMS_FORMAT] {
            let body = encode_as(format, &1u8).expect("encodes");
            let unwound = catch_unwind(|| decode::<Panics>(&body));
            assert!(unwound.is_err(), "format {format}: the decode panicked");
            assert!(
                !reading_earlier(),
                "format {format}: no longer reading an earlier body"
            );
            assert!(!strict(), "format {format}: no longer reading strictly");
        }
    }

    /// A body says `list` in a pattern, in a member of a type and in the
    /// type an attribute declares; not where it says a tuple, any type as an
    /// earlier build wrote it, or an author's own name.
    #[dialog_common::test]
    fn it_tells_a_body_that_says_list() {
        let body = |rule: serde_json::Value| {
            serde_ipld_dagcbor::to_vec(&serde_json::json!({ "format": 6, "rule": rule }))
                .expect("a body")
        };
        let any: serde_json::Map<String, serde_json::Value> = [
            "bytes", "entity", "boolean", "text", "uint", "int", "float", "decimal", "record",
            "map", "list", "symbol", "option",
        ]
        .map(|name| (name.to_string(), serde_json::json!({})))
        .into_iter()
        .collect();
        for (rule, says) in [
            (serde_json::json!({ "match": { "list": [] } }), true),
            (serde_json::json!({ "type": { "list": {} } }), true),
            (
                serde_json::json!({ "type": { "list": {}, "map": {} } }),
                true,
            ),
            (serde_json::json!({ "as": "composite:list" }), true),
            (serde_json::json!({ "match": { "tuple": [] } }), false),
            (serde_json::json!({ "type": { "tuple": {} } }), false),
            (serde_json::json!({ "type": any }), false),
            (
                serde_json::json!({ "list": { "?": { "name": "list" } } }),
                false,
            ),
        ] {
            assert_eq!(says_list(&body(rule.clone())), says, "{rule}");
        }
    }
}
