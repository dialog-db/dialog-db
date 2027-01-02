//! A head says the format level its tree is in ([`Revision::format`]),
//! as a node's manifest says its tree's settings: typed fields, `code,
//! length, value`, where a reader refuses an odd code it does not know
//! and ignores an even one. A head with no fields is byte for byte what
//! 0.5.0 minted, so heads without one keep verifying both ways; a head
//! whose level is past what this release reads is refused by its level,
//! and the fields are covered by the head's signature.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::ptr;

use base58::ToBase58 as _;
use bijoux::Encode as _;
use ed25519_dalek::Signer as _;

use super::{Entity, Fields, MINTS, READS_UP_TO, Revision, TreeReference};
use crate::Did;
use crate::history::{Context, Edition, HistoryError, Origin, Version};

/// Heads 0.5.0 signed (`v0.5.0`'s own `counted` and inline-context test
/// heads, keys seeded 1 and 3), serialized as dag-cbor by 0.5.0.
const COUNTED_BY_0_5_0: &str = "a764747265659820070707070707070707070707070707070707070707070707070707070707070765636f756e741832666272616e63686d6272616e63683a6f70617175656669737375657278386469643a6b65793a7a364d6b6f6e334e656364364e6b6b79666f476f48786964327a6e476335394c55334b376d756261526346624c664c5866726567696f6ef56765646974696f6e1903e8697369676e617475726558400385b4df135a62217bbfed42f597caf1c545c6b526771f04e794bd6bc58a001d35c7e6052f6dd7815427de2ae0d3cfc59133bb114bb90c06fbc77d7e5068a906";
const INLINE_BY_0_5_0: &str = "a6647472656598200404040404040404040404040404040404040404040404040404040404040404666272616e63686d6272616e63683a6f70617175656669737375657278386469643a6b65793a7a364d6b7652584e596345374d4d6475796e575467654b624461543169696a44534338705a71585a633872485072663267636f6e7465787482835820a2e8c14fac2298364c8b34db1afb34750408de8991821ecfd8885f68ae2aa7cb0101835820ef324d697834937abfa977dd30088084d6611e8dbeb4ce0b2640f6ee2435c22d00016765646974696f6e01697369676e617475726558406e8ac141772c523f28c0cb67a655fc89b0ec5bfd706f27e234619a6651f673027f60ef2e4172f28dcf2afafff9441d8787255df4627093106c4a4c75f825d308";

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

fn key(seed: u8) -> ed25519_dalek::SigningKey {
    ed25519_dalek::SigningKey::from_bytes(&[seed; 32])
}

fn did_of(key: &ed25519_dalek::SigningKey) -> Did {
    let mut bytes = vec![0xed, 0x01];
    bytes.extend_from_slice(key.verifying_key().as_bytes());
    format!("did:key:z{}", bytes.to_base58())
        .parse()
        .expect("a did")
}

fn sign(head: &mut Revision, key: &ed25519_dalek::SigningKey) {
    head.signature = key.sign(&head.payload()).to_bytes().to_vec();
}

/// One field, `code, length, value`, with `value` one integer.
fn field(code: u64, value: u64) -> Vec<u8> {
    let mut encoded = Vec::new();
    value.encode(&mut encoded);
    let mut bytes = Vec::new();
    code.encode(&mut bytes);
    (encoded.len() as u64).encode(&mut bytes);
    bytes.extend_from_slice(&encoded);
    bytes
}

/// The `counted` head as 0.5.0 minted it, at level 0, built by this
/// release.
fn counted() -> Revision {
    let mut head = Revision::new(
        TreeReference::from([7u8; 32]),
        "branch:opaque".parse::<Entity>().expect("an entity"),
        did_of(&key(1)),
    );
    let mut context = Context::new();
    context.record(Version::new(Origin::from([1u8; 32]), Edition::new(4)));
    head.context = Some(context);
    head.edition = Edition::new(1_000);
    head.publish_region(50);
    head.format = Fields::default();
    sign(&mut head, &key(1));
    head
}

/// `counted` carrying `fields`, signed again.
fn carrying(fields: Vec<u8>) -> Revision {
    let mut head = counted();
    head.format = Fields::from_bytes(fields);
    sign(&mut head, &key(1));
    head
}

/// A head 0.5.0 signed reads, verifies and writes back byte for byte, at
/// level 0.
#[dialog_common::test]
fn it_reads_a_head_0_5_0_signed_unchanged() {
    for stored in [COUNTED_BY_0_5_0, INLINE_BY_0_5_0] {
        let bytes = unhex(stored);
        let head: Revision = serde_ipld_dagcbor::from_slice(&bytes).expect("decodes");
        head.verify().expect("verifies");
        assert_eq!(head.format.level().ok(), Some(0));
        assert_eq!(
            serde_ipld_dagcbor::to_vec(&head).expect("encodes"),
            bytes,
            "written back byte for byte"
        );
    }
}

/// A head at level 0 is what 0.5.0 minted: the same bytes, so the same
/// signature. This release mints at level 1, over 0.5.0's heads too, and
/// the field it adds is signed, so a release that reads level 0 alone
/// refuses its heads.
#[dialog_common::test]
fn it_mints_level_1_over_a_head_0_5_0_minted() {
    assert_eq!(
        serde_ipld_dagcbor::to_vec(&counted()).expect("encodes"),
        unhex(COUNTED_BY_0_5_0)
    );
    assert_eq!(MINTS, 1);
    let next = counted()
        .advance(
            TreeReference::from([5u8; 32]),
            counted().branch,
            did_of(&key(2)),
        )
        .expect("a level 0 head is minted over");
    assert_eq!(next.format.level().ok(), Some(1));
    assert_eq!(next.format, awaiting(1), "and what is under it waits");
}

/// The fields of a head at `level` whose migration is due.
fn awaiting(level: u64) -> Fields {
    let mut bytes = field(0x01, level);
    bytes.extend(field(0x02, 1));
    Fields::from_bytes(bytes)
}

/// A head says that a migration is due under it: 0.5.0's by its level, and one
/// minted over such a head, on any branch and by a commit or a merge, by a
/// field of its own, until a migration mints one. The level says how it reads
/// either way, and the field is signed with the rest.
#[dialog_common::test]
fn it_says_that_a_migration_is_due_under_a_head() {
    let issuer = did_of(&key(2));
    let tree = TreeReference::from([5u8; 32]);
    let branch: Entity = "branch:opaque".parse().expect("an entity");
    let advance = |head: &Revision| {
        let next = head.advance(tree.clone(), branch.clone(), issuer.clone());
        next.expect("it is minted over")
    };
    let older = counted();
    assert!(older.format.await_migration(), "0.5.0 minted it");
    let current = Revision::new(tree.clone(), branch.clone(), issuer.clone());
    assert!(!current.format.await_migration(), "this release began it");
    assert_eq!(advance(&current).format, Fields::at_level(MINTS));

    let once = advance(&older);
    let twice = advance(&once);
    for (ours, theirs) in [(&current, &twice), (&twice, &current), (&current, &older)] {
        let merged = ours.merge(theirs, tree.clone(), branch.clone(), issuer.clone());
        let merged = merged.expect("they are merged");
        assert_eq!(merged.format, awaiting(MINTS), "a merge");
    }
    for head in [once, twice] {
        assert_eq!(head.format, awaiting(MINTS));
        assert_eq!(head.format.level().ok(), Some(MINTS));
        let migrated = head.format.migrated().expect("fields it reads");
        assert_eq!(migrated, Fields::at_level(MINTS), "a migration ends it");
    }

    // 0.5.1 reads up to level 0. It reads past an even code it does not know,
    // and refuses the head by its level as it does one without the field. These
    // are the bytes it is given.
    assert_eq!(awaiting(MINTS).as_bytes(), [1, 1, 1, 2, 1, 1]);

    let mut quiet = carrying(awaiting(MINTS).as_bytes().to_vec());
    quiet.verify().expect("it is read");
    quiet.format = Fields::at_level(MINTS);
    assert!(matches!(
        quiet.verify(),
        Err(HistoryError::InvalidSignature(_))
    ));
}

/// The level is a value the reader compares, not a field it only has to
/// recognize. The search tree's manifest shows why: 0.5 knows its
/// `value_encoding` field (0x05) and takes any value of it, so a value
/// it was never built for is read as one it was, a silent misreading.
/// Here a head at a level past `READS_UP_TO` is refused though its
/// field's code is known, and a head at `READS_UP_TO` is read. Do not
/// replace the comparison with a check that the field is known.
#[dialog_common::test]
fn it_refuses_a_level_past_what_it_reads_because_it_compares_the_value() {
    let past = READS_UP_TO + 1;
    let refused = carrying(field(0x01, past)).verify();
    assert!(
        matches!(refused, Err(HistoryError::NewerFormat { level, reads_up_to })
            if level == past && reads_up_to == READS_UP_TO),
        "{refused:?}"
    );
    if READS_UP_TO > 0 {
        carrying(field(0x01, READS_UP_TO))
            .verify()
            .expect("the level it reads up to is read");
    }
}

/// An odd code this release does not know is critical and refused; an
/// even one is a hint, read past and not carried into the next head.
#[dialog_common::test]
fn it_refuses_an_unknown_odd_field_and_ignores_an_unknown_even_one() {
    let refused = carrying(field(0x03, 7)).verify();
    assert!(
        matches!(refused, Err(HistoryError::UnknownField { code: 0x03 })),
        "{refused:?}"
    );

    let mut fields = field(0x01, MINTS);
    fields.extend(field(0x04, 7));
    let hinted = carrying(fields);
    hinted.verify().expect("an unknown even field is read past");
    assert_eq!(hinted.format.level().ok(), Some(MINTS));
    let next = hinted
        .advance(
            TreeReference::from([5u8; 32]),
            hinted.branch.clone(),
            hinted.issuer.clone(),
        )
        .expect("an unknown even field is minted over");
    assert_eq!(next.format, Fields::at_level(MINTS), "not carried");
}

/// The fields are canonical, as a node manifest's are, so one level has
/// one encoding: a level written as its default 0, codes out of order or
/// repeated, a length past the end and trailing bytes are each refused.
/// The first is what keeps a level-0 head byte for byte what 0.5.0
/// minted.
#[dialog_common::test]
fn it_refuses_fields_that_are_not_canonical() {
    let mut repeated = field(0x01, 1);
    repeated.extend(field(0x01, 1));
    let mut unordered = field(0x02, 1);
    unordered.extend(field(0x01, 1));
    let mut short = field(0x01, 1);
    short.pop();
    let mut trailing = field(0x01, 1);
    trailing.push(0x00);
    for (why, bytes) in [
        ("a level of 0 written out", field(0x01, 0)),
        ("a migration that is not due written out", field(0x02, 0)),
        ("a repeated code", repeated),
        ("codes out of order", unordered),
        ("a length past the end", short),
        ("trailing bytes", trailing),
    ] {
        let refused = carrying(bytes).verify();
        assert!(
            matches!(refused, Err(HistoryError::InvalidReference(_))),
            "{why}: {refused:?}"
        );
    }
}

/// The fields are covered by the signature: a level lowered, raised or
/// stripped after signing breaks the head.
#[dialog_common::test]
fn it_refuses_a_head_whose_fields_changed_after_signing() {
    let mut stripped = carrying(field(0x01, READS_UP_TO + 1));
    stripped.format = Fields::default();
    assert!(matches!(
        stripped.verify(),
        Err(HistoryError::InvalidSignature(_))
    ));

    let mut raised = counted();
    raised.format = Fields::from_bytes(field(0x01, 1));
    assert!(matches!(
        raised.verify(),
        Err(HistoryError::InvalidSignature(_))
    ));

    let mut lowered = carrying(field(0x01, 2));
    lowered.format = Fields::from_bytes(field(0x01, 1));
    assert!(matches!(
        lowered.verify(),
        Err(HistoryError::InvalidSignature(_))
    ));
}

/// A head carries the level of the head it was minted on, or the level
/// this release mints if that is higher, and a merge takes the higher
/// of its two sides. `higher` is at `READS_UP_TO`, which is at least
/// `MINTS` (asserted where both are defined).
#[dialog_common::test]
fn it_carries_the_level_forward_and_takes_the_higher_at_a_merge() {
    let issuer = did_of(&key(2));
    let tree = TreeReference::from([5u8; 32]);
    let branch: Entity = "branch:opaque".parse().expect("an entity");
    let higher = carrying(field(0x01, READS_UP_TO));
    let lower = counted();

    let next = higher
        .advance(tree.clone(), branch.clone(), issuer.clone())
        .expect("a level it reads is minted over");
    assert_eq!(next.format.level().ok(), Some(READS_UP_TO));

    for (ours, theirs) in [(&higher, &lower), (&lower, &higher)] {
        let merged = ours
            .merge(theirs, tree.clone(), branch.clone(), issuer.clone())
            .expect("levels it reads are merged");
        assert_eq!(merged.format.level().ok(), Some(READS_UP_TO));
    }
    let fresh = lower
        .advance(tree, branch, issuer)
        .expect("level 0 is minted over");
    assert_eq!(fresh.format.level().ok(), Some(MINTS));
}

/// Why a head is unreadable, its fields, and the error that says so.
type Case = (&'static str, Vec<u8>, fn(&HistoryError) -> bool);

/// A head is never minted over one this release does not read: advancing
/// it, or merging with it on either side, is refused with the error
/// reading it gives, never minted at level 0 as if its fields were
/// absent.
#[dialog_common::test]
fn it_refuses_to_mint_over_a_head_it_does_not_read() {
    let issuer = did_of(&key(2));
    let tree = TreeReference::from([5u8; 32]);
    let branch: Entity = "branch:opaque".parse().expect("an entity");
    let readable = counted();
    let refused = |result: Result<Revision, HistoryError>, why: &str| match result {
        Err(error) => error,
        Ok(head) => panic!("{why}: minted at {:?}", head.format.level()),
    };
    let cases: [Case; 3] = [
        (
            "a level past what it reads",
            field(0x01, READS_UP_TO + 1),
            |error| matches!(error, HistoryError::NewerFormat { level, .. } if *level == READS_UP_TO + 1),
        ),
        ("an unknown critical field", field(0x03, 7), |error| {
            matches!(error, HistoryError::UnknownField { code: 0x03 })
        }),
        ("fields that are not canonical", field(0x01, 0), |error| {
            matches!(error, HistoryError::InvalidReference(_))
        }),
    ];
    for (why, bytes, expected) in cases {
        let unread = carrying(bytes);
        let advanced = refused(
            unread.advance(tree.clone(), branch.clone(), issuer.clone()),
            why,
        );
        assert!(expected(&advanced), "{why}, advanced: {advanced:?}");
        for (ours, theirs) in [(&unread, &readable), (&readable, &unread)] {
            let merged = refused(
                ours.merge(theirs, tree.clone(), branch.clone(), issuer.clone()),
                why,
            );
            assert!(expected(&merged), "{why}, merged: {merged:?}");
        }
    }
}

/// A head is cloned wherever it is read, so cloning one shares its
/// fields' bytes rather than copying them, and fields at their default
/// hold nothing: on a release that mints a non-empty level, a clone of a
/// head allocates no more than it did when every head was at level 0.
#[dialog_common::test]
fn it_shares_the_fields_of_a_cloned_head() {
    let head = carrying(field(0x01, READS_UP_TO));
    let clone = head.clone();
    assert_eq!(clone.format, head.format);
    assert!(
        ptr::eq(head.format.as_bytes(), clone.format.as_bytes()),
        "the clone shares the bytes"
    );
    assert_eq!(Fields::default().as_bytes(), &[] as &[u8]);
    assert!(Fields::from_bytes(Vec::new()).is_empty());
}

/// Every head this release mints shares one copy of the fields it mints
/// at, and a head read back carrying those fields shares it too, so
/// neither minting nor reading a head allocates for them. Fields at
/// another level are read as they are.
#[dialog_common::test]
fn it_shares_the_fields_it_mints_when_minting_and_reading() {
    let minted = Fields::at_level(MINTS);
    assert!(ptr::eq(
        minted.as_bytes(),
        Fields::at_level(MINTS).as_bytes()
    ));
    assert_eq!(minted.as_bytes(), field(0x01, MINTS).as_slice());

    let head = carrying(field(0x01, MINTS));
    let read: Revision =
        serde_ipld_dagcbor::from_slice(&serde_ipld_dagcbor::to_vec(&head).expect("encodes"))
            .expect("decodes");
    assert_eq!(read, head);
    assert!(
        ptr::eq(read.format.as_bytes(), minted.as_bytes()),
        "the read head shares the minted fields"
    );
    read.verify().expect("the read head verifies");

    let other = carrying(field(0x01, READS_UP_TO));
    let read: Revision =
        serde_ipld_dagcbor::from_slice(&serde_ipld_dagcbor::to_vec(&other).expect("encodes"))
            .expect("decodes");
    assert_eq!(read.format, other.format);
    assert_eq!(read.format.level().ok(), Some(READS_UP_TO));
}
