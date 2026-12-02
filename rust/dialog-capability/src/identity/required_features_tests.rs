//! A head names the features a reader must know to read its tree
//! ([`Revision::requires`]). An empty set is what 0.5.0 minted, byte for
//! byte, so heads without one keep verifying both ways; a head that
//! requires a feature this release does not know is refused by name, and
//! the set is covered by the head's signature.

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use base58::ToBase58 as _;
use ed25519_dalek::Signer as _;

use super::{Entity, Revision, TreeReference};
use crate::Did;
use crate::history::{Context, Edition, HistoryError, Origin, Version};

/// Heads 0.5.0 signed (`v0.5.0`'s own `counted` and inline-context test
/// heads, keys seeded 1 and 3), serialized as dag-cbor by 0.5.0.
const COUNTED_BY_0_5_0: &str = "a764747265659820070707070707070707070707070707070707070707070707070707070707070765636f756e741832666272616e63686d6272616e63683a6f70617175656669737375657278386469643a6b65793a7a364d6b6f6e334e656364364e6b6b79666f476f48786964327a6e476335394c55334b376d756261526346624c664c5866726567696f6ef56765646974696f6e1903e8697369676e617475726558400385b4df135a62217bbfed42f597caf1c545c6b526771f04e794bd6bc58a001d35c7e6052f6dd7815427de2ae0d3cfc59133bb114bb90c06fbc77d7e5068a906";
const INLINE_BY_0_5_0: &str = "a6647472656598200404040404040404040404040404040404040404040404040404040404040404666272616e63686d6272616e63683a6f70617175656669737375657278386469643a6b65793a7a364d6b7652584e596345374d4d6475796e575467654b624461543169696a44534338705a71585a633872485072663267636f6e7465787482835820a2e8c14fac2298364c8b34db1afb34750408de8991821ecfd8885f68ae2aa7cb0101835820ef324d697834937abfa977dd30088084d6611e8dbeb4ce0b2640f6ee2435c22d00016765646974696f6e01697369676e617475726558406e8ac141772c523f28c0cb67a655fc89b0ec5bfd706f27e234619a6651f673027f60ef2e4172f28dcf2afafff9441d8787255df4627093106c4a4c75f825d308";

/// A feature this release does not know.
const UNKNOWN: &str = "dialog/not-a-feature";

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

/// The `counted` head as 0.5.0 minted it, minted by this release.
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
    sign(&mut head, &key(1));
    head
}

fn requiring(features: &[&str]) -> Revision {
    let mut head = counted();
    head.requires = features.iter().map(|feature| feature.to_string()).collect();
    sign(&mut head, &key(1));
    head
}

/// A head 0.5.0 signed reads, verifies and writes back byte for byte,
/// requiring nothing.
#[test]
fn it_reads_a_head_0_5_0_signed_unchanged() {
    for stored in [COUNTED_BY_0_5_0, INLINE_BY_0_5_0] {
        let bytes = unhex(stored);
        let head: Revision = serde_ipld_dagcbor::from_slice(&bytes).expect("decodes");
        head.verify().expect("verifies");
        assert!(head.requires.is_empty());
        assert_eq!(
            serde_ipld_dagcbor::to_vec(&head).expect("encodes"),
            bytes,
            "written back byte for byte"
        );
    }
}

/// A head that requires nothing is what 0.5.0 minted: the same bytes,
/// so the same signature.
#[test]
fn it_mints_a_head_requiring_nothing_as_0_5_0_did() {
    assert_eq!(
        serde_ipld_dagcbor::to_vec(&counted()).expect("encodes"),
        unhex(COUNTED_BY_0_5_0)
    );
}

/// A head that requires a feature this release does not know is refused
/// by that feature's name, though its signature holds.
#[test]
fn it_refuses_a_head_requiring_a_feature_it_does_not_know() {
    let head = requiring(&[UNKNOWN]);
    let refused = head.verify();
    assert!(
        matches!(&refused, Err(HistoryError::RequiresFeature { feature }) if feature == UNKNOWN),
        "{refused:?}"
    );
}

/// The set is covered by the signature: stripping it or adding to it
/// after signing breaks the head.
#[test]
fn it_refuses_a_head_whose_set_changed_after_signing() {
    let mut stripped = requiring(&[UNKNOWN]);
    stripped.requires.clear();
    assert!(
        matches!(stripped.verify(), Err(HistoryError::InvalidSignature(_))),
        "a stripped set breaks the signature"
    );

    let mut extended = counted();
    extended.requires.insert(UNKNOWN.to_string());
    assert!(
        matches!(extended.verify(), Err(HistoryError::InvalidSignature(_))),
        "an added feature breaks the signature"
    );
}

/// A head carries the set it was minted on, and a merge requires what
/// either side required.
#[test]
fn it_carries_the_set_forward_and_takes_the_union_at_a_merge() {
    let issuer = did_of(&key(2));
    let tree = TreeReference::from([5u8; 32]);
    let branch: Entity = "branch:opaque".parse().expect("an entity");
    let ours = requiring(&["a"]);
    let mut theirs = counted();
    theirs.requires = BTreeSet::from(["b".to_string()]);

    let next = ours.advance(tree.clone(), branch.clone(), issuer.clone());
    assert_eq!(next.requires, BTreeSet::from(["a".to_string()]));

    let merged = ours.merge(&theirs, tree.clone(), branch.clone(), issuer.clone());
    assert_eq!(
        merged.requires,
        BTreeSet::from(["a".to_string(), "b".to_string()])
    );
    let merged = theirs.merge(&ours, tree, branch, issuer);
    assert_eq!(
        merged.requires,
        BTreeSet::from(["a".to_string(), "b".to_string()])
    );
}

/// A feature the release is built to know (here the test feature, which
/// tests and the `test-features` build know) is read like any head.
#[test]
fn it_reads_a_head_requiring_a_feature_it_knows() {
    requiring(&[super::TEST_FEATURE])
        .verify()
        .expect("a known feature reads");
}
