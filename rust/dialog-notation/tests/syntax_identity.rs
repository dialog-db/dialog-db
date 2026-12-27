//! The value and the entity of every form of the fixture documents,
//! against a record of them: `golden/syntax-identity.txt`.
//!
//! A form is named by its content: its entity is the reference of the
//! value its tree is kept as, and that value's bytes are what a replica
//! stores and syncs. A change that moves either one names every stored
//! form anew, so the record is compared whole and a difference fails.
//! The record is written again only on purpose, by running this test
//! natively with `SYNTAX_IDENTITY_RECORD=1`.

#[path = "support/forms.rs"]
mod forms;

use dialog_notation::Syntax;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const RECORD: &str = include_str!("golden/syntax-identity.txt");

/// FNV-1a over `bytes`, from `basis`.
fn fnv(bytes: impl Iterator<Item = u8>, basis: u64) -> u64 {
    bytes.fold(basis, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

/// A digest of `bytes` this file computes itself, so that the record
/// does not move with any hash the workspace has: the bytes hashed
/// forward and backward.
fn digest(bytes: &[u8]) -> String {
    format!(
        "{:016x}{:016x}",
        fnv(bytes.iter().copied(), 0xcbf2_9ce4_8422_2325),
        fnv(bytes.iter().rev().copied(), 0x6c62_272e_07bb_0142)
    )
}

/// One line for a form: its name, then its entity, the length of its
/// value's bytes and their digest, or why it has no value.
fn line(name: &str, tree: &Result<Syntax, String>) -> String {
    let said = match tree {
        Err(error) => format!("unread {error:?}"),
        Ok(tree) => match (tree.entity(), tree.encode()) {
            (Ok(entity), Ok(bytes)) => format!("{entity} {} {}", bytes.len(), digest(&bytes)),
            (entity, bytes) => format!(
                "refused {:?} {:?}",
                entity.err().map(|error| error.to_string()),
                bytes.err().map(|error| error.to_string())
            ),
        },
    };
    format!("{name} {said}")
}

fn record() -> String {
    forms::trees()
        .iter()
        .map(|(name, tree)| line(name, tree) + "\n")
        .collect()
}

#[dialog_common::test]
fn it_names_and_encodes_every_fixture_form_as_recorded() {
    let now = record();
    #[cfg(not(target_arch = "wasm32"))]
    if std::env::var_os("SYNTAX_IDENTITY_RECORD").is_some() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/golden/syntax-identity.txt"
        );
        std::fs::write(path, &now).expect("the record is written");
        return;
    }
    let (mut recorded, mut found) = (RECORD.lines(), now.lines());
    let mut count = 0;
    loop {
        match (recorded.next(), found.next()) {
            (None, None) => break,
            (recorded, found) => assert_eq!(
                found, recorded,
                "a form's entity or the bytes of its value moved (left: left: now, right: recorded)"
            ),
        }
        count += 1;
    }
    assert!(count > 100, "the record holds the fixtures' forms: {count}");
}

/// The value of a tree is one value however it is reached: the tree
/// read back from it, or from its bytes, has that value again (a struct
/// reads back in the order of its keys, so the tree itself may differ
/// from the one written), a value read out of its bytes has the
/// reference of the one built, and the entity named from the value is
/// the tree's.
#[dialog_common::test]
fn it_reads_every_fixture_form_back_from_its_value() {
    let mut read = 0;
    for (name, tree) in forms::trees() {
        let Ok(tree) = tree else { continue };
        let Ok(value) = tree.value() else { continue };
        let back = Syntax::try_from(&value).expect("a tree reads back from its value");
        assert_eq!(back.value().as_ref(), Ok(&value), "{name} from its value");
        let bytes = tree.encode().expect("a tree with a value has bytes");
        let decoded = Syntax::decode(&bytes).expect("a tree reads back from its bytes");
        assert_eq!(decoded, back, "{name} from its bytes");
        assert_eq!(decoded.encode().as_ref(), Ok(&bytes), "{name} to its bytes");
        assert_eq!(
            Some(value.reference()),
            tree.reference().ok(),
            "{name} by reference"
        );
        assert_eq!(decoded.entity(), tree.entity(), "{name} by entity");
        assert_eq!(
            Syntax::entity_of(&value),
            tree.entity(),
            "{name} named from its value"
        );
        read += 1;
    }
    assert!(read > 100, "the fixtures' forms have values: {read}");
}
