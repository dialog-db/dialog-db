//! A stack layer's head is read back from the revision record its commit
//! wrote into the layer's tree, not from a cell. The record carries the
//! head's format fields, so the head read back keeps its level, and one
//! past what this release reads is refused there as a head read from a
//! cell is.

use dialog_capability::identity::{Fields, MINTS, READS_UP_TO};
use dialog_corpus::history::RevisionRecord;

use super::{Pointed, revision_from};
use crate::{CommitError, ResolveError, Revision, TreeReference};

fn head() -> Revision {
    let issuer = "did:key:z6Mkon3Necd6NkkyfoGoHxid2znGc59LU3K7mubaRcFbLfLX"
        .parse()
        .expect("a did");
    Revision::new(
        TreeReference::from([7u8; 32]),
        "branch:layer"
            .parse::<dialog_corpus::Entity>()
            .expect("an entity"),
        issuer,
    )
}

fn pointed(head: &Revision) -> Pointed {
    Pointed {
        revision: head.version().entity(),
        tree: head.tree.clone(),
        standing: None,
    }
}

fn record(head: &Revision) -> RevisionRecord {
    let authority = head.issuer.clone();
    RevisionRecord::create(head, &authority, Vec::new(), Vec::new())
}

/// A layer head minted by this release reads back at the level it was
/// minted at.
#[dialog_common::test]
fn it_reads_a_layer_head_back_at_its_level() {
    let head = head();
    assert_eq!(head.format.level().ok(), Some(MINTS));
    let read = revision_from(record(&head), &pointed(&head)).expect("read back");
    assert_eq!(read.format, head.format);
    assert_eq!(read.format.level().ok(), Some(MINTS));
}

/// A layer head whose record states a level past what this release reads
/// is refused by its level, not read as a head carrying no fields.
#[dialog_common::test]
fn it_refuses_a_layer_head_at_a_newer_format() {
    let head = head();
    let mut newer = record(&head);
    newer.head_format = Fields::at_level(READS_UP_TO + 1);
    let refused = revision_from(newer, &pointed(&head));
    assert!(
        matches!(
            refused,
            Err(CommitError::Resolve(ResolveError::NewerFormat { level, reads_up_to }))
                if level == READS_UP_TO + 1 && reads_up_to == READS_UP_TO
        ),
        "{refused:?}"
    );
}
