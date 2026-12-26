//! Repairing the context region of a head's tree.
//!
//! A replica adopts a head by its root without reading the context the head
//! keeps in its tree. When a merge reads it and it is not one any head
//! writes, the context is worked out from the revision records instead (see
//! [`region_context`](super::context::region_context)). The merge then has
//! to start from a tree whose region holds that context, or the head it
//! mints would carry the malformed one on under its own signature.

use dialog_capability::{Provider, Subject};
use dialog_common::ConditionalSync;
use dialog_corpus::history::{Context, region_in, region_writes};
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{ArchiveDelta, CONTEXT_KEY_TAG, DialogCorpusError, context_key};
use dialog_effects::blob::Import as BlobImport;
use dialog_search_tree::nodes;

use crate::repository::archive::{TreeEnv, persist};
use crate::{Index, Revision};

/// `tree`, the tree of `head`, with the region it should have: `context`,
/// what the head has seen, and nothing else.
pub(crate) async fn repaired<Env>(
    subject: &Subject,
    tree: Index,
    head: &Revision,
    context: &Context,
    store: &dyn TreeEnv,
    env: &Env,
) -> Result<Index, DialogCorpusError>
where
    Env: Provider<nodes::Write<CorpusNode>>
        + Provider<BlobImport>
        + ConditionalSync
        + ?Sized
        + 'static,
{
    let region = region_in(&tree, &store).await?;
    let malformed = region.malformed.into_iter().map(|(key, _)| key);
    let unseen = region
        .context
        .iter()
        .filter(|(origin, _)| context.get(origin).is_none())
        .map(|(origin, _)| context_key(origin));
    let mut edited = tree.edit();
    for key in malformed.chain(unseen) {
        debug_assert_eq!(key.as_ref().first(), Some(&CONTEXT_KEY_TAG));
        edited = edited.delete(&key, &store).await?;
    }
    for (key, entry) in region_writes(head.version(), context, &[None]) {
        edited = edited.insert(key, entry, &store).await?;
    }
    let mut delta = ArchiveDelta::zero();
    let repaired = edited.persist(delta.nodes())?;
    persist(subject, &mut delta, env).await?;
    Ok(repaired)
}
