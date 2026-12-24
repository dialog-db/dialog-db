//! The read of the greatest keys of one collection: the entries of one
//! domain of attributes under one entity, the name half of whose attribute
//! is each entry's key.
//!
//! A reader that pages a keyed collection from its end (a chat log keyed by
//! position, rendered a window at a time) asks for the `count` greatest keys
//! below a key it has already shown. The read is one reverse read of what a
//! query of the same layer reads ([`QueryEnv::select_ordered`] in
//! reverse) that stops after `count` keys.
//!
//! What it costs:
//!
//! - **A committed line** is walked from the end of the collection's range,
//!   or from `below`: about one path of the tree, and the leaves holding
//!   the rows taken. A read of 50 keys takes 50 rows from a line whatever
//!   the length of the collection.
//! - **A memory store** (a session overlay, a memory layer, a staged
//!   write, the query's own changes) gives every row of the collection it
//!   holds, as a forward read of it does, and the read takes them from the
//!   last. A long collection belongs in a committed line.
//! - **A row hidden from the read** (a retraction, a placement keeping an
//!   attribute from a layer, a cell a staged choosing write settles) is
//!   walked and dropped, as in a forward read, and not counted in
//!   [`CollectionKeys::rows`].
//!
//! It is not a query: it holds no rule, records no demand, and is no
//! subscription. A read after a write reads again.

use dialog_capability::{Fork, Provider};
use dialog_common::{ConditionalSync, Holds};
use dialog_corpus::FactStream;
use dialog_corpus::selector::Constrained;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{DialogCorpusError, Entity, Name, NameShape, Selector, Symbol};
use dialog_effects::archive::Load as ArchiveLoad;
use dialog_effects::archive::{Get, Put};
use dialog_effects::authority::Identify;
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::blob::Read as BlobRead;
use dialog_effects::memory::Resolve;
use dialog_query::Keyed;
use dialog_search_tree::nodes;
use futures_util::StreamExt as _;

#[cfg(test)]
use super::{Bare, Forward};
use super::{QueryEnv, QueryLayer};
use crate::RemoteSite;
#[cfg(test)]
use crate::layer::Order;

/// What a read of the greatest keys of a collection answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionKeys {
    /// The keys, the greatest first, each once. A key is the name half of
    /// the attribute of an entry: the part after the domain and its `/`.
    pub keys: Vec<String>,
    /// How many rows the read took from the merge of what it reads. Two
    /// entries that share a key are two rows, so this is the count of keys
    /// plus the entries that repeat one. It counts the rows that reach the
    /// merge, after retractions and settled cells hide theirs, so it is not
    /// the work of the read: a row hidden above the keys answered is walked
    /// and not counted, and a memory store gives every row it holds.
    pub rows: usize,
}

/// What a read of the greatest keys asks: of which collection, of which
/// kind of key, below which, and how many.
#[derive(Debug, Clone)]
pub(crate) struct KeysRequest {
    /// The entity that holds the collection.
    pub(crate) of: Entity,
    /// The domain of the collection's attributes.
    pub(crate) domain: Symbol,
    /// Whether the collection is keyed by positions or by symbols.
    pub(crate) keyed: Keyed,
    /// Only keys strictly below this one, when given.
    pub(crate) below: Option<Name>,
    /// At most this many keys.
    pub(crate) count: usize,
}

impl KeysRequest {
    /// The request, refused when `below` is not a key of the kind the
    /// collection is keyed by: a symbol sorts above each position, so it
    /// would bound nothing.
    pub(crate) fn new(
        of: Entity,
        domain: Symbol,
        keyed: Keyed,
        below: Option<Name>,
        count: usize,
    ) -> Result<Self, DialogCorpusError> {
        if let Some(below) = &below
            && below.shape() != NameShape::from(keyed)
        {
            return Err(DialogCorpusError::InvalidRelation(format!(
                "{below} is not a key of a {keyed:?} collection"
            )));
        }
        Ok(Self {
            of,
            domain,
            keyed,
            below,
            count,
        })
    }
}

impl KeysRequest {
    /// The selector of the entries the request reads: those of the
    /// collection, below `below` when given. `None` when it asks for no
    /// key, and nothing is read.
    pub(crate) fn selector(&self) -> Option<Selector<Constrained>> {
        if self.count == 0 {
            return None;
        }
        let mut selector: Selector<Constrained> = Selector::new()
            .of(self.of.clone())
            .with_domain(&self.domain)
            .with_name_shape(NameShape::from(self.keyed));
        if let Some(below) = &self.below {
            selector = selector.the_less_than(format!("{}/{below}", self.domain));
        }
        Some(selector)
    }

    /// The keys of `rows`, the rows of [`selector`](Self::selector) read in
    /// reverse: at most `count` of them, each once.
    ///
    /// The reverse read itself is made by the caller, in generic code, so
    /// that it compiles where a reverse read is made and not in this crate
    /// beside the forward scan (see [`QueryEnv::select_ordered`]).
    pub(crate) async fn take(
        &self,
        mut rows: FactStream<'_>,
    ) -> Result<CollectionKeys, DialogCorpusError> {
        let prefix = format!("{}/", self.domain);
        let mut answer = CollectionKeys::none();
        // The rows of one key sit side by side, as every index sorts them by
        // the attribute, so a key that repeats the last one is the same key.
        while answer.keys.len() < self.count
            && let Some(row) = rows.next().await
        {
            let view = row?;
            answer.rows += 1;
            let the = view.the_bytes()?;
            let key = the
                .strip_prefix(prefix.as_bytes())
                .and_then(|key| str::from_utf8(key).ok())
                .ok_or_else(|| {
                    DialogCorpusError::InvalidRelation(format!(
                        "a row of the collection {} has the attribute {}",
                        self.domain,
                        String::from_utf8_lossy(&the)
                    ))
                })?;
            if answer.keys.last().map(String::as_str) != Some(key) {
                answer.keys.push(key.to_owned());
            }
        }
        Ok(answer)
    }
}

impl CollectionKeys {
    /// The answer that holds no key.
    pub(crate) fn none() -> Self {
        Self {
            keys: Vec::new(),
            rows: 0,
        }
    }
}

/// The rows `selector` reads through `env` in `order`, each owned: for a
/// test that a read in one order answers what a read in the other does.
#[cfg(test)]
pub(crate) async fn rows_in_order(
    env: &QueryEnv<'_>,
    selector: Selector<Constrained>,
    order: Order,
) -> Result<Vec<dialog_corpus::Fact>, DialogCorpusError> {
    let mut rows = match order {
        Order::Ascending => env.select_ordered::<Bare, Forward>(selector).await?,
        Order::Descending => env.select_reverse::<()>(selector).await?,
    };
    let mut facts = Vec::new();
    while let Some(row) = rows.next().await {
        facts.push(row?.to_owned()?);
    }
    Ok(facts)
}

impl<'a> QueryLayer<'a> {
    /// Stage a read of the greatest keys of one collection: the entries of
    /// `of` under `domain` whose key is of the kind `keyed`, below `below`
    /// when given. It answers at most `count` keys, the greatest first,
    /// each once. Call `.perform(&env)` to execute.
    ///
    /// It reads what a [`select`](Self::select) of this layer reads (its
    /// lines, its memory layers, its overlay and changes) in reverse, and
    /// stops after `count` keys: on a committed line about one path of the
    /// tree, whatever the collection's length; a memory store gives every
    /// row of the collection it holds. It records no demand and is no
    /// subscription. See [`CollectionKeys`].
    pub fn keys(
        &self,
        of: Entity,
        domain: Symbol,
        keyed: Keyed,
        below: Option<Name>,
        count: usize,
    ) -> KeysQuery<'a> {
        KeysQuery {
            layer: self.clone(),
            request: KeysRequest::new(of, domain, keyed, below, count),
        }
    }
}

/// A read of the greatest keys of a collection over a [`QueryLayer`], ready
/// to be performed. Created by [`QueryLayer::keys`].
pub struct KeysQuery<'a> {
    layer: QueryLayer<'a>,
    request: Result<KeysRequest, DialogCorpusError>,
}

impl<'a> KeysQuery<'a> {
    /// Execute the read.
    ///
    /// A `below` whose kind is not the collection's fails with
    /// [`DialogCorpusError::InvalidRelation`].
    pub async fn perform<Env>(self, env: &'a Env) -> Result<CollectionKeys, DialogCorpusError>
    where
        Env: Provider<BlobRead>
            + Provider<Get>
            + Provider<Put>
            + Provider<Resolve>
            + Provider<Identify>
            + Provider<ArchiveLoad>
            + Provider<nodes::Read<CorpusNode>>
            + Provider<nodes::Preload<CorpusNode>>
            + Provider<nodes::Write<CorpusNode>>
            + Provider<BlobLoad>
            + Provider<dialog_corpus::Preload>
            + Provider<Fork<RemoteSite, Resolve>>
            + Holds
            + ConditionalSync
            + 'static,
    {
        let KeysQuery { layer, request } = self;
        let request = request?;
        let operator = Identify
            .perform(env)
            .await
            .map_err(|e| DialogCorpusError::Storage(format!("identify: {e}")))?;
        // Pinned once, as a select pins its lines.
        let views = layer.pin();
        let overlay = layer.overlay_at(&views, &operator);
        // Only a read through a stack resolves its layers, once, boxed
        // so a read through none carries no state for it.
        let composite = if layer.layout().is_some() {
            Box::pin(layer.resolve(views, crate::erased(env))).await?
        } else {
            layer.composite(views, None)
        };
        let query_env = QueryEnv::over(composite, overlay, env);
        let Some(selector) = request.selector() else {
            return Ok(CollectionKeys::none());
        };
        let rows = query_env.select_reverse::<Env>(selector).await?;
        request.take(rows).await
    }
}
