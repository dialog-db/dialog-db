//! Read postings through the same pinned corpus and hydration route as facts.
//! A missing or outdated seal is a cache miss, never a negative search result.
use super::*;
use dialog_corpus::{
    Revision, State,
    search::{SearchPublication, search_key},
    tree::{Corpus, CorpusNode},
};
use futures_util::StreamExt;
use lexical::Source;

/// The same node provider used by a branch's fact reads.
pub trait Store:
    Provider<nodes::Read<CorpusNode>> + Provider<nodes::Preload<CorpusNode>> + ConditionalSync
{
}
impl<T: Provider<nodes::Read<CorpusNode>> + Provider<nodes::Preload<CorpusNode>> + ConditionalSync>
    Store for T
{
}

/// A full set of resolved fields. Only locators and compressed postings
/// enter the corpus. The source text stays with its original facts.
#[derive(Default)]
pub struct Projection {
    terms: lexical::Changes,
    rows: Rows,
    tokens: u64,
}

impl Projection {
    /// The locator is application metadata needed to fetch a winning hit.
    pub fn add(&mut self, id: Id, text: &str, locator: Vec<u8>) -> Result<()> {
        ensure!(!self.rows.contains_key(&doc(id)), "duplicate search field");
        self.tokens += self.terms.record(id, text, true)?;
        self.rows.insert(doc(id), locator);
        Ok(())
    }

    /// Replace only different rows, including retiring obsolete block anchors.
    /// The branch checks the source tree again inside the publish lock.
    pub async fn prepare(
        mut self,
        namespace: Digest,
        source: &Revision,
        corpus: &Corpus,
        store: &impl Store,
    ) -> Result<SearchPublication> {
        ensure!(
            corpus.root().as_bytes() == source.tree.hash(),
            "different source tree"
        );
        let count = self.rows.len() as u64;
        self.terms.pack_all(&mut self.rows);
        let mut changes = Vec::new();
        let bounds = search_key(&namespace, &[0; 41])..=search_key(&namespace, &[255; 41]);
        let previous = corpus.stream_range(bounds, store);
        pin_mut!(previous);
        while let Some(entry) = previous.try_next().await? {
            let State::Added(datum) = entry.value else {
                continue;
            };
            let suffix: Key = entry.key.as_ref()[33..].try_into()?;
            match self.rows.get(&suffix) {
                None => changes.push((suffix, None)),
                Some(bytes) if Some(bytes) == datum.blob.as_ref() => {
                    self.rows.remove(&suffix);
                }
                _ => {}
            }
        }
        changes.extend(self.rows.into_iter().map(|(k, v)| (k, Some(v))));
        let header = serde_json::to_vec(&(2u8, count, self.tokens))?;
        Ok(SearchPublication::new(source, &namespace, &header, changes))
    }
}

/// A search and its subsequent locator reads share one immutable revision.
pub struct Replica<'a, E> {
    namespace: Digest,
    corpus: &'a Corpus,
    store: &'a E,
    count: u64,
    tokens: u64,
}
impl<'a, E: Store> Replica<'a, E> {
    /// Only the exact revision that sealed the projection can serve queries.
    pub async fn open(
        namespace: Digest,
        head: &Revision,
        corpus: &'a Corpus,
        store: &'a E,
    ) -> Result<Option<Self>> {
        Self::open_with(namespace, head, corpus, store, |_| async { Ok(false) }).await
    }

    /// Permit an earlier seal only when the caller can prove all intervening
    /// revisions preserve this projection. Never accept an unverified merge.
    pub async fn open_with<F>(
        namespace: Digest,
        head: &Revision,
        corpus: &'a Corpus,
        store: &'a E,
        unchanged: impl FnOnce(dialog_corpus::history::Version) -> F,
    ) -> Result<Option<Self>>
    where
        F: std::future::Future<Output = Result<bool>>,
    {
        use dialog_corpus::history::{VERSION_LENGTH, Version};
        ensure!(
            corpus.root().as_bytes() == head.tree.hash(),
            "different replica tree"
        );
        let Some(State::Added(datum)) = corpus.get(&search_key(&namespace, &[]), store).await?
        else {
            return Ok(None);
        };
        let Some(bytes) = datum
            .blob
            .as_deref()
            .and_then(|v| v.get(32..32 + VERSION_LENGTH))
        else {
            return Ok(None);
        };
        let sealed = Version::from_key_bytes(bytes)?;
        if sealed != head.version() && !unchanged(sealed).await? {
            return Ok(None);
        }
        let Some(header) = dialog_corpus::search::search_header(&datum, sealed) else {
            return Ok(None);
        };
        let (format, count, tokens): (u8, u64, u64) = serde_json::from_slice(header)?;
        if format != 2 {
            return Ok(None);
        }
        Ok(Some(Self {
            namespace,
            corpus,
            store,
            count,
            tokens,
        }))
    }

    /// Return ranked IDs without loading any source passages.
    pub async fn search(&self, query: &str, limit: usize, related: bool) -> Result<Vec<(Id, f64)>> {
        lexical::score(self, self.count, self.tokens, query, limit, related).await
    }

    /// Read one matching field's locator by ID.
    pub async fn locator(&self, id: Id) -> Result<Vec<u8>> {
        self.get(doc(id)).await?.context("missing hit locator")
    }
}

impl<E: Store> Source for Replica<'_, E> {
    async fn get(&self, key: Key) -> Result<Option<Vec<u8>>> {
        match self
            .corpus
            .get(&search_key(&self.namespace, &key), self.store)
            .await?
        {
            Some(State::Added(d)) => Ok(Some(d.blob.context("missing index bytes")?)),
            _ => Ok(None),
        }
    }
    fn range(
        &self,
        bounds: std::ops::Range<Key>,
    ) -> impl futures_util::Stream<Item = Result<Vec<u8>>> {
        let range =
            search_key(&self.namespace, &bounds.start)..search_key(&self.namespace, &bounds.end);
        self.corpus
            .stream_range(range, self.store)
            .filter_map(|entry| async move {
                match entry {
                    Ok(entry) => match entry.value {
                        State::Added(d) => Some(d.blob.context("missing posting bytes")),
                        State::Removed => None,
                    },
                    Err(e) => Some(Err(e.into())),
                }
            })
    }
}
