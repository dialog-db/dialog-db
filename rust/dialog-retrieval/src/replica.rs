//! Read postings through the same pinned corpus and hydration route as facts.
//! A missing or outdated seal is a cache miss, never a negative search result.
use super::*;
use dialog_corpus::history::Version;
use dialog_corpus::{
    Revision, State,
    search::{SearchPublication, search_key},
    tree::{Corpus, CorpusNode},
};
use futures_util::StreamExt;
use lexical::Source;

const FORMAT: u8 = 3;

fn field(text: &str, locator: &[u8]) -> Vec<u8> {
    [blake3::hash(text.as_bytes()).as_bytes().as_slice(), locator].concat()
}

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
        self.tokens += self.terms.replace(id, None, Some(text))?.1;
        self.rows.insert(doc(id), field(text, &locator));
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
        let header = serde_json::to_vec(&(FORMAT, count, self.tokens))?;
        Ok(SearchPublication::new(source, &namespace, &header, changes))
    }
}

/// Net changes to resolved fields since a sealed projection. Like FTS5's
/// external-content delete, a replacement supplies the original text.
/// Only its fingerprint is stored beside the locator.
#[derive(Default)]
pub struct Edits<'a>(BTreeMap<Id, Edit<'a>>);

struct Edit<'a> {
    before: Option<&'a str>,
    after: Option<(&'a str, Vec<u8>)>,
}

impl<'a> Edits<'a> {
    /// Supply one resolved change per field. None on the left inserts,
    /// None on the right retracts. Empty strings are valid fields.
    pub fn change(
        &mut self,
        id: Id,
        before: Option<&'a str>,
        after: Option<(&'a str, Vec<u8>)>,
    ) -> Result<()> {
        ensure!(!self.0.contains_key(&id), "duplicate field edit");
        self.0.insert(id, Edit { before, after });
        Ok(())
    }

    /// Read only affected locators, term tails and the blocks covering the
    /// edited IDs. The caller must verify that the batch covers every change
    /// since the supplied seal, rejecting merges or unverified history.
    /// A missing or legacy seal requires a full Projection.
    pub async fn prepare<F>(
        self,
        namespace: Digest,
        head: &Revision,
        corpus: &Corpus,
        store: &impl Store,
        covers: impl FnOnce(Version) -> F,
    ) -> Result<Option<SearchPublication>>
    where
        F: std::future::Future<Output = Result<bool>>,
    {
        let Some(base) = Replica::open_with(namespace, head, corpus, store, covers).await? else {
            return Ok(None);
        };
        if base.format != FORMAT {
            return Ok(None);
        }
        let (mut count, mut tokens) = (base.count, base.tokens);
        let (mut old, mut rows) = (Rows::new(), Rows::new());
        let mut terms = lexical::Changes::default();
        for (id, edit) in self.0 {
            let prior = base.get(doc(id)).await?;
            let (removed, added) =
                terms.replace(id, edit.before, edit.after.as_ref().map(|(text, _)| *text))?;
            match (edit.before, prior) {
                (Some(text), Some(bytes)) => {
                    ensure!(
                        bytes.starts_with(blake3::hash(text.as_bytes()).as_bytes()),
                        "previous field text differs from projection"
                    );
                    old.insert(doc(id), bytes);
                    count = count.checked_sub(1).context("invalid field count")?;
                    tokens = tokens.checked_sub(removed).context("invalid token count")?;
                }
                (None, None) => {}
                _ => anyhow::bail!("previous field presence differs from projection"),
            }
            if let Some((text, locator)) = edit.after {
                rows.insert(doc(id), field(text, &locator));
                count = count.checked_add(1).context("field count overflow")?;
                tokens = tokens.checked_add(added).context("token count overflow")?;
            }
        }
        terms.apply(&base, &mut old, &mut rows).await?;
        let mut changes = Vec::new();
        for (key, previous) in old {
            let next = rows.remove(&key);
            if next.as_ref() != Some(&previous) {
                changes.push((key, next));
            }
        }
        changes.extend(rows.into_iter().map(|(k, v)| (k, Some(v))));
        let header = serde_json::to_vec(&(FORMAT, count, tokens))?;
        Ok(Some(SearchPublication::new(
            head, &namespace, &header, changes,
        )))
    }
}

/// A search and its subsequent locator reads share one immutable revision.
pub struct Replica<'a, E> {
    namespace: Digest,
    format: u8,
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
        unchanged: impl FnOnce(Version) -> F,
    ) -> Result<Option<Self>>
    where
        F: std::future::Future<Output = Result<bool>>,
    {
        use dialog_corpus::history::VERSION_LENGTH;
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
        if !matches!(format, 2 | FORMAT) {
            return Ok(None);
        }
        Ok(Some(Self {
            namespace,
            format,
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
        let bytes = self.get(doc(id)).await?.context("missing hit locator")?;
        if self.format == 2 {
            return Ok(bytes);
        }
        Ok(bytes.get(32..).context("short field fingerprint")?.to_vec())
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
    ) -> impl futures_util::Stream<Item = Result<(Key, Vec<u8>)>> {
        let range =
            search_key(&self.namespace, &bounds.start)..search_key(&self.namespace, &bounds.end);
        self.corpus
            .stream_range(range, self.store)
            .filter_map(|entry| async move {
                match entry {
                    Ok(entry) => match entry.value {
                        State::Added(d) => Some(posting_row(entry.key.as_ref(), d.blob)),
                        State::Removed => None,
                    },
                    Err(e) => Some(Err(e.into())),
                }
            })
    }
}

fn posting_row(key: &[u8], blob: Option<Vec<u8>>) -> Result<(Key, Vec<u8>)> {
    let suffix = key.get(33..).context("short posting key")?.try_into()?;
    Ok((suffix, blob.context("missing posting bytes")?))
}
