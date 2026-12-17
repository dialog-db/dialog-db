use super::*;
use std::collections::BTreeSet;

/// Bounded query for an unsaved page. Favor the title and recurring words.
/// BM25 supplies corpus-specific rarity when the posting lists are scored.
pub fn page_keywords(title: &str, body: &str) -> String {
    let mut counts = BTreeMap::<String, (usize, usize)>::new();
    for (text, weight) in [(title, 6), (body, 1)] {
        for word in text.split(|c: char| !c.is_alphanumeric()) {
            if word.chars().count() < 3 || !word.chars().any(char::is_alphabetic) {
                continue;
            }
            let word = word.to_lowercase();
            if matches!(
                word.as_str(),
                "the"
                    | "and"
                    | "for"
                    | "from"
                    | "that"
                    | "this"
                    | "with"
                    | "are"
                    | "was"
                    | "were"
                    | "you"
                    | "your"
                    | "our"
                    | "have"
                    | "has"
                    | "will"
                    | "can"
                    | "not"
                    | "but"
                    | "they"
                    | "their"
                    | "about"
                    | "more"
                    | "read"
                    | "all"
                    | "how"
                    | "what"
                    | "when"
                    | "which"
                    | "there"
                    | "into"
                    | "its"
                    | "sign"
                    | "home"
                    | "menu"
                    | "cookies"
                    | "privacy"
                    | "share"
                    | "subscribe"
            ) {
                continue;
            }
            let order = counts.len();
            counts.entry(word).or_insert((0, order)).0 += weight;
        }
    }
    let mut words: Vec<_> = counts.into_iter().collect();
    words.sort_by_key(|(_, (count, order))| (std::cmp::Reverse(*count), *order));
    words
        .into_iter()
        .take(24)
        .map(|(word, _)| word)
        .collect::<Vec<_>>()
        .join(" ")
}

fn terms(text: &str) -> impl Iterator<Item = Digest> + '_ {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .map(|s| *blake3::hash(s.to_lowercase().as_bytes()).as_bytes())
}

mod blocks;
pub(super) use blocks::Changes;
use futures_util::{StreamExt, stream};

impl Index {
    /// Read just the selected posting ranges. Score each distinct term once
    /// and boost consecutive matches in query order, including repeated words.
    pub async fn lexical(
        &self,
        env: &impl Reader,
        query: &str,
        limit: usize,
    ) -> Result<Vec<(Id, f64)>> {
        self.score_terms(env, query, limit, false).await
    }

    /// Match page keywords as an unordered set. Require two distinct terms
    /// so a single common word cannot surface a page by itself.
    pub async fn similar(
        &self,
        env: &impl Reader,
        keywords: &str,
        limit: usize,
    ) -> Result<Vec<(Id, f64)>> {
        self.score_terms(env, keywords, limit, true).await
    }

    async fn score_terms(
        &self,
        env: &impl Reader,
        query: &str,
        limit: usize,
        related: bool,
    ) -> Result<Vec<(Id, f64)>> {
        let Some(header) = self.header(env).await? else {
            return Ok(vec![]);
        };
        score(
            &Local(self, env),
            header.count,
            header.tokens,
            query,
            limit,
            related,
        )
        .await
    }
}

pub(crate) trait Source {
    async fn get(&self, key: Key) -> Result<Option<Vec<u8>>>;
    fn range(
        &self,
        bounds: std::ops::Range<Key>,
    ) -> impl futures_util::Stream<Item = Result<Vec<u8>>>;
}

struct Local<'a, E>(&'a Index, &'a E);
impl<E: Reader> Source for Local<'_, E> {
    async fn get(&self, key: Key) -> Result<Option<Vec<u8>>> {
        Ok(self.0.tree.get(&key, self.1).await?)
    }
    fn range(
        &self,
        bounds: std::ops::Range<Key>,
    ) -> impl futures_util::Stream<Item = Result<Vec<u8>>> {
        self.0
            .tree
            .stream_range(bounds, self.1)
            .map(|entry| Ok(entry?.value))
    }
}

pub(crate) async fn score(
    source: &impl Source,
    documents: u64,
    tokens: u64,
    query: &str,
    limit: usize,
    related: bool,
) -> Result<Vec<(Id, f64)>> {
    if documents == 0 || tokens == 0 {
        return Ok(vec![]);
    }
    let words: Vec<_> = terms(query).collect();
    let avg = tokens as f64 / documents as f64;
    if limit == 0 {
        return Ok(Vec::new());
    }
    // One ordered cursor per distinct term. Only a single passage's
    // positions are needed for phrase matching at the merge frontier.
    let mut cursors = Vec::new();
    let mut heads = BTreeMap::new();
    for term in words.iter().copied().collect::<BTreeSet<_>>() {
        let end = key(2, term, Id::MAX);
        let Some(raw) = source.get(end).await? else {
            continue;
        };
        let (count, last) = blocks::tail(&raw)?;
        ensure!(count <= documents, "invalid document frequency");
        let idf = ((documents as f64 + 1.0) / (count as f64 + 0.5)).ln();
        let interior = source
            .range(key(2, term, 0)..end)
            .and_then(|entry| async move {
                Ok(stream::iter(
                    blocks::decode(&entry)?
                        .into_iter()
                        .map(Ok::<_, anyhow::Error>),
                ))
            })
            .try_flatten();
        let mut cursor = Box::pin(
            interior
                .take(if last.len() as u64 == count {
                    0
                } else {
                    usize::MAX
                })
                .chain(stream::iter(last.into_iter().map(Ok::<_, anyhow::Error>))),
        );
        if let Some((id, posting)) = cursor.try_next().await? {
            heads.insert((id, cursors.len()), posting);
            cursors.push((term, idf, cursor));
        }
    }
    // BM25 scores are nonnegative, so their bits sort numerically.
    let mut best = BTreeSet::new();
    while let Some((&(passage, _), _)) = heads.first_key_value() {
        let mut score = 0.;
        let mut found = BTreeMap::new();
        while heads
            .first_key_value()
            .is_some_and(|(&(id, _), _)| id == passage)
        {
            let ((_, i), posting) = heads.pop_first().unwrap();
            let (term, idf, cursor) = &mut cursors[i];
            let tf = posting.positions.len() as f64;
            let norm = 1.2 * (0.25 + 0.75 * f64::from(posting.length) / avg);
            score += *idf * 2.2 * tf / (tf + norm);
            found.insert(*term, posting.positions);
            if let Some((id, p)) = cursor.try_next().await? {
                heads.insert((id, i), p);
            }
        }
        if related && found.len() < 2 {
            continue;
        }
        if !related
            && words.len() > 1
            && found.get(&words[0]).is_some_and(|starts| {
                starts.iter().any(|&start| {
                    words.iter().enumerate().skip(1).all(|(i, w)| {
                        found.get(w).is_some_and(|list| {
                            list.binary_search(&start.saturating_add(i as u32)).is_ok()
                        })
                    })
                })
            })
        {
            score *= 2.;
        }
        best.insert((std::cmp::Reverse(score.to_bits()), passage));
        if best.len() > limit {
            best.pop_last();
        }
    }
    Ok(best
        .into_iter()
        .map(|(bits, id)| (id, f64::from_bits(bits.0)))
        .collect())
}
