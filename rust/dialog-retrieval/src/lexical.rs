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

#[derive(Serialize, Deserialize)]
struct Posting {
    length: u32,
    positions: Vec<u32>,
}

pub(super) fn index(rows: &mut Rows, passage: Id, text: &str) -> Result<u64> {
    let mut postings = BTreeMap::<Digest, Vec<u32>>::new();
    let mut length = 0u32;
    for term in terms(text) {
        postings.entry(term).or_default().push(length);
        length = length.checked_add(1).context("passage too long")?;
    }
    for (term, positions) in postings {
        rows.insert(
            key(2, term, passage),
            serde_json::to_vec(&Posting { length, positions })?,
        );
    }
    Ok(u64::from(length))
}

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
        let words: Vec<_> = terms(query).collect();
        let avg = header.tokens as f64 / header.count as f64;
        let mut scores = BTreeMap::<Id, f64>::new();
        let mut positions = BTreeMap::<Id, BTreeMap<Digest, Vec<u32>>>::new();
        for term in words.iter().copied().collect::<BTreeSet<_>>() {
            let entries: Vec<_> = self
                .tree
                .stream_range(key(2, term, 0)..=key(2, term, Id::MAX), env)
                .try_collect()
                .await?;
            let idf = ((header.count as f64 + 1.0) / (entries.len() as f64 + 0.5)).ln();
            for entry in entries {
                let passage = id(&entry.key);
                let posting: Posting = serde_json::from_slice(&entry.value)?;
                let tf = posting.positions.len() as f64;
                let norm = 1.2 * (0.25 + 0.75 * f64::from(posting.length) / avg);
                *scores.entry(passage).or_default() += idf * 2.2 * tf / (tf + norm);
                positions
                    .entry(passage)
                    .or_default()
                    .insert(term, posting.positions);
            }
        }
        if related {
            scores.retain(|id, _| positions[id].len() >= 2);
        } else if words.len() > 1 {
            for (passage, found) in positions {
                if let Some(starts) = found.get(&words[0]) {
                    let phrase = starts.iter().any(|&start| {
                        words.iter().enumerate().skip(1).all(|(i, w)| {
                            found.get(w).is_some_and(|list| {
                                list.binary_search(&start.saturating_add(i as u32)).is_ok()
                            })
                        })
                    });
                    if phrase {
                        *scores.get_mut(&passage).unwrap() *= 2.0;
                    }
                }
            }
        }
        Ok(top(scores, limit))
    }
}
