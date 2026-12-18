//! Experimental revisioned passage search. Caller supplies stable IDs, canonical
//! fixed-point vectors and the resolved edits for a single space.
use anyhow::{Context, Result, ensure};
use dialog_capability::Provider;
use dialog_common::{Blake3Hash, ConditionalSync};
use dialog_effects::archive::prelude::CatalogScope;
use dialog_search_tree::{Delta, PersistentNode, PersistentTree, nodes};
use futures_util::{TryStreamExt, pin_mut};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

mod lexical;
mod proximity;

pub use lexical::page_keywords;
pub use proximity::Probe;
pub type Id = u64;
type Digest = [u8; 32];
type Key = [u8; 41];
type Node = PersistentNode<Key, Vec<u8>>;
type Rows = BTreeMap<Key, Vec<u8>>;

pub trait Reader:
    Provider<nodes::Read<Node>> + Provider<nodes::Preload<Node>> + ConditionalSync
{
}
impl<T> Reader for T where
    T: Provider<nodes::Read<Node>> + Provider<nodes::Preload<Node>> + ConditionalSync
{
}

fn key(tag: u8, hash: Digest, id: Id) -> Key {
    let mut k = [0; 41];
    k[0] = tag;
    k[1..33].copy_from_slice(&hash);
    k[33..].copy_from_slice(&id.to_be_bytes());
    k
}

fn id(k: &Key) -> Id {
    Id::from_be_bytes(k[33..].try_into().unwrap())
}

const HEADER: Key = [0; 41];
fn doc(id: Id) -> Key {
    key(1, [0; 32], id)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Passage {
    pub text: String,
    pub vector: Vec<i16>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Debug)]
pub struct Profile {
    /// Fingerprint of model weights, preprocessing and fixed-point conversion.
    pub model: Digest,
    pub dimensions: u16,
}

#[derive(Serialize, Deserialize)]
struct Header {
    version: u8,
    profile: Profile,
    count: u64,
    tokens: u64,
    proximity: Option<Digest>,
}

#[derive(Clone)]
pub struct Index {
    tree: PersistentTree<Key, Vec<u8>>,
}

impl Index {
    pub fn new(catalog: CatalogScope) -> Self {
        Self {
            tree: PersistentTree::empty_in(catalog),
        }
    }

    pub fn open(catalog: CatalogScope, root: Blake3Hash) -> Self {
        Self {
            tree: PersistentTree::at(catalog, root),
        }
    }

    pub fn root(&self) -> &Blake3Hash {
        self.tree.root()
    }

    async fn header(&self, env: &impl Reader) -> Result<Option<Header>> {
        let Some(raw) = self.tree.get(&HEADER, env).await? else {
            return Ok(None);
        };
        let header: Header = serde_json::from_slice(&raw)?;
        ensure!(header.version == 2, "unsupported index format");
        Ok(Some(header))
    }

    pub async fn passage(&self, env: &impl Reader, passage: Id) -> Result<Option<Passage>> {
        self.tree
            .get(&doc(passage), env)
            .await?
            .map(|v| Ok(serde_json::from_slice(&v)?))
            .transpose()
    }

    /// Apply a resolved batch. None retracts a passage. No clocks, counters or
    /// parent links enter the derived root. Conflicts are resolved upstream.
    pub async fn apply<E: Reader + Provider<nodes::Write<Node>>>(
        &self,
        env: &E,
        profile: Profile,
        changes: BTreeMap<Id, Option<Passage>>,
    ) -> Result<Self> {
        // A zero-dimensional profile indexes only lexical postings.
        let previous = self.header(env).await?;
        let mut old = Rows::new();
        let mut rows = Rows::new();
        if let Some(h) = &previous {
            ensure!(profile == h.profile, "incompatible embedding profile");
            old.insert(HEADER, serde_json::to_vec(h)?);
        }
        let mut header = previous.unwrap_or(Header {
            version: 2,
            profile,
            count: 0,
            tokens: 0,
            proximity: None,
        });
        let mut vectors = Vec::new();
        let mut terms = lexical::Changes::default();
        for (&id, change) in &changes {
            let prior = self.passage(env, id).await?;
            if prior.as_ref() == change.as_ref() {
                continue;
            }
            let (removed, added) = terms.replace(
                id,
                prior.as_ref().map(|p| p.text.as_str()),
                change.as_ref().map(|p| p.text.as_str()),
            )?;
            header.tokens = header
                .tokens
                .checked_sub(removed)
                .and_then(|n| n.checked_add(added))
                .context("invalid token count")?;
            if let Some(p) = &prior {
                old.insert(doc(id), serde_json::to_vec(p)?);
                header.count -= 1;
            }
            if let Some(p) = change {
                ensure!(
                    p.vector.len() == usize::from(header.profile.dimensions),
                    "vector dimension mismatch"
                );
                rows.insert(doc(id), serde_json::to_vec(p)?);
                header.count += 1;
            }
            if prior.as_ref().map(|p| &p.vector) != change.as_ref().map(|p| &p.vector) {
                vectors.push((id, prior.map(|p| p.vector)));
            }
        }
        terms
            .apply(&lexical::Local(self, env), &mut old, &mut rows)
            .await?;
        if header.profile.dimensions > 0 && !vectors.is_empty() {
            if header.proximity.is_none() || vectors.iter().any(|(id, _)| proximity::level(*id) > 0)
            {
                // A promoted representative can change the partition of other
                // points. Repartition vectors, retaining unchanged bucket hashes.
                let mut docs = BTreeMap::new();
                let entries = self.tree.stream_range(doc(0)..=doc(Id::MAX), env);
                pin_mut!(entries);
                while let Some(entry) = entries.try_next().await? {
                    docs.insert(
                        id(&entry.key),
                        serde_json::from_slice::<Passage>(&entry.value)?,
                    );
                }
                for (id, change) in changes {
                    if let Some(p) = change {
                        docs.insert(id, p);
                    } else {
                        docs.remove(&id);
                    }
                }
                let buckets = self
                    .tree
                    .stream_range(key(3, [0; 32], 0)..=key(3, [255; 32], 0), env);
                pin_mut!(buckets);
                while let Some(entry) = buckets.try_next().await? {
                    old.insert(entry.key, entry.value);
                }
                header.proximity = proximity::build(&mut rows, &docs);
            } else {
                let mut patch = proximity::Patch {
                    index: self,
                    env,
                    old: &mut old,
                    rows: &mut rows,
                };
                for (id, prior) in vectors {
                    if let Some(v) = prior {
                        header.proximity = patch.edit(header.proximity, id, &v, false).await?;
                    }
                    if let Some(p) = &changes[&id] {
                        header.proximity =
                            patch.edit(header.proximity, id, &p.vector, true).await?;
                    }
                }
            }
        }
        if header.count > 0 {
            rows.insert(HEADER, serde_json::to_vec(&header)?);
        }
        if old == rows {
            return Ok(self.clone());
        }
        let mut edit = self.tree.edit();
        for k in old.keys().filter(|k| !rows.contains_key(*k)) {
            edit = edit.delete(k, env).await?;
        }
        for (k, v) in rows {
            if old.get(&k) != Some(&v) {
                edit = edit.insert(k, v, env).await?;
            }
        }
        let mut delta = Delta::zero();
        let tree = edit.persist(&mut delta)?;
        let blocks = delta.flush().map(|(_, node)| node).collect();
        nodes::Write::new(tree.catalog().clone(), blocks)
            .perform(env)
            .await?;
        Ok(Self { tree })
    }

    /// Fuse the two lists by rank. Ties use stable passage identity.
    pub async fn hybrid(
        &self,
        env: &impl Reader,
        text: &str,
        vector: &[i16],
        probe: Probe,
        limit: usize,
    ) -> Result<Vec<Id>> {
        let mut scores = BTreeMap::<Id, f64>::new();
        let depth = limit.saturating_mul(10);
        for (rank, (id, _)) in self
            .lexical(env, text, depth)
            .await?
            .into_iter()
            .enumerate()
        {
            *scores.entry(id).or_default() += 1.0 / (61.0 + rank as f64);
        }
        for (rank, (id, _)) in self
            .nearest(env, vector, probe, depth)
            .await?
            .into_iter()
            .enumerate()
        {
            *scores.entry(id).or_default() += 1.0 / (61.0 + rank as f64);
        }
        Ok(top(scores, limit).into_iter().map(|(id, _)| id).collect())
    }
}

fn top(scores: BTreeMap<Id, f64>, limit: usize) -> Vec<(Id, f64)> {
    let mut results: Vec<_> = scores.into_iter().collect();
    results.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
    results.truncate(limit);
    results
}

/// Lexical search over a partially replicated corpus.
pub mod replica;
