use super::*;
use dialog_search_tree::{Manifest, geometric};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Posting {
    pub length: u32,
    pub positions: Vec<u32>,
}

type Block = BTreeMap<Id, Posting>;

fn put(out: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        out.push(n as u8 | 128);
        n >>= 7;
    }
    out.push(n as u8);
}

fn take(bytes: &mut &[u8]) -> Result<u64> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let (&b, rest) = bytes.split_first().context("truncated posting")?;
        *bytes = rest;
        ensure!(shift < 63 || b <= 1, "posting overflow");
        value |= u64::from(b & 127) << shift;
        if b < 128 {
            ensure!(shift == 0 || b != 0, "noncanonical varint");
            return Ok(value);
        }
    }
    anyhow::bail!("posting overflow")
}

fn append(out: &mut Vec<u8>, gap: Id, posting: &Posting) {
    put(out, gap);
    put(out, posting.length.into());
    put(out, posting.positions.len() as u64);
    let mut last = 0;
    for &position in &posting.positions {
        put(out, u64::from(position - last));
        last = position;
    }
}

pub(super) fn decode(mut bytes: &[u8]) -> Result<Block> {
    let mut block = Block::new();
    let mut id = 0u64;
    while !bytes.is_empty() {
        let gap = take(&mut bytes)?;
        ensure!(gap > 0 || block.is_empty(), "duplicate passage");
        id = id.checked_add(gap).context("passage overflow")?;
        let length = u32::try_from(take(&mut bytes)?)?;
        let count = usize::try_from(take(&mut bytes)?)?;
        ensure!(count > 0 && count <= bytes.len(), "invalid position count");
        let mut positions = Vec::with_capacity(count);
        let mut position = 0u32;
        for i in 0..count {
            let delta = u32::try_from(take(&mut bytes)?)?;
            ensure!(i == 0 || delta > 0, "duplicate position");
            position = position.checked_add(delta).context("position overflow")?;
            ensure!(position < length, "position outside passage");
            positions.push(position);
        }
        block.insert(id, Posting { length, positions });
    }
    Ok(block)
}

// Rank logical postings in a separate hash domain from the physical block
// keys. Otherwise every block end would also split the enclosing tree.
fn boundary(term: Digest, id: Id) -> bool {
    static POLICY: std::sync::LazyLock<Manifest> = std::sync::LazyLock::new(|| Manifest {
        fanout_n: 7,
        ..Manifest::default()
    });
    id != Id::MAX && geometric::rank(&Blake3Hash::hash(&key(4, term, id)), &POLICY) > 1
}

// Interior rows end at an anchor. MAX is always the tail, even when the
// last posting is an anchor. Its prefix holds the whole term's frequency.
fn pack(term: Digest, block: &Block, rows: &mut Rows) -> Vec<u8> {
    let mut bytes = Vec::new();
    let mut previous = 0;
    for (&id, posting) in block {
        append(&mut bytes, id - previous, posting);
        previous = id;
        if boundary(term, id) {
            rows.insert(key(2, term, id), std::mem::take(&mut bytes));
            previous = 0;
        }
    }
    bytes
}

pub(super) fn frequency(mut raw: &[u8]) -> Result<u64> {
    let count = take(&mut raw)?;
    ensure!(count > 0, "empty posting list");
    Ok(count)
}

pub(super) fn tail(raw: &[u8]) -> Result<(u64, Block)> {
    let mut bytes = raw;
    let count = take(&mut bytes)?;
    let block = decode(bytes)?;
    ensure!(
        count > 0 && count >= block.len() as u64,
        "invalid term frequency"
    );
    Ok((count, block))
}

#[derive(Default)]
pub(crate) struct Changes(BTreeMap<Digest, BTreeMap<Id, Option<Posting>>>);

impl Changes {
    /// Pack a complete projection, with no previous postings to reconcile.
    pub(crate) fn pack_all(self, rows: &mut Rows) {
        for (term, changes) in self.0 {
            let block: Block = changes
                .into_iter()
                .filter_map(|(id, p)| p.map(|p| (id, p)))
                .collect();
            if block.is_empty() {
                continue;
            }
            let mut bytes = Vec::new();
            put(&mut bytes, block.len() as u64);
            bytes.extend(pack(term, &block, rows));
            rows.insert(key(2, term, Id::MAX), bytes);
        }
    }

    /// Compare positions before fetching any postings. A replacement of
    /// equal token length leaves every unaffected term's BM25 input intact.
    pub(crate) fn replace(
        &mut self,
        id: Id,
        before: Option<&str>,
        after: Option<&str>,
    ) -> Result<(u64, u64)> {
        fn tokenize(text: Option<&str>) -> Result<(u32, BTreeMap<Digest, Vec<u32>>)> {
            let mut postings = BTreeMap::<Digest, Vec<u32>>::new();
            let mut length = 0u32;
            for term in terms(text.unwrap_or_default()) {
                postings.entry(term).or_default().push(length);
                length = length.checked_add(1).context("passage too long")?;
            }
            Ok((length, postings))
        }
        let (previous, mut prior) = tokenize(before)?;
        let (length, next) = tokenize(after)?;
        for (term, positions) in next {
            let old = prior.remove(&term);
            if previous != length || old.as_ref() != Some(&positions) {
                self.0
                    .entry(term)
                    .or_default()
                    .insert(id, Some(Posting { length, positions }));
            }
        }
        for term in prior.into_keys() {
            self.0.entry(term).or_default().insert(id, None);
        }
        Ok((previous.into(), length.into()))
    }

    pub(crate) async fn apply(
        self,
        source: &impl Source,
        old: &mut Rows,
        rows: &mut Rows,
    ) -> Result<()> {
        for (term, mut changes) in self.0 {
            let end = key(2, term, Id::MAX);
            let (mut count, mut last) = if let Some(raw) = source.get(end).await? {
                let decoded = tail(&raw)?;
                old.insert(end, raw);
                decoded
            } else {
                (0, Block::new())
            };
            let single = count == last.len() as u64;
            while let Some((&start, _)) = changes.first_key_value() {
                let mut block = Block::new();
                let mut stop = Id::MAX;
                if !single {
                    // Seek directly to the containing block. Removing its
                    // anchor joins it to the next surviving block.
                    let range = source.range(key(2, term, start)..end);
                    pin_mut!(range);
                    while let Some((key, bytes)) = range.try_next().await? {
                        let anchor = id(&key);
                        block.append(&mut decode(&bytes)?);
                        old.insert(key, bytes);
                        if !matches!(changes.get(&anchor), Some(None)) {
                            stop = anchor;
                            break;
                        }
                    }
                }
                if stop == Id::MAX {
                    block.append(&mut last);
                }
                count = count
                    .checked_sub(block.len() as u64)
                    .context("invalid posting count")?;
                while changes.first_key_value().is_some_and(|(&id, _)| id <= stop) {
                    let (id, change) = changes.pop_first().unwrap();
                    if let Some(posting) = change {
                        block.insert(id, posting);
                    } else {
                        block.remove(&id);
                    }
                }
                count += block.len() as u64;
                if stop == Id::MAX {
                    last = block;
                } else {
                    ensure!(pack(term, &block, rows).is_empty(), "missing anchor");
                }
            }
            if count > 0 {
                let mut bytes = Vec::new();
                put(&mut bytes, count);
                bytes.extend(pack(term, &last, rows));
                rows.insert(end, bytes);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_capability::{Subject, did};
    use dialog_storage::provider::Volatile;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    #[dialog_common::test]
    fn varints_and_malformed_blocks() {
        for n in [0, 127, 128, 16383, 16384, u32::MAX.into(), u64::MAX] {
            let mut bytes = Vec::new();
            put(&mut bytes, n);
            let mut input = bytes.as_slice();
            assert_eq!(take(&mut input).unwrap(), n);
            assert!(input.is_empty());
        }
        for bad in [
            &[128][..],
            &[128, 0],
            &[255; 10],
            &[0, 1, 2, 0],
            &[0, 1, 1, 1],
            &[0, 2, 2, 0, 0],
        ] {
            assert!(decode(bad).is_err());
        }
    }

    fn profile() -> Profile {
        Profile {
            model: [0; 32],
            dimensions: 0,
        }
    }
    fn text(s: &str) -> Option<Passage> {
        Some(Passage {
            text: s.into(),
            vector: vec![],
        })
    }
    fn empty() -> Index {
        Index::new(
            dialog_effects::archive::prelude::ArchiveScope::new(Subject::from(did!("key:zBlocks")))
                .index(),
        )
    }

    #[dialog_common::test]
    async fn concurrent_edits_inside_one_block_and_anchor_deletion() -> Result<()> {
        let term = terms("common").next().unwrap();
        let anchors: Vec<_> = (1..10000)
            .filter(|&id| boundary(term, id))
            .take(8)
            .collect();
        let pair = anchors.windows(2).find(|w| w[1] - w[0] > 4).unwrap();
        let x = pair[0] + 1;
        let y = x + 1;
        let mut docs: BTreeMap<_, _> = (0..=anchors[7])
            .chain([Id::MAX])
            .map(|id| (id, text("common word")))
            .collect();
        let a = Volatile::new();
        let b = Volatile::new();
        let initial = empty().apply(&a, profile(), docs.clone()).await?;
        let other = empty().apply(&b, profile(), docs.clone()).await?;
        let left = BTreeMap::from([(x, text("common common word"))]);
        let right = BTreeMap::from([(y, None)]);
        let before = initial
            .tree
            .get(&key(2, term, anchors[7]), &a)
            .await?
            .unwrap();
        let ab = initial
            .apply(&a, profile(), left.clone())
            .await?
            .apply(&a, profile(), right.clone())
            .await?;
        let ba = other
            .apply(&b, profile(), right.clone())
            .await?
            .apply(&b, profile(), left.clone())
            .await?;
        assert_eq!(ab.root(), ba.root());
        assert_eq!(
            ab.tree.get(&key(2, term, anchors[7]), &a).await?.unwrap(),
            before
        );
        docs.extend(left);
        docs.remove(&y);
        let hits = ab.lexical(&a, "common common", docs.len()).await?;
        assert_eq!(hits.len(), docs.len());
        assert_eq!(hits[0].0, x);
        assert_eq!(ab.lexical(&a, "common common", 3).await?, hits[..3]);
        assert_eq!(
            initial.lexical(&a, "common", usize::MAX).await?.len(),
            docs.len() + 1
        );
        let mut deletes = BTreeMap::new();
        for id in anchors.into_iter().chain([Id::MAX]) {
            deletes.insert(id, None);
            docs.remove(&id);
        }
        let merged = ab.apply(&a, profile(), deletes).await?;
        let clean = empty().apply(&b, profile(), docs).await?;
        assert_eq!(merged.root(), clean.root());
        Ok(())
    }

    #[dialog_common::test]
    fn posting_footprint() {
        let term = terms("common").next().unwrap();
        for scattered in [false, true] {
            let mut block = Block::new();
            let mut legacy = 0;
            for n in 0..4096u64 {
                let id = if scattered {
                    n.wrapping_mul(0x9e3779b97f4a7c15)
                } else {
                    n
                };
                let posting = Posting {
                    length: 300,
                    positions: vec![0, 3, 129, 299],
                };
                legacy += 41
                    + serde_json::to_vec(
                        &serde_json::json!({"length":posting.length,"positions":posting.positions}),
                    )
                    .unwrap()
                    .len();
                block.insert(id, posting);
            }
            let mut rows = Rows::new();
            let mut bytes = Vec::new();
            put(&mut bytes, block.len() as u64);
            bytes.extend(pack(term, &block, &mut rows));
            rows.insert(key(2, term, Id::MAX), bytes);
            let packed: usize = rows.values().map(|b| 41 + b.len()).sum();
            eprintln!(
                "scattered={scattered} legacy={legacy} packed={packed} blocks={}",
                rows.len()
            );
            assert!(packed < legacy / 3);
        }
    }
}
