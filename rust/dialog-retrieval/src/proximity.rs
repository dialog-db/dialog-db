use super::*;

/// Exact scans the original vectors independently of the proximity map.
/// Beam retains at most this many branches per level and reranks the best
/// candidate set (at least the requested result count) at full precision.
#[derive(Clone, Copy, Debug)]
pub enum Probe {
    Exact,
    Beam { width: usize, candidates: usize },
}

fn distance(a: &[i16], b: &[i16]) -> u64 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| u64::from(x.abs_diff(y)).pow(2))
        .sum()
}

// Three zero bits per promotion gives expected fan-out eight. Heights are
// independent of arrival order. Bound depth even for adversarial identifiers.
pub(super) fn level(id: Id) -> u32 {
    let digest = blake3::hash(&id.to_be_bytes());
    let bits = u64::from_be_bytes(digest.as_bytes()[..8].try_into().unwrap());
    (bits.leading_zeros() / 3).min(16)
}

type Point<'a> = (Id, &'a [i16]);

pub(super) fn build(rows: &mut Rows, docs: &BTreeMap<Id, Passage>) -> Option<Digest> {
    let points: Vec<_> = docs
        .iter()
        .map(|(&id, p)| (id, p.vector.as_slice()))
        .collect();
    let height = docs.keys().copied().map(level).max()?;
    Some(bucket(rows, &points, height))
}

// The header byte is the level. Branch records contain an exact representative
// plus child digest. Leaf records contain an ID plus signed high bytes.
fn bucket(rows: &mut Rows, points: &[Point<'_>], height: u32) -> Digest {
    let mut bytes = vec![height as u8];
    if height == 0 {
        for &(id, v) in points {
            bytes.extend(id.to_be_bytes());
            bytes.extend(v.iter().map(|x| x.to_be_bytes()[0]));
        }
    } else {
        let reps: Vec<_> = points
            .iter()
            .copied()
            .filter(|&(id, _)| level(id) >= height)
            .collect();
        let mut groups = vec![vec![]; reps.len()];
        for &(id, v) in points {
            // A representative owns itself even when several vectors coincide.
            let (i, _) = reps
                .iter()
                .enumerate()
                .min_by_key(|&(_, &(other, w))| (distance(v, w), id != other, other))
                .unwrap();
            groups[i].push((id, v));
        }
        for ((_, v), group) in reps.into_iter().zip(groups) {
            bytes.extend(v.iter().flat_map(|x| x.to_le_bytes()));
            bytes.extend(bucket(rows, &group, height - 1));
        }
    }
    seal(rows, bytes)
}

fn seal(rows: &mut Rows, bytes: Vec<u8>) -> Digest {
    let hash = *blake3::hash(&bytes).as_bytes();
    rows.insert(key(3, hash, 0), bytes);
    hash
}

impl Index {
    pub async fn nearest(
        &self,
        env: &impl Reader,
        query: &[i16],
        probe: Probe,
        limit: usize,
    ) -> Result<Vec<(Id, u64)>> {
        let Some(header) = self.header(env).await? else {
            return Ok(vec![]);
        };
        ensure!(
            query.len() == usize::from(header.profile.dimensions),
            "query dimension mismatch"
        );
        let mut hits = Vec::new();
        match probe {
            Probe::Exact => {
                let stream = self.tree.stream_range(doc(0)..=doc(Id::MAX), env);
                pin_mut!(stream);
                while let Some(row) = stream.try_next().await? {
                    let p: Passage = serde_json::from_slice(&row.value)?;
                    hits.push((id(&row.key), distance(query, &p.vector)));
                }
            }
            Probe::Beam { width, candidates } => {
                ensure!(width > 0, "zero beam width");
                let mut frontier = vec![header.proximity.context("missing root")?];
                let mut rough = Vec::new();
                let dim = query.len();
                while !frontier.is_empty() {
                    let mut next = Vec::new();
                    for hash in frontier {
                        let bytes = self
                            .tree
                            .get(&key(3, hash, 0), env)
                            .await?
                            .context("missing bucket")?;
                        ensure!(
                            blake3::hash(&bytes).as_bytes() == &hash,
                            "bucket hash mismatch"
                        );
                        let (&height, body) = bytes.split_first().context("empty bucket")?;
                        let stride = if height == 0 { 8 + dim } else { dim * 2 + 32 };
                        ensure!(body.len() % stride == 0, "truncated bucket");
                        for row in body.chunks_exact(stride) {
                            if height == 0 {
                                let id = Id::from_be_bytes(row[..8].try_into()?);
                                let d: u64 = query
                                    .iter()
                                    .zip(&row[8..])
                                    .map(|(x, &y)| {
                                        let q = (x >> 8) as i8;
                                        u64::from(q.abs_diff(y as i8)).pow(2)
                                    })
                                    .sum();
                                rough.push((d, id));
                            } else {
                                let (raw, child) = row.split_at(dim * 2);
                                let d = packed_distance(query, raw);
                                next.push((d, Digest::try_from(child)?));
                            }
                        }
                    }
                    next.sort_unstable();
                    frontier = next.into_iter().take(width).map(|(_, hash)| hash).collect();
                }
                rough.sort_unstable();
                for (_, id) in rough.into_iter().take(candidates.max(limit)) {
                    let p = self
                        .passage(env, id)
                        .await?
                        .context("missing indexed passage")?;
                    hits.push((id, distance(query, &p.vector)));
                }
            }
        }
        hits.sort_unstable_by_key(|&(id, d)| (d, id));
        hits.truncate(limit);
        Ok(hits)
    }
}

fn packed_distance(query: &[i16], raw: &[u8]) -> u64 {
    query
        .iter()
        .zip(raw.as_chunks::<2>().0)
        .map(|(&x, y)| u64::from(x.abs_diff(i16::from_le_bytes(*y))).pow(2))
        .sum()
}

// Level-zero points never serve as representatives. Only their leaf and
// ancestors can change. Intermediate hashes in a batch must not survive.
pub(super) struct Patch<'a, E> {
    pub index: &'a Index,
    pub env: &'a E,
    pub old: &'a mut Rows,
    pub rows: &'a mut Rows,
}

impl<E: Reader> Patch<'_, E> {
    pub async fn edit(
        &mut self,
        root: Option<Digest>,
        id: Id,
        v: &[i16],
        insert: bool,
    ) -> Result<Option<Digest>> {
        let mut path = Vec::new();
        let mut cursor = root;
        let mut leaf = vec![0];
        while let Some(hash) = cursor {
            let k = key(3, hash, 0);
            let bytes = match self.rows.remove(&k) {
                Some(staged) => staged,
                None => {
                    let bytes = self
                        .index
                        .tree
                        .get(&k, self.env)
                        .await?
                        .context("missing bucket")?;
                    ensure!(
                        blake3::hash(&bytes).as_bytes() == &hash,
                        "bucket hash mismatch"
                    );
                    self.old.insert(k, bytes.clone());
                    bytes
                }
            };
            let (&height, body) = bytes.split_first().context("empty bucket")?;
            if height == 0 {
                leaf = bytes;
                break;
            }
            let width = 2 * v.len();
            let stride = width + 32;
            ensure!(body.len() % stride == 0, "truncated branch");
            // Branch rows are in ID order, so a distance tie takes the
            // lowest ID, just as in the reference builder.
            let (i, row) = body
                .chunks_exact(stride)
                .enumerate()
                .min_by_key(|(_, r)| packed_distance(v, &r[..width]))
                .context("empty branch")?;
            cursor = Some(row[width..].try_into()?);
            path.push((bytes, 1 + i * stride + width));
        }
        let stride = 8 + v.len();
        ensure!((leaf.len() - 1) % stride == 0, "truncated leaf");
        let target = id.to_be_bytes();
        let offset = leaf[1..]
            .chunks_exact(stride)
            .position(|row| row[..8] >= target[..])
            .map_or(leaf.len(), |i| 1 + i * stride);
        let present = leaf.get(offset..offset + 8) == Some(target.as_slice());
        ensure!(insert != present, "inconsistent leaf membership");
        if insert {
            leaf.splice(
                offset..offset,
                target
                    .into_iter()
                    .chain(v.iter().map(|x| x.to_be_bytes()[0])),
            );
        } else {
            leaf.drain(offset..offset + stride);
        }
        if leaf.len() == 1 {
            ensure!(path.is_empty(), "empty non-root leaf");
            return Ok(None);
        }
        let mut hash = seal(self.rows, leaf);
        while let Some((mut branch, offset)) = path.pop() {
            branch[offset..offset + 32].copy_from_slice(&hash);
            hash = seal(self.rows, branch);
        }
        Ok(Some(hash))
    }
}
