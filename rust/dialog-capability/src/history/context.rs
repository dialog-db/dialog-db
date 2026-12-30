use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::btree_map;
use std::fmt::{self, Debug};
use std::iter::Peekable;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{EDITION_CEILING, Edition, HistoryError, Origin, Version};

/// The causal context of a revision: a per-origin watermark summarizing
/// everything in the revision's ancestry.
///
/// Because an origin is a *sequential actor* (the origin invariant) and
/// editions are Lamport timestamps, a head's ancestry restricted to one
/// origin is a prefix — so "every revision this head causally includes"
/// compresses losslessly to `origin → max edition`. This makes the
/// observed-remove question exact and O(1):
///
/// ```text
/// observed(v) ⇔ v.edition ≤ context[v.origin]
/// ```
///
/// A claim that is *observed* but not live in the active index was
/// covered by some record in the log (a retraction or a superseding
/// replace) — which is what lets the merge reject a stale peer's copy
/// of a deleted fact without any tombstone in the active index. See
/// `notes/version-control.md`.
///
/// In CRDT terms this is the causal context of an optimized OR-set,
/// with `(Origin, Edition)` versions as its dots.
///
/// A context holds one watermark per origin its ancestry ever included,
/// and every commit derives its successor from its parent's by raising
/// one of them. Copying the map for that would make every commit cost the
/// number of origins, so the map is kept in two parts: settled entries,
/// shared behind a reference count by every context derived from them,
/// and the few entries written since, which a copy duplicates. The recent
/// part settles into a fresh map once it outgrows the square root of the
/// settled one, so a copy and an amortized settle both stay well below
/// the size of the map. Two contexts holding the same watermarks are
/// equal however their entries are split.
#[derive(Clone, Default)]
pub struct Context(Watermarks);

/// The storage behind a [`Context`]: settled entries shared between the
/// contexts derived from them, and the entries written since, which take
/// precedence over a settled entry for the same origin.
#[derive(Clone, Default)]
struct Watermarks {
    settled: Arc<BTreeMap<Origin, Watermark>>,
    recent: BTreeMap<Origin, Watermark>,
    /// How many origins the two parts hold between them.
    len: usize,
}

/// The fewest recent entries a context keeps before it settles them.
const SETTLE_FLOOR: usize = 64;

impl Watermarks {
    fn get(&self, origin: &Origin) -> Option<&Watermark> {
        self.recent.get(origin).or_else(|| self.settled.get(origin))
    }

    fn contains(&self, origin: &Origin) -> bool {
        self.recent.contains_key(origin) || self.settled.contains_key(origin)
    }

    fn insert(&mut self, origin: Origin, watermark: Watermark) {
        if self.recent.insert(origin, watermark).is_none() && !self.settled.contains_key(&origin) {
            self.len += 1;
        }
        if self.recent.len() > SETTLE_FLOOR.max(self.settled.len().isqrt()) {
            // Copies the settled map only when another context shares it.
            Arc::make_mut(&mut self.settled).append(&mut self.recent);
        }
    }

    fn iter(&self) -> Entries<'_> {
        Entries {
            settled: self.settled.iter().peekable(),
            recent: self.recent.iter().peekable(),
        }
    }
}

impl From<BTreeMap<Origin, Watermark>> for Watermarks {
    fn from(settled: BTreeMap<Origin, Watermark>) -> Self {
        Self {
            len: settled.len(),
            settled: Arc::new(settled),
            recent: BTreeMap::new(),
        }
    }
}

/// A context's watermarks in ascending origin order: the settled and
/// recent parts merged, a recent entry standing in for a settled one.
struct Entries<'a> {
    settled: Peekable<btree_map::Iter<'a, Origin, Watermark>>,
    recent: Peekable<btree_map::Iter<'a, Origin, Watermark>>,
}

impl<'a> Iterator for Entries<'a> {
    type Item = (&'a Origin, &'a Watermark);

    fn next(&mut self) -> Option<Self::Item> {
        match (self.settled.peek(), self.recent.peek()) {
            (Some((settled, _)), Some((recent, _))) => match settled.cmp(recent) {
                Ordering::Less => self.settled.next(),
                Ordering::Greater => self.recent.next(),
                Ordering::Equal => {
                    self.settled.next();
                    self.recent.next()
                }
            },
            (Some(_), None) => self.settled.next(),
            (None, _) => self.recent.next(),
        }
    }
}

impl PartialEq for Context {
    fn eq(&self, other: &Self) -> bool {
        self.0.len == other.0.len && self.iter().eq(other.iter())
    }
}

impl Eq for Context {}

impl Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Context").field(&DebugEntries(self)).finish()
    }
}

/// A context's watermarks rendered as one map, however they are split.
struct DebugEntries<'a>(&'a Context);

impl Debug for DebugEntries<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map().entries(self.0.iter()).finish()
    }
}

/// One origin's entry in a [`Context`]: the highest edition seen from it,
/// and how many of its revisions the ancestry actually contains.
///
/// The count exists because editions are Lamport depths, not write
/// counts: an origin's first commit atop a deep adopted history mints an
/// edition near the whole depth, so edition arithmetic alone wildly
/// overestimates how much that origin has written. The count is exact
/// and comparable across replicas — an origin's revisions form a chain,
/// any watermark cuts a *prefix* of it, and prefixes are nested, so the
/// count of the union of two prefixes is the larger count, and the
/// difference of two counts is exactly the number of revisions one side
/// has that the other lacks. That is what
/// [`divergence`](Context::divergence) sums.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    /// The highest edition seen from the origin.
    pub edition: Edition,
    /// How many of the origin's revisions the ancestry contains: the
    /// length of the observed prefix of its chain.
    pub count: u64,
}

impl Watermark {
    /// Refuse a watermark no legitimate chain can produce: an edition at or
    /// above [`EDITION_CEILING`], or a count above `edition + 1`.
    ///
    /// The ceiling keeps a validly signed hostile entry near `u64::MAX`
    /// from pinning the origin as fully seen on every replica that merges
    /// it. The count bound holds because an origin's chain has strictly
    /// increasing editions, so at most `edition + 1` of its revisions fit
    /// at or below the watermark; an inflated count would misroute every
    /// peer's merge direction.
    ///
    /// This is the check every watermark crosses at the trust boundary,
    /// wherever it was read from: a head's published context
    /// ([`Revision::verify`](crate::identity::Revision::verify)) or a
    /// tree's context region.
    ///
    /// What a head of another origin may say is bounded further, see
    /// [`believed_of`](Self::believed_of).
    pub fn check(&self) -> Result<(), HistoryError> {
        if self.edition.value() >= EDITION_CEILING {
            return Err(HistoryError::InvalidReference(format!(
                "watermark edition {} exceeds the protocol ceiling; \
                 no legitimate chain reaches it",
                self.edition
            )));
        }
        if self.count > self.edition.value().saturating_add(1) {
            return Err(HistoryError::InvalidReference(format!(
                "watermark count {} exceeds its edition {} — more revisions \
                 than the chain can hold",
                self.count, self.edition
            )));
        }
        Ok(())
    }

    /// This watermark, as far as a head at `edition` can have seen it.
    ///
    /// Every head is minted one edition past the highest it was built on, so
    /// whatever it has seen stands below it. A watermark at or above the
    /// head is one its writer made up, and it is cut down to the head: were
    /// it believed, the origin it names would find the versions it mints
    /// next, one past the head, already seen, and could not count them.
    pub fn believed_of(&self, edition: Edition) -> Watermark {
        if self.edition <= edition {
            return *self;
        }
        Watermark {
            edition,
            count: self.count.min(edition.value().saturating_add(1)),
        }
    }
}

/// Serde encodes a [`Context`] as an ordered array of
/// `(origin, edition, count)` triples, NOT as the derive's map: heads
/// travel as dag-cbor, whose spec allows only string map keys, while a
/// derive-encoded `BTreeMap` produces byte-string keys that today's
/// lenient encoder accepts and a spec-enforcing one (or any other IPLD
/// tooling) rejects. The array iterates the map in ascending origin
/// order, so the encoding stays deterministic — which the head signature
/// relies on.
impl Serialize for Context {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeSeq;
        let mut seq = serializer.serialize_seq(Some(self.0.len))?;
        for (origin, watermark) in self.iter() {
            seq.serialize_element(&(origin, watermark.edition, watermark.count))?;
        }
        seq.end()
    }
}

impl<'de> Deserialize<'de> for Context {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let entries = Vec::<(Origin, Edition, u64)>::deserialize(deserializer)?;
        Ok(entries
            .into_iter()
            .map(|(origin, edition, count)| (origin, Watermark { edition, count }))
            .collect())
    }
}

impl Context {
    /// What the origins begin with under which a context says that a claim was
    /// given up (see [`give_up`](Self::give_up)). The origin of a key
    /// and branch is a hash, so none begins so but one looked for among 2^64.
    const GIVEN_UP: [u8; 8] = *b"gave up:";

    /// Give up the claim to have seen `version`: say that the tree may hold
    /// what its writer wrote up to there, though this context does not vouch
    /// for it.
    ///
    /// A context leaves out the commits a head could not vouch for. Of those,
    /// "not observed" does not mean "news": the head may have read what they
    /// wrote, and retracted it. So a merge with such a head goes by the
    /// coverage records as well, and does not take it for one that never met
    /// the other. That holds until the context has seen the writer that far.
    ///
    /// It is an entry like any other, of an origin nobody writes under that
    /// names the writer, so a release that does not know it carries it on.
    pub fn give_up(&mut self, version: Version) {
        self.raise_given_up(Self::naming(&version.origin), version.edition);
    }

    /// Whether the claim to have seen `version` is given up.
    pub fn gives_up(&self, version: &Version) -> bool {
        self.given_up_of(&version.origin)
            .is_some_and(|given_up| given_up >= version.edition)
    }

    /// How far the claim to have seen `writer` went that is given up.
    pub fn given_up_of(&self, writer: &Origin) -> Option<Edition> {
        self.get(&Self::naming(writer))
            .map(|given_up| given_up.edition)
    }

    fn naming(writer: &Origin) -> Origin {
        let mut named = [0; 32];
        let (sign, name) = named.split_at_mut(Self::GIVEN_UP.len());
        sign.copy_from_slice(&Self::GIVEN_UP);
        name.copy_from_slice(&writer.0[..name.len()]);
        Origin(named)
    }

    fn raise_given_up(&mut self, named: Origin, edition: Edition) {
        if (self.get(&named)).is_none_or(|given_up| given_up.edition < edition) {
            self.set(named, Watermark { edition, count: 0 });
        }
    }

    /// Give up what `other` did, and take back what this context has seen by
    /// now.
    pub fn settle_given_up(&mut self, other: &Context) {
        for (named, given_up) in other.iter().filter(|(origin, _)| Self::names(origin)) {
            self.raise_given_up(*named, given_up.edition);
        }
        let held: Vec<_> = (self.iter())
            .filter(|(origin, _)| Self::names(origin))
            .map(|(named, given_up)| (named.0, given_up.edition))
            .collect();
        let seen: Vec<_> = (held.into_iter())
            .filter(|(named, edition)| {
                let writer = &named[Self::GIVEN_UP.len()..];
                (self.writers())
                    .any(|(origin, seen)| origin.0.starts_with(writer) && seen.edition >= *edition)
            })
            .map(|(named, _)| Origin(named))
            .collect();
        if !seen.is_empty() {
            *self = (self.iter())
                .filter(|(origin, _)| !seen.contains(origin))
                .map(|(origin, watermark)| (*origin, *watermark))
                .collect();
        }
    }

    /// Whether the head this context is of gave a claim up (see
    /// [`give_up`](Self::give_up)).
    pub fn gave_up(&self) -> bool {
        self.given_up().next().is_some()
    }

    /// The entries that say a claim was given up.
    pub fn given_up(&self) -> impl Iterator<Item = &Origin> {
        (self.iter().map(|(origin, _)| origin)).filter(|origin| Self::names(origin))
    }

    fn names(origin: &Origin) -> bool {
        origin.0.starts_with(&Self::GIVEN_UP)
    }

    /// The entries of the writers this context has seen: all but those that
    /// say a claim was given up.
    pub fn writers(&self) -> impl Iterator<Item = (&Origin, &Watermark)> {
        self.iter().filter(|(origin, _)| !Self::names(origin))
    }

    /// This context as far as a head at `edition` can have seen it: see
    /// [`Watermark::believed_of`].
    pub fn believed_of(mut self, edition: Edition) -> Context {
        let beyond: Vec<_> = self
            .iter()
            .filter(|(_, watermark)| watermark.edition > edition)
            .map(|(origin, watermark)| (*origin, watermark.believed_of(edition)))
            .collect();
        for (origin, watermark) in beyond {
            self.set(origin, watermark);
        }
        self
    }

    /// An empty context: observes nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `version` is within this context — i.e. whether the
    /// revision it names is an ancestor of (or equal to) the head this
    /// context summarizes.
    pub fn observes(&self, version: &Version) -> bool {
        self.0
            .get(&version.origin)
            .map(|watermark| version.edition <= watermark.edition)
            .unwrap_or(false)
    }

    /// The watermark this context holds for `origin`, if it has observed
    /// any of its revisions.
    pub fn get(&self, origin: &Origin) -> Option<&Watermark> {
        self.0.get(origin)
    }

    /// Set `origin`'s watermark to exactly `watermark`, whatever it held.
    /// For assembling a context whose entries are known exactly, as a
    /// region reader does; a context that grows by revisions uses
    /// [`record`](Context::record), [`tally`](Context::tally) or
    /// [`absorb`](Context::absorb).
    pub fn set(&mut self, origin: Origin, watermark: Watermark) {
        self.0.insert(origin, watermark);
    }

    /// Whether this context has observed ANY revision minted by
    /// `origin`.
    ///
    /// This is the one question a screen skip asks of the other side:
    /// a replica none of whose origins the other has observed has
    /// never had a claim seen there, so nothing of its can have been
    /// covered or superseded there. It is deliberately a per-origin
    /// point query rather than an enumeration, so that a compacted
    /// context encoding (deltas with backlinks, say) only has to keep
    /// this lookup cheap, never a full origin listing.
    pub fn observes_origin(&self, origin: &Origin) -> bool {
        self.0.contains(origin)
    }

    /// Extend the context by one NEWLY MINTED revision: its origin's
    /// watermark rises to its edition and the origin's revision count
    /// grows by one. The version must sit above the origin's current
    /// watermark (a fresh commit or merge always does — its edition is
    /// `max(parents) + 1`); a version at or below it is already part of
    /// the summarized ancestry and folds as a no-op. For revisions
    /// discovered in arbitrary order (an ancestry walk, a delta's
    /// records), use [`tally`](Context::tally) /
    /// [`absorb`](Context::absorb) instead — this method would skip
    /// counting a revision that arrives below an already-raised
    /// watermark.
    pub fn record(&mut self, version: Version) {
        match self.0.get(&version.origin).copied() {
            None => self.0.insert(
                version.origin,
                Watermark {
                    edition: version.edition,
                    count: 1,
                },
            ),
            Some(watermark) if version.edition > watermark.edition => self.0.insert(
                version.origin,
                Watermark {
                    edition: version.edition,
                    count: watermark.count + 1,
                },
            ),
            Some(_) => {}
        }
    }

    /// Fold one KNOWN-DISTINCT revision into the context, in any order:
    /// the watermark rises to at least its edition and the count grows
    /// by one unconditionally. The caller guarantees each revision is
    /// folded exactly once (an ancestry walk's visited set, a delta's
    /// per-version-unique record keys); double-folding overcounts.
    pub fn tally(&mut self, version: Version) {
        let watermark = match self.0.get(&version.origin) {
            Some(watermark) => Watermark {
                edition: watermark.edition.max(version.edition),
                count: watermark.count + 1,
            },
            None => Watermark {
                edition: version.edition,
                count: 1,
            },
        };
        self.0.insert(version.origin, watermark);
    }

    /// Union with another context: per origin, the entry with the higher
    /// edition stands (its count counts the longer prefix; prefixes of
    /// one origin's chain are nested, so the higher watermark's count is
    /// the union's count). This is the context of a merge — the merged
    /// head's ancestry is the union of its parents' ancestries.
    pub fn merge(&mut self, other: &Context) {
        for (origin, watermark) in other.iter() {
            match self.0.get(origin).copied() {
                None => self.0.insert(*origin, *watermark),
                Some(ours) if watermark.edition > ours.edition => {
                    self.0.insert(*origin, *watermark);
                }
                // Same prefix; counts should agree, tolerate drift by max.
                Some(ours) if watermark.edition == ours.edition && watermark.count > ours.count => {
                    self.0.insert(*origin, *watermark);
                }
                Some(_) => {}
            }
        }
    }

    /// Fold a set of DISTINCT revision versions — the revision records
    /// riding a pull's delta — into the context. Per origin, only
    /// versions ABOVE the current watermark are news (the rest are
    /// already inside the summarized prefix): the watermark rises to
    /// their maximum and the count grows by how many there are. The
    /// caller guarantees the versions are distinct (delta record keys
    /// are per-version unique).
    pub fn absorb(&mut self, versions: impl IntoIterator<Item = Version>) {
        // Screen against the ORIGINAL watermarks throughout: mutating as
        // versions stream would make a later, lower-edition version of the
        // same origin look already-summarized when it is in fact news
        // (folding 8 then 7 above a watermark of 5 must count both).
        let mut news: BTreeMap<Origin, Watermark> = BTreeMap::new();
        for version in versions {
            if self
                .0
                .get(&version.origin)
                .is_some_and(|watermark| version.edition <= watermark.edition)
            {
                continue;
            }
            let entry = news.entry(version.origin).or_insert(Watermark {
                edition: version.edition,
                count: 0,
            });
            entry.edition = entry.edition.max(version.edition);
            entry.count += 1;
        }
        for (origin, addition) in news {
            let watermark = match self.0.get(&origin) {
                Some(watermark) => Watermark {
                    edition: watermark.edition.max(addition.edition),
                    count: watermark.count + addition.count,
                },
                None => addition,
            };
            self.0.insert(origin, watermark);
        }
    }

    /// Number of origins this context has observed.
    pub fn len(&self) -> usize {
        self.0.len
    }

    /// Whether the context observes nothing.
    pub fn is_empty(&self) -> bool {
        self.0.len == 0
    }

    /// Whether this context has observed everything `other` has: for
    /// every origin in `other`, this context's watermark is at least as
    /// high. This is the knowledge order between replicas, and it is
    /// what gates the frugal pull paths: an upstream whose context is
    /// included in ours has nothing new for us (skip the pull), and an
    /// upstream whose context includes ours can have its subtrees
    /// adopted wholesale where we have no local novelty (nothing we
    /// know could contradict what survived its screen).
    pub fn includes(&self, other: &Context) -> bool {
        other.iter().all(|(origin, theirs)| {
            self.0
                .get(origin)
                .is_some_and(|ours| ours.edition >= theirs.edition)
        })
    }

    /// The per-origin watermarks, sorted by origin. The iteration order
    /// is deterministic, which is what lets a signing payload commit to
    /// the context byte-for-byte.
    pub fn iter(&self) -> impl Iterator<Item = (&Origin, &Watermark)> {
        self.0.iter()
    }

    /// How many revisions this context has seen that `other` has not:
    /// the summed per-origin revision-count excess. This is the exact
    /// size (in revisions) of the delta a replica holding this context
    /// would have to send a replica holding `other` — which is what lets
    /// a pull pick the cheaper merge direction from the two published
    /// watermarks alone, at zero reads.
    ///
    /// Exactness rests on the counts, not the editions: an origin's
    /// revisions form a chain, any watermark cuts a prefix of it, and
    /// prefixes are nested, so `my count − their count` is precisely the
    /// number of that origin's revisions in my ancestry and not theirs.
    /// Editions (Lamport depths) would overweigh origins writing atop
    /// deep adopted history — one fresh-session commit atop a
    /// ten-thousand-deep history is ONE revision to send, not ten
    /// thousand.
    pub fn divergence(&self, other: &Context) -> u64 {
        self.iter()
            .map(|(origin, watermark)| match other.0.get(origin) {
                Some(seen) => watermark.count.saturating_sub(seen.count),
                None => watermark.count,
            })
            .fold(0u64, u64::saturating_add)
    }
}

/// A context assembled from `(origin, watermark)` entries, as a tree's
/// context region lists them. A repeated origin keeps its last entry.
impl FromIterator<(Origin, Watermark)> for Context {
    fn from_iter<I: IntoIterator<Item = (Origin, Watermark)>>(entries: I) -> Self {
        Self(Watermarks::from(
            entries.into_iter().collect::<BTreeMap<_, _>>(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn version(origin_seed: u8, edition: u64) -> Version {
        Version::new(Origin::from([origin_seed; 32]), Edition::new(edition))
    }

    #[test]
    fn it_observes_up_to_the_watermark_per_origin() {
        let mut context = Context::new();
        context.record(version(1, 3));
        context.record(version(2, 1));

        assert!(context.observes(&version(1, 3)));
        assert!(context.observes(&version(1, 2)), "prefix is observed");
        assert!(!context.observes(&version(1, 4)), "the future is not");
        assert!(context.observes(&version(2, 1)));
        assert!(!context.observes(&version(3, 0)), "unknown origin is not");
    }

    /// `includes` is presence-based at the equality boundary: an equal
    /// watermark includes, one edition short does not, and an origin
    /// absent from `self` fails inclusion even at edition 0 (a genesis
    /// revision is a real revision the other side has not seen).
    #[test]
    fn it_gates_inclusion_on_presence_and_the_equality_boundary() {
        let mut ours = Context::new();
        ours.record(version(1, 3));
        let mut theirs = Context::new();
        theirs.record(version(1, 3));

        assert!(ours.includes(&theirs), "equal watermarks include");
        assert!(ours.includes(&Context::new()), "everything includes empty");
        assert!(!Context::new().includes(&ours), "empty includes only empty");

        theirs.record(version(1, 4));
        assert!(!ours.includes(&theirs), "one edition short fails");

        let mut genesis_only = Context::new();
        genesis_only.record(version(2, 0));
        assert!(
            !ours.includes(&genesis_only),
            "an unseen origin fails inclusion even at edition 0"
        );
    }

    /// Divergence sums per-origin revision-COUNT excesses, so an origin
    /// absent from the other side contributes exactly its revision count
    /// (a genesis-only origin diverges by one), and a partially seen
    /// origin contributes only the revisions beyond the shared prefix.
    #[test]
    fn it_counts_revisions_not_editions_in_the_divergence() {
        let mut ours = Context::new();
        ours.record(version(1, 0));
        assert_eq!(
            ours.divergence(&Context::new()),
            1,
            "an unseen genesis revision diverges by one"
        );

        let mut theirs = Context::new();
        theirs.record(version(2, 0));
        assert_eq!(ours.divergence(&theirs), 1);
        assert_eq!(theirs.divergence(&ours), 1);
        assert!(
            !ours.includes(&theirs) && !theirs.includes(&ours),
            "disjoint contexts diverge both ways and include neither way"
        );

        // Partially seen origins count only the excess revisions.
        let mut ahead = Context::new();
        let mut behind = Context::new();
        for edition in 0..=5 {
            ahead.record(version(1, edition));
        }
        for edition in 0..=2 {
            behind.record(version(1, edition));
        }
        assert_eq!(ahead.divergence(&behind), 3);
        assert_eq!(behind.divergence(&ahead), 0);
    }

    /// One fresh-session commit atop a deep adopted history is ONE
    /// revision to send, not the whole depth: divergence follows counts,
    /// not Lamport editions, so the cascade routes the small delta the
    /// cheap way.
    #[test]
    fn it_weighs_a_fresh_commit_atop_deep_history_as_one_revision() {
        // The upstream's deep history: one origin, ten thousand commits.
        let mut upstream = Context::new();
        for edition in 0..10_000 {
            upstream.record(version(1, edition));
        }

        // We adopt it wholesale, then commit ONCE from a fresh session:
        // the new origin's edition is the whole depth, its count is one.
        let mut ours = upstream.clone();
        ours.record(version(2, 10_000));

        // The upstream meanwhile made fifty genuine commits.
        let mut theirs = upstream;
        for edition in 10_000..10_050 {
            theirs.record(version(1, edition));
        }

        assert_eq!(ours.divergence(&theirs), 1, "our delta is one revision");
        assert_eq!(theirs.divergence(&ours), 50, "theirs is fifty");
        assert!(
            ours.divergence(&theirs) < theirs.divergence(&ours),
            "the cascade replays our side, never the upstream's churn"
        );
    }

    /// `absorb` folds delta revisions in any order, screening against the
    /// original watermark: versions above it all count, versions at or
    /// below it are already summarized.
    #[test]
    fn it_absorbs_out_of_order_delta_revisions_exactly() {
        let mut context = Context::new();
        for edition in 0..=5 {
            context.record(version(1, edition));
        }

        // The delta carries editions 8, 7, 6 (out of order) and a stale 4.
        context.absorb([version(1, 8), version(1, 7), version(1, 6), version(1, 4)]);

        assert!(context.observes(&version(1, 8)));
        assert_eq!(
            context.divergence(&Context::new()),
            9,
            "six original + three new revisions, the stale one uncounted"
        );
    }

    /// A context holds the same watermarks however its storage is split:
    /// one built commit by commit past many settles, one collected at once,
    /// and copies of either compare equal and iterate in origin order, and
    /// a copy raised afterwards leaves the context it was copied from as it
    /// was.
    #[test]
    fn it_keeps_its_watermarks_across_settles_and_copies() {
        let mut expected = BTreeMap::new();
        let mut built = Context::new();
        let mut copies = Vec::new();
        for i in 0u32..5_000 {
            let mut seed = [0u8; 32];
            seed[..4].copy_from_slice(&i.wrapping_mul(2_654_435_761).to_be_bytes());
            let origin = Origin::from(seed);
            let version = Version::new(origin, Edition::new(u64::from(i)));
            built.record(version);
            expected.insert(
                origin,
                Watermark {
                    edition: version.edition,
                    count: 1,
                },
            );
            if i % 997 == 0 {
                copies.push((built.clone(), expected.clone()));
            }
        }
        let collected: Context = expected.iter().map(|(o, w)| (*o, *w)).collect();
        assert_eq!(built, collected);
        assert_eq!(built.len(), expected.len());
        assert!(built.iter().map(|(o, w)| (*o, *w)).eq(expected.clone()));

        for (copy, at) in copies {
            assert_eq!(copy.len(), at.len(), "a copy keeps what it was copied with");
            assert!(copy.iter().map(|(o, w)| (*o, *w)).eq(at));
        }

        let mut raised = built.clone();
        let (origin, watermark) = expected
            .iter()
            .next()
            .map(|(o, w)| (*o, *w))
            .expect("entries");
        raised.record(Version::new(origin, watermark.edition.successor()));
        assert_ne!(raised, built);
        assert_eq!(
            built.get(&origin),
            Some(&watermark),
            "the original is untouched"
        );
        assert_eq!(raised.get(&origin).map(|w| w.count), Some(2));
    }

    /// The watermark bounds refuse exactly what no chain can produce: an
    /// edition at the ceiling, and a count above `edition + 1`; a genesis
    /// watermark (edition 0, one revision) and a dense chain pass.
    #[test]
    fn it_refuses_watermarks_no_chain_can_produce() {
        let sound = [
            Watermark {
                edition: Edition::new(0),
                count: 1,
            },
            Watermark {
                edition: Edition::new(9),
                count: 10,
            },
            Watermark {
                edition: Edition::new(EDITION_CEILING - 1),
                count: 1,
            },
        ];
        for watermark in sound {
            watermark.check().expect("a producible watermark passes");
        }

        let hostile = [
            Watermark {
                edition: Edition::new(EDITION_CEILING),
                count: 1,
            },
            Watermark {
                edition: Edition::new(u64::MAX),
                count: 1,
            },
            Watermark {
                edition: Edition::new(9),
                count: 11,
            },
        ];
        for watermark in hostile {
            assert!(
                matches!(watermark.check(), Err(HistoryError::InvalidReference(_))),
                "{watermark:?} must be refused"
            );
        }
    }

    /// A context of `origins` origins, origin `i` (seeded `i`) at
    /// edition `i` with one revision.
    #[test]
    fn it_merges_as_per_origin_maximum() {
        let mut a = Context::new();
        a.record(version(1, 5));
        a.record(version(2, 1));
        let mut b = Context::new();
        b.record(version(1, 2));
        b.record(version(3, 7));

        a.merge(&b);
        assert!(a.observes(&version(1, 5)));
        assert!(a.observes(&version(2, 1)));
        assert!(a.observes(&version(3, 7)));
        assert!(!a.observes(&version(3, 8)));
    }

    /// A head is minted one edition past all it has seen, so a watermark
    /// above it is cut down to it, and one at or below it is left alone.
    #[test]
    fn it_believes_a_watermark_no_further_than_its_head() {
        let head = Edition::new(4);
        for (edition, count, believed, counted) in [
            (3, 2, 3, 2),
            (4, 5, 4, 5),
            (5, 6, 4, 5),
            (5, 1, 4, 1),
            (EDITION_CEILING - 1, EDITION_CEILING, 4, 5),
        ] {
            let watermark = |edition, count| Watermark {
                edition: Edition::new(edition),
                count,
            };
            let seen = watermark(edition, count).believed_of(head);
            assert_eq!(seen, watermark(believed, counted));
            seen.check().expect("what is believed holds");
        }
    }

    #[test]
    fn it_says_that_a_claim_was_given_up_beside_the_writers() {
        let (origin, other) = (Origin([7; 32]), Origin([8; 32]));
        let mut context = Context::new();
        context.record(Version::new(origin, Edition::new(3)));
        let seen = context.clone();
        assert!(!context.gave_up());

        context.give_up(Version::new(other, Edition::new(5)));
        context.give_up(Version::new(other, Edition::new(2)));
        assert!(context.gave_up());
        assert!(!context.observes(&Version::new(other, Edition::new(0))));
        assert!(context.gives_up(&Version::new(other, Edition::new(5))));
        assert!(!context.gives_up(&Version::new(other, Edition::new(6))));
        assert!(!context.gives_up(&Version::new(origin, Edition::new(0))));
        let writers: Vec<_> = context.writers().map(|(origin, _)| *origin).collect();
        assert_eq!(writers, [origin]);
        assert!((context.iter()).all(|(_, watermark)| watermark.check().is_ok()));
        assert_eq!(context.divergence(&seen), 0, "it is no commit to send");

        // Who builds on it says so too, until the writer is seen that far.
        let mut next = seen.clone();
        next.settle_given_up(&context);
        assert_eq!(next, context);
        next.record(Version::new(other, Edition::new(4)));
        next.settle_given_up(&Context::new());
        assert!(next.gave_up());
        next.record(Version::new(other, Edition::new(5)));
        next.settle_given_up(&context);
        assert!(!next.gave_up());
    }
}
