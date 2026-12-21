//! Per-rule plan cache, keyed by `(rule identity, adornment)`.
//!
//! Planning a deductive rule for a binding pattern is a pure function
//! of `(the rule body, the adornment)` — proven name-independent (see
//! `it_plans_independently_of_caller_variable_names` in the
//! [`rules`](super::rules) tests). So a single rule's planned
//! [`Conjunction`] can be memoized across *every* query that uses it,
//! regardless of which concept assembled it or which layer surfaced
//! it.
//!
//! This matters for the layered resolution model: each query
//! re-assembles a concept's [`ConceptRules`](super::ConceptRules) from
//! its layers (a fresh instance every time), so the per-instance plan
//! map on `ConceptRules` is cold on each query. A shared [`PlanCache`]
//! — keyed on the rule's content-addressed identity
//! ([`DeductiveRule::compiled_identity`]), which is stable across re-assembly —
//! carries the planned [`Conjunction`] across queries, so the expensive
//! part (planning) is paid once per `(rule, adornment)`.
//!
//! # Ownership
//!
//! A [`PlanCache`] is *not* a process global. It is held by the durable
//! storage handle that owns the rules it caches plans for (a branch in
//! `dialog-repository`, beside its node and rule caches) and handed to
//! each assembled [`ConceptRules`](super::ConceptRules). A
//! `ConceptRules` built without one (the in-memory registry, tests) gets
//! a fresh private cache via [`PlanCache::default`]. Lifecycle follows
//! the owner: drop the branch, drop its cached plans.
//!
//! # Why content addressing makes this correct
//!
//! The key is `(rule.compiled_identity(), adornment)`, a content
//! hash of the rule body, so a cached [`Conjunction`] is *never* stale:
//! a different rule body is a different key. Entries are only ever
//! evicted to bound memory, never for correctness — eviction just
//! re-pays planning, it cannot return a wrong plan.

use crate::concept::query::adornment::Adornment;
use crate::corpus::Entity;
use crate::error::TypeError;
use crate::planner::Conjunction;
use crate::rule::deductive::DeductiveRule;
use crate::rule::deductive::within::Within;

#[cfg(not(target_arch = "wasm32"))]
use sieve_cache::ShardedSieveCache as SieveCache;
#[cfg(target_arch = "wasm32")]
use sieve_cache::SieveCache;
use std::fmt;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::{Arc, OnceLock};
#[cfg(target_arch = "wasm32")]
use std::{
    cell::{OnceCell, RefCell},
    rc::Rc,
};

/// Capacity bound on distinct `(rule, adornment)` plan entries. SIEVE
/// eviction reclaims the coldest entry past this point. Content
/// addressing means eviction only re-pays planning, never returns a
/// wrong plan, so this is a memory bound, not an invalidation knob.
pub const PLAN_CACHE_CAPACITY: usize = 4096;

type Key = (Entity, Vec<u8>, Adornment);

/// A rule's key in the cache of rules rewritten within a layer: its
/// identity, and its spelling followed by the layer it is read in and the
/// premises kept as they are.
type RuleKey = (Entity, Vec<u8>);

/// What the cache keeps of a rule rewritten within a layer: the rewritten
/// rule, or `None` where it reads the same within a layer.
type Rewritten = Option<DeductiveRule>;

/// A shared, bounded cache of planned rule [`Conjunction`]s keyed by
/// `(content-addressed rule identity, adornment)`.
///
/// Mirrors the in-house `dialog_search_tree::Cache` shape: a
/// `ShardedSieveCache` on native (internally synchronized, values shared
/// via `Arc`) and an `Rc<RefCell<SieveCache>>` on wasm. Cloning a
/// `PlanCache` shares the same underlying store, so a branch hands a
/// clone to every [`ConceptRules`](super::ConceptRules) it assembles and
/// they all read and fill one cache.
#[derive(Clone)]
pub struct PlanCache {
    #[cfg(not(target_arch = "wasm32"))]
    cache: SieveCache<Key, Conjunction>,
    #[cfg(target_arch = "wasm32")]
    cache: Rc<RefCell<SieveCache<Key, Conjunction>>>,
    /// Each rule rewritten within a layer
    /// ([`DeductiveRule::within_layer`]), by its identity: compiled once
    /// for every read of its concept `:in` a layer. Made on the first such
    /// read, and shared by every clone: a cache is made and cloned for
    /// reads that name no layer far more often than one names a layer, and
    /// a clone of a sharded cache copies its shards.
    #[cfg(not(target_arch = "wasm32"))]
    within: Arc<OnceLock<SieveCache<RuleKey, Rewritten>>>,
    #[cfg(target_arch = "wasm32")]
    within: Rc<OnceCell<RefCell<SieveCache<RuleKey, Rewritten>>>>,
    /// How many rewritten rules [`Self::within`] holds once made.
    within_capacity: usize,
}

impl fmt::Debug for PlanCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        #[cfg(not(target_arch = "wasm32"))]
        let len = self.cache.len();
        #[cfg(target_arch = "wasm32")]
        let len = self.cache.borrow().len();
        f.debug_struct("PlanCache").field("entries", &len).finish()
    }
}

impl Default for PlanCache {
    fn default() -> Self {
        Self::with_capacity(PLAN_CACHE_CAPACITY)
    }
}

impl PlanCache {
    /// A cache holding up to `capacity` plans.
    pub fn with_capacity(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        // A shard holds at least one entry, so a capacity below the
        // shard count would hold more than asked: shards shrink with the
        // capacity, as `dialog_search_tree::Cache` does, and the default
        // keeps all sixteen.
        // SAFETY: `SieveCache` only errors on a zero capacity or shard
        // count; both are at least 1 here.
        #[cfg(not(target_arch = "wasm32"))]
        let cache = SieveCache::with_shards(capacity, (capacity / 128).clamp(1, 16))
            .expect("non-zero plan-cache capacity");
        #[cfg(target_arch = "wasm32")]
        let cache = SieveCache::new(capacity).expect("non-zero plan-cache capacity");
        Self {
            #[cfg(not(target_arch = "wasm32"))]
            cache,
            #[cfg(target_arch = "wasm32")]
            cache: Rc::new(RefCell::new(cache)),
            #[cfg(not(target_arch = "wasm32"))]
            within: Arc::default(),
            #[cfg(target_arch = "wasm32")]
            within: Rc::default(),
            // A rule rewritten within a layer is kept once a rule and a
            // layer read, not once a rule and an adornment as a plan is,
            // and only the rules of concepts read `:in` a layer are
            // rewritten: a few layers over the rules of the few concepts
            // read so, which a sixteenth of the plans holds with room.
            within_capacity: (capacity / 16).max(1),
        }
    }

    /// The cache of rules rewritten within a layer, made on first ask.
    #[cfg(not(target_arch = "wasm32"))]
    fn within(&self) -> &SieveCache<RuleKey, Rewritten> {
        self.within.get_or_init(|| {
            let rules = self.within_capacity;
            SieveCache::with_shards(rules, (rules / 128).clamp(1, 16))
                .expect("non-zero plan-cache capacity")
        })
    }

    /// The cache of rules rewritten within a layer, made on first ask.
    #[cfg(target_arch = "wasm32")]
    fn within(&self) -> &RefCell<SieveCache<RuleKey, Rewritten>> {
        self.within.get_or_init(|| {
            RefCell::new(
                SieveCache::new(self.within_capacity).expect("non-zero plan-cache capacity"),
            )
        })
    }

    /// How many plans the cache may hold.
    pub fn capacity(&self) -> usize {
        #[cfg(not(target_arch = "wasm32"))]
        let capacity = self.cache.capacity();
        #[cfg(target_arch = "wasm32")]
        let capacity = self.cache.borrow().capacity();
        capacity
    }

    /// How many plans the cache holds now.
    pub fn len(&self) -> usize {
        #[cfg(not(target_arch = "wasm32"))]
        let len = self.cache.len();
        #[cfg(target_arch = "wasm32")]
        let len = self.cache.borrow().len();
        len
    }

    /// Whether the cache holds no plan.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The planned [`Conjunction`] for `rule` under `adornment`,
    /// computing and caching it on a miss. `plan` is only called on a
    /// miss, so the caller can build the scope lazily.
    ///
    /// A rule with no content-addressed identity (the implicit rule, or
    /// any rule built from raw attribute queries — see
    /// [`DeductiveRule::compiled_identity`]) is planned directly and never cached:
    /// such a rule has no stable key, and it is cheap to plan anyway.
    pub(crate) fn get_or_plan<F>(
        &self,
        rule: &DeductiveRule,
        adornment: Adornment,
        plan: F,
    ) -> Conjunction
    where
        F: FnOnce() -> Conjunction,
    {
        let Some((identity, spelling)) = rule.plan_key() else {
            return plan();
        };
        let key = (identity, spelling, adornment);

        if let Some(hit) = self.get(&key) {
            return hit;
        }

        let planned = plan();
        self.insert(key, planned.clone());
        planned
    }

    /// `rule` rewritten within the layer `within` says, its premises at
    /// `cyclic` kept ([`DeductiveRule::within_layer`]), rewriting and
    /// caching it on a miss: `None` where it reads the same within the
    /// layer. The rewritten rule is planned under the key it is cached by,
    /// so its plans are cached as a stored rule's are. A rule with no
    /// content-addressed identity is rewritten each time, as it is planned
    /// each time. A rewriting that fails is not cached.
    pub(crate) fn within_layer(
        &self,
        rule: &DeductiveRule,
        within: &Within,
        cyclic: &[usize],
    ) -> Result<Option<DeductiveRule>, TypeError> {
        let Some((identity, spelling)) = rule.plan_key() else {
            return rule.within_layer(within, cyclic, None);
        };
        // The source's spelling, then what the rewriting reads in and
        // keeps: longer than any spelling, so no stored rule's key.
        let mut spelled = spelling;
        spelled.extend_from_slice(b"\0within ");
        spelled.extend(within.key());
        for index in cyclic {
            spelled.extend_from_slice(&(*index as u64).to_be_bytes());
        }
        let key = (identity, spelled);
        #[cfg(not(target_arch = "wasm32"))]
        let hit = self.within().get(&key);
        #[cfg(target_arch = "wasm32")]
        let hit = self.within().borrow_mut().get(&key).cloned();
        if let Some(hit) = hit {
            return Ok(hit);
        }
        let rewritten = rule.within_layer(within, cyclic, Some(key.clone()))?;
        #[cfg(not(target_arch = "wasm32"))]
        self.within().insert(key, rewritten.clone());
        #[cfg(target_arch = "wasm32")]
        self.within().borrow_mut().insert(key, rewritten.clone());
        Ok(rewritten)
    }

    fn get(&self, key: &Key) -> Option<Conjunction> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.cache.get(key)
        }
        #[cfg(target_arch = "wasm32")]
        {
            self.cache.borrow_mut().get(key).cloned()
        }
    }

    fn insert(&self, key: Key, value: Conjunction) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.cache.insert(key, value);
        }
        #[cfg(target_arch = "wasm32")]
        {
            self.cache.borrow_mut().insert(key, value);
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{PLAN_CACHE_CAPACITY, PlanCache};

    /// A cache holds exactly the capacity it was given, however small, and
    /// the default holds [`PLAN_CACHE_CAPACITY`].
    #[dialog_common::test]
    fn it_holds_the_capacity_it_was_given() {
        assert_eq!(PlanCache::with_capacity(2).capacity(), 2);
        assert_eq!(PlanCache::with_capacity(0).capacity(), 1);
        assert_eq!(PlanCache::default().capacity(), PLAN_CACHE_CAPACITY);
        assert!(PlanCache::default().is_empty());
    }
}
