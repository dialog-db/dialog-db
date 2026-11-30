//! A stored claim whose entity this dialog would not read back as stored,
//! beside readable claims of its attribute.
//!
//! Such a row can only come from another writer: every way of building an
//! entity here yields a URI in its canonical rendering, holding no
//! whitespace or control character. Three are pinned: an entity holding
//! a space (`item:a b`), one holding a control character, and one stored
//! as `Ref:aab`, whose canonical rendering is `ref:aab`.
//!
//! A read passes such a row over, as it does a claim whose value it
//! cannot read: a scan of the attribute's claims, a cardinality-one read
//! across its entities and a lookup by value each answer the readable
//! claims and do not fail, wherever the row stands among them.
//!
//! The row's cell cannot be named by a read or a write: no entity can be
//! built for `item:a b` or a control character, and the entity `Ref:aab`
//! parses to is `ref:aab`, a cell of other key bytes. So a read never
//! yields the row's entity, a write cannot name it, and a cardinality-one
//! write to `ref:aab` lands in that cell and leaves the row in place.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_capability::identity::IdentityError;
use dialog_capability::{Provider, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::ConditionalSync;
use dialog_corpus::{
    AttributeKey, AttributeKeyPart, Cardinality, Datum, Fact, Instruction, Key, KeyViewConstruct,
    KeyViewMut as _, State,
};
use dialog_effects::storage::Location;
use dialog_peer::helpers::{open_peer, test_storage, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{AttributeQuery, Claim, Entity, Term, Value};
use dialog_search_tree::PersistentNode;
use dialog_search_tree::nodes::{Preload, Read};
use dialog_storage::provider::storage::Storage;
use futures_util::future::BoxFuture;
use futures_util::{StreamExt as _, stream};

use super::undecodable_tests::{ITEM, next_version, undecodable};
use crate::{Branch, RepositoryExt as _};

/// The attribute every claim here is of.
const THE: &str = "item/owner";
/// The value every claim here holds.
const OWNER: &str = "user:alice";

/// A stored entity this dialog would not read back: the entity `of` a
/// claim, its bytes `marker` replaced by `replacement` in every key.
#[derive(Clone, Copy, Debug)]
struct Foreign {
    of: &'static str,
    marker: &'static [u8],
    replacement: &'static [u8],
}

/// Each foreign entity pinned here.
const FOREIGN: [Foreign; 3] = [
    Foreign {
        of: "item:aab",
        marker: b"item:aab",
        replacement: b"item:a b",
    },
    Foreign {
        of: "item:aab",
        marker: b"item:aab",
        replacement: b"item:a\x01b",
    },
    Foreign {
        of: "ref:aab",
        marker: b"ref:aab",
        replacement: b"Ref:aab",
    },
];

/// Where the foreign row stands among the claims of [`THE`], in the order
/// commits wrote them.
#[derive(Clone, Copy, Debug)]
enum Stands {
    /// After the readable claim of [`ITEM`].
    Newer,
    /// Before it.
    Older,
    /// Alone: no readable claim of [`THE`] is stored.
    Alone,
}

const STANDS: [Stands; 3] = [Stands::Newer, Stands::Older, Stands::Alone];

fn owner() -> Result<Value> {
    Ok(Value::Entity(OWNER.parse()?))
}

fn fact(of: &str) -> Result<Fact> {
    Ok(Fact {
        the: THE.parse()?,
        of: of.parse()?,
        is: owner()?,
        cause: None,
    })
}

/// A branch on `storage` whose claims of [`THE`] are the readable one of
/// [`ITEM`], unless `stands` is alone, and the `foreign` row, as `stands`
/// says, and the operator it was written through.
async fn attribute<S: PeerSpace>(
    storage: Storage<S>,
    foreign: Foreign,
    stands: Stands,
) -> Result<(Branch, Peer<S, Session>)> {
    let profile = open_peer(storage, Location::profile(unique_name("entity-column"))).await?;
    let operator = profile
        .session(b"test")
        .space(profile.state())
        .allow(Subject::any())
        .await?;
    let repository = profile
        .space(unique_name("entity-column"))
        .open()
        .perform(&operator)
        .await?;
    let branch = repository.branch("main").open().perform(&operator).await?;
    // A head, so the foreign row's commit has a version to stand at.
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "item/kind".parse()?,
                of: ITEM.parse()?,
                is: Value::String("box".into()),
                cause: None,
            },
            Cardinality::One,
        )]))
        .perform(&operator)
        .await?;
    let readable = || -> Result<Vec<Instruction>> {
        Ok(vec![Instruction::Assert(fact(ITEM)?, Cardinality::One)])
    };
    if let Stands::Older = stands {
        branch
            .commit(stream::iter(readable()?))
            .perform(&operator)
            .await?;
    }
    branch
        .commit(stream::iter(Vec::<Instruction>::new()))
        .with_entries(undecodable(
            &fact(foreign.of)?,
            foreign.marker,
            foreign.replacement,
            &next_version(&branch)?,
        )?)
        .perform(&operator)
        .await?;
    if let Stands::Newer = stands {
        branch
            .commit(stream::iter(readable()?))
            .perform(&operator)
            .await?;
    }
    Ok((branch, operator))
}

/// The entities of the claims of [`THE`] a read on `branch` answers, for
/// `of` and `is` as given, under `cardinality`.
async fn entities<Env>(
    branch: &Branch,
    of: Term<Entity>,
    is: Term<Any>,
    cardinality: Option<Cardinality>,
    env: &Env,
) -> Result<Vec<String>>
where
    Env: crate::ResolveEnv,
{
    let rows: Vec<Claim> = branch
        .query()
        .select(AttributeQuery::new(
            Term::from(THE.parse::<Relation>()?),
            of,
            is,
            Term::var("cause"),
            cardinality,
        ))
        .perform(env)
        .try_vec()
        .await?;
    Ok(rows.into_iter().map(|row| row.of().to_string()).collect())
}

/// How many claims of [`THE`] `branch`'s head stores, readable or not:
/// read off the head's tree, as no query sees an unread one.
async fn stored<Env>(branch: &Branch, operator: &Env) -> Result<usize>
where
    Env: Provider<Read<PersistentNode<Key, State<Datum>>>>
        + Provider<Preload<PersistentNode<Key, State<Datum>>>>
        + ConditionalSync,
{
    let head = branch.revision().context("the branch has a head")?;
    let tree = crate::Index::at(branch.subject(), NodeHash::from(*head.tree.hash()));
    let the: dialog_corpus::Relation = THE.parse()?;
    let range = <AttributeKey<Key> as KeyViewConstruct>::min()
        .set_attribute(AttributeKeyPart::from(&the))
        .into_key()
        ..=<AttributeKey<Key> as KeyViewConstruct>::max()
            .set_attribute(AttributeKeyPart::from(&the))
            .into_key();
    let entries = tree.stream_range(range, operator);
    futures_util::pin_mut!(entries);
    let mut count = 0;
    while let Some(entry) = entries.next().await {
        if let State::Added(_) = entry?.value {
            count += 1;
        }
    }
    Ok(count)
}

/// Every read of [`THE`] on `storage`, for every foreign entity wherever
/// it stands, answers the readable claim of [`ITEM`] alone (none when the
/// foreign row stands alone), and does not fail: a scan of every claim, a
/// cardinality-one read across entities, and a lookup by value.
async fn a_read_passes_over_a_foreign_entity_on<S: PeerSpace>(
    storage: impl Fn() -> BoxFuture<'static, Storage<S>>,
) -> Result<()> {
    for foreign in FOREIGN {
        for stands in STANDS {
            let (branch, operator) = attribute(storage().await, foreign, stands).await?;
            assert_eq!(
                stored(&branch, &operator).await?,
                match stands {
                    Stands::Alone => 1,
                    _ => 2,
                }
            );
            let expected = match stands {
                Stands::Alone => Vec::<String>::new(),
                _ => vec![ITEM.to_string()],
            };
            for (read, cardinality, is) in [
                ("every claim", None, Term::<Any>::var("is")),
                ("cardinality one", Some(Cardinality::One), Term::var("is")),
                ("by value", None, Term::<Value>::from(owner()?).into()),
                (
                    "by value, cardinality one",
                    Some(Cardinality::One),
                    Term::<Value>::from(owner()?).into(),
                ),
            ] {
                let answer = entities(&branch, Term::var("of"), is, cardinality, &operator)
                    .await
                    .with_context(|| format!("{foreign:?} {stands:?} {read}"))?;
                assert_eq!(answer, expected, "{foreign:?} {stands:?} {read}");
            }
        }
    }
    Ok(())
}

/// [`a_read_passes_over_a_foreign_entity_on`] the volatile provider, on
/// every target.
#[dialog_common::test]
async fn a_read_passes_over_a_foreign_entity() -> Result<()> {
    a_read_passes_over_a_foreign_entity_on(|| Box::pin(test_storage())).await
}

/// [`a_read_passes_over_a_foreign_entity_on`] the filesystem provider.
/// Native only: `Storage::temp()` is a directory on disk. On wasm the
/// volatile provider runs it, in [`a_read_passes_over_a_foreign_entity`].
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_read_passes_over_a_foreign_entity_on_the_filesystem() -> Result<()> {
    use dialog_peer::helpers::test_owned;

    a_read_passes_over_a_foreign_entity_on(|| Box::pin(test_owned(Storage::temp()))).await
}

/// A write of an entity read off a foreign row cannot happen: no read
/// yields one, and no entity can be built from its stored string.
#[dialog_common::test]
async fn no_write_can_name_a_foreign_entity() -> Result<()> {
    for foreign in FOREIGN {
        let (branch, operator) = attribute(test_storage().await, foreign, Stands::Newer).await?;
        let read = entities(&branch, Term::var("of"), Term::var("is"), None, &operator).await?;
        let stored = String::from_utf8(foreign.replacement.to_vec())?;
        assert!(
            !read.contains(&stored),
            "{foreign:?}: a read yields the foreign entity"
        );
        assert!(
            matches!(
                dialog_corpus::Entity::from_stored(&stored),
                Err(IdentityError::CorruptEntry(_))
            ),
            "{foreign:?}: an entity is built from the stored string"
        );
    }
    Ok(())
}

/// A cardinality-one write to `ref:aab`, the entity a parse of the
/// foreign `Ref:aab` yields, lands in that cell and reads back, and
/// leaves the foreign row in place: the two are cells of other key bytes.
#[dialog_common::test]
async fn a_cardinality_one_write_to_the_canonical_entity_leaves_the_foreign_row() -> Result<()> {
    let foreign = FOREIGN[2];
    let (branch, operator) = attribute(test_storage().await, foreign, Stands::Alone).await?;
    let canonical: Entity = "Ref:aab".parse()?;
    assert_eq!(canonical.to_string(), "ref:aab");
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            fact("ref:aab")?,
            Cardinality::One,
        )]))
        .perform(&operator)
        .await?;
    assert_eq!(
        entities(
            &branch,
            Term::from(canonical),
            Term::var("is"),
            Some(Cardinality::One),
            &operator
        )
        .await?,
        vec!["ref:aab".to_string()]
    );
    assert_eq!(
        stored(&branch, &operator).await?,
        2,
        "the foreign row stands beside the written claim"
    );
    Ok(())
}
