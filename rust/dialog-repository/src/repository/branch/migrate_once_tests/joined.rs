//! A device that joins a space 0.5.0 wrote holds the head and what it has read
//! of it. It migrates all of the space or nothing, and what that costs is
//! counted. The space is what a device on 0.5.0 pushed.

use dialog_capability::Provider;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::Location;
use dialog_peer::helpers::Seed;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::storage::VolatileSpace;
use std::fs::rename;
use tempfile::TempDir;

use super::replica::unpack;
use super::*;
use crate::SiteAddress;
use crate::helpers::{Counting, connect};

const SHARED: [(usize, &[u8]); 2] = [
    (
        20,
        include_bytes!("../transaction/fixtures/v0.5.0-shared-20.json.zst"),
    ),
    (
        1000,
        include_bytes!("../transaction/fixtures/v0.5.0-shared-1000.json.zst"),
    ),
];

type Env = Counting<Peer<VolatileSpace, Session>>;

/// A device of this release that has joined a space and read none of it, and
/// the directory the space is shared in.
struct Joined {
    branch: Branch,
    env: Env,
    shared: TempDir,
}

impl Joined {
    async fn open(packed: &[u8]) -> Result<Self> {
        let shared = tempfile::tempdir()?;
        let site = shared.path().join("site");
        unpack(packed, &site)?;
        let keys = Seed::new(2036);
        let (session, peer) = keys.session_with_peer().await;
        Provider::<Speculation>::execute(&session, ())
            .await
            .set_budget(FetchBudget::ZERO);
        // The key the device on 0.5.0 made the space with.
        let owner = SignerCredential::from(Ed25519Signer::import(&[7; 32]).await?);
        let owner: Repository<SignerCredential> = owner.into();
        let grant = owner.access().claim(&owner).delegate(peer.did());
        let grant = grant.perform(&session).await?;
        peer.access().save(grant).perform(&session).await?;
        let replica = peer
            .space(keys.name("replica"))
            .create()
            .with_credential(keys.signer("replica").await?)
            .perform(&session)
            .await?;
        let address = FsAddress::new(Location::at(site.to_string_lossy().to_string()));
        let address = SiteAddress::Fs(address);
        let origin = connect("origin", address, owner.did(), &session).await?;
        let branch = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        branch.set_upstream(tracked).perform(&session).await?;
        let env = Counting::new(session).in_rounds();
        let pulled = branch.pull(Download::MinimalRanges).perform(&env).await?;
        assert!(pulled.is_some(), "the device adopts the head");
        env.reset();
        Ok(Self {
            branch,
            env,
            shared,
        })
    }

    /// Whether the shared space can be reached.
    fn online(&self, online: bool) -> Result<()> {
        let (site, away) = (self.shared.path().join("site"), self.shared.path().join("away"));
        if online {
            rename(away, site)?;
        } else {
            rename(site, away)?;
        }
        Ok(())
    }

    async fn holds(&self, the: &str, is: &[&str]) -> Result<()> {
        let of = Selector::new().of("id:one".parse()?).the(the.parse()?);
        let facts = self.branch.claims().select(of).to_owned();
        let facts: Vec<Fact> = facts.perform(&self.env).await?.try_collect().await?;
        let held: Vec<Value> = facts.into_iter().map(|fact| fact.is).collect();
        let is: Vec<Value> = is.iter().map(|is| text(is)).collect();
        assert_eq!(held, is, "{the}");
        Ok(())
    }

    async fn writes(&self, the: &str, is: &str) -> Result<(), CommitError> {
        let mut changes = Changes::new();
        changes.associate(the.parse()?, "id:one".parse()?, text(is), Cardinality::One);
        let written = self.branch.transaction().assert(changes).commit();
        written.publish().perform(&self.env).await?;
        self.branch.refresh(&self.env).await?;
        Ok(())
    }

    async fn derives(&self, the: &str) -> Result<Vec<String>> {
        let mut terms = Parameters::new();
        for name in ["this", "out"] {
            terms.insert(name.to_string(), Term::var(name));
        }
        let predicate = counted(the, "one")?;
        let rows = self.branch.select(ConceptQuery { predicate, terms });
        let rows = rows.perform(&self.env).try_vec().await?;
        rows.iter().map(|row| Ok(row.get::<String>("out")?)).collect()
    }
}

/// A device that cannot reach the rest of the space migrates none of it, and
/// is told to migrate still. Once it can, it migrates every rule, those it had
/// never read among them, and a person's edit stands.
#[dialog_common::test]
async fn it_migrates_the_whole_of_a_space_it_holds_a_part_of() -> Result<()> {
    for (rules, packed) in SHARED {
        let device = Joined::open(packed).await?;
        // What it has read of the space it holds, some of the rules it may be.
        device.holds("plain/note", &["first"]).await?;
        let head = device.branch.revision();

        device.online(false)?;
        let failed = device.branch.migrate().perform(&device.env).await;
        assert!(
            !matches!(failed, Ok(_) | Err(CommitError::NeedsMigration(_))),
            "{rules} rules: what it lacks does not read: {failed:?}"
        );
        device.branch.refresh(&device.env).await?;
        assert_eq!(device.branch.revision(), head, "nothing is written");
        assert!(device.branch.needs_migration(&device.env).await?);
        let refused = device.writes("plain/note", "second").await;
        assert!(
            matches!(refused, Err(CommitError::NeedsMigration(_))),
            "{refused:?}"
        );

        device.online(true)?;
        let migrated = device.branch.migrate().perform(&device.env).await?;
        assert_eq!(migrated.stored.len(), rules, "each is listed");
        assert_eq!(migrated.rules.reinstalled.len(), rules, "and converted");
        device.branch.refresh(&device.env).await?;
        assert!(!device.branch.needs_migration(&device.env).await?);
        device.holds("app.out/r1", &["Edited"]).await?;
        assert_eq!(device.derives("app.out/r0").await?, ["zero"]);

        // The last rule of each kind, of which it had read nothing.
        let (deduces, writes) = (rules - 2, rules - 1);
        device.writes(&format!("app.in/r{deduces}"), "a").await?;
        device.writes(&format!("app.in/r{writes}"), "b").await?;
        let derived = device.derives(&format!("app.out/r{deduces}")).await?;
        assert_eq!(derived, ["a"]);
        device.holds(&format!("app.out/r{writes}"), &["b"]).await?;
    }
    Ok(())
}

/// Asking whether a migration is needed fetches nothing. The migration itself
/// waits for the space a number of times that the rules do not set: their
/// bodies are asked for together.
#[dialog_common::test]
async fn it_migrates_in_as_few_round_trips_whatever_the_rules() -> Result<()> {
    let mut trips = Vec::new();
    for (rules, packed) in SHARED {
        let device = Joined::open(packed).await?;
        assert!(device.branch.needs_migration(&device.env).await?);
        assert_eq!(device.env.round_trips(), 0, "{rules} rules: the question");
        device.branch.migrate().perform(&device.env).await?;
        trips.push((rules, device.env.round_trips()));
    }
    assert!(trips.iter().all(|(_, trips)| *trips <= TRIPS), "{trips:?}");
    Ok(())
}

/// The most a cold device waits for the space to migrate it.
const TRIPS: u64 = 0;
