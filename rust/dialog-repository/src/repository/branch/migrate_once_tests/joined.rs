//! A device that joins a space 0.5.0 wrote holds the head and what it has read
//! of it. It migrates all of the space or nothing, and what that costs is
//! counted. The space is what a device on 0.5.0 pushed.

use dialog_capability::Provider;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::{FetchBudget, Speculation};
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::authority::Attest;
use dialog_effects::storage::Location;
use dialog_peer::helpers::Seed;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::future::try_join;
use std::collections::HashSet;
use std::path::Path;
use tempfile::TempDir;

use super::carried::VIEW;
use super::overruled::{LABEL, TEXT, labels};
use super::replica::unpack;
use super::unrun::writer;
use super::*;
use crate::helpers::{Counting, Failing, Fault, Order, connect};
use crate::repository::branch::cold_lookup_tests::replica_of;
use crate::{SiteAddress, TransactionBatch, TreeReference};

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

/// The space, by the key the device on 0.5.0 made it with.
async fn owner() -> Result<Repository<SignerCredential>> {
    let owner = Ed25519Signer::import(&[7; 32]).await?;
    Ok(SignerCredential::from(owner).into())
}

/// A device of this release that has joined a space and read none of it, and
/// the directory the space is shared in.
struct Joined {
    replica: Repository<SignerCredential>,
    branch: Branch,
    env: Env,
    shared: TempDir,
}

impl Joined {
    async fn open(packed: &[u8]) -> Result<Self> {
        let shared = tempfile::tempdir()?;
        unpack(packed, shared.path())?;
        Self::join(shared).await
    }

    async fn join(shared: TempDir) -> Result<Self> {
        let (replica, branch, env) = Self::adopt(shared.path(), 2036).await?;
        Ok(Self {
            replica,
            branch,
            env,
            shared,
        })
    }

    async fn adopt(
        shared: &Path,
        seed: u64,
    ) -> Result<(Repository<SignerCredential>, Branch, Env)> {
        let site = shared.join("site");
        let keys = Seed::new(seed);
        let (session, peer) = keys.session_with_peer().await;
        Provider::<Speculation>::execute(&session, ())
            .await
            .set_budget(FetchBudget::ZERO);
        let owner = owner().await?;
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
        let env = Counting::new(session);
        let pulled = branch.pull(Download::MinimalRanges).perform(&env).await?;
        assert!(pulled.is_some(), "the device adopts the head");
        env.reset();
        Ok((replica, branch, env))
    }

    /// Another device that joins the space `shared` holds.
    async fn again(shared: &Path) -> Result<Self> {
        Self::again_as(shared, 2036).await
    }

    /// The same for one with the keys of `seed`.
    async fn again_as(shared: &Path, seed: u64) -> Result<Self> {
        let (replica, branch, env) = Self::adopt(shared, seed).await?;
        Ok(Self {
            replica,
            branch,
            env,
            shared: tempfile::tempdir()?,
        })
    }

    /// Migrates as an application does that replaces its whole library, and
    /// pushes that. The new effects write to a relation in `name` as well.
    async fn replaces(&self, rules: usize, name: &str) -> Result<()> {
        let (branch, env) = (&self.branch, &self.env);
        let begun = branch.migration().alone().perform(env).await?;
        let Migration {
            batch, rules: old, ..
        } = begun.expect("the branch has a head");
        let mut transaction = batch.transaction();
        for rule in old {
            transaction = transaction.retract(rule);
        }
        let batch = transaction.commit().perform(env).await?;
        let mut transaction = batch.transaction();
        for at in (1..rules).step_by(2) {
            let (out, more) = (format!("app.out/r{at}"), format!("app.{name}/r{at}"));
            let effect = writer(&format!("app.in/r{at}"), &[&out, &more])?;
            transaction = transaction.assert(effect);
        }
        let batch = transaction.commit().perform(env).await?;
        batch.migrate().perform(env).await?;
        branch.refresh(env).await?;
        branch.push().perform(env).await?;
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
        rows.iter()
            .map(|row| Ok(row.get::<String>("out")?))
            .collect()
    }
}

/// A device that holds a part of the space migrates all of it: every rule, those
/// it had never read among them, and a person's edit stands.
#[dialog_common::test]
async fn it_migrates_the_whole_of_a_space_it_holds_a_part_of() -> Result<()> {
    for (rules, packed) in SHARED {
        let device = Joined::open(packed).await?;
        let refused = device.writes("plain/note", "second").await;
        assert!(
            matches!(refused, Err(CommitError::NeedsMigration(_))),
            "{refused:?}"
        );
        let migrated = device.branch.migrate().alone().perform(&device.env).await?;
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

/// Whichever block of the space a device lacks, one that cannot fetch it
/// migrates nothing. Where the remote does not answer the error says that the
/// migration may go through later, which it does; where what comes is not the
/// block, the error says no such thing. Either way a commit is refused as
/// before, and what the device holds reads as before.
#[dialog_common::test]
async fn it_migrates_nothing_where_a_block_does_not_come() -> Result<()> {
    let (rules, packed) = SHARED[0];
    // The blocks a migration reads, and those a read of a note does.
    let read = async |migrates: bool| -> Result<HashSet<NodeHash>> {
        let device = Joined::open(packed).await?;
        let env = Failing::new(device.env.clone());
        match migrates {
            true => drop(device.branch.migrate().alone().perform(&env).await?),
            false => note(&device.branch, &env).await?,
        }
        Ok(env.asked())
    };
    let (needed, held) = (read(true).await?, read(false).await?);
    let mut lacked = 0;
    for block in needed.difference(&held) {
        for fault in [Fault::Away, Fault::Tampered] {
            let device = Joined::open(packed).await?;
            let env = Failing::new(device.env.clone());
            note(&device.branch, &env).await?;
            let head = device.branch.revision();
            env.fault(block.clone(), fault);
            let failed = device.branch.migrate().alone().perform(&env).await;
            if env.failed() == 0 {
                // A block another run minted.
                continue;
            }
            lacked += 1;
            let Err(error) = failed else {
                panic!("a block the migration reads is lacking");
            };
            assert_eq!(
                error.unfetched(),
                fault == Fault::Away,
                "{fault:?}: {error:?}"
            );
            device.branch.refresh(&env).await?;
            assert_eq!(device.branch.revision(), head, "nothing is written");
            assert!(device.branch.needs_migration(&env).await?);
            // Said also where what a commit reads first is what is lacking.
            let mut change = Changes::new();
            let (the, of) = ("app.in/r1".parse()?, "id:one".parse()?);
            change.associate(the, of, text("second"), Cardinality::One);
            let refused = device.branch.transaction().assert(change).commit();
            let refused = refused.publish().perform(&env).await;
            assert!(
                matches!(refused, Err(CommitError::NeedsMigration(_))),
                "{fault:?}: {refused:?}"
            );
            note(&device.branch, &env).await?;
            let refused = device.writes("plain/note", "second").await;
            assert!(
                matches!(refused, Err(CommitError::NeedsMigration(_))),
                "{refused:?}"
            );

            env.heal();
            let migrated = device.branch.migrate().alone().perform(&env).await?;
            assert_eq!(migrated.rules.reinstalled.len(), rules);
        }
    }
    assert!(lacked > 0, "the device lacked something");
    Ok(())
}

/// Reads the note, and with it the blocks it is in.
async fn note(branch: &Branch, env: &Failing<Env>) -> Result<()> {
    let of = Selector::new()
        .of("id:one".parse()?)
        .the("plain/note".parse()?);
    let facts = branch.claims().select(of).to_owned().perform(env).await?;
    let facts: Vec<Fact> = facts.try_collect().await?;
    assert_eq!(facts.len(), 1);
    assert_eq!(facts[0].is, text("first"));
    Ok(())
}

/// Asking whether a migration is needed fetches nothing. The migration itself
/// waits for the space a number of times that the rules do not set: their
/// bodies are asked for together.
#[dialog_common::test]
async fn it_migrates_in_as_few_round_trips_whatever_the_rules() -> Result<()> {
    for ((rules, packed), most) in SHARED.into_iter().zip(TRIPS) {
        for order in Order::ALL {
            let device = Joined::open(packed).await?;
            let question = device.branch.needs_migration(&device.env);
            let (needed, waits) = device.env.rounds(order, question).await;
            assert!(needed?);
            assert!(waits.is_empty(), "{rules} rules: the question");
            let migrate = device.branch.migrate().alone().perform(&device.env);
            let (migrated, waits) = device.env.rounds(order, migrate).await;
            assert_eq!(migrated?.rules.reinstalled.len(), rules);
            assert!(waits.len() <= most, "{rules} rules, {order:?}: {waits:?}");
        }
    }
    Ok(())
}

/// The most a cold device waits for the space of each fixture to migrate it.
///
/// The tree of the second is as deep as that of the first, but its rules lie in
/// many leaves, which are found first, and are written to many more.
const TRIPS: [usize; 2] = [2, 6];

/// A device whose own rules last ran before any of the space came, so that no
/// rule of it ever ran there, runs each effect over what the space holds. It
/// waits for that no more often than for the difference that says so.
#[dialog_common::test]
async fn it_runs_what_never_ran_here_at_no_wait_of_its_own() -> Result<()> {
    for (rules, packed) in SHARED {
        for order in Order::ALL {
            let device = Joined::open(packed).await?;
            let head = device.branch.revision().expect("a head");
            let cell = device.branch.induction_cell();
            cell.resolve().perform(&device.env).await?;
            let tree = TreeReference::from([0; 32]);
            let mark = Revision { tree, ..head };
            cell.publish(mark).perform(&device.env).await?;
            let device_branch = device.branch.clone();
            device.env.reset();
            let migrate = device_branch.migrate().alone().perform(&device.env);
            let (migrated, waits) = device.env.rounds(order, migrate).await;
            let migrated = migrated?;
            assert_eq!(migrated.rules.reinstalled.len(), rules);
            assert_eq!(waits.len(), 2, "{rules} rules, {order:?}: {waits:?}");
            device.branch.refresh(&device.env).await?;
            device.holds("app.out/r1", &["Edited"]).await?;
        }
    }
    Ok(())
}

/// The most waits over every order together and in one: where no rule had run,
/// and where the old ones had.
type ReplaceWaits = [(usize, usize); 2];

/// The most a cold device waits for the space of each fixture where its library
/// was replaced on another device, in all of [`Order::ALL`] together and over
/// each of the names the new effects write to, and the most in one: where no
/// rule had run on it, and where the old ones had. The second reads what came since they did, a level of
/// two trees at a time, and finds in it all that the old and the new effects
/// read. What the old ones had written is worked out at no wait beyond these.
///
/// Where a leaf is cut follows the names, and a cut may cost a wait. The small
/// library is counted over ten. Counted at 54529e146, with no room on top.
const REPLACES: [(&[&str], ReplaceWaits); 2] = [
    (
        &[
            "more", "mora", "morb", "morc", "mord", "mori", "morj", "mork", "morl", "morm",
        ],
        [(80, 2), (100, 4)],
    ),
    (&["more"], [(20, 5), (40, 10)]),
];

/// A device whose application replaced its whole library on another one waits
/// for the space a number of times that the effects do not set.
#[dialog_common::test]
async fn it_replaces_a_library_in_few_round_trips() -> Result<()> {
    for ((rules, packed), (names, most)) in SHARED.into_iter().zip(REPLACES) {
        let mut sums = [(0, 0); 2];
        for name in names {
            let first = Joined::open(packed).await?;
            let ran = first.branch.revision().expect("a head");
            first.replaces(rules, name).await?;

            let shared = first.shared;
            for (replaced, sum) in [false, true].into_iter().zip(&mut sums) {
                for order in Order::ALL {
                    let device = Joined::again(shared.path()).await?;
                    let cell = device.branch.induction_cell();
                    cell.resolve().perform(&device.env).await?;
                    // Where it ran no rule, no effect went either.
                    let tree = TreeReference::from([0; 32]);
                    let mark = match replaced {
                        true => ran.clone(),
                        false => Revision {
                            tree,
                            ..ran.clone()
                        },
                    };
                    cell.publish(mark.clone()).perform(&device.env).await?;
                    // Another, which wrote none of the head: it reads no history.
                    let other = Joined::again_as(shared.path(), 77).await?;
                    let cell = other.branch.induction_cell();
                    cell.resolve().perform(&other.env).await?;
                    cell.publish(mark).perform(&other.env).await?;
                    device.env.reset();
                    let migrate = device.branch.migrate().alone().perform(&device.env);
                    let (migrated, waits) = device.env.rounds(order, migrate).await;
                    migrated?;
                    // Seen with `--nocapture`.
                    println!("{rules} rules, {name}, replaced {replaced}, {order:?}: {waits:?}");
                    sum.0 += waits.len();
                    sum.1 = waits.len().max(sum.1);
                    device.branch.refresh(&device.env).await?;
                    assert_eq!(looked_through(&other).await?, 0, "it had no edit");
                    let last = rules - 1;
                    device.writes(&format!("app.in/r{last}"), "b").await?;
                    device.holds(&format!("app.{name}/r{last}"), &["b"]).await?;
                }
            }
        }
        println!("{rules} rules: {sums:?}");
        let mut pairs = sums.iter().zip(most);
        let over = pairs.any(|(sum, most)| sum.0 > most.0 || sum.1 > most.1);
        assert!(!over, "{rules} rules: {sums:?}, at most {most:?}");
    }
    Ok(())
}

/// How many history records a migration of `device` reads for what another
/// device's did not know of.
async fn looked_through(device: &Joined) -> Result<usize> {
    let batch = TransactionBatch::migrating(&device.branch, None, &device.env).await?;
    let migrating = batch.and_then(|batch| batch.migrating).expect("a head");
    Ok(migrating.records.len())
}

/// The same where the device had an edit of its own that it had not sent: it
/// merges what the other wrote, and looks for what that one did not know of. It
/// waits no more often than it would without looking.
#[dialog_common::test]
async fn it_looks_for_what_a_replaced_library_did_not_know_of_at_no_wait() -> Result<()> {
    for ((rules, packed), most) in SHARED.into_iter().zip([2, 7]) {
        for order in Order::ALL {
            let first = Joined::open(packed).await?;
            let device = Joined::again_as(first.shared.path(), 77).await?;
            let (branch, env) = (&device.branch, &device.env);
            let ran = branch.revision().expect("a head");
            let mut note = Changes::new();
            let (the, of) = ("plain/note".parse()?, "id:one".parse()?);
            note.associate(the, of, text("mine"), Cardinality::One);
            arrive(branch, env, note).await?;
            branch.refresh(env).await?;
            // What a test writes is of this release: 0.5.0 ran here.
            let format = ran.format.clone();
            let head = branch.revision().expect("a head");
            let cell = branch.induction_cell();
            cell.resolve().perform(env).await?;
            cell.publish(Revision { format, ..head })
                .perform(env)
                .await?;

            first.replaces(rules, "more").await?;
            env.reset();
            branch.pull(Download::MinimalRanges).perform(env).await?;
            branch.refresh(env).await?;
            assert!(branch.needs_migration(env).await?);
            let migrate = branch.migrate().alone().perform(env);
            let (migrated, waits) = env.rounds(order, migrate).await;
            migrated?;
            println!("{rules} rules, {order:?}: {waits:?}");
            assert!(waits.len() <= most, "{rules} rules, {order:?}: {waits:?}");
            branch.refresh(env).await?;
            device.holds("plain/note", &["mine"]).await?;
        }
    }
    Ok(())
}

/// The waits of a cold device for the space of each fixture where a person
/// stored a value over what a rule concludes from a reference that has a new
/// name, in 30 cells and in 300: in each name of [`CELLS`] and in two orders, all
/// together, and the most of one. In many cells it waits once more than where
/// nothing is written again: which value stands over a rule's is known once the
/// cells are read, and only then where that value lies in the index by value,
/// which a write of it reads.
///
/// These three were counted where a rule is stored under a name of its
/// definition, with no room on top.
const CONCLUDES: [[Counted; 2]; 2] = [
    [Counted(40, 2), Counted(130, 8)],
    [Counted(38, 7), Counted(52, 9)],
];

/// The same of a device that held the space on 0.5.0 and pulled it once another
/// had moved it, where it has nothing of its own, a note, or a reference by its
/// earlier name.
const RETURNS: [[Counted; 3]; 2] = [
    [Counted(22, 3), Counted(7, 2), Counted(22, 3)],
    [Counted(21, 7), Counted(21, 7), Counted(21, 7)],
];

/// The same where a third person changed what the rule reads, for 30 cells and
/// for 300. For 300 it waits once more than where nothing is written again: a
/// write reads where the value lies.
const THIRD: [[Counted; 2]; 2] = [
    [Counted(3, 1), Counted(25, 3)],
    [Counted(19, 7), Counted(26, 9)],
];

/// The name of what the reference names, before a migration and after it.
const NAMED: (&str, &str) = ("page:old", "page:new");

/// Share the space `packed` holds, with `cells` in which a person stored a label
/// over that of a rule, which concludes it from a reference by its earlier name.
/// The device that has it holds none of its
/// blocks, and its rules last ran on 0.5.0.
async fn labelled(packed: &[u8], cells: usize) -> Result<Joined> {
    labelled_in(packed, "cell", cells).await
}

/// The same with cells that are named by `name`.
async fn labelled_in(packed: &[u8], name: &str, cells: usize) -> Result<Joined> {
    let first = Joined::open(packed).await?;
    let (branch, env) = (&first.branch, &first.env);
    let then = branch.revision().expect("a head").format;
    let mut library = Changes::new();
    dialog_query::Statement::assert(labels()?, &mut library);
    let (mut said, mut hand) = (Changes::new(), Changes::new());
    for at in 0..cells {
        let (one, of) = (Cardinality::One, cell_in(name, at)?);
        said.associate(VIEW.0.parse()?, of.clone(), entity(NAMED.0), one);
        said.associate(TEXT.parse()?, of.clone(), text("the rule's"), one);
        hand.associate(LABEL.parse()?, of, text("hand"), one);
    }
    for changes in [library, said, hand] {
        arrive(branch, env, changes).await?;
        branch.refresh(env).await?;
    }
    // Only a head that says it is migrated is pushed.
    let migrated = Joined::open(SHARED[0].1).await?;
    migrated
        .branch
        .migrate()
        .alone()
        .perform(&migrated.env)
        .await?;
    migrated.branch.refresh(&migrated.env).await?;
    let format = migrated.branch.revision().expect("a head").format;
    let head = branch.revision().expect("a head");
    let mut head = Revision { format, ..head };
    head.signature = Attest::new(head.payload()).perform(env).await?;
    branch.reset(head.clone()).perform_unchecked(env).await?;
    ran_at(branch, head, env).await?;
    branch.push().perform(env).await?;

    let device = Joined::again_as(first.shared.path(), 77).await?;
    let head = device.branch.revision().expect("a head");
    let mark = Revision {
        format: then,
        ..head
    };
    ran_at(&device.branch, mark, &device.env).await?;
    let Joined {
        replica,
        branch,
        env,
        ..
    } = device;
    Ok(Joined {
        replica,
        branch,
        env,
        shared: first.shared,
    })
}

fn cell(at: usize) -> Result<Entity> {
    cell_in("cell", at)
}

fn cell_in(name: &str, at: usize) -> Result<Entity> {
    Ok(format!("id:{name}{at}").parse()?)
}

/// Names for the cells. Where a leaf is cut follows the names, and a cut may
/// cost a wait, so each of these is counted, fewer in the large library.
const CELLS: [&[&str]; 2] = [
    &[
        "cell", "cela", "celb", "celc", "celd", "cele", "celf", "celg", "celh", "celi",
    ],
    &["cell", "cela", "celb"],
];

/// The waits of every run that was counted together, and the most of one.
#[derive(Debug, Default, Clone, Copy, PartialEq)]
struct Counted(usize, usize);

impl Counted {
    fn add(&mut self, waits: &[usize]) {
        self.0 += waits.len();
        self.1 = self.1.max(waits.len());
    }
}

/// None of `counted` is over what it waited when `most` was written.
fn within<const N: usize>(counted: [[Counted; N]; 2], most: [[Counted; N]; 2]) {
    println!("{counted:?}");
    let mut pairs = counted.iter().flatten().zip(most.iter().flatten());
    let fits = pairs.all(|(counted, most)| counted.0 <= most.0 && counted.1 <= most.1);
    assert!(fits, "{counted:?}, at most {most:?}");
}

/// Say that the rules of `branch` last ran at `mark`.
async fn ran_at(branch: &Branch, mark: Revision, env: &Env) -> Result<()> {
    let cell = branch.induction_cell();
    cell.resolve().perform(env).await?;
    cell.publish(mark).perform(env).await?;
    Ok(())
}

/// Migrate `device`, giving what is [`NAMED`] its new name. Returns how many
/// blocks each wait was for.
async fn renames(device: &Joined, order: Order) -> Result<Vec<usize>> {
    let (branch, env) = (&device.branch, &device.env);
    env.reset();
    let migrate = async {
        let begun = branch.migration().alone().perform(env).await?;
        let batch = begun.expect("a head").batch;
        let batch = batch.rename(NAMED.0.parse()?, NAMED.1.parse()?);
        batch.migrate().perform(env).await?;
        anyhow::Ok(())
    };
    let (migrated, waits) = env.rounds(order, migrate).await;
    migrated?;
    Ok(waits)
}

/// A cold device that gives such a reference its new name asks what the rule
/// concludes from it before and after. It reads that beside the rest, and waits
/// alone only for where what it writes again lies.
#[dialog_common::test]
async fn it_reads_what_a_person_stored_over_a_rule_in_few_round_trips() -> Result<()> {
    let mut counted = [[Counted::default(); 2]; 2];
    for (((rules, packed), names), counted) in SHARED.into_iter().zip(CELLS).zip(&mut counted) {
        for (cells, counted) in [30, 300].into_iter().zip(counted) {
            for name in names {
                for order in [Order::Together, Order::LastFirstAlone] {
                    let device = labelled_in(packed, name, cells).await?;
                    let waits = renames(&device, order).await?;
                    println!("{rules} rules, {cells} {name}, {order:?}: {waits:?}");
                    counted.add(&waits);
                }
            }
        }
    }
    within(counted, CONCLUDES);
    Ok(())
}

/// The device that moved the space settled all it knew. One that pulls it asks
/// the rules only about what it had not sent, and waits no more often for that.
#[dialog_common::test]
async fn it_asks_the_rules_only_of_what_a_device_had_not_sent() -> Result<()> {
    let mut counted = [[Counted::default(); 3]; 2];
    for (at, ((rules, packed), names)) in SHARED.into_iter().zip(CELLS).enumerate() {
        let edits = ["nothing", "a note", "a view"].into_iter().enumerate();
        for ((edited, edit), name) in
            edits.flat_map(|edit| names.iter().map(move |name| (edit, name)))
        {
            let device = labelled_in(packed, name, 30).await?;
            let (branch, env) = (&device.branch, &device.env);
            let mark = branch.induction_cell();
            mark.resolve().perform(env).await?;
            let mark = mark.content().expect("a mark");
            let mover = Joined::again_as(device.shared.path(), 88).await?;
            ran_at(&mover.branch, mark, &mover.env).await?;
            renames(&mover, Order::Together).await?;
            mover.branch.refresh(&mover.env).await?;
            mover.branch.push().perform(&mover.env).await?;

            let mut mine = Changes::new();
            let (note, view) = ("plain/note".parse()?, VIEW.0.parse()?);
            match edit {
                "nothing" => {}
                "a note" => mine.associate(note, cell_in(name, 1)?, text("mine"), Cardinality::One),
                _ => mine.associate(view, cell_in(name, 1)?, entity(NAMED.0), Cardinality::One),
            }
            if edit != "nothing" {
                arrive(branch, env, mine).await?;
                branch.refresh(env).await?;
            }
            let pull = branch.pull(Download::MinimalRanges);
            pull.perform(env).await?;
            branch.refresh(env).await?;
            let waits = renames(&device, Order::LastFirstAlone).await?;
            println!("{rules} rules, {name}, {edit}: {waits:?}");
            counted[at][edited].add(&waits);
        }
    }
    within(counted, RETURNS);
    Ok(())
}

/// Where a third person changed what the rule reads, it writes that again: what
/// came names it. Of many it waits alone for where they lie, as above.
#[dialog_common::test]
async fn it_writes_again_what_a_third_person_changed_in_few_round_trips() -> Result<()> {
    let mut counted = [[Counted::default(); 2]; 2];
    for (library, ((rules, packed), names)) in SHARED.into_iter().zip(CELLS).enumerate() {
        let sizes = [30, 300].into_iter().enumerate();
        for ((size, cells), name) in
            sizes.flat_map(|size| names.iter().map(move |name| (size, name)))
        {
            let device = labelled_in(packed, name, cells).await?;
            let (branch, env) = (&device.branch, &device.env);
            let mark = branch.induction_cell();
            mark.resolve().perform(env).await?;
            let mark = mark.content().expect("a mark");
            let mover = Joined::again_as(device.shared.path(), 88).await?;
            let third = Joined::again_as(device.shared.path(), 99).await?;
            for other in [&mover, &third] {
                ran_at(&other.branch, mark.clone(), &other.env).await?;
            }
            let (mut theirs, mut mine) = (Changes::new(), Changes::new());
            for at in 0..cells {
                let (one, of) = (Cardinality::One, cell_in(name, at)?);
                theirs.associate(TEXT.parse()?, of.clone(), text("theirs"), one);
                theirs.dissociate(VIEW.0.parse()?, of.clone(), entity(NAMED.0));
                mine.associate(VIEW.0.parse()?, of, entity("page:mine"), one);
            }
            // What the mover writes again is later than the third person's change.
            for turn in 0..4 {
                let mut note = Changes::new();
                let (the, of) = ("plain/mover".parse()?, "id:one".parse()?);
                note.associate(the, of, text(&format!("{turn}")), Cardinality::One);
                arrive(&mover.branch, &mover.env, note).await?;
                mover.branch.refresh(&mover.env).await?;
            }
            // And that than what this device changed, so nothing of its own is it.
            let mut note = Changes::new();
            let (the, of) = ("plain/note".parse()?, "id:one".parse()?);
            note.associate(the, of, text("theirs"), Cardinality::One);
            for changes in [note, theirs] {
                arrive(&third.branch, &third.env, changes).await?;
                third.branch.refresh(&third.env).await?;
                let head = third.branch.revision().expect("a head");
                let format = mark.format.clone();
                ran_at(&third.branch, Revision { format, ..head }, &third.env).await?;
            }
            for other in [&mover, &third] {
                let pull = other.branch.pull(Download::MinimalRanges);
                pull.perform(&other.env).await?;
                other.branch.refresh(&other.env).await?;
                renames(other, Order::Together).await?;
                other.branch.refresh(&other.env).await?;
                other.branch.push().perform(&other.env).await?;
            }
            arrive(branch, env, mine).await?;
            branch.refresh(env).await?;
            let head = branch.revision().expect("a head");
            let format = mark.format.clone();
            ran_at(branch, Revision { format, ..head }, env).await?;
            let pull = branch.pull(Download::MinimalRanges);
            pull.perform(env).await?;
            branch.refresh(env).await?;
            let waits = renames(&device, Order::LastFirstAlone).await?;
            println!("{rules} rules, {cells} {name}, a third: {waits:?}");
            counted[library][size].add(&waits);
        }
    }
    within(counted, THIRD);
    Ok(())
}

/// A device that had run a library of hundreds of effects runs none of them
/// again where another device migrated them all: what a person emptied stays
/// empty, and nothing is set aside.
#[dialog_common::test]
async fn it_runs_no_library_again_that_another_device_migrated() -> Result<()> {
    for (rules, packed) in SHARED {
        let device = Joined::open(packed).await?;
        let (branch, env) = (&device.branch, &device.env);
        let head = branch.revision().expect("a head");
        let cell = branch.induction_cell();
        cell.resolve().perform(env).await?;
        cell.publish(head).perform(env).await?;

        let other = device.replica.branch("other").open().perform(env).await?;
        let pull = other.pull(Download::Everything).from(branch);
        pull.perform(env).await?;
        other.refresh(env).await?;
        let migrated = other.migrate().alone().perform(env).await?;
        assert_eq!(migrated.rules.reinstalled.len(), rules);
        other.refresh(env).await?;
        let mut takes = Changes::new();
        let of: Entity = "id:one".parse()?;
        takes.dissociate("app.out/r1".parse()?, of, text("Edited"));
        let taken = other.transaction().assert(takes).commit().publish();
        taken.perform(env).await?;
        other.refresh(env).await?;

        let pull = branch.pull(Download::MinimalRanges).from(&other);
        pull.perform(env).await?;
        branch.refresh(env).await?;
        let migrated = branch.migrate().alone().perform(env).await?;
        assert!(migrated.set_aside.is_empty(), "{:?}", migrated.set_aside);
        branch.refresh(env).await?;
        device.holds("app.out/r1", &[]).await?;
        device.writes("plain/note", "after").await?;
        device.holds("app.out/r1", &[]).await?;
    }
    Ok(())
}

/// On a space this release wrote the question costs no wait: it reads the
/// block at the top of the tree, which every read of the branch starts at.
/// Asked before the first read, beside it or after it, both together wait as
/// often as the read alone, and fetch the same blocks.
#[dialog_common::test]
async fn it_asks_a_space_of_this_release_at_no_wait_of_its_own() -> Result<()> {
    let written = async |upstream: &Branch, session: &_| {
        let mut changes = Changes::new();
        for at in 0..4000 {
            let (the, of) = ("plain/note".parse()?, format!("id:{at}").parse()?);
            changes.associate(the, of, text("first"), Cardinality::One);
        }
        let written = upstream.transaction().assert(changes).commit();
        written.publish().perform(session).await?;
        Ok(upstream.refresh(session).await?)
    };
    let mut alone = None;
    for asked in ["not", "before", "beside", "after"] {
        let (env, branch) = replica_of(&Seed::new(2036), written).await?;
        let question = async || -> Result<()> {
            assert!(!branch.needs_migration(&env).await?);
            Ok(())
        };
        let read = async || -> Result<()> {
            let note = Selector::new().of("id:7".parse()?);
            let note = note.the("plain/note".parse()?);
            let facts = branch.claims().select(note).to_owned().perform(&env);
            let facts: Vec<Fact> = facts.await?.try_collect().await?;
            assert_eq!(facts.len(), 1);
            Ok(())
        };
        let work = async {
            match asked {
                "before" => {
                    question().await?;
                    assert_eq!(env.fetched_blocks().0, 1, "the top of the tree");
                    read().await?;
                }
                "beside" => drop(try_join(question(), read()).await?),
                "after" => {
                    read().await?;
                    question().await?;
                }
                _ => read().await?,
            }
            anyhow::Ok(())
        };
        let (worked, waits) = env.rounds(Order::Together, work).await;
        worked?;
        let cost = (waits.len(), env.fetched_blocks());
        let alone = alone.get_or_insert(cost);
        assert!(alone.0 > 1, "the tree has levels");
        assert_eq!(cost, *alone, "asked {asked}");
    }
    Ok(())
}

/// A device that joined migrates and pushes, while the device that wrote the
/// space on 0.5.0 migrates its whole copy by itself. Once they sync, both hold
/// one tree: the same rules under the same identities, and the person's edit.
#[dialog_common::test]
async fn it_agrees_with_the_device_that_wrote_the_space() -> Result<()> {
    let (rules, packed) = SHARED[0];
    let device = Joined::open(packed).await?;
    let wrote = Replica::open(packed).await?;
    let session = &wrote.session;
    let space = wrote.peer.space(SPACE).open().perform(session).await?;
    let copy = space.branch("main").open().perform(session).await?;
    assert_eq!(copy.revision(), device.branch.revision(), "one head");

    device.branch.migrate().alone().perform(&device.env).await?;
    device.branch.refresh(&device.env).await?;
    device.branch.push().perform(&device.env).await?;
    let migrated = copy.migrate().alone().perform(session).await?;
    assert_eq!(migrated.rules.reinstalled.len(), rules);
    copy.refresh(session).await?;

    // Where the space is shared now, not where 0.5.0 left it.
    let site = device.shared.path().join("site");
    let site = FsAddress::new(Location::at(site.to_string_lossy().to_string()));
    let origin = connect(
        "shared",
        SiteAddress::Fs(site),
        owner().await?.did(),
        session,
    )
    .await?;
    let tracked = origin.branch("main").open().perform(session).await?;
    let pull = copy.pull(Download::MinimalRanges).from(&tracked);
    pull.perform(session).await?;
    copy.refresh(session).await?;
    copy.push().to(&tracked).perform(session).await?;
    let pull = device.branch.pull(Download::MinimalRanges);
    pull.perform(&device.env).await?;
    device.branch.refresh(&device.env).await?;

    assert!(!copy.needs_migration(session).await?);
    assert!(!device.branch.needs_migration(&device.env).await?);
    let trees = [&copy, &device.branch].map(|branch| branch.revision().expect("a head").tree);
    assert_eq!(trees[0], trees[1]);
    device.holds("app.out/r1", &["Edited"]).await?;
    assert_eq!(device.derives("app.out/r0").await?, ["zero"]);
    device.writes("app.in/r3", "three").await?;
    device.holds("app.out/r3", &["three"]).await?;
    Ok(())
}

/// How a device that migrated meets what another brings.
#[derive(Debug, Clone, Copy)]
struct Meet {
    /// What this one changed since and had not sent.
    the: &'static str,
    /// Whether the other brings a migration, and not only what it wrote after
    /// one that both have.
    migrates: bool,
    /// The other changed one in this many of the cells as well, or none.
    many: Option<usize>,
    /// The most the pull waits in the best of a few spaces. How the tree of one
    /// is cut follows from names that are drawn, and may cost another wait
    /// whether anything is weighed or not.
    most: usize,
}

/// Where the last is, what the migration wrote again has to be read, and is
/// weighed: a pull of the same took 2 before it was. In the others nothing
/// is waited for that was not before.
const MEETS: [Meet; 7] = [
    met("plain/note", true, None, 2),
    met(LABEL, true, None, 2),
    met(TEXT, true, None, 2),
    met(TEXT, false, None, 2),
    met("plain/note", true, Some(3), 2),
    met(TEXT, false, Some(3), 2),
    met(TEXT, true, Some(3), 4),
];

const fn met(the: &'static str, migrates: bool, many: Option<usize>, most: usize) -> Meet {
    Meet {
        the,
        migrates,
        many,
        most,
    }
}

/// Migrate `device`, giving what is [`NAMED`] its new name, and push that.
async fn renames_and_pushes(device: &Joined) -> Result<()> {
    let (branch, env) = (&device.branch, &device.env);
    branch.pull(Download::MinimalRanges).perform(env).await?;
    branch.refresh(env).await?;
    let begun = branch.migration().to_push().perform(env).await?;
    let batch = begun.expect("a head").batch;
    let batch = batch.rename(NAMED.0.parse()?, NAMED.1.parse()?);
    batch.migrate().push(branch).perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

/// Two devices that share a space with `cells` where they are to `meet`: the one
/// that pulls, and the other, which has pushed.
async fn meeting(packed: &[u8], cells: usize, meet: Meet) -> Result<(Joined, Joined)> {
    let other = labelled(packed, cells).await?;
    let device = Joined::again_as(other.shared.path(), 88).await?;
    let mark = other.branch.induction_cell();
    mark.resolve().perform(&other.env).await?;
    let mark = mark.content().expect("a mark");
    ran_at(&device.branch, mark, &device.env).await?;
    let one = Cardinality::One;
    let mut older = Changes::new();
    older.associate(LABEL.parse()?, cell(1)?, text("older"), one);
    arrive(&other.branch, &other.env, older).await?;
    other.branch.refresh(&other.env).await?;
    // The device is ahead of that label, so that a migration writes it again.
    for at in 0..5 {
        let mut note = Changes::new();
        let is = text(&format!("{at}"));
        note.associate("plain/note".parse()?, "id:ahead".parse()?, is, one);
        arrive(&device.branch, &device.env, note).await?;
        device.branch.refresh(&device.env).await?;
    }
    renames_and_pushes(&device).await?;
    if !meet.migrates {
        renames_and_pushes(&other).await?;
        let (branch, env) = (&device.branch, &device.env);
        branch.pull(Download::MinimalRanges).perform(env).await?;
        branch.refresh(env).await?;
    }
    let mut changes = Changes::new();
    changes.associate(meet.the.parse()?, cell(1)?, text("mine"), one);
    let saved = device.branch.transaction().assert(changes).commit();
    saved.publish().perform(&device.env).await?;
    device.branch.refresh(&device.env).await?;
    if meet.migrates {
        renames_and_pushes(&other).await?;
    }
    other.writes("plain/note", "theirs").await?;
    if let Some(many) = meet.many {
        let mut changes = Changes::new();
        for at in (0..cells).step_by(many) {
            let of = cell(at)?;
            assert_ne!(at, 1);
            changes.associate(TEXT.parse()?, of.clone(), text(&format!("more {at}")), one);
            changes.associate(
                LABEL.parse()?,
                of.clone(),
                text(&format!("label {at}")),
                one,
            );
            changes.associate(VIEW.0.parse()?, of, entity("page:else"), one);
        }
        let saved = other.branch.transaction().assert(changes).commit();
        saved.publish().perform(&other.env).await?;
        other.branch.refresh(&other.env).await?;
    }
    other.branch.push().perform(&other.env).await?;
    Ok((device, other))
}

/// What `device` reads as the label of the cell both changed.
async fn label(device: &Joined) -> Result<Vec<String>> {
    let out = json!({ "the": LABEL, "as": "text:", "cardinality": "one" });
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::<Any>::constant(cell(1)?));
    terms.insert("out".into(), Term::var("out"));
    let predicate = serde_json::from_value(json!({ "with": { "out": out } }))?;
    let rows = device.branch.select(ConceptQuery { predicate, terms });
    let rows = rows.perform(&device.env).try_vec().await?;
    rows.iter().map(|row| Ok(row.get("out")?)).collect()
}

/// A pull that meets another device's migration waits longer only where that has
/// to be weighed and more came than the migration, and then reads the later.
#[dialog_common::test]
async fn it_waits_to_weigh_a_migration_only_where_it_has_to() -> Result<()> {
    let (_, packed) = SHARED[0];
    for meet in MEETS {
        let mut all = Vec::new();
        for order in Order::ALL {
            let (device, _other) = meeting(packed, 300, meet).await?;
            let (branch, env) = (&device.branch, &device.env);
            env.reset();
            let pull = async { branch.pull(Download::MinimalRanges).perform(env).await };
            let (pulled, waits) = env.rounds(order, pull).await;
            assert!(pulled?.is_some(), "{meet:?}");
            all.push(waits);
            branch.refresh(env).await?;
            if [LABEL, TEXT].contains(&meet.the) {
                assert_eq!(label(&device).await?, ["mine"], "{meet:?}, {order:?}");
            }
        }
        let least = all.iter().map(Vec::len).min();
        assert!(least <= Some(meet.most), "{meet:?}: {all:?}");
    }
    Ok(())
}

/// To say which rules replace which costs a device that pulls a moved space no
/// round trip: neither where it has nothing of its own nor where it has a note.
#[dialog_common::test]
async fn it_judges_the_rules_that_replace_others_in_no_more_round_trips() -> Result<()> {
    for (rules, packed) in SHARED {
        let first = Joined::open(packed).await?;
        let ran = first.branch.revision().expect("a head");
        let mut devices = Vec::new();
        for (at, own) in [(77, false), (78, true)] {
            for (at, says) in [(at, false), (at + 10, true)] {
                let device = Joined::again_as(first.shared.path(), at).await?;
                devices.push((own, says, device));
            }
        }
        let (branch, env) = (&first.branch, &first.env);
        let begun = branch.migration().alone().perform(env).await?;
        let Migration {
            batch, rules: old, ..
        } = begun.expect("a head");
        let mut transaction = batch.transaction();
        let mut pairs = Vec::new();
        for (at, rule) in old.into_iter().enumerate() {
            let by = writer(&format!("app.in/new{at}"), &[&format!("app.out/new{at}")])?;
            pairs.push((rule.entity().clone(), by.this()));
            transaction = transaction.retract(rule).assert(by);
        }
        let batch = transaction.commit().perform(env).await?;
        batch.migrate().perform(env).await?;
        branch.refresh(env).await?;
        branch.push().perform(env).await?;

        let mut counted = Vec::new();
        for (own, says, device) in &devices {
            let (branch, env) = (&device.branch, &device.env);
            if *own {
                let mut note = Changes::new();
                let (the, of) = ("plain/note".parse()?, "id:one".parse()?);
                note.associate(the, of, text("mine"), Cardinality::One);
                arrive(branch, env, note).await?;
                branch.refresh(env).await?;
            }
            let head = branch.revision().expect("a head");
            let format = ran.format.clone();
            ran_at(branch, Revision { format, ..head }, env).await?;
            branch.pull(Download::MinimalRanges).perform(env).await?;
            branch.refresh(env).await?;
            env.reset();
            let migrate = async {
                let begun = branch.migration().alone().perform(env).await?;
                let mut batch = begun.expect("a head").batch;
                for (rule, by) in pairs.iter().filter(|_| *says) {
                    batch = batch.replaces(rule.clone(), by.clone());
                }
                batch.migrate().perform(env).await?;
                anyhow::Ok(())
            };
            let (migrated, waits) = env.rounds(Order::LastFirstAlone, migrate).await;
            migrated?;
            println!("{rules} rules, own {own}, says {says}: {waits:?}");
            counted.push(waits);
        }
        assert_eq!(counted[0].len(), counted[1].len(), "{rules}, nothing");
        assert_eq!(counted[2].len(), counted[3].len(), "{rules}, a note");
    }
    Ok(())
}
