//! review probe: trips of an amended pass that takes out its own value
use anyhow::Result; use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_credentials::{Credential, SignerCredential}; use dialog_effects::credential::prelude::*; use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{unique_name, test_session_with_peer}; use dialog_peer::{Peer, PeerSpace, Session}; use dialog_remote_fs::FsAddress; use dialog_storage::provider::FileSystem; use dialog_storage::resource::Resource as _;
use crate::helpers::{connect, Counting}; use crate::{Branch, Download, Repository, RepositoryExt as _, SiteAddress};
struct Shared { source: Repository<SignerCredential>, main: Branch, address: SiteAddress }
impl Shared {
  async fn new<S: PeerSpace>(owner: &Peer<S, Session>, profile: &Peer<S>) -> Result<Self> {
    let source = profile.space(unique_name("shared-source")).create().perform(owner).await?; let location = Location::new(Directory::Temp, unique_name("shared-remote")); let site = FileSystem::open(&location).await?;
    source.did().credential().key("self").save(Credential::Signer(source.credential().clone())).perform(&site).await?;
    let address = SiteAddress::Fs(FsAddress::new(location)); let main = source.branch("main").open().perform(owner).await?; let origin = connect("origin", address.clone(), source.did(), owner).await?;
    main.set_upstream(origin.branch("main").open().perform(owner).await?).perform(owner).await?; Ok(Shared { source, main, address }) }
  async fn replica<S: PeerSpace>(&self, owner: &Peer<S, Session>, operator: &Peer<S, Session>, profile: &Peer<S>) -> Result<Branch> {
    let grant = self.source.access().claim(&self.source).delegate(profile.did()).perform(owner).await?; profile.access().save(grant).perform(operator).await?;
    let replica = profile.space(unique_name("shared-replica")).open().perform(operator).await?; let origin = connect("origin", self.address.clone(), self.source.did(), operator).await?;
    let branch = replica.branch("main").open().perform(operator).await?; branch.set_upstream(origin.branch("main").open().perform(operator).await?).perform(operator).await?; Ok(branch) } }
fn ch(cells: std::ops::Range<usize>, of: &str, vals: &[(&str, u8)]) -> Result<Changes> { let mut c = Changes::new(); for i in cells { for (v, k) in vals { let (the, of, is) = ("t/v".parse()?, format!("{of}:{i:05}").parse()?, Value::String(v.to_string())); match k { 0 => c.dissociate(the, of, is), 1 => c.associate(the, of, is, Cardinality::One), _ => c.associate(the, of, is, Cardinality::Many) } } } Ok(c) }
macro_rules! put { ($b:expr, $c:expr, $op:expr) => { $b.transaction().integrate($c).commit().publish().perform($op).await? } }
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn am() -> Result<()> { for each in [false, true] { let (owner, person) = test_session_with_peer().await; let s = Shared::new(&owner, &person).await?;
    for r in 0..4 { put!(s.main, ch(r * 1000..r * 1000 + 1000, "pad", &[("p", 2)])?, &owner); }
    if each { for i in 0..100 { put!(s.main, ch(i..i + 1, "id", &[("red", 2), ("blue", 2)])?, &owner); put!(s.main, ch(5000 + i * 20..5020 + i * 20, "pad", &[("p", 2)])?, &owner); } } else { put!(s.main, ch(0..100, "id", &[("red", 2), ("blue", 2)])?, &owner); }
    for r in 0..4 { put!(s.main, ch(9000 + r * 1000..10000 + r * 1000, "pad", &[("p", 2)])?, &owner); } s.main.push().perform(&owner).await?;
    for n in [1usize, 10, 100] { for (name, first, then) in [("replace, take out", ("red", 1u8), ("red", 0u8)), ("replace, replace again", ("red", 1), ("green", 1)), ("new value, take out", ("green", 2), ("green", 0)), ("replace, other value put", ("red", 1), ("green", 2)), ("take out one of theirs", ("green", 2), ("blue", 0))] { for ahead in [false, true] {
      let (operator, profile) = test_session_with_peer().await; let b = s.replica(&owner, &operator, &profile).await?; b.pull(Download::MinimalRanges).perform(&operator).await?;
      let env = Counting::new(operator.clone()).in_rounds(); let env = if ahead { env } else { env.on_demand() };
      let batch = b.transaction().integrate(ch(0..n, "id", &[first])?).commit().perform(&env).await?; let one = (env.round_trips(), env.fetched_blocks().0); env.reset();
      let batch = batch.assert(ch(0..n, "id", &[then])?).commit().amend().perform(&env).await?; let two = (env.round_trips(), env.fetched_blocks().0); env.reset();
      batch.publish().perform(&env).await?; let three = env.round_trips();
      println!("AM {} | {name:<24} | {n:>3} cells {} | first pass {}/{} | amended {}/{} | publish {three}", if each { "a commit each" } else { "one commit   " }, if ahead { "ahead " } else { "demand" }, one.0, one.1, two.0, two.1); } } } } Ok(()) }
