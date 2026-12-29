//! What the first page of a keyed list costs a replica that holds none of
//! the database: the round trips it waits for one after another and the
//! blocks it asks for, however the rule that reads the page is written and
//! whatever the entries are named.
//!
//! Native only: the trips are counted on the paused clock of the simulated
//! remote, which the browser has none of.
#![cfg(not(target_arch = "wasm32"))]

use anyhow::{Context as _, Result, ensure};
use dialog_capability::Provider;
use dialog_common::helpers::entropy;
use dialog_corpus::{
    Cardinality, Changes, Entity, FetchBudget, Relation, Selector, Speculation, Statement as _,
    Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::syntax_rules::StoredRules;
use dialog_notation::{Analyzer, answer, apply, check};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::rule::statement::RuleFact;
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    CommitError, Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _,
    SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::{StreamExt as _, TryStreamExt as _};

/// The entries of each log, over every layer.
const ENTRIES: usize = 6_000;

/// The logs. One page is of each, so a rule of any page reads as many
/// windows.
const LOGS: usize = 2;

/// The entries of a window.
const WINDOW: usize = 50;

const CLAIMS: &str = "
(concept :l/log :the eg.l.log :as {text entity})
(concept :l/name :the eg.l/name :as text)
(concept :p/log :the eg.p/log :as entity)
(concept :q/log :the eg.q/log :as entity)
(concept :p/from :the eg.p/from :as text)
(concept :p/to :the eg.p/to :as text)
(concept :p/at :the eg.p/at :as natural)
(concept :m/text :the eg.m/text :as text)
";

/// A window of a log written out, and by the same bounds held as facts and
/// computed from one: the name of the relation, and the rule's premises.
const WINDOWS: [(&str, &[&str]); 9] = [
    ("named", &["(log:0 :l/log {?k ?m})", FROM, TO, TEXT]),
    (
        "by-name",
        &["(?c :l/name \"log 0\")", ENTRY, FROM, TO, TEXT],
    ),
    ("by-page", &["(page:0 :p/log ?c)", ENTRY, FROM, TO, TEXT]),
    ("any-page", &["(?p :p/log ?c)", ENTRY, FROM, TO, TEXT]),
    ("any-log", &[ENTRY, FROM, TO, TEXT]),
    (
        "held",
        &[
            "(?p :p/log ?c)",
            "(?p :p/from ?a)",
            "(?p :p/to ?b)",
            ENTRY,
            "(?k >= ?a)",
            "(?k < ?b)",
            TEXT,
        ],
    ),
    (
        "computed",
        &[
            "(?p :p/log ?c)",
            "(?p :p/at ?n)",
            "({:of ?n :with 1000000} math-sum ?i)",
            "({:of ?n :with 1000050} math-sum ?j)",
            "({:value ?i} text-from ?s)",
            "({:value ?j} text-from ?t)",
            "({:first \"n\" :second ?s} text-concatenate ?a)",
            "({:first \"n\" :second ?t} text-concatenate ?b)",
            ENTRY,
            "(?k >= ?a)",
            "(?k < ?b)",
            TEXT,
        ],
    ),
    // Thousands of pages name a list, of which two have entries: on a site
    // of its own ([`crowded`]).
    ("many", &["(?q :q/log ?c)", ENTRY, FROM, TO, TEXT]),
    (
        "many-held",
        &[
            "(?q :q/log ?c)",
            "(page:0 :p/from ?a)",
            "(page:0 :p/to ?b)",
            ENTRY,
            "(?k >= ?a)",
            "(?k < ?b)",
            TEXT,
        ],
    ),
];
const ENTRY: &str = "(?c :l/log {?k ?m})";
const FROM: &str = "(?k >= \"n1003000\")";
const TO: &str = "(?k < \"n1003050\")";
const TEXT: &str = "(?m :m/text ?x)";

type Operator = Peer<VolatileSpace, Session>;

struct Site {
    address: SiteAddress,
    vault: Did,
    repository: Repository<dialog_credentials::SignerCredential>,
    operator: Operator,
}

fn layer(at: usize) -> Result<Entity> {
    Ok(match at {
        0 => "memory:".parse()?,
        at => format!("memory:layer-{at}").parse()?,
    })
}

/// The claim of the window `at` and its rule, its premises as listed or from
/// the last. Each layer holds a part of a window, so each read is of every
/// layer.
fn rule(at: usize, reversed: bool) -> [String; 2] {
    let (name, premises) = WINDOWS[at];
    let reads = [" :l/", " :p/", " :q/", " :m/"];
    let mut premises: Vec<String> = premises
        .iter()
        .map(|premise| match premise.strip_suffix(')') {
            Some(read) if reads.iter().any(|of| read.contains(of)) => format!("{read} :in _)"),
            _ => premise.to_string(),
        })
        .collect();
    if reversed {
        premises.reverse();
    }
    let turned = if reversed { "-reversed" } else { "" };
    // In the domain a concept no claim declared had, which the trees the
    // limits are of were built with. A claim in another domain puts what is
    // stored of it in another leaf, one block more to read.
    [
        format!(
            "(concept :q/{name}{turned} :the concept.q/{name}{turned} :as {{:k text :x text}})\n"
        ),
        format!(
            "(rule (deduce (?m :q/{name}{turned}* {{:k ?k :x ?x}})) {})\n",
            premises.join(" ")
        ),
    ]
}

/// The claims of every window, and the rules.
fn rules() -> [String; 2] {
    let all = (0..WINDOWS.len()).flat_map(|at| [rule(at, false), rule(at, true)]);
    let (claims, rules): (Vec<_>, Vec<_>) = all.map(<(String, String)>::from).unzip();
    [claims.concat(), rules.concat()]
}

/// The entries of the logs that the layer `at` of `layers` holds: every
/// `layers`th, so each layer holds a part of every window.
fn entries(changes: &mut Changes, at: usize, layers: usize, content: &str) -> Result<()> {
    for log in 0..LOGS {
        for entry in (at..ENTRIES).step_by(layers) {
            let member: Entity = format!("m:{log}-{content}{entry}").parse()?;
            changes.associate_in(
                layer(at)?,
                format!("eg.l.log/n{}", 1_000_000 + entry).parse()?,
                format!("log:{log}").parse()?,
                Value::Entity(member.clone()),
                Cardinality::One,
            );
            changes.associate_in(
                layer(at)?,
                "eg.m/text".parse()?,
                member,
                Value::String(format!("{entry:0>100}")),
                Cardinality::One,
            );
        }
    }
    Ok(())
}

/// Whether the window `name` is over the site with the pages of `:q/log`.
fn crowded(name: &str) -> bool {
    name.starts_with("many")
}

/// A served repository of `layers` layers, which hold the logs between them,
/// and `pages` pages that each name a list by `:q/log`. The name of every
/// entry and of every such page holds `content`.
async fn site(layers: usize, pages: usize, content: &str) -> Result<Site> {
    site_with(layers, pages, content, "").await
}

/// The same with the rules of `more` beside those of the windows.
async fn site_with(layers: usize, pages: usize, content: &str, more: &str) -> Result<Site> {
    let seed = Seed::new(1_380 + layers as u64);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("key-range-trips"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("key-range-trips"));
    let files = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&files)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let vault = seed.signer("vault").await?.did();
    let origin = contact(vault.clone());
    origin
        .clone()
        .add_address(address.clone())
        .name("origin")
        .perform(&operator)
        .await?;
    let remote = origin
        .connect()
        .repository(repository.did())
        .open()
        .perform(&operator)
        .await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;

    // The author knows the claims, and the document does not store them: the
    // limits of `most` are those of the trees this content splits into, and
    // other content splits elsewhere and takes a trip more or less.
    let mut author = Analyzer::new()?;
    let [claims, mut document] = rules();
    let told = dialog_notation::compiler::check(&author, &(CLAIMS.to_string() + &claims));
    author.applied(&told);
    for log in 0..LOGS {
        document.push_str(&format!(
            "(assert (log:{log} :l/name \"log {log}\"))
             (assert (page:{log} :p/log log:{log} :p/at 3000
                      :p/from \"n1003000\" :p/to \"n1003050\"))\n"
        ));
    }
    document.push_str(more);
    let checked = check(&author, &upstream, &document, &operator).await?;
    assert_eq!(checked.refusals().next(), None);
    apply(&mut author, &upstream, &checked, &operator).await?;
    let mut own = Changes::new();
    for at in 1..layers {
        LayerDeclaration::new(layer(at)?, LayerType::Branch).assert(&mut own);
    }
    for at in 0..pages {
        own.associate_in(
            layer(0)?,
            "eg.q/log".parse()?,
            format!("page:q{content}-{at}").parse()?,
            Value::Entity(format!("log:{at}").parse()?),
            Cardinality::One,
        );
    }
    entries(&mut own, 0, layers, content)?;
    upstream
        .transact(async |transaction| {
            Ok::<_, dialog_repository::CommitError>(transaction.integrate(own.clone()))
        })
        .perform(&operator)
        .await?;
    upstream.refresh(&operator).await?;
    let stack = upstream.stack().perform(&operator).await?;
    if layers > 1 {
        let mut changes = Changes::new();
        for at in 1..layers {
            entries(&mut changes, at, layers, content)?;
        }
        stack.assert(changes).perform(&operator).await?;
    }
    stack
        .sync(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    Ok(Site {
        address,
        vault,
        repository,
        operator,
    })
}

/// Take what says which form each rule of `site` came of, and serve that. The
/// tree is then the one it is where no rule ever said so.
async fn forget_forms(site: &Site) -> Result<()> {
    let operator = &site.operator;
    let branch = site.repository.branch("main").open();
    let branch = branch.perform(operator).await?;
    let the: Relation = "dialog.source/form".parse()?;
    let forms = branch.claims().select(Selector::new().the(the.clone()));
    let forms = forms.perform(operator).await?;
    let forms: Vec<_> = forms.map(|form| form?.to_owned()).try_collect().await?;
    ensure!(!forms.is_empty(), "every rule of a document has one");
    let forget = branch.transact(|transaction| {
        let gone = forms.iter().fold(transaction, |gone, form| {
            gone.retract(RuleFact {
                the: the.clone(),
                of: form.of.clone(),
                is: form.is.clone(),
            })
        });
        async move { Ok::<_, CommitError>(gone) }
    });
    forget.perform(operator).await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;
    stack
        .sync(Download::MinimalRanges)
        .perform(operator)
        .await?;
    Ok(())
}

/// What a read costs: the round trips it waits for one after another, the
/// requests and the blocks they are for.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Cost {
    trips: u64,
    requests: u64,
    blocks: u64,
}

/// What the window `at` costs a replica that pulled the head of `site` and
/// opened its stack, and what the same read then costs.
async fn cost(
    site: &Site,
    layers: usize,
    at: usize,
    reversed: bool,
    ahead: bool,
) -> Result<[Cost; 2]> {
    let joiner = Seed::new(9_380);
    let _entropy: entropy::Seeded = joiner.entropy();
    let (session, peer) = joiner.session_with_peer().await;
    if !ahead {
        let queue = Provider::<Speculation>::execute(&session, ()).await;
        queue.set_budget(FetchBudget::ZERO);
    }
    peer.access()
        .save(
            site.repository
                .access()
                .claim(&site.repository)
                .delegate(peer.did())
                .perform(&site.operator)
                .await?,
        )
        .perform(&session)
        .await?;
    let replica = peer
        .space(joiner.name("replica"))
        .open()
        .perform(&session)
        .await?;
    let origin = contact(site.vault.clone());
    origin
        .clone()
        .add_address(site.address.clone())
        .name("origin")
        .perform(&session)
        .await?;
    let remote = origin
        .connect()
        .repository(site.repository.did())
        .open()
        .perform(&session)
        .await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = remote.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&session)
        .await?
        .context("the replica adopts the head")?;
    let stack = branch.stack().perform(&session).await?;
    ensure!(stack.layers().len() >= layers, "{:?}", stack.layers());

    let mut analyzer = Analyzer::new()?;
    // The document writes no rule about syntax, and a look for one would read
    // blocks the select is to be counted for.
    let document = CLAIMS.to_string() + &rules().concat();
    let told = check(&analyzer, StoredRules::None, &document, &session).await?;
    analyzer.applied(&told);
    let (name, _) = WINDOWS[at];
    let checked = check(
        &analyzer,
        StoredRules::None,
        &format!(
            "(select (?m :q/{name}{}* ?v :in _))",
            if reversed { "-reversed" } else { "" }
        ),
        &session,
    )
    .await?;
    assert_eq!(checked.refusals().next(), None);
    let mut costs = Vec::new();
    for _ in 0..2 {
        simulation::lockstep(true);
        simulation::reset_tally();
        let (chain, tally, gets) = (
            simulation::longest_chain(),
            simulation::tally(),
            simulation::get_ledger(),
        );
        let answers = answer(&stack, &checked, &session).await;
        costs.push(Cost {
            trips: simulation::longest_chain() - chain,
            requests: simulation::tally().since(&tally).total().0,
            blocks: simulation::get_ledger().since(&gets).unique_blocks(),
        });
        simulation::lockstep(false);
        let answered = answers.forms.into_iter().next().context("one form")?;
        let rows = answered
            .answered
            .map_err(|error| anyhow::anyhow!("{error:?}"))?;
        let windows = match name {
            "any-page" | "any-log" | "held" | "computed" | "many" | "many-held" => LOGS,
            _ => 1,
        };
        ensure!(
            rows.len() == windows * WINDOW,
            "{name}: {} answers, not {windows} windows",
            rows.len()
        );
    }
    Ok([costs[0], costs[1]])
}

/// The most round trips and requests a cold read of the window `name` over
/// `layers` layers takes of the content [`FIRST`], whichever order its
/// premises are written in. They fit the trees that content splits into:
/// other content has other limits ([`together`]).
///
/// Read whole, the lists took up to 79 round trips and 146 requests of one
/// layer, and a window with a page's bounds took what it takes here. So did
/// one whose bounds have nothing to do with the thousands of pages that name
/// a list: the window of every list is read, and not once for each page.
///
/// `many` took 6 of one layer, in 28 requests, and 42 requests of three, until
/// a rule stored which form it came of (#2160): with a fact more for each rule
/// this content splits elsewhere. Over twenty contents the fact costs nothing
/// ([`it_waits_no_longer_for_which_form_a_rule_came_of`]).
fn most(name: &str, layers: usize) -> (u64, u64) {
    match (name, layers) {
        ("named" | "by-page", 1) => (4, 5),
        ("named" | "by-page", _) => (4, 11),
        ("by-name", 1) => (6, 7),
        ("by-name", _) => (6, 17),
        ("many", 1) => (7, 30),
        ("many", _) => (7, 43),
        ("many-held", 1) => (8, 11),
        ("many-held", _) => (8, 27),
        (_, 1) => (7, 8),
        _ => (7, 20),
    }
}

/// The content [`most`] is of.
const FIRST: &str = "";

/// Contents that differ in their names alone, and so in where their trees
/// split.
const CONTENTS: [&str; 8] = ["0-", "1-", "2-", "3-", "4-", "5-", "6-", "7-"];

/// The most round trips and requests that cold reads of the window `name`
/// over `layers` layers take of all [`CONTENTS`] together.
///
/// What a window takes depends on where the names put its entries among the
/// nodes, and not on the height of the trees alone: `many-held` takes from
/// 6 trips to 9 of trees of one height. A limit that holds for each content
/// is far above what most take, so the sum is held instead.
///
/// Measured over 152 contents: 99 of 100 random choices of eight of them
/// stay within every limit here, so eight other names are expected to pass.
/// A limit is at most 26% above the average. One trip more in every read
/// goes over it for 16 of the 18 windows of these eight. The other two,
/// `by-name` and `many` in one layer, are held by [`most`].
fn together(name: &str, layers: usize) -> (u64, u64) {
    match (name, layers) {
        ("named", 1) => (35, 37),
        ("by-name", 1) => (54, 57),
        ("by-page", 1) => (43, 45),
        ("any-page", 1) => (49, 66),
        ("any-log", 1) => (47, 71),
        ("held", 1) => (67, 75),
        ("computed", 1) => (67, 74),
        ("many", 1) => (53, 242),
        ("many-held", 1) => (66, 91),
        ("named", _) => (34, 84),
        ("by-name", _) => (53, 135),
        ("by-page", _) => (42, 97),
        ("any-page", _) => (57, 161),
        ("any-log", _) => (53, 166),
        ("held", _) => (67, 175),
        ("computed", _) => (68, 174),
        ("many", _) => (58, 355),
        ("many-held", _) => (65, 205),
        _ => (0, 0),
    }
}

/// A cold replica reads a window with no more round trips than its rule
/// chains reads, none of them for the rest of the list, however the bounds
/// are written, whatever names the list and in either order.
///
/// The limits are of the one content written here. Where this test fails
/// alone, and those of any content below pass, look first at whether the
/// change moved what the content is: its trees then split elsewhere, and
/// the limits are of trees that are gone. If the content is as it was, a
/// read costs more, by less than those tests can tell ([`together`]).
/// Where they fail too, a read costs more.
#[tokio::test(start_paused = true)]
async fn it_waits_for_a_window_alone_however_it_is_written() -> Result<()> {
    let _counted = simulation::counting().await;
    let mut over = Vec::new();
    for layers in [1, 3] {
        let (few, many) = (
            site(layers, 0, FIRST).await?,
            site(layers, ENTRIES, FIRST).await?,
        );
        for (at, (name, _)) in WINDOWS.iter().enumerate() {
            let (trips, requests) = most(name, layers);
            let site = if crowded(name) { &many } else { &few };
            for reversed in [false, true] {
                for ahead in [false, true] {
                    let [cold, warm] = cost(site, layers, at, reversed, ahead)
                        .await
                        .with_context(|| format!("{name} of {layers}"))?;
                    let case = format!(
                        "{layers} layers, {name}, reversed {reversed}, ahead {ahead}: {cold:?}, then {warm:?}"
                    );
                    if cold.trips > trips || cold.requests > requests || warm.trips > 0 {
                        over.push(format!("{case}, at most {trips} and {requests}"));
                    }
                }
            }
        }
    }
    assert!(over.is_empty(), "{over:#?}");
    Ok(())
}

/// Reads every window of each of [`CONTENTS`] once, of the site with the
/// pages of `:q/log`, and holds the sums to [`together`].
async fn reads_any_content(layers: usize) -> Result<()> {
    let _counted = simulation::counting().await;
    let mut over = Vec::new();
    let mut sums = [(0, 0); WINDOWS.len()];
    for content in CONTENTS {
        let site = site(layers, ENTRIES, content).await?;
        for (at, (name, _)) in WINDOWS.iter().enumerate() {
            let [cold, warm] = cost(&site, layers, at, false, false)
                .await
                .with_context(|| format!("{name} of {layers}, content {content}"))?;
            sums[at].0 += cold.trips;
            sums[at].1 += cold.requests;
            if warm.trips > 0 {
                over.push(format!("{name}, content {content}: then {warm:?}"));
            }
        }
    }
    for ((name, _), (trips, requests)) in WINDOWS.iter().zip(sums) {
        let most = together(name, layers);
        if trips > most.0 || requests > most.1 {
            over.push(format!(
                "{name}: {trips} trips and {requests} requests, at most {most:?}"
            ));
        }
    }
    assert!(over.is_empty(), "{layers} layers: {over:#?}");
    Ok(())
}

/// Whatever the entries are named, a window of a list one layer holds is
/// read alone.
#[tokio::test(start_paused = true)]
async fn it_waits_for_a_window_alone_of_any_content_in_one_layer() -> Result<()> {
    reads_any_content(1).await
}

/// The same of a list three layers hold between them.
#[tokio::test(start_paused = true)]
async fn it_waits_for_a_window_alone_of_any_content_in_three_layers() -> Result<()> {
    reads_any_content(3).await
}

/// What a rule stores beside its body, `dialog.source/form` here, costs the
/// reads of a replica that holds nothing no more than the entries it is.
///
/// An entry ends a block by what it is, so any one branch takes a trip more or
/// less by luck where its rules hold a fact more. So the trips of twenty
/// branches are held, each with rules of its own, beside the trips of the same
/// twenty without the facts. Of 120 such branches 19 took other trips with the
/// facts, 13 of them more. One trip more in each read would be about a sixth
/// more, and the limit is a thirtieth.
#[tokio::test(start_paused = true)]
async fn it_waits_no_longer_for_which_form_a_rule_came_of() -> Result<()> {
    let _counted = simulation::counting().await;
    let mut sums = [(0, 0); 2];
    for rules in (5..=100).step_by(5) {
        let more: String = (0..rules)
            .map(|at| match at % 2 {
                0 => format!("(rule (deduce (?m :app.z/x{rules}-{at} ?v)) (?m :m/text ?v))\n"),
                _ => format!(
                    "(concept :z/in{rules}-{at} :the app.z/in{rules}-{at} :as text)
                     (concept :z/x{rules}-{at} :the app.z/x{rules}-{at} :as text)
                     (rule (?m :z/in{rules}-{at} ?v) (unless (?m :z/x{rules}-{at} ?v))
                       (assert (?m :z/x{rules}-{at} ?v)))\n"
                ),
            })
            .collect();
        let site = site_with(1, ENTRIES, &format!("{rules}-"), &more).await?;
        for (sum, formed) in sums.iter_mut().zip([true, false]) {
            if !formed {
                forget_forms(&site).await?;
            }
            for (at, (name, _)) in WINDOWS.iter().enumerate() {
                let [cold, _] = cost(&site, 1, at, false, false)
                    .await
                    .with_context(|| format!("{name} beside {rules} rules, {formed}"))?;
                sum.0 += cold.trips;
                sum.1 += cold.requests;
            }
        }
    }
    let [(trips, requests), without] = sums;
    assert!(
        trips * 30 <= without.0 * 31 && requests * 30 <= without.1 * 31,
        "{trips} trips and {requests} requests, and without the facts {without:?}"
    );
    Ok(())
}
