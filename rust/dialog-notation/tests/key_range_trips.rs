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
    Cardinality, Changes, Entity, FetchBudget, Speculation, Statement as _, Update as _, Value,
};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_notation::syntax_rules::StoredRules;
use dialog_notation::{Analyzer, answer, apply, check};
use dialog_peer::helpers::{Seed, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::{
    Download, LayerDeclaration, LayerType, Repository, RepositoryExt as _, SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};

#[path = "support/elects.rs"]
mod elects;
use elects::elects;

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
            "([?n 1000000] math-sum ?i)",
            "([?n 1000050] math-sum ?j)",
            "({:value ?i} text-from ?s)",
            "({:value ?j} text-from ?t)",
            "([\"n\" ?s] text-concatenate ?a)",
            "([\"n\" ?t] text-concatenate ?b)",
            ENTRY,
            "(?k >= ?a)",
            "(?k < ?b)",
            TEXT,
        ],
    ),
    // Thousands of pages name a list, of which two have entries.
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
    /// What the names of its entries, and of the windows, hold.
    content: String,
}

fn layer(at: usize) -> Result<Entity> {
    Ok(match at {
        0 => "memory:".parse()?,
        at => format!("memory:layer-{at}").parse()?,
    })
}

/// The claim of the window `at` and its rule, its premises as listed or from
/// the last. Each layer holds a part of a window, so each read is of every
/// layer. Where the leaf that holds the rules is cut follows their names, so
/// `content` is in them too.
fn rule(at: usize, reversed: bool, content: &str) -> [String; 2] {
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
    // The limits are of rules that elect one value across every layer.
    let premises: Vec<String> = (premises.iter())
        .map(|premise| elects(CLAIMS, premise))
        .collect();
    let named = window(name, reversed, content);
    // In the domain a concept no claim declared had, which the trees the
    // limits are of were built with. A claim in another domain puts what is
    // stored of it in another leaf, one block more to read.
    [
        format!("(concept :q/{named} :the concept.q/{named} :as {{:k text :x text}})\n"),
        format!(
            "(rule (deduce (?m :q/{named}* {{:k ?k :x ?x}})) {})\n",
            premises.join(" ")
        ),
    ]
}

/// What the window `name` of a site of `content` is called.
fn window(name: &str, reversed: bool, content: &str) -> String {
    let turned = if reversed { "-reversed" } else { "" };
    format!("{name}{turned}-n{}", content.trim_end_matches('-'))
}

/// The claims of every window, and the rules.
fn rules(content: &str) -> [String; 2] {
    let all = (0..WINDOWS.len()).flat_map(|at| [rule(at, false, content), rule(at, true, content)]);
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

/// A served repository of `layers` layers, which hold the logs between them,
/// and `pages` pages that each name a list by `:q/log`. The name of every
/// entry and of every such page holds `content`.
async fn site(layers: usize, pages: usize, content: &str) -> Result<Site> {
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
    // select is counted over a store without them.
    let mut author = Analyzer::new()?;
    let [claims, mut document] = rules(content);
    let told = dialog_notation::compiler::check(&author, &(CLAIMS.to_string() + &claims));
    author.applied(&told);
    for log in 0..LOGS {
        document.push_str(&format!(
            "(assert (log:{log} :l/name \"log {log}\"))
             (assert (page:{log} :p/log log:{log} :p/at 3000
                      :p/from \"n1003000\" :p/to \"n1003050\"))\n"
        ));
    }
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
        content: content.to_string(),
        address,
        vault,
        repository,
        operator,
    })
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
    let document = CLAIMS.to_string() + &rules(&site.content).concat();
    let told = check(&analyzer, StoredRules::None, &document, &session).await?;
    analyzer.applied(&told);
    let (name, _) = WINDOWS[at];
    let checked = check(
        &analyzer,
        StoredRules::None,
        &format!(
            "(select (?m :q/{}* ?v :in _))",
            window(name, reversed, &site.content)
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

/// Whether the premises are written in the other order, and whether the replica
/// fetches ahead of what it reads.
const WAYS: [(bool, bool); 4] = [(false, false), (false, true), (true, false), (true, true)];

/// Contents that differ in their names alone, and so in where their trees
/// split.
const CONTENTS: &str = "0123456789abcdefghijklmn";

/// The most round trips that cold reads of the window `name` over `layers`
/// layers take of all the [`CONTENTS`] together, the most one of them takes, and
/// the most requests they make together: for each of [`WAYS`].
///
/// What a window takes depends on where the names put its entries among the
/// nodes, and not on the height of the trees alone: `many-held` takes from
/// 6 trips to 9 of trees of one height. So the sum is held, and not each.
///
/// Counted over 24 contents, with no room on top, since of eight the sums went
/// up or down with the names alone. Before the names of stored rules were made
/// anew (9089b00f32) the same reads took more trips in every line, and up to
/// three requests in a hundred fewer where a replica of one layer fetches ahead.
/// The worst content of five windows over three layers took one trip less then
/// with nothing fetched ahead, which only tests ask for, and none did with
/// it. Since the rule `computed` is stored with a list for each of its formulas,
/// and so under another name, the sums of its store differ by up to two either
/// way, of windows that read no formula too, and no worst one does.
fn together(name: &str, layers: usize) -> [(u64, u64, u64); 4] {
    match (name, layers) {
        ("named", 1) => [(89, 5, 95), (77, 4, 123), (89, 5, 95), (77, 4, 123)],
        ("by-name", 1) => [(140, 7, 147), (125, 6, 174), (139, 7, 146), (125, 6, 174)],
        ("by-page", 1) => [(116, 6, 122), (102, 5, 150), (117, 6, 123), (102, 5, 150)],
        ("any-page", 1) => [(138, 7, 177), (103, 5, 205), (138, 7, 177), (103, 5, 205)],
        ("any-log", 1) => [(122, 7, 181), (102, 5, 208), (120, 7, 180), (101, 5, 208)],
        ("held", 1) => [(162, 8, 181), (127, 6, 209), (163, 8, 182), (127, 6, 209)],
        ("computed", 1) => [(186, 9, 202), (151, 7, 231), (186, 9, 203), (150, 7, 230)],
        ("many", 1) => [(139, 7, 634), (120, 7, 663), (139, 7, 634), (120, 7, 662)],
        ("many-held", 1) => [(174, 9, 240), (154, 8, 267), (174, 9, 240), (154, 8, 267)],
        ("named", _) => [(90, 6, 240), (80, 4, 244), (90, 6, 240), (80, 4, 244)],
        ("by-name", _) => [(142, 8, 391), (131, 7, 394), (141, 8, 390), (131, 7, 394)],
        ("by-page", _) => [(117, 7, 282), (107, 6, 286), (118, 7, 283), (107, 6, 286)],
        ("any-page", _) => [(161, 9, 466), (134, 7, 470), (161, 9, 466), (134, 7, 470)],
        ("any-log", _) => [(141, 8, 470), (131, 7, 473), (139, 8, 469), (130, 7, 473)],
        ("held", _) => [(164, 9, 469), (133, 7, 473), (165, 9, 470), (133, 7, 473)],
        ("computed", _) => [(188, 10, 506), (157, 8, 510), (188, 10, 507), (156, 8, 510)],
        ("many", _) => [(162, 9, 971), (140, 7, 975), (162, 9, 971), (140, 7, 975)],
        ("many-held", _) => [(175, 10, 592), (159, 8, 595), (175, 10, 592), (159, 8, 595)],
        _ => [(0, 0, 0); 4],
    }
}

/// Reads every window of each of the [`CONTENTS`] once, and holds the sums to
/// [`together`]: with its premises in either order, and fetching ahead of what
/// it reads or not.
async fn reads_any_content(layers: usize) -> Result<()> {
    let _counted = simulation::counting().await;
    let mut over = Vec::new();
    let mut sums = [[(0, 0, 0); 4]; WINDOWS.len()];
    for content in CONTENTS.chars() {
        let site = site(layers, ENTRIES, &format!("{content}-")).await?;
        for (at, (name, _)) in WINDOWS.iter().enumerate() {
            for (way, (reversed, ahead)) in WAYS.into_iter().enumerate() {
                let [cold, warm] = cost(&site, layers, at, reversed, ahead)
                    .await
                    .with_context(|| format!("{name} of {layers}, content {content}"))?;
                // Seen with `--nocapture`, as the sums below.
                println!(
                    "{layers} {name} {content} {way} {} {}",
                    cold.trips, cold.requests
                );
                let (trips, most, requests) = &mut sums[at][way];
                *trips += cold.trips;
                *most = cold.trips.max(*most);
                *requests += cold.requests;
                if warm.trips > 0 {
                    over.push(format!("{name}, content {content}: then {warm:?}"));
                }
            }
        }
    }
    for ((name, _), sums) in WINDOWS.iter().zip(sums) {
        // Seen with `--nocapture`.
        println!("({name:?}, {layers}) => {sums:?},");
        for ((way, sum), most) in WAYS.into_iter().zip(sums).zip(together(name, layers)) {
            if sum.0 > most.0 || sum.1 > most.1 || sum.2 > most.2 {
                let (reversed, ahead) = way;
                over.push(format!(
                    "{name}, reversed {reversed}, ahead {ahead}: {sum:?}, at most {most:?}"
                ));
            }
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
