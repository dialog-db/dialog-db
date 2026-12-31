//! A view one program stores, drawn by another that never read its form:
//! the form is kept beside the view's rule (`dialog.meta/shape`) and
//! compiled again, and counts only where it is that very rule and the
//! page's policy takes its markup. Every other view a branch holds is
//! answered whole, and a warning says why it is not drawn.

use std::future::poll_fn;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;

use anyhow::{Context, Result, bail};
use dialog_common::{Held, Holds as _};
use dialog_corpus::{
    Cardinality, Changes, Composite, CompositeKind, Entity, Instruction, Relation, Selector,
    Statement, Update as _, Value,
};
use dialog_credentials::{Credential, SignerCredential};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_html::{HtmlMount, StringHost};
use dialog_notation::apply::{ApplyError, Writer};
use dialog_notation::live::{Live, Reader};
use dialog_notation::view::Namespace;
use dialog_notation::view::followed::{Followed, Shown};
use dialog_notation::view::mount::{Mount, MountError};
use dialog_notation::view::policy::{Policies, Policy};
use dialog_notation::view::shape::Subscription;
use dialog_notation::{
    Analyzer, Attribute, Checked, Error, Meta, Step, Syntax, answer, apply, check, check_on, read,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_query::definition::NamedDefinition;
use dialog_query::rule::statement::{derives_attr, on_entity, source_attr};
use dialog_query::rule::{DeduceDescriptor, InduceDescriptor};
use dialog_query::stream::TryStreamExt as _;
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_remote_fs::{FsAddress, simulation};
use dialog_repository::helpers::{Counting, Order, arrive, fail_recursion, levels};
use dialog_repository::{
    Branch, CommitError, ConnectedReplica, Download, Repository, RepositoryExt as _, RuleError,
    SiteAddress, contact,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use dialog_varsig::Did as Principal;
use serde_json::json;
use session::Notebook;

#[path = "support/session.rs"]
mod session;

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What both programs claim.
const CLAIMS: &str = r#"
(concept :list/name :the app.list/name :as text)
(concept :item/list :the app.item/list :as entity)
(concept :item/title :the app.item/title :as text)
(concept :item/done :the app.item/done :as boolean)
(concept :item/check :the app.item/check :as {:item entity})
(concept :item/view :the app.item/view :as {:html any})
(concept :list/view :the app.list/view :as {:html any})
"#;

/// An item's row, which sends a command, and the list that shows each.
const VIEWS: &str = r#"
(view/html (?i :item/view [:li ?t [:button {:onclick (:item/check! {:item ?i})} "Done"]])
  (?i :item/title ?t))
(view/html (?l :list/view [:section [:h1 ?n] [:ul ... (distinct ?row)]])
  (?l :list/name ?n) (?i :item/list ?l) (?i :item/view {:html ?row}))
"#;

const FACTS: &str = r#"
(assert (l:1 :list/name "Groceries"))
(assert (i:1 :item/list l:1 :item/title "Milk"))
(assert (i:2 :item/list l:1 :item/title "Eggs"))
"#;

const SHOWN: &str = "(select (l:1 :list/view {:html ?html}))";

/// A program over a branch, which knows what its own documents say.
struct Program<'a, E> {
    branch: &'a Branch,
    analyzer: Analyzer,
    env: &'a E,
}

impl<'a, E: Writer> Program<'a, E> {
    async fn open(branch: &'a Branch, env: &'a E) -> Result<Self> {
        let mut program = Program {
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            env,
        };
        program.write(CLAIMS).await?;
        Ok(program)
    }

    async fn check(&self, text: &str) -> Result<Checked> {
        let checked = check(&self.analyzer, self.branch, text, self.env).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        Ok(checked)
    }

    /// The subscription `text`, a select of a view, is.
    async fn subscribed(&self, text: &str) -> Result<Subscription> {
        match self.check(text).await?.steps() {
            [Step::Subscribed(subscription)] => Ok((**subscription).clone()),
            _ => bail!("{text}: no view"),
        }
    }

    async fn write(&mut self, text: &str) -> Result<Checked> {
        let checked = self.check(text).await?;
        apply(&mut self.analyzer, self.branch, &checked, self.env).await?;
        Ok(checked)
    }

    /// The values `text`, a select, answers.
    async fn whole(&self, text: &str) -> Result<Vec<Value>> {
        let checked = self.check(text).await?;
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?);
        }
        values(&rows)
    }

    async fn rows(&self, text: &str) -> Result<Vec<Syntax>> {
        let checked = self.check(text).await?;
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?);
        }
        Ok(rows)
    }

    /// What `text`, a select, answers, with whether it is drawn and what is
    /// said of it.
    async fn ask(&self, text: &str) -> Result<(Vec<String>, bool, Vec<String>)> {
        let checked = self.check(text).await?;
        let drawn = matches!(checked.steps(), [Step::Subscribed(_)]);
        let said = checked
            .diagnostics()
            .iter()
            .map(|said| said.message.clone());
        let said = said.collect();
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok((rows, drawn, said))
    }
}

/// The entity of the rule `checked` stores the view of `relation` as.
fn stored(checked: &Checked, relation: &str) -> Result<Entity> {
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Shaped(shaped) if shaped.name == relation => Some(shaped.rule()?.this()),
            _ => None,
        })
        .context("the rule of the view")
}

/// The form the view `checked` stores is written as beside its rule.
fn form(checked: &Checked) -> Result<Value> {
    let mut forms = checked.steps().iter().filter_map(|step| match step {
        Step::Shaped(shaped) => shaped.source.clone(),
        _ => None,
    });
    forms.next().context("the form of the view")
}

/// The form the view of `relation` that `checked` stores is written as.
fn form_of(checked: &Checked, relation: &str) -> Result<Value> {
    let mut forms = checked.steps().iter().filter_map(|step| match step {
        Step::Shaped(shaped) if shaped.name == relation => shaped.source.clone(),
        _ => None,
    });
    forms.next().context("the form of the view")
}

/// The fact that `rule` is written as `is`, which no document may write: a
/// peer's arrives written.
fn beside(rule: &Entity, is: &Value) -> Result<Meta> {
    Ok(Meta {
        the: "dialog.meta/shape".parse()?,
        of: rule.clone(),
        is: is.clone(),
    })
}

/// The replica of `subject` that the peer at `address` serves, which is neither
/// of the two that sync through it.
async fn connect(
    address: &SiteAddress,
    subject: Principal,
    session: &Peer<VolatileSpace, Session>,
) -> Result<ConnectedReplica> {
    let did: Principal = "did:web:origin.test".parse()?;
    (contact(&did).add_address(address.clone()).name("origin"))
        .perform(session)
        .await?;
    let replica = contact(&did).connect().repository(subject).open();
    Ok(replica.perform(session).await?)
}

type Env = Peer<VolatileSpace, Session>;

/// A branch that a second replica can follow through a folder.
struct Origin {
    /// Held by both replicas for as long as either is: no other test counts
    /// the requests of this one as its own.
    uncounted: Held,
    writer: Env,
    repository: Repository<SignerCredential>,
    address: SiteAddress,
    branch: Branch,
}

impl Origin {
    async fn new() -> Result<Origin> {
        let uncounted: Held = Arc::new(simulation::uncounted().await);
        let (writer, profile) = test_session_with_peer().await;
        writer.hold("uncounted".into(), uncounted.clone());
        let repository = (profile.space(unique_name("synced-views")).create())
            .perform(&writer)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("synced-views"));
        let site = FileSystem::open(&location).await?;
        (repository.did().credential().key("self"))
            .save(Credential::Signer(repository.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect(&address, repository.did(), &writer).await?;
        let branch = repository.branch("main").open().perform(&writer).await?;
        let served = remote.branch("main").open().perform(&writer).await?;
        branch.set_upstream(served).perform(&writer).await?;
        Ok(Origin {
            uncounted,
            writer,
            repository,
            address,
            branch,
        })
    }

    /// A replica at the head of the branch, holding none of its blocks.
    async fn replica(&self) -> Result<(Env, Branch)> {
        let writer = &self.writer;
        (self.branch.push().perform(writer).await?).context("push")?;
        let (reader, peer) = test_session_with_peer().await;
        reader.hold("uncounted".into(), self.uncounted.clone());
        let access = self.repository.access();
        let granted = access.claim(&self.repository).delegate(peer.did());
        peer.access()
            .save(granted.perform(writer).await?)
            .perform(&reader)
            .await?;
        let replica = (peer.space(unique_name("replica")).open())
            .perform(&reader)
            .await?;
        let origin = connect(&self.address, self.repository.did(), &reader).await?;
        let branch = replica.branch("main").open().perform(&reader).await?;
        let tracked = origin.branch("main").open().perform(&reader).await?;
        branch.set_upstream(tracked).perform(&reader).await?;
        (branch.pull(Download::MinimalRanges).perform(&reader))
            .await?
            .context("the replica adopts the head")?;
        Ok((reader, branch))
    }
}

/// A view `author` stores on `branch`, drawn by a program that opens it
/// later, which one changed item changes by one edit.
async fn draws_a_stored_view<E: Writer>(branch: &Branch, env: &E) -> Result<()> {
    let mut author = Program::open(branch, env).await?;
    author.write(VIEWS).await?;
    author.write(FACTS).await?;

    let reader = Program::open(branch, env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn, "{said:?}");
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(rows, author.ask(SHOWN).await?.0);
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].contains("Milk") && rows[0].contains("Eggs"),
        "{rows:?}"
    );

    let mut leveled = Live::from(branch).watch(&reader.subscribed(SHOWN).await?)?;
    let mut mount = Mount::new(leveled.chains().to_vec())?;
    mount.apply(leveled.poll(env).await?)?;
    author
        .write(r#"(assert (i:1 :item/title "Oat milk"))"#)
        .await?;
    let edits = mount.apply(leveled.poll(env).await?)?;
    assert_eq!(edits.len(), 1, "{edits:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_draws_a_view_another_program_stored() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    draws_a_stored_view(&branch, &env).await
}

/// A row whose record leaves a member out is a row all the same, without
/// what shows the member, in the program that wrote the view and in one that
/// reads it from the branch.
#[dialog_common::test]
async fn it_draws_rows_of_a_member_that_may_be_missing() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author
        .write("(concept :list/cards :the app.list/cards :as {:n (option text) :t text})")
        .await?;
    author.write(FACTS).await?;
    author
        .write(
            r#"
(assert (l:1 :list/cards* {:t "Milk" :n "two"}))
(assert (l:1 :list/cards* {:t "Eggs"}))
(view/html (?l :list/view [:ul ... (distinct [:li ?t (option [:b ?n])])])
  (?l :list/name _) (?l :list/cards* {:n (option ?n) :t ?t}))
"#,
        )
        .await?;
    let reader = Program::open(&branch, &env).await?;
    for program in [&author, &reader] {
        let (rows, drawn, said) = program.ask(SHOWN).await?;
        assert!(drawn, "{said:?}");
        let [row] = rows.as_slice() else {
            bail!("{rows:?}");
        };
        assert!(
            row.contains(r#"[:ul [:li "Eggs"] [:li "Milk" [:b "two"]]]"#),
            "{row}"
        );
    }
    Ok(())
}

/// Two items of one name and no note are one row, in the program that wrote the
/// view and in one that synced it.
#[dialog_common::test]
async fn it_draws_two_rows_that_lack_the_same_once_in_every_program() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, (row, one)) in [
        ("[:li ?t (option [:b ?o])]", r#"[:li "Eggs"]"#),
        ("[:li ?t (option ?o)]", r#"[:li "Eggs"]"#),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo.branch(format!("lack{at}")).open().perform(&env);
        let branch = branch.await?;
        let mut author = Program::open(&branch, &env).await?;
        author
            .write(&format!(
                r#"
(concept :item/note :the app.item/note :as text)
(assert (l:9 :list/name "Shop"))
(assert (e:1 :item/list l:9 :item/title "Eggs"))
(assert (e:2 :item/list l:9 :item/title "Eggs"))
(view/html (?l :list/view [:ul ... (distinct {row})])
  (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t) (?i :item/note (option ?o)))
"#
            ))
            .await?;
        let reader = Program::open(&branch, &env).await?;
        for program in [&author, &reader] {
            let (rows, drawn, said) = program.ask("(select (l:9 :list/view ?v))").await?;
            assert!(drawn, "{said:?}");
            let [shown] = rows.as_slice() else {
                bail!("{rows:?}");
            };
            assert!(shown.contains(&format!("[:ul {one}]")), "{row}: {shown}");
        }
    }
    Ok(())
}

/// So does one whose rows show several members that may be missing, in elements
/// and in lists inside them, beside a member read again or not.
#[dialog_common::test]
async fn it_draws_rows_that_may_lack_several_members() -> Result<()> {
    let mut wrong = Vec::new();
    for row in [
        "[:li ?t (option [:b ?m]) (option [:u ?n])]",
        "[:li ?t (option [:b {:class ?m} ?n])]",
        "[:li ?t (option [:p ?m ?n])]",
        "[:li ?t (option ?m) (option [:q {:class (option ?m)} ?n])]",
        "[:li ?t (option [:b ?m]) (option [:p ?m ?n])]",
        "[:li ?t (option [:p ?m (option [:q ?n])])]",
        "[:li ?t [:i ?s] (option [:b ?m])]",
        "[:li {:class (option [?m ?n]) :title (option ?m)} ?t]",
    ] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(CLAIMS).await?;
        let claim = "(concept :list/cards :the app.list/cards
            :as {:m (option text) :n (option text) :t text})";
        author.write(claim).await?;
        let said = match row.contains("?s") {
            true => r#"({:source ?m :fallback "-"} coalesce ?s)"#,
            false => "",
        };
        author
            .write(&format!(
                "(view/html (?l :list/view [:ul ... (distinct {row})])
                   (?l :list/name _)
                   (?l :list/cards* {{:m (option ?m) :n (option ?n) :t ?t}}) {said})"
            ))
            .await
            .map_err(|error| error.context(row))?;
        author.write(FACTS).await?;
        author
            .write(
                r#"(assert (l:1 :list/cards* {:t "Milk" :n "two"}))
                   (assert (l:1 :list/cards* {:t "Milk" :m "fat" :n "two"}))
                   (assert (l:1 :list/cards* {:t "Milk" :m "oat"}))
                   (assert (l:1 :list/cards* {:t "Eggs"}))"#,
            )
            .await?;
        let own = author.ask(SHOWN).await?.0;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(CLAIMS).await?;
        let (rows, drawn, said) = reader.ask(SHOWN).await?;
        if !drawn || rows.len() != 1 || rows != own || !said.is_empty() {
            wrong.push(format!("{row}: {drawn} {said:?}\n  {own:?}\n  {rows:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// On the filesystem provider; see the volatile one for the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_draws_a_view_another_program_stored_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = filesystem::branch(root.path()).await?;
    draws_a_stored_view(&branch, &env).await
}

/// A second replica, which holds nothing but the head it pulled, draws the
/// view, and what the author changes and pushes reaches the page as one
/// edit.
#[dialog_common::test]
async fn it_draws_a_view_that_came_by_a_sync() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(VIEWS).await?;
    author.write(FACTS).await?;

    let (env, branch) = origin.replica().await?;
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    assert_eq!(rows, author.ask(SHOWN).await?.0);

    let mut leveled = Live::from(&branch).watch(&reader.subscribed(SHOWN).await?)?;
    let mut mount = Mount::new(leveled.chains().to_vec())?;
    mount.apply(leveled.poll(&env).await?)?;
    author
        .write(r#"(assert (i:1 :item/title "Oat milk"))"#)
        .await?;
    sync(&origin, &branch, &env).await?;
    let edits = mount.apply(leveled.poll(&env).await?)?;
    assert_eq!(edits.len(), 1, "{edits:?}");
    Ok(())
}

/// A list of records that may lack a member is drawn on a replica as its
/// author draws it. One that lacks the member shows no other's, though the two
/// are alike in all they have, and a count beside the list takes in each.
#[dialog_common::test]
async fn it_draws_a_list_of_records_that_lack_a_member_after_a_sync() -> Result<()> {
    const CARDS: &str = r#"
(concept :list/cards :the app.list/cards :as {:text text :note (option text)})
"#;
    let views = [
        (
            "[:ul ... (distinct [:li ?t (option [:b ?n])])]",
            r#"[:ul [:li "Eggs"] [:li "Milk"] [:li "Milk" [:b "fat"]]]"#,
        ),
        (
            "[:ul [:p (count ?t)] ... (distinct [:li ?t (option [:b ?n])])]",
            r#"[:ul [:p 2] [:li "Eggs"] [:li "Milk"] [:li "Milk" [:b "fat"]]]"#,
        ),
        (
            "[:ul [:p (count ?t)] ... (distinct [:li ?t (option ?n)])]",
            r#"[:ul [:p 2] [:li "Eggs"] [:li "Milk"] [:li "Milk" "fat"]]"#,
        ),
    ];
    for (view, shows) in views {
        let origin = Origin::new().await?;
        let mut author = Program::open(&origin.branch, &origin.writer).await?;
        let premises = "(?l :list/name _) (?l :list/cards* {:text ?t :note (option ?n)})";
        let view = format!("(view/html (?l :list/view {view}) {premises})");
        let cards = r#"(assert (l:1 :list/cards* {:text "Milk" :note "fat"}))
                       (assert (l:1 :list/cards* {:text "Milk"}))
                       (assert (l:1 :list/cards* {:text "Eggs"}))"#;
        for text in [CARDS, &view, FACTS, cards] {
            author.write(text).await?;
        }

        let (env, branch) = origin.replica().await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(CARDS).await?;
        let (rows, drawn, said) = reader.ask(SHOWN).await?;
        assert!(drawn && said.is_empty(), "{view}: {said:?}");
        assert_eq!(
            rows,
            [format!("(l:1 :list/view {{:html {shows}}})")],
            "{view}"
        );
        assert_eq!(rows, author.ask(SHOWN).await?.0, "{view}");
    }
    Ok(())
}

/// Another program draws a view whose premises name the members of a record
/// in another order than that of their names, wherever the value shows them:
/// the form stored beside the rule sorts them, and reads as the same rule.
#[dialog_common::test]
async fn it_draws_a_view_that_reads_members_in_any_order() -> Result<()> {
    const CLAIMS: &str = r#"
(concept :list/cards :the app.list/cards :as {:text text :note text :by text})
(concept :list/notes :the app.list/notes :as {:text text :note (option text) :by (option text)})
(concept :list/row :the app.list.row :as {text entity})
(concept :row/card :the app.row/card :as {:text text :note text :by text})
"#;
    let views = [
        "[:ul ... (distinct [:li ?t ?n])]",
        "[:ul ... (distinct [:li ?n ?t])]",
        "[:ul ... (distinct [:li ?t ?b ?n])]",
        "[:ul ... (distinct [:li {:title ?t :class ?n} ?b])]",
        "[:ul ... {?n [:li ?t]}]",
        "[:ul ... {?t [:li ?n]}]",
        "[:ul ... {?t [:li ?n ?b]}]",
        "[:ul ... (distinct [:li ?t [:ul ... (distinct [:b ?n])]])]",
        "[:ul ... (distinct [:li ?t [:ul ... (distinct [:b ?n ?b])]])]",
        "[:main [:p (count ?t)] ... (distinct [:li ?n])]",
        "[:main ... (distinct [:li ?t ?n]) ... (distinct [:b ?b])]",
    ];
    let premises = [
        "(?l :list/name _) (?l :list/cards* {:text ?t :note ?n :by ?b})",
        "(?l :list/name _) (?l :list/notes* {:text ?t :note (option ?n) :by (option ?b)})",
        "(?l :list/name _) (?l :list/row {?at ?i}) (?i :row/card {:text ?t :note ?n :by ?b})",
    ];
    // A member that may be missing is marked where it is shown, and tells no
    // row alone.
    let marked = [
        "[:ul ... (distinct [:li ?t (option ?n)])]",
        "[:ul ... (distinct [:li (option ?n) ?t])]",
        "[:ul ... (distinct [:li ?t (option ?b) (option ?n)])]",
        "[:ul ... (distinct [:li {:title ?t :class (option ?n)} (option ?b)])]",
        "[:ul ... {?t [:li (option ?n)]}]",
        "[:ul ... {?t [:li (option ?n) (option ?b)]}]",
        "[:ul ... (distinct [:li ?t [:ul (option [:b ?n])]])]",
        "[:ul ... (distinct [:li ?t [:ul (option [:b ?n (option ?b)])]])]",
        "[:main [:p (count ?t)] ... (distinct [:li ?t (option ?n)])]",
    ];
    let mut differ = Vec::new();
    let texts = premises.iter().flat_map(|premises| {
        let text = |view| format!("(view/html (?l :list/view {view}) {premises})");
        match premises.contains("(option") {
            true => marked.map(text).to_vec(),
            false => views.map(text).to_vec(),
        }
    });
    for text in texts {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        for text in [CLAIMS, &text, FACTS] {
            author.write(text).await?;
        }
        let facts = r#"
            (assert (l:1 :list/cards* {:text "Milk" :note "fat" :by "Bob"}))
            (assert (l:1 :list/cards* {:text "Eggs" :note "six" :by "Ann"}))
            (assert (l:1 :list/notes* {:text "Milk" :note "fat"}))
            (assert (l:1 :list/notes* {:text "Eggs" :by "Ann"}))
            (assert (l:1 :list/row {"b" r:1})) (assert (l:1 :list/row {"a" r:2}))
            (assert (r:1 :row/card {:text "Tea" :note "hot" :by "Ann"}))
            (assert (r:2 :row/card {:text "Ale" :note "cold" :by "Bob"}))"#;
        author.write(facts).await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(CLAIMS).await?;
        let (rows, drawn, said) = reader.ask(SHOWN).await?;
        let same = reader.whole(SHOWN).await? == author.whole(SHOWN).await?;
        if !(drawn && said.is_empty() && same && rows.len() == 1) {
            differ.push(format!("{text}\n  {drawn} {rows:?} {said:?}"));
        }
    }
    assert!(differ.is_empty(), "{}", differ.join("\n"));
    Ok(())
}

/// The rules of [`it_answers_a_live_query_by_a_rule_that_syncs_later`], one of
/// each kind of value,
/// and the name of the relation it concludes.
const LATER: [(&str, &str); 7] = [
    ("plain", "(rule (deduce (?l :list/plain ?n)) (?l :list/name ?n))"),
    (
        "many",
        "(rule (deduce (?l :list/many {:name ?n :many (count ?i)}))
           (?l :list/name ?n) (?i :item/list ?l))",
    ),
    (
        "titles",
        "(rule (deduce (?l :list/titles {:name ?n :titles (distinct ?t)}))
           (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))",
    ),
    (
        "rows",
        "(rule (deduce (?l :list/rows {:name ?n :items [... (distinct {:title ?t})]}))
           (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))",
    ),
    (
        "deep",
        "(rule (deduce (?l :list/deep {:name ?n :items [... (distinct {:title ?t :tags [... (distinct ?g)]})]}))
           (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t) (?i :item/tag* ?g))",
    ),
    (
        "read",
        "(rule (deduce (?l :list/read ?m)) (?l :list/many {:many ?m}) (?m > 1))",
    ),
    (
        "page",
        "(view/html (?l :list/page [:section [:h1 ?n] [:ul ... (distinct [:li ?t])]])
           (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))",
    ),
];

/// A query kept live on one replica before any rule answers it: a rule that
/// another stores and syncs answers it at the next poll, each fact that syncs
/// later changes its answers, and the rule retracted there empties it. The
/// replica that only pulls never evaluates another's text.
#[dialog_common::test]
async fn it_answers_a_live_query_by_a_rule_that_syncs_later() -> Result<()> {
    let claims: String = LATER
        .iter()
        .map(|(name, _)| format!("(concept :list/{name} :the app.list/{name} :as any)\n"))
        .chain(["(concept :item/tag :the app.item/tag :as text)".to_string()])
        .collect();
    let select = |name: &str| format!("(select (?l :list/{name} ?v))");
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(&claims).await?;
    author.write(FACTS).await?;
    for tag in [r#"(i:1 :item/tag* "cold")"#, r#"(i:2 :item/tag* "white")"#] {
        author.write(&format!("(assert {tag})")).await?;
    }

    let (env, branch) = origin.replica().await?;
    let mut reader = Program::open(&branch, &env).await?;
    reader.write(&claims).await?;
    let mut kept = Vec::new();
    for (name, _) in LATER {
        let checked = reader.check(&select(name)).await?;
        let [Step::Query(query)] = checked.steps() else {
            bail!("{name}: no select of what is stored");
        };
        let mut live = Live::from(&branch).standing(&**query)?;
        let shown = live.poll(&env).await?.unwrap_or_default();
        assert!(shown.is_empty(), "{name}: {shown:?}");
        kept.push((name, live, shown));
    }

    let mut rules = Vec::new();
    let mut texts: Vec<String> = LATER.iter().map(|(_, rule)| rule.to_string()).collect();
    texts.push(r#"(assert (i:1 :item/title "Oat milk"))"#.into());
    texts.push(r#"(assert (i:3 :item/list l:1 :item/title "Salt" :item/tag* "dry"))"#.into());
    texts.push("(retract (i:2 :item/list l:1))".into());
    for text in &texts {
        let checked = author.write(text).await?;
        rules.extend(checked.steps().iter().filter_map(|step| match step {
            Step::Shaped(shaped) => Some(shaped.rule()?.this()),
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        }));
        sync(&origin, &branch, &env).await?;
        for (name, live, shown) in &mut kept {
            if let Some(rows) = live.poll(&env).await? {
                *shown = rows;
            }
            let theirs = author.whole(&select(name)).await?;
            assert_eq!(values(shown)?, theirs, "{name} after {text}");
        }
    }
    assert!(kept.iter().all(|(_, _, shown)| !shown.is_empty()));

    assert_eq!(rules.len(), LATER.len(), "{rules:?}");
    for rule in rules {
        author.write(&format!("(uninstall {rule})")).await?;
    }
    sync(&origin, &branch, &env).await?;
    for (name, live, shown) in &mut kept {
        if let Some(rows) = live.poll(&env).await? {
            *shown = rows;
        }
        assert!(shown.is_empty(), "{name} retracted: {shown:?}");
    }
    Ok(())
}

/// What the author of `origin` wrote, pushed and pulled into `branch`.
async fn sync(origin: &Origin, branch: &Branch, env: &Env) -> Result<()> {
    let pushed = origin.branch.push().perform(&origin.writer).await?;
    pushed.context("the author pushes")?;
    let pulled = branch.pull(Download::MinimalRanges).perform(env).await?;
    pulled.context("the reader pulls")?;
    Ok(())
}

/// The values `rows` are, in one order: a record's fields are in none.
fn values(rows: &[Syntax]) -> Result<Vec<Value>> {
    let mut values = rows
        .iter()
        .map(Syntax::value)
        .collect::<Result<Vec<_>, _>>()?;
    values.sort_by_key(|value| value.reference().as_bytes().to_vec());
    Ok(values)
}

/// A row that is a form, or holds one, is one value whichever program is
/// asked: the one that wrote the rule, which keeps its rows, or one that
/// reads the rule from the branch.
#[dialog_common::test]
async fn it_answers_a_row_that_is_a_form_alike_in_every_program() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let claim = "(concept :list/shape :the app.list/shape :as any)";
    for (at, value) in [
        "{:r [... (distinct `(shop/f ?t))]}",
        "{:r [... {?t `(shop/f ?t)}]}",
        "{:r [... (distinct [`(shop/f ?t) ?t])]}",
        "{:r [... (distinct {:onions `(shop/f ?t)})]}",
        "{:r [... (distinct `(shop/f [?t {:a 1}]))]}",
        "{:r [... (distinct ['(shop/f 1) ?t])]}",
        "{:r `(shop/f ?n) :all [... (distinct ?t)]}",
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo
            .branch(format!("form{at}"))
            .open()
            .perform(&env)
            .await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(claim).await?;
        author.write(FACTS).await?;
        author
            .write(&format!(
                "(rule (deduce (?l :list/shape {value})) (?l :list/name ?n) (?i :item/list ?l)
                   (?i :item/title ?t))"
            ))
            .await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(claim).await?;
        let asked = "(select (l:1 :list/shape ?shape))";
        let own = author.whole(asked).await?;
        assert_eq!(own.len(), 1, "{value}: {own:?}");
        assert_eq!(own, reader.whole(asked).await?, "{value}");
    }
    Ok(())
}

/// What a rule keeps as a shape is held to the type it is read by, that of
/// the concept it is read through or one written on the read: by the
/// program that wrote the rule, which has the shape, as by one that reads
/// the rule from the branch, in a select and where another rule or view
/// reads it.
#[dialog_common::test]
async fn it_holds_a_shape_to_the_type_it_is_read_by_in_every_program() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let mut wrong = Vec::new();
    let mut at = 0;
    for (noted, kind, holds) in [false, true].into_iter().flat_map(|noted| {
        [
            ("any", Some(true)),
            ("{:r any}", Some(true)),
            ("{:r any :more (option text)}", Some(true)),
            ("{:name text}", Some(true)),
            ("{:name text :of entity :at natural :r any}", Some(true)),
            ("{:name any :r (option any)}", Some(true)),
            ("{:title text}", Some(false)),
            ("{:r text}", Some(false)),
            ("{:r any :title text}", Some(false)),
            ("{:name natural}", Some(false)),
            ("{:name (option keyword)}", Some(false)),
            ("{:at text}", Some(false)),
            // Whether a natural is read as one is the engine's to say.
            ("{:many natural :note (option text)}", Some(true)),
            ("{:many text}", Some(false)),
            ("{:note text}", Some(noted)),
            ("{:note (option natural)}", Some(!noted)),
            ("{:many integer}", None),
            ("{:at integer}", None),
            ("{:at float}", None),
        ]
        .map(|(kind, holds)| (noted, kind, holds))
    }) {
        let concepts = format!(
            "(concept :list/note :the app.list/note :as text)
             (concept :list/shape :the app.list/shape
               :as {{:name text :of entity :at natural :r any :many natural :note (option text)}})
             (concept :list/free :the app.list/shape :as any)
             (concept :list/again :the app.list/again :as any)
             (concept :list/read :the app.list/shape :as {kind})"
        );
        let typed = format!("(?l :list/free ({kind} ?v))");
        for read in ["(?l :list/read ?v)", "(?l :list/read* ?v)", &typed] {
            for (rule, asked) in [
                (None, format!("(select {read})")),
                (None, format!("(select {})", read.replace("?l", "l:1"))),
                (
                    Some(format!(
                        "(rule (deduce (?l :list/again {{:got ?v}})) {read})"
                    )),
                    "(select (?l :list/again ?v))".to_string(),
                ),
                (
                    Some(format!(
                        "(view/html (?l :list/view [:p ?n]) (?l :list/name ?n) {read})"
                    )),
                    "(select (?l :list/view ?v))".to_string(),
                ),
            ] {
                // A rule of one value takes none of a read of many.
                if rule.is_some() && read.contains("read*") {
                    continue;
                }
                let mut answers = Vec::new();
                for own in [true, false] {
                    at += 1;
                    let branch = (repo.branch(format!("read{at}")).open())
                        .perform(&env)
                        .await?;
                    let mut author = Program::open(&branch, &env).await?;
                    author.write(&concepts).await?;
                    author.write(FACTS).await?;
                    if noted {
                        author.write("(assert (l:1 :list/note \"n\"))").await?;
                    }
                    author
                        .write(
                            "(rule (deduce (?l :list/shape
                                 {:name ?n :of ?l :at 1 :r [... (distinct ?t)]
                                  :many (count ?t) :note (option ?note)}))
                               (?l :list/name ?n) (?l :list/note (option ?note)) (?i :item/list ?l) (?i :item/title ?t))",
                        )
                        .await?;
                    let mut other = Program::open(&branch, &env).await?;
                    other.write(&concepts).await?;
                    let asks = match own {
                        true => &mut author,
                        false => &mut other,
                    };
                    let answered = async {
                        if let Some(rule) = &rule {
                            asks.write(rule).await?;
                        }
                        asks.whole(&asked).await
                    };
                    answers.push(answered.await.map_err(|error| format!("{error:#}")));
                }
                let found = answers[0].as_ref().map(Vec::len);
                let expected = holds.is_none_or(|holds| found == Ok(usize::from(holds)));
                if answers[0] != answers[1] || !expected {
                    wrong.push(format!(
                        "noted {noted}, {kind}: {rule:?} {asked}: its own {:?}, another {:?}",
                        answers[0], answers[1]
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// A program that defines a view reading one it found on the branch puts
/// that one in its place, as the program that wrote both does.
#[dialog_common::test]
async fn it_reads_a_stored_view_into_one_of_its_own() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let (item, list) = VIEWS.split_once("(view/html (?l").context("two views")?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(item).await?;
    author.write(FACTS).await?;

    let mut other = Program::open(&branch, &env).await?;
    other.write(&format!("(view/html (?l{list}")).await?;
    let (rows, drawn, said) = other.ask(SHOWN).await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    author.write(&format!("(view/html (?l{list}")).await?;
    assert_eq!(rows, author.ask(SHOWN).await?.0);
    Ok(())
}

/// A form that is not the rule it is written beside is a peer's word for
/// what the view is, and is not taken: beside the author's it changes
/// nothing, and alone the view is answered as the rule says, and said to be
/// drawn by none. Every other view is drawn.
#[dialog_common::test]
async fn it_reads_whole_a_view_whose_form_is_another_rule() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    let item = author
        .write("(view/html (?i :item/view [:li ?t]) (?i :item/title ?t))")
        .await?;
    author.write(FACTS).await?;
    let list = author
        .write("(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))")
        .await?;
    let rule = stored(&item, "app.item/view")?;
    let own = form(&item)?;

    let whole = [
        r#"(i:1 :item/view {:html [:li "Milk"]})"#,
        r#"(i:2 :item/view {:html [:li "Eggs"]})"#,
    ];
    let select = "(select (?i :item/view ?v))";
    let garbage = Syntax::try_from(&read("[1 2]")?[0])?.value()?;
    for written in [form(&list)?, garbage] {
        for alone in [false, true] {
            let mut changes = Changes::new();
            beside(&rule, &written)?.assert(&mut changes);
            match alone {
                true => beside(&rule, &own)?.retract(&mut changes),
                false => beside(&rule, &own)?.assert(&mut changes),
            }
            arrive(&branch, &env, changes).await?;
            let reader = Program::open(&branch, &env).await?;
            let (rows, drawn, said) = reader.ask(select).await?;
            assert_eq!(rows, whole);
            assert_eq!(drawn, !alone);
            assert_eq!(said.len(), usize::from(alone), "{said:?}");
            assert!(
                said.iter().all(|why| why.contains("read whole, not drawn")),
                "{said:?}"
            );
            assert!(reader.ask("(select (l:1 :list/view {:html ?h}))").await?.1);
        }
        let mut changes = Changes::new();
        beside(&rule, &written)?.retract(&mut changes);
        arrive(&branch, &env, changes).await?;
    }
    Ok(())
}

/// Accepts every element and attribute, as no page's policy does.
#[derive(Clone, Copy, Debug)]
struct Careless;

impl Policy for Careless {
    fn element(&self, _: &str, _: Namespace, _: &Syntax) -> Result<(), Error> {
        Ok(())
    }

    fn attribute(&self, _: &str, _: Namespace, _: &str, _: &Attribute) -> Result<(), Error> {
        Ok(())
    }

    fn namespace(&self, _: &str, _: Namespace, _: &Syntax) -> Result<(), Error> {
        Ok(())
    }
}

/// Accepts every element but a page's title.
#[derive(Clone, Copy, Debug)]
struct NoTitles;

impl Policy for NoTitles {
    fn element(&self, name: &str, _: Namespace, _: &Syntax) -> Result<(), Error> {
        match name {
            "h1" => Err(Error::Refused("no `h1` here".into())),
            _ => Ok(()),
        }
    }

    fn attribute(&self, _: &str, _: Namespace, _: &str, _: &Attribute) -> Result<(), Error> {
        Ok(())
    }
}

/// A peer whose program lets a view script the page stores one: the page of
/// another holds it to its own policy, and does not draw it.
#[dialog_common::test]
async fn it_holds_a_stored_view_to_the_policy_of_the_page() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program {
        analyzer: Analyzer::new()?.with_policies(Policies::new().with("ui", Careless)),
        ..Program::open(&branch, &env).await?
    };
    author.write(CLAIMS).await?;
    author.write(FACTS).await?;
    author
        .write("(view/html (?l :list/view [:script ?n]) (?l :list/name ?n))")
        .await?;
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(!drawn);
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        matches!(said.as_slice(), [why] if why.contains("script")),
        "{said:?}"
    );
    Ok(())
}

/// A peer's view that draws something this page does not, a script or an
/// animation in a drawing, or a paint from elsewhere, is not drawn and says
/// why, and the view beside it, with a drawing of its own, is.
#[dialog_common::test]
async fn it_sets_aside_a_peers_drawing_the_page_does_not_draw() -> Result<()> {
    for (drawing, part) in [
        ("[:svg [:script ?n]]", "script"),
        ("[:svg [:foreignObject [:p ?n]]]", "foreignObject"),
        ("[:svg [:animate {:attributeName \"d\"}]]", "animate"),
        ("[:svg [:use {:href ?n}]]", "use"),
        ("[:svg [:path {:data-on-click \"go()\"}]]", "data-on-click"),
        ("[:svg [:path {:fill \"url(//example.org/x)\"}]]", "fill"),
        ("[:svg [:path {:clip-path \"url(#a) red\"}]]", "clip-path"),
        ("[:svg [:mask [:path {:mask \"url(#a)\"}]]]", "`:mask`"),
    ] {
        let (env, peer) = test_session_with_peer().await;
        let branch = test_repo(&env, &peer).await;
        let branch = branch.branch("main").open().perform(&env).await?;
        let mut author = Program {
            analyzer: Analyzer::new()?.with_policies(Policies::new().with("ui", Careless)),
            ..Program::open(&branch, &env).await?
        };
        author.write(CLAIMS).await?;
        author.write(FACTS).await?;
        author
            .write(&format!(
                "(view/html (?l :list/view {drawing}) (?l :list/name ?n))
                 (view/html (?i :item/view [:li [:svg [:path {{:d \"M0 0\"}}]] ?t]) (?i :item/title ?t))"
            ))
            .await?;
        let reader = Program::open(&branch, &env).await?;
        let (rows, drawn, said) = reader.ask(SHOWN).await?;
        assert!(!drawn, "{drawing}");
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(
            matches!(said.as_slice(), [why] if why.contains(part)),
            "{drawing}: {said:?}"
        );
        let (rows, drawn, said) = reader.ask("(select (?i :item/view ?v))").await?;
        assert!(drawn && said.is_empty(), "{said:?}");
        assert_eq!(rows.len(), 2, "{rows:?}");
    }
    Ok(())
}

/// A shape a page draws by itself is held again to where another view shows
/// it: a peer's row with a mask, inside a mask, leaves that view not drawn and
/// says why, and the row is drawn where it stands alone.
#[dialog_common::test]
async fn it_holds_a_peers_row_to_the_drawing_that_shows_it() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program {
        analyzer: Analyzer::new()?.with_policies(Policies::new().with("ui", Careless)),
        ..Program::open(&branch, &env).await?
    };
    author.write(CLAIMS).await?;
    author.write(FACTS).await?;
    author
        .write(
            r##"(view/html (?i :item/view [:rect {:xmlns "http://www.w3.org/2000/svg" :mask "url(#a)"} [:title ?t]])
                 (?i :item/title ?t))
               (view/html (?l :list/view [:svg [:title ?n] [:mask {:id "a"} ... (distinct ?row)]])
                 (?l :list/name ?n) (?i :item/list ?l) (?i :item/view {:html ?row}))"##,
        )
        .await?;
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(!drawn, "{rows:?}");
    assert!(
        matches!(said.as_slice(), [why] if why.contains("not clipped or masked itself")),
        "{said:?}"
    );
    let (rows, drawn, said) = reader.ask("(select (?i :item/view ?v))").await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    assert_eq!(rows.len(), 2, "{rows:?}");
    Ok(())
}

/// Two programs that define one view apart leave two rules, and a reader
/// draws the one stored last, whichever its author, and is told of both and
/// which to retract. A last one the page refuses takes no other's place.
#[dialog_common::test]
async fn it_draws_the_last_of_two_views_of_one_relation() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut one = Program::open(&branch, &env).await?;
    let first = one
        .write(r#"(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))"#)
        .await?;
    one.write(FACTS).await?;
    let mut two = Program::open(&branch, &env).await?;
    let second = two
        .write(r#"(view/html (?l :list/view [:h2 ?n]) (?l :list/name ?n))"#)
        .await?;

    let (first, second) = (
        stored(&first, "app.list/view")?.to_string(),
        stored(&second, "app.list/view")?.to_string(),
    );
    let mut reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn);
    assert_eq!(rows, [r#"(l:1 :list/view {:html [:h2 "Groceries"]})"#]);
    let [why] = said.as_slice() else {
        bail!("one warning: {said:?}");
    };
    assert!(why.contains(&second), "{why}");
    assert!(why.contains(&format!("`(uninstall {first})`")), "{why}");

    // The first stored again is the last, as any fact is.
    reader.write(&format!("(uninstall {first})")).await?;
    let (_, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    let mut three = Program::open(&branch, &env).await?;
    three
        .write(r#"(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))"#)
        .await?;
    let (rows, drawn, said) = Program::open(&branch, &env).await?.ask(SHOWN).await?;
    assert!(drawn && said.len() == 1, "{said:?}");
    assert_eq!(rows, [r#"(l:1 :list/view {:html [:h1 "Groceries"]})"#]);

    // A page that takes no `h1` draws the one before it, and says why.
    let mut strict = Program::open(&branch, &env).await?;
    strict.analyzer = Analyzer::new()?.with_policies(Policies::new().with("ui", NoTitles));
    strict.write(CLAIMS).await?;
    let (rows, drawn, said) = strict.ask(SHOWN).await?;
    assert!(drawn);
    assert_eq!(rows, [r#"(l:1 :list/view {:html [:h2 "Groceries"]})"#]);
    assert!(
        matches!(said.as_slice(), [why] if why.contains(&format!("{first} is not drawn"))),
        "{said:?}"
    );
    Ok(())
}

/// An app applies its text each time it starts. One that starts with a view
/// that another has stored a newer one beside writes nothing, so the newer
/// one is drawn still. It is told so, with the line that takes the newer one
/// away, which brings its own back on every replica.
#[dialog_common::test]
async fn it_puts_no_older_view_back_when_its_program_starts_again() -> Result<()> {
    const OLD: &str = r#"(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))"#;
    const NEW: &str = r#"(view/html (?l :list/view [:h2 ?n]) (?l :list/name ?n))"#;
    let origin = Origin::new().await?;
    let mut one = Program::open(&origin.branch, &origin.writer).await?;
    let old = stored(&one.write(OLD).await?, "app.list/view")?;
    one.write(FACTS).await?;
    let (env, branch) = origin.replica().await?;
    let mut two = Program::open(&branch, &env).await?;
    let new = stored(&two.write(NEW).await?, "app.list/view")?;
    (branch.push().perform(&env).await?).context("push")?;
    let pulled = (origin.branch.pull(Download::MinimalRanges)).perform(&origin.writer);
    pulled.await?.context("pull")?;

    // The program of the older view starts again, on either replica.
    let shown = |tag: &str| format!(r#"(l:1 :list/view {{:html [:{tag} "Groceries"]}})"#);
    let undo = format!("(uninstall {new})");
    for (branch, env) in [(&origin.branch, &origin.writer), (&branch, &env)] {
        let head = branch.revision();
        let mut again = Program::open(branch, env).await?;
        let checked = again.check(OLD).await?;
        let applied = apply(&mut again.analyzer, branch, &checked, env).await?;
        assert_eq!(branch.revision(), head, "nothing new is written");
        // Applying says it was stored, and not whether it is in force.
        let did = applied.report.forms.iter().flat_map(|form| &form.did);
        let stored =
            did.filter(|did| matches!(did, dialog_notation::Did::Stored(_, of) if *of == old));
        assert_eq!(stored.count(), 1, "{:?}", applied.report);
        assert!(applied.diagnostics.is_empty(), "{:?}", applied.diagnostics);
        // The author who submits it to a notebook is told.
        let mut notebook = Notebook::on(env.clone(), branch.clone())?;
        notebook.submit(CLAIMS).await?;
        let (_, said) = notebook.submit(OLD).await?;
        assert_eq!(branch.revision(), head, "nothing new is written");
        let said: Vec<String> = said.into_iter().map(|said| said.message).collect();
        let [why] = said.as_slice() else {
            bail!("one warning: {said:?}");
        };
        assert!(why.contains(&format!("`{undo}`")), "{why}");
        let (rows, drawn, _) = Program::open(branch, env).await?.ask(SHOWN).await?;
        assert!(drawn);
        assert_eq!(rows, [shown("h2")]);
    }

    // The line it says, pasted, brings the older view back on both.
    Program::open(&origin.branch, &origin.writer)
        .await?
        .write(&undo)
        .await?;
    sync(&origin, &branch, &env).await?;
    for (branch, env) in [(&origin.branch, &origin.writer), (&branch, &env)] {
        let (rows, drawn, said) = Program::open(branch, env).await?.ask(SHOWN).await?;
        assert!(drawn && said.is_empty(), "{said:?}");
        assert_eq!(rows, [shown("h1")]);
    }
    Ok(())
}

/// Two views of one relation that read different facts: the page draws the
/// one stored last for every subject, and a read as data answers each subject
/// by the view whose fact is newer, and a subject the last view leaves out.
/// The two differ, and the page is told so and how to have one answer (#2149).
#[dialog_common::test]
async fn it_says_that_a_read_may_answer_another_view() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    const TITLE: &str = "(concept :list/title :the app.list/title :as text)";
    const EVERY: &str = "(select (?l :list/view {:html ?html}))";
    let mut one = Program::open(&branch, &env).await?;
    one.write(TITLE).await?;
    let first = one
        .write("(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))")
        .await?;
    let mut two = Program::open(&branch, &env).await?;
    two.write(TITLE).await?;
    let second = two
        .write("(view/html (?l :list/view [:h2 ?t]) (?l :list/title ?t))")
        .await?;
    one.write(r#"(assert (l:1 :list/title "One")) (assert (l:2 :list/name "Two"))"#)
        .await?;
    one.write(
        r#"(assert (l:1 :list/name "Uno")) (assert (l:2 :list/title "Due"))
           (assert (l:3 :list/name "Tre"))"#,
    )
    .await?;
    let (first, second) = (
        stored(&first, "app.list/view")?.to_string(),
        stored(&second, "app.list/view")?.to_string(),
    );

    let reader = Program::open(&branch, &env).await?;
    let (page, drawn, said) = reader.ask(EVERY).await?;
    assert!(drawn);
    assert_eq!(
        page,
        [
            r#"(l:1 :list/view {:html [:h2 "One"]})"#,
            r#"(l:2 :list/view {:html [:h2 "Due"]})"#,
        ]
    );
    // A program with no page reads the relation as the engine elects it.
    let mut plain = Program {
        branch: &branch,
        analyzer: Analyzer::new()?,
        env: &env,
    };
    plain
        .write("(concept :list/view :the app.list/view :as any)")
        .await?;
    let (read, drawn, _) = plain.ask("(select (?l :list/view ?view))").await?;
    assert!(!drawn);
    assert_eq!(
        read,
        [
            r#"(l:1 :list/view {:html [:h1 "Uno"]})"#,
            r#"(l:2 :list/view {:html [:h2 "Due"]})"#,
            r#"(l:3 :list/view {:html [:h1 "Tre"]})"#,
        ]
    );
    let [why] = said.as_slice() else {
        bail!("one warning: {said:?}");
    };
    assert!(why.contains(&second), "{why}");
    assert!(why.contains("for every subject"), "{why}");
    assert!(why.contains("A read of app.list/view as data"), "{why}");
    assert!(
        why.contains("this view where they were written together"),
        "{why}"
    );
    assert!(why.contains(&format!("`(uninstall {first})`")), "{why}");

    // With one view the two agree, and nothing is said.
    let mut reader = reader;
    reader.write(&format!("(uninstall {first})")).await?;
    let (page, drawn, said) = reader.ask(EVERY).await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    let (read, _, _) = plain.ask("(select (?l :list/view ?view))").await?;
    let both = [
        r#"(l:1 :list/view {:html [:h2 "One"]})"#,
        r#"(l:2 :list/view {:html [:h2 "Due"]})"#,
    ];
    assert_eq!(page, both);
    assert_eq!(read, both);
    Ok(())
}

/// Two views of the same facts stand equal for every subject, and a read as
/// data answers each by the view stored later, as the page draws it, whichever
/// way round they were stored: where the facts do not decide, the later rule
/// does, and no hash of the value (#2149).
#[dialog_common::test]
async fn it_reads_the_later_of_two_views_of_the_same_facts() -> Result<()> {
    const LISTS: &str = r#"
        (assert (l:1 :list/name "A")) (assert (l:2 :list/name "B"))
        (assert (l:3 :list/name "C")) (assert (l:4 :list/name "D"))"#;
    for (first, later) in [("p", "div"), ("div", "p"), ("h1", "h2"), ("h2", "h1")] {
        let (env, peer) = test_session_with_peer().await;
        let branch = test_repo(&env, &peer).await;
        let branch = branch.branch("main").open().perform(&env).await?;
        let view =
            |tag: &str| format!("(view/html (?l :list/view [:{tag} ?n]) (?l :list/name ?n))");
        let mut one = Program::open(&branch, &env).await?;
        one.write(&view(first)).await?;
        one.write(LISTS).await?;
        let mut two = Program::open(&branch, &env).await?;
        two.write(&view(later)).await?;

        let mut plain = Program {
            branch: &branch,
            analyzer: Analyzer::new()?,
            env: &env,
        };
        plain
            .write("(concept :list/view :the app.list/view :as any)")
            .await?;
        let (read, drawn, _) = plain.ask("(select (?l :list/view ?view))").await?;
        assert!(!drawn);
        let expected: Vec<String> = ["A", "B", "C", "D"]
            .iter()
            .enumerate()
            .map(|(at, name)| format!(r#"(l:{} :list/view {{:html [:{later} "{name}"]}})"#, at + 1))
            .collect();
        assert_eq!(read, expected, "first {first}, later {later}");
        let reader = Program::open(&branch, &env).await?;
        let (page, drawn, _) = reader.ask("(select (?l :list/view {:html ?html}))").await?;
        assert!(drawn);
        assert_eq!(page, read, "first {first}, later {later}");

        // An edit leaves them equal still, and the later view's answer.
        one.write(r#"(assert (l:2 :list/name "Bee"))"#).await?;
        let (read, _, _) = plain.ask("(select (l:2 :list/view ?view))").await?;
        assert_eq!(
            read,
            [format!(r#"(l:2 :list/view {{:html [:{later} "Bee"]}})"#)]
        );
    }
    Ok(())
}

/// A view stored again while it stands is no later for it: an older copy of
/// an app that stores its view at every start takes no newer view's place.
#[dialog_common::test]
async fn it_keeps_a_view_in_its_place_when_it_is_stored_again() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    const OLDER: &str = "(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))";
    let mut one = Program::open(&branch, &env).await?;
    one.write(OLDER).await?;
    one.write(FACTS).await?;
    let mut two = Program::open(&branch, &env).await?;
    two.write(HEADED).await?;
    let later = [r#"(l:1 :list/view {:html [:h2 "Groceries"]})"#];
    assert_eq!(
        Program::open(&branch, &env).await?.ask(SHOWN).await?.0,
        later
    );

    let read = read_as_data(&branch, &env).await?;
    assert_eq!(read, later);

    let mut again = Program::open(&branch, &env).await?;
    again.write(OLDER).await?;
    assert_eq!(
        Program::open(&branch, &env).await?.ask(SHOWN).await?.0,
        later
    );
    // Nor for a read of the relation as data: the rule saved again keeps
    // the age of its first store, and the later rule still gives the value.
    assert_eq!(read_as_data(&branch, &env).await?, read);
    Ok(())
}

/// A view that another session replaced is still a rule of the space, and one
/// read as data still answers by it. So a view that closes a circle with it is
/// refused, though no text its author has holds a circle: the refusal says
/// which rule closes it and how to take it out, and the same document is
/// accepted with that `uninstall` in it.
#[dialog_common::test]
async fn it_names_a_replaced_view_that_closes_a_circle() -> Result<()> {
    const DECLARED: &str = "(concept :list/head :the app.list/head :as {:html any})";
    const HEAD: &str = "(view/html (?l :list/head [:p ?n]) (?l :list/name ?n))";
    const AROUND: &str = "(view/html (?l :list/view [:div ?h]) (?l :list/head {:html ?h}))";
    const PLAIN: &str = "(view/html (?l :list/view [:p ?n]) (?l :list/name ?n))";
    const TURNED: &str = "(view/html (?l :list/head [:div ?h]) (?l :list/view {:html ?h}))";
    const ASKED: &str = "(select (l:1 :list/head {:html ?html}))";
    let drawn = [r#"(l:1 :list/head {:html [:div [:p "Groceries"]]})"#];

    async fn session<'a, E: Writer>(branch: &'a Branch, env: &'a E) -> Result<Program<'a, E>> {
        let mut program = Program::open(branch, env).await?;
        program.write(DECLARED).await?;
        Ok(program)
    }

    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    Program::open(&branch, &env).await?.write(FACTS).await?;
    let mut replaced = None;
    for text in [HEAD, AROUND, PLAIN] {
        let written = session(&branch, &env).await?.write(text).await?;
        if text == AROUND {
            replaced = written.steps().iter().find_map(|step| match step {
                Step::Shaped(shaped) => Some(shaped.rule()?.this()),
                _ => None,
            });
        }
    }
    let replaced = replaced.context("the view is a rule")?;

    let before = branch.revision();
    let mut last = session(&branch, &env).await?;
    let checked = last.check(TURNED).await?;
    let refused = apply(&mut last.analyzer, &branch, &checked, &env).await;
    let Err(ApplyError::Commit(CommitError::InvalidRule { reason, .. })) = &refused else {
        bail!("refused as a rule: {refused:?}");
    };
    assert!(
        matches!(reason, RuleError::Deepens { by, .. } if *by == [replaced.clone()]),
        "{reason:?}"
    );
    let uninstall = format!("(uninstall {replaced})");
    assert!(reason.to_string().contains(&uninstall), "{reason}");
    assert_eq!(branch.revision(), before, "nothing is written");

    let mut last = session(&branch, &env).await?;
    last.write(&format!("{uninstall}\n{TURNED}")).await?;
    let new = session(&branch, &env).await?;
    assert_eq!(new.ask(ASKED).await?.0, drawn);

    // Written in one session, each takes out the one it replaces.
    let alone = repo.branch("alone").open().perform(&env).await?;
    let mut one = session(&alone, &env).await?;
    for text in [FACTS, HEAD, AROUND, PLAIN, TURNED] {
        one.write(text).await?;
    }
    assert_eq!(session(&alone, &env).await?.ask(ASKED).await?.0, drawn);
    Ok(())
}

/// Two devices that stored the same two views in opposite orders while apart
/// draw the same one once each holds what the other wrote, whichever pulled
/// first: a view is dated by the claims of it a replica holds, and they hold
/// the same.
#[dialog_common::test]
async fn it_draws_the_same_view_on_devices_that_stored_them_in_other_orders() -> Result<()> {
    const PLAIN: &str = "(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))";
    let origin = Origin::new().await?;
    let mut here = Program::open(&origin.branch, &origin.writer).await?;
    here.write(FACTS).await?;
    let (env, branch) = origin.replica().await?;
    let mut there = Program::open(&branch, &env).await?;

    here.write(PLAIN).await?;
    here.write(HEADED).await?;
    there.write(HEADED).await?;
    there.write(PLAIN).await?;

    // The replica takes the origin's and sends both back.
    sync(&origin, &branch, &env).await?;
    (branch.push().perform(&env).await?).context("the replica pushes")?;
    let pulled = origin.branch.pull(Download::MinimalRanges);
    (pulled.perform(&origin.writer).await?).context("the origin pulls")?;

    let (at_origin, drawn, _) = Program::open(&origin.branch, &origin.writer)
        .await?
        .ask(SHOWN)
        .await?;
    assert!(drawn);
    let (at_replica, drawn, _) = Program::open(&branch, &env).await?.ask(SHOWN).await?;
    assert!(drawn);
    assert_eq!(at_origin, at_replica);

    // A third device, which wrote neither, draws that one too.
    let (cold, fresh) = origin.replica().await?;
    let (at_third, _, _) = Program::open(&fresh, &cold).await?.ask(SHOWN).await?;
    assert_eq!(at_third, at_origin);

    // And a read of the relation as data answers it on all three: the
    // engine takes the later of two rules that stand equal, and dates each
    // by the same claims the page does.
    assert_eq!(
        read_as_data(&origin.branch, &origin.writer).await?,
        at_origin
    );
    assert_eq!(read_as_data(&branch, &env).await?, at_origin);
    assert_eq!(read_as_data(&fresh, &cold).await?, at_origin);
    Ok(())
}

/// What a program with no page reads of the list's view: the relation as
/// the engine elects it.
async fn read_as_data<E: Writer>(branch: &Branch, env: &E) -> Result<Vec<String>> {
    let mut plain = Program {
        branch,
        analyzer: Analyzer::new()?,
        env,
    };
    plain
        .write("(concept :list/view :the app.list/view :as any)")
        .await?;
    let (read, drawn, _) = plain.ask("(select (l:1 :list/view ?view))").await?;
    assert!(!drawn);
    Ok(read)
}

/// Two rules one commit stored have no first and no later: the rule whose
/// entity sorts later gives the value for every subject, whichever was
/// written first in the document and whatever the values are, on a device
/// that pulled them as on the one that wrote them. A document may not define
/// two views of one relation, so these are two plain rules; rules that
/// `Branch::upgrade_rules` stores anew stand like this.
#[dialog_common::test]
async fn it_reads_one_of_two_rules_stored_together_for_every_subject() -> Result<()> {
    const WORDS: &str = "(concept :list/label :the app.list/label :as text)
        (concept :list/title :the app.list/title :as text)";
    const BY_NAME: &str = "(rule (deduce (?l :list/label ?n)) (?l :list/name ?n))";
    const BY_TITLE: &str = "(rule (deduce (?l :list/label ?t)) (?l :list/title ?t))";
    const LISTS: &str = r#"
        (assert (l:1 :list/name "a" :list/title "z")) (assert (l:2 :list/name "y" :list/title "b"))
        (assert (l:3 :list/name "c" :list/title "x")) (assert (l:4 :list/name "w" :list/title "d"))
        (assert (l:5 :list/name "e" :list/title "v")) (assert (l:6 :list/name "u" :list/title "f"))"#;
    const LABELS: &str = "(select (?l :list/label ?label))";
    let names = ["a", "y", "c", "w", "e", "u"];
    let mut answers = Vec::new();
    for both in [
        format!("{BY_NAME}\n{BY_TITLE}"),
        format!("{BY_TITLE}\n{BY_NAME}"),
    ] {
        let origin = Origin::new().await?;
        let mut here = Program::open(&origin.branch, &origin.writer).await?;
        here.write(WORDS).await?;
        here.write(LISTS).await?;
        let stored = here.write(&both).await?;
        // The rules as the document wrote them, and whether the one that
        // reads the name is the one whose entity sorts later.
        let rules = stored.steps().iter().filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        });
        let rules: Vec<Entity> = rules.collect();
        let [first, second] = rules.as_slice() else {
            bail!("two rules: {rules:?}");
        };
        let name_first = both.starts_with(BY_NAME);
        let name_later = (first > second) == name_first;
        let (read, _, _) = here.ask(LABELS).await?;
        // One rule's value for every list: all names, or all titles.
        let named = names.iter().enumerate();
        let named: Vec<String> = named
            .map(|(at, name)| format!(r#"(l:{} :list/label "{name}")"#, at + 1))
            .collect();
        let by_name = read == named;
        assert!(
            by_name || read.iter().zip(&named).all(|(one, other)| one != other),
            "{read:?}"
        );
        assert_eq!(by_name, name_later, "{first} and {second}: {read:?}");
        assert_eq!(read.len(), names.len(), "{read:?}");

        let (cold, fresh) = origin.replica().await?;
        let mut there = Program::open(&fresh, &cold).await?;
        there.write(WORDS).await?;
        assert_eq!(there.ask(LABELS).await?.0, read);
        answers.push(read);
    }
    // The same rule, whichever the document wrote first.
    assert_eq!(answers[0], answers[1]);
    Ok(())
}

/// A rule that counts and a rule that copies conclude one relation from
/// facts of one commit: the one stored later gives the number, whichever of
/// the two that is.
#[dialog_common::test]
async fn it_reads_the_later_rule_where_one_of_two_counts() -> Result<()> {
    const WORDS: &str = "(concept :list/n :the app.list/n :as integer)
        (concept :list/size :the app.list/size :as integer)";
    const COUNTED: &str = "(rule (deduce (?l :list/n (count ?i))) (?i :item/list ?l))";
    const SIZED: &str = "(rule (deduce (?l :list/n ?k)) (?l :list/size ?k))";
    const TOGETHER: &str = "(assert (i:7 :item/list l:9)) (assert (i:8 :item/list l:9))
        (assert (l:9 :list/size 5))";
    for (first, later, expected) in [(COUNTED, SIZED, "5"), (SIZED, COUNTED, "2")] {
        let (env, peer) = test_session_with_peer().await;
        let branch = test_repo(&env, &peer).await;
        let branch = branch.branch("main").open().perform(&env).await?;
        let mut one = Program::open(&branch, &env).await?;
        one.write(WORDS).await?;
        one.write(first).await?;
        let mut two = Program::open(&branch, &env).await?;
        two.write(WORDS).await?;
        two.write(later).await?;
        two.write(TOGETHER).await?;
        for program in [&one, &two] {
            let (read, _, said) = program.ask("(select (l:9 :list/n ?n))").await?;
            assert_eq!(read, [format!("(l:9 :list/n {expected})")], "{said:?}");
        }
    }
    Ok(())
}

/// A rule that counts, or gathers a set, is changed while the app is
/// closed: a program opened afterwards stores the changed rule beside the
/// old one, both conclude from the same facts, and every read answers by the
/// changed rule, as a space that only ever held that one does (#2149).
#[dialog_common::test]
async fn it_reads_by_a_changed_rule_that_counts_once_opened_again() -> Result<()> {
    const WORDS: &str = "(concept :list/totals :the app.list/totals :as any)";
    const ASKED: &str = "(select (l:1 :list/totals ?totals))";
    let changed = [
        (
            "(rule (deduce (?l :list/totals {:name ?n :many (count ?i)}))
               (?l :list/name ?n) (?i :item/list ?l))",
            r#"(rule (deduce (?l :list/totals {:name ?n :many (count ?t)}))
               (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t) (?i :item/title "Milk"))"#,
        ),
        (
            "(rule (deduce (?l :list/totals {:name ?n :titles (distinct ?t)}))
               (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))",
            r#"(rule (deduce (?l :list/totals {:name ?n :titles (distinct ?t)}))
               (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t) (?i :item/title "Milk"))"#,
        ),
    ];
    for (before, after) in changed {
        // What a space answers that only ever held the changed rule.
        let (env, peer) = test_session_with_peer().await;
        let branch = test_repo(&env, &peer).await;
        let branch = branch.branch("main").open().perform(&env).await?;
        let mut only = Program::open(&branch, &env).await?;
        only.write(WORDS).await?;
        only.write(FACTS).await?;
        only.write(after).await?;
        let (expected, _, _) = only.ask(ASKED).await?;
        assert_eq!(expected.len(), 1, "{expected:?}");

        let (env, peer) = test_session_with_peer().await;
        let branch = test_repo(&env, &peer).await;
        let branch = branch.branch("main").open().perform(&env).await?;
        let mut first = Program::open(&branch, &env).await?;
        first.write(WORDS).await?;
        first.write(FACTS).await?;
        first.write(before).await?;
        let (old, _, _) = first.ask(ASKED).await?;
        assert_eq!(old.len(), 1, "{old:?}");
        assert_ne!(old, expected, "the change shows in the answer");
        drop(first);

        let mut again = Program::open(&branch, &env).await?;
        again.write(WORDS).await?;
        again.write(after).await?;
        let (read, _, said) = again.ask(ASKED).await?;
        assert_eq!(read, expected, "{after}: {said:?}");
        // And a program that defines neither rule.
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(WORDS).await?;
        let (read, _, said) = reader.ask(ASKED).await?;
        assert_eq!(read, expected, "{after}: {said:?}");
    }
    Ok(())
}

/// Two programs' views of one item, placed by a list's: the list is drawn
/// with the item's view stored last, and the select of the list says so.
#[dialog_common::test]
async fn it_places_the_last_of_two_views_and_says_so() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut one = Program::open(&branch, &env).await?;
    one.write(VIEWS).await?;
    one.write(FACTS).await?;
    let mut two = Program::open(&branch, &env).await?;
    let item = two
        .write("(view/html (?i :item/view [:li [:b ?t]]) (?i :item/title ?t))")
        .await?;
    let item = stored(&item, "app.item/view")?.to_string();
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn, "{said:?}");
    assert!(
        matches!(rows.as_slice(), [row] if row.contains("[:li [:b \"Milk\"]]")),
        "{rows:?}"
    );
    assert!(
        matches!(said.as_slice(), [why] if why.contains("app.item/view") && why.contains(&item)),
        "{said:?}"
    );
    Ok(())
}

/// A program that defines its view again, and one that retracts it, leave
/// nothing of the old one for another to draw.
#[dialog_common::test]
async fn it_takes_a_view_back_with_its_form() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let branch = test_repo(&env, &peer).await;
    let branch = branch.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    author
        .write(r#"(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))"#)
        .await?;
    let again = author
        .write(r#"(view/html (?l :list/view [:h2 ?n]) (?l :list/name ?n))"#)
        .await?;
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, _) = reader.ask(SHOWN).await?;
    assert!(drawn);
    assert_eq!(rows, [r#"(l:1 :list/view {:html [:h2 "Groceries"]})"#]);

    let rule = stored(&again, "app.list/view")?;
    author.write(&format!("(uninstall {rule})")).await?;
    for program in [&author, &reader] {
        let (rows, drawn, said) = program.ask(SHOWN).await?;
        assert!(
            rows.is_empty() && !drawn && said.is_empty(),
            "{rows:?} {said:?}"
        );
    }
    Ok(())
}

/// An uninstalled view is drawn by no program, wherever its document writes the
/// view that takes its place; one the document writes itself is drawn.
#[dialog_common::test]
async fn it_draws_no_view_that_is_uninstalled() -> Result<()> {
    const ONE: &str = "(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))";
    const TWO: &str = "(view/html (?l :list/view [:h2 ?n]) (?l :list/name ?n))";
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let scratch = repo.branch("scratch").open().perform(&env).await?;
    let scratch = Program::open(&scratch, &env).await?;
    let one = stored(&scratch.check(ONE).await?, "app.list/view")?;
    let two = stored(&scratch.check(TWO).await?, "app.list/view")?;
    let heading = |level| {
        vec![format!(
            "(l:1 :list/view {{:html [:{level} \"Groceries\"]}})"
        )]
    };
    for (at, (document, shown)) in [
        (format!("(uninstall {one})"), vec![]),
        (format!("(uninstall {one}) {TWO}"), heading("h2")),
        (format!("{TWO} (uninstall {one})"), heading("h2")),
        (format!("(uninstall {one}) {ONE}"), heading("h1")),
        (format!("{ONE} (uninstall {one})"), heading("h1")),
        (format!("{TWO} (uninstall {two})"), heading("h2")),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo.branch(format!("at-{at}").as_str());
        let branch = branch.open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(FACTS).await?;
        author.write(ONE).await?;
        assert_eq!(author.ask(SHOWN).await?.0, heading("h1"));
        // Another program that asks beside the `uninstall` is shown the same.
        let other = Program::open(&branch, &env).await?;
        let beside = other.check(&format!("{document} {SHOWN}")).await?;
        let drawn = |step: &Step| matches!(step, Step::Subscribed(_));
        assert_eq!(
            beside.steps().iter().any(drawn),
            !shown.is_empty(),
            "{document}"
        );
        author.write(&document).await?;
        for program in [&author, &Program::open(&branch, &env).await?] {
            let (rows, drawn, said) = program.ask(SHOWN).await?;
            assert_eq!(rows, shown, "{document}");
            assert_eq!(drawn, !shown.is_empty(), "{document}");
            assert!(said.is_empty(), "{document}: {said:?}");
        }
    }
    Ok(())
}

/// The rules and claims `the` is said of.
async fn said_of<E: Writer>(branch: &Branch, env: &E, the: &str) -> Result<Vec<Entity>> {
    let of = Selector::new().the(the.parse()?);
    let facts = branch.claims().select(of).perform(env).await?;
    let facts: Vec<_> = facts.try_collect().await?;
    let mut said = Vec::new();
    for fact in facts {
        let of = fact.to_owned()?.of;
        if of.as_str().starts_with("deduce:") {
            said.push(of);
        }
    }
    Ok(said)
}

/// A view defined again by its own program takes the place of the first
/// whole: its rule, its form and the name it went by.
#[dialog_common::test]
async fn it_leaves_nothing_said_of_a_view_defined_again() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    let named = |tag: &str| {
        format!("(view/html (?l :list/view [:{tag} ?n]) @name :app/page (?l :list/name ?n))")
    };
    author.write(&named("h1")).await?;
    let again = author.write(&named("h2")).await?;
    let rule = stored(&again, "app.list/view")?;
    for the in [
        "dialog.rule/source",
        "dialog.meta/shape",
        "dialog.meta/name",
    ] {
        assert_eq!(
            said_of(&branch, &env, the).await?,
            std::slice::from_ref(&rule),
            "{the}"
        );
    }
    Ok(())
}

/// So does one that differs in whether a member may be missing alone: the
/// value of a field of many tells its rows apart where it is always there, and
/// not where it may be missing, though the element that shows it needs it
/// either way.
#[dialog_common::test]
async fn it_replaces_a_view_that_reads_a_member_as_always_there() -> Result<()> {
    let view = |by: &str| {
        format!(
            "(view/html (?l :list/view [:ul ... (distinct [:li ?t (option [:b ?n ?b])])])
               (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t)
               (?i :item/note (option ?n)) (?i :item/by* {by}))"
        )
    };
    let two = r#"[:ul [:li "Milk" [:b "fat" "Ann"]] [:li "Milk" [:b "fat" "Bob"]]]"#;
    let one = r#"[:ul [:li "Milk" [:b "fat" "Ann"] [:b "fat" "Bob"]]]"#;
    let (may, always) = ("(option ?b)", "?b");
    for [(first, before), (then, after)] in
        [[(may, one), (always, two)], [(always, two), (may, one)]]
    {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        for text in [
            "(concept :item/note :the app.item/note :as text)",
            "(concept :item/by :the app.item/by :as text)",
            r#"(assert (l:1 :list/name "Groceries"))"#,
            r#"(assert (i:1 :item/list l:1 :item/title "Milk" :item/note "fat"))"#,
            r#"(assert (i:1 :item/by* "Ann")) (assert (i:1 :item/by* "Bob"))"#,
        ] {
            author.write(text).await?;
        }
        let mut rules = Vec::new();
        for (by, drawn) in [(first, before), (then, after)] {
            rules.push(stored(&author.write(&view(by)).await?, "app.list/view")?);
            // A program that did not define it draws the one stored.
            let reader = Program::open(&branch, &env).await?;
            for program in [&author, &reader] {
                let (rows, shown, said) = program.ask(SHOWN).await?;
                assert!(shown && said.is_empty(), "{by}: {said:?}");
                assert!(rows.len() == 1 && rows[0].contains(drawn), "{by}: {rows:?}");
            }
        }
        assert_ne!(rules[0], rules[1]);
        let stands = said_of(&branch, &env, "dialog.meta/shape").await?;
        assert_eq!(
            stands,
            std::slice::from_ref(&rules[1]),
            "{first}, then {then}"
        );
    }
    Ok(())
}

/// A form is drawn of a rule that stands: where a peer takes the rule's body
/// away and leaves the rest, a page shows what a select answers, nothing. So
/// does one that is open by then, at its next poll (#2355).
#[dialog_common::test]
async fn it_draws_no_view_whose_rule_is_gone() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    let view = author
        .write("(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))")
        .await?;
    author.write(FACTS).await?;
    let (rows, drawn, _) = Program::open(&branch, &env).await?.ask(SHOWN).await?;
    assert_eq!((rows.len(), drawn), (1, true));
    let mut open = Page::open(&Program::open(&branch, &env).await?, SHOWN).await?;
    assert_eq!(open.poll(&env).await?, Did::Drawn);

    let rule = view.steps().iter().find_map(|step| match step {
        Step::Shaped(shaped) => shaped.rule(),
        _ => None,
    });
    let rule = rule.context("the rule of the view")?;
    let mut changes = Changes::new();
    changes.dissociate(source_attr(), rule.this(), rule.stored());
    arrive(&branch, &env, changes).await?;
    let (rows, drawn, _) = Program::open(&branch, &env).await?.ask(SHOWN).await?;
    assert_eq!((rows.len(), drawn), (0, false));
    assert_eq!(open.poll(&env).await?, Did::Told);
    assert_eq!((open.html(), &open.rows), (String::new(), &vec![]));
    Ok(())
}

/// A form a peer writes beside a view, false and naming more relations than
/// are read for one document, takes no room from those the author's names.
#[dialog_common::test]
async fn it_draws_a_view_beside_a_form_that_reads_far_too_much() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    let views = author.write(VIEWS).await?;
    author.write(FACTS).await?;
    let list = stored(&views, "app.list/view")?;
    let Value::Composite(held) = form(&views)? else {
        bail!("a form is a map");
    };
    let many = (0..5000).map(|at| Value::String(format!("evil.r{at}/x")));
    let many = Value::Composite(Composite::set(many)?);
    let reads = Value::String("reads".into());
    let entries = held.entries().map(|(key, value)| match key == reads {
        true => (key, many.clone()),
        false => (key, value),
    });
    let mut changes = Changes::new();
    beside(&list, &Value::Composite(Composite::map(entries)?))?.assert(&mut changes);
    arrive(&branch, &env, changes).await?;
    let (rows, drawn, said) = Program::open(&branch, &env).await?.ask(SHOWN).await?;
    assert_eq!((rows.len(), drawn, said), (1, true, vec![]));
    Ok(())
}

/// Two relations whose names come in one order, and in the other.
const NAMED: &str = r#"
(concept :a/part :the app.a/part :as {:html any})
(concept :z/whole :the app.z/whole :as {:html any})
"#;

/// A program over `branch` that knows [`NAMED`] too.
async fn naming<'a, E: Writer>(branch: &'a Branch, env: &'a E) -> Result<Program<'a, E>> {
    let mut program = Program::open(branch, env).await?;
    program.write(NAMED).await?;
    Ok(program)
}

/// A list and the item it shows, under the relations `item` and `list`.
fn views(item: &str, list: &str) -> String {
    format!(
        "(view/html (?i {item} [:li ?t]) (?i :item/title ?t))
         (view/html (?l {list} [:ul ... (distinct ?row)])
           (?l :list/name _) (?i :item/list ?l) (?i {item} {{:html ?row}}))"
    )
}

/// A second view of `item`, which places the one of `list` that places the
/// item's, checked by `apart`, a program that knows neither. `knowing`, which
/// knows both, refuses it: a page is never made of itself. One that knows no view
/// of the list cannot tell, and so a peer can store the circle.
async fn closing<E: Writer>(
    item: &str,
    list: &str,
    knowing: &Program<'_, E>,
    apart: &Program<'_, E>,
) -> Result<Checked> {
    let closes =
        format!("(view/html (?i {item} [:p ?row]) (?i :item/list ?l) (?l {list} {{:html ?row}}))");
    match knowing.check(&closes).await {
        Err(refused) if refused.to_string().contains("the rule's own") => {}
        other => bail!("{closes} is refused as made of itself: {:?}", other.err()),
    }
    apart.check(&closes).await
}

/// `form` with what it says it reads replaced by `relation`.
fn reading(form: Value, relation: &str) -> Result<Value> {
    let Value::Composite(own) = form else {
        bail!("a form is a map");
    };
    let reads = Value::String("reads".into());
    let other = Composite::set([Value::String(relation.into())])?;
    let entries = own.entries().map(|(key, value)| match key == reads {
        true => (key, Value::Composite(other.clone())),
        false => (key, value),
    });
    Ok(Value::Composite(Composite::map(entries)?))
}

/// A second form a peer writes beside the rule of a view, the author's own but
/// for what it says it reads, leaves every view drawn, whichever of the two
/// relations is named first.
#[dialog_common::test]
async fn it_draws_a_view_whatever_a_form_beside_one_it_reads_says() -> Result<()> {
    for ((item, item_the), (list, list_the)) in [
        ((":a/part", "app.a/part"), (":z/whole", "app.z/whole")),
        ((":z/whole", "app.z/whole"), (":a/part", "app.a/part")),
    ] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = naming(&branch, &env).await?;
        author.write(FACTS).await?;
        let views = author.write(&views(item, list)).await?;
        let select = format!("(select (l:1 {list} {{:html ?html}}))");
        let before = naming(&branch, &env).await?.ask(&select).await?;
        assert!(before.1 && before.2.is_empty(), "{before:?}");

        let mut changes = Changes::new();
        // Beside the item one that says it reads the list, and beside the list
        // one that says it reads itself.
        for (of, read) in [(item_the, list_the), (list_the, list_the)] {
            let false_one = reading(form_of(&views, of)?, read)?;
            beside(&stored(&views, of)?, &false_one)?.assert(&mut changes);
        }
        arrive(&branch, &env, changes).await?;
        let after = naming(&branch, &env).await?.ask(&select).await?;
        assert_eq!(after, before, "{item} in {list}");
    }
    Ok(())
}

/// The one form a list has, a peer's, says beside the item its rows collect
/// that it reads itself and a relation nothing reads. What the rows collect is
/// kept, so the list is drawn, and the rest is not taken for read.
#[dialog_common::test]
async fn it_draws_a_list_whose_only_form_says_it_reads_more() -> Result<()> {
    for ((item, item_the), (list, list_the)) in [
        ((":a/part", "app.a/part"), (":z/whole", "app.z/whole")),
        ((":z/whole", "app.z/whole"), (":a/part", "app.a/part")),
    ] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let elsewhere = repo.branch("elsewhere").open().perform(&env).await?;
        let views = naming(&elsewhere, &env)
            .await?
            .check(&views(item, list))
            .await?;
        let branch = repo.branch("main").open().perform(&env).await?;
        naming(&branch, &env).await?.write(FACTS).await?;

        let more = Composite::set(
            [item_the, list_the, "evil.r/x"].map(|relation| Value::String(relation.into())),
        )?;
        let mut changes = Changes::new();
        for step in views.steps() {
            let Step::Shaped(shaped) = step else { continue };
            for rule in &shaped.stored {
                rule.rule.clone().assert(&mut changes);
            }
            let rule = shaped.rule().context("a rule")?.this();
            let mut form = shaped.source.clone().context("a form")?;
            if rule == stored(&views, list_the)?
                && let Value::Composite(own) = &form
            {
                let reads = Value::String("reads".into());
                let entries = own.entries().map(|(key, value)| match key == reads {
                    true => (key, Value::Composite(more.clone())),
                    false => (key, value),
                });
                form = Value::Composite(Composite::map(entries)?);
            }
            beside(&rule, &form)?.assert(&mut changes);
        }
        arrive(&branch, &env, changes).await?;
        let select = format!("(select (l:1 {list} {{:html ?html}}))");
        let (rows, drawn, said) = naming(&branch, &env).await?.ask(&select).await?;
        assert_eq!(
            (rows.len(), drawn, said),
            (1, true, vec![]),
            "{item} in {list}"
        );
    }
    Ok(())
}

/// A view whose rule the replica set aside, its body replaced, shows what a
/// read of it answers, nothing, and the page is told why, one that is open by
/// then too (#2355). A body a peer writes beside the rule's own takes nothing
/// away.
#[dialog_common::test]
async fn it_draws_no_view_whose_rule_is_set_aside() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = naming(&branch, &env).await?;
    author.write(FACTS).await?;
    let views = author
        .write("(view/html (?i :a/part [:li ?t]) (?i :item/title ?t))")
        .await?;
    let rule = stored(&views, "app.a/part")?;
    let body = Selector::new().the(source_attr()).of(rule.clone());
    let read = branch.claims().select(body).perform(&env).await?;
    let mut read = std::pin::pin!(read);
    let body = read.try_next().await?.context("a body")?.to_owned()?.is;
    let of = |is: Value| Meta {
        the: source_attr(),
        of: rule.clone(),
        is,
    };
    let page = "(select (i:1 :a/part {:html ?html}))";
    let whole = "(select (i:1 :a/part ?v) (i:1 :item/title _))";
    let before = naming(&branch, &env).await?.ask(page).await?;
    assert!(before.1 && before.0.len() == 1, "{before:?}");
    let mut open = Page::open(&naming(&branch, &env).await?, page).await?;
    assert_eq!(open.poll(&env).await?, Did::Drawn);

    let mut changes = Changes::new();
    of(Value::Bytes(vec![1, 2, 3])).assert(&mut changes);
    arrive(&branch, &env, changes).await?;
    assert_eq!(open.poll(&env).await?, Did::Nothing);
    let reader = naming(&branch, &env).await?;
    assert_eq!(reader.ask(page).await?, before);
    assert_eq!(reader.ask(whole).await?.0.len(), 1);

    let mut changes = Changes::new();
    of(body.clone()).retract(&mut changes);
    arrive(&branch, &env, changes).await?;
    let reader = naming(&branch, &env).await?;
    assert_eq!(reader.ask(whole).await?.0, Vec::<String>::new());
    let (rows, drawn, said) = reader.ask(page).await?;
    assert_eq!((rows, drawn), (vec![], false), "{said:?}");
    let [said] = said.as_slice() else {
        panic!("one warning: {said:?}");
    };
    assert!(
        said.starts_with("the view the branch holds of app.a/part is not drawn: ")
            && said.contains("its rule was set aside"),
        "{said}"
    );

    // The page that was open tells the same, and draws the view again once the
    // rule's body is back.
    assert_eq!(open.poll(&env).await?, Did::Told);
    assert_eq!((open.html(), &open.rows), (String::new(), &vec![]));
    assert_eq!(open.said(), [said.as_str()]);
    let mut changes = Changes::new();
    of(body).assert(&mut changes);
    arrive(&branch, &env, changes).await?;
    assert_eq!(open.poll(&env).await?, Did::Drawn);
    assert!(open.said().is_empty(), "{:?}", open.said());
    Ok(())
}

/// A second view of an item that a peer stores places the list, whose view
/// places the item. The replica sets the later rule aside, since it closes the
/// circle, and a page draws what a read answers: both views as they were.
#[dialog_common::test]
async fn it_draws_the_views_a_later_one_closes_a_circle_with() -> Result<()> {
    for ((item, item_the), list) in [
        ((":a/part", "app.a/part"), ":z/whole"),
        ((":z/whole", "app.z/whole"), ":a/part"),
    ] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = naming(&branch, &env).await?;
        author.write(FACTS).await?;
        author.write(&views(item, list)).await?;
        let selects = [
            format!("(select (l:1 {list} {{:html ?html}}))"),
            format!("(select (i:1 {item} {{:html ?html}}))"),
        ];
        let whole = [
            format!("(select (l:1 {list} ?v) (l:1 :list/name _))"),
            format!("(select (i:1 {item} ?v) (i:1 :item/title _))"),
        ];
        let reader = naming(&branch, &env).await?;
        let mut before = Vec::new();
        for (drawn, whole) in selects.iter().zip(&whole) {
            let shown = reader.ask(drawn).await?;
            assert!(shown.1 && shown.2.is_empty(), "{shown:?}");
            before.push((shown.0, reader.ask(whole).await?.0));
        }

        // The peer writes it on a branch of its own, and only the rule and its
        // form arrive here.
        let elsewhere = repo.branch("elsewhere").open().perform(&env).await?;
        let mut other = naming(&elsewhere, &env).await?;
        other.write(&views(item, list)).await?;
        let apart = repo.branch("apart").open().perform(&env).await?;
        let second = closing(item, list, &other, &naming(&apart, &env).await?).await?;
        let rule = second.steps().iter().find_map(|step| match step {
            Step::Shaped(shaped) if shaped.name == item_the => shaped.rule(),
            _ => None,
        });
        let rule = rule.context("the rule of the view")?;
        let mut changes = Changes::new();
        rule.assert(&mut changes);
        beside(&rule.this(), &form_of(&second, item_the)?)?.assert(&mut changes);
        arrive(&branch, &env, changes).await?;

        let reader = naming(&branch, &env).await?;
        for ((drawn, whole), before) in selects.iter().zip(&whole).zip(&before) {
            assert_eq!(reader.ask(whole).await?.0, before.1, "{whole}");
            let (rows, is_drawn, said) = reader.ask(drawn).await?;
            assert_eq!((&rows, is_drawn), (&before.0, true), "{drawn}: {said:?}");
            assert!(
                said.iter()
                    .any(|said| said.contains("its rule was set aside") && said.contains("cycle")),
                "{said:?}"
            );
        }
    }
    Ok(())
}

/// A rule with no form closes a circle with a list's view. Where that rule is
/// the later of the two the engine sets it aside, and the list is drawn as
/// before. Where the view is, the engine sets aside the rule that collects its
/// list: a read answers an empty one, and so does a page, which is told why.
/// The same where the list places no view, so that its form says it reads none
/// (#2442).
#[dialog_common::test]
async fn it_draws_what_a_read_answers_where_a_plain_rule_closes_a_circle() -> Result<()> {
    let again = "(rule (deduce (?i :item/title \"again\")) (?i :item/list ?l) (?l :z/whole _))";
    let titles = "(view/html (?l :z/whole [:ul ... (distinct [:li ?t])])
                    (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t))";
    for listed in [views(":a/part", ":z/whole"), titles.to_string()] {
        for view_last in [true, false] {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let elsewhere = repo.branch("elsewhere").open().perform(&env).await?;
            let checked = naming(&elsewhere, &env).await?.check(&listed).await?;
            let mut views = Changes::new();
            for step in checked.steps() {
                let Step::Shaped(shaped) = step else { continue };
                for rule in &shaped.stored {
                    rule.rule.clone().assert(&mut views);
                }
                let rule = shaped.rule().context("a rule")?.this();
                let form = shaped.source.as_ref().context("a form")?;
                beside(&rule, form)?.assert(&mut views);
            }
            let checked = naming(&elsewhere, &env).await?.check(again).await?;
            let mut plain = Changes::new();
            for step in checked.steps() {
                if let Step::Deduce(rule) = step {
                    rule.rule.clone().assert(&mut plain);
                }
            }

            let branch = repo.branch("main").open().perform(&env).await?;
            naming(&branch, &env).await?.write(FACTS).await?;
            let stored = if view_last {
                [plain, views]
            } else {
                [views, plain]
            };
            for changes in stored {
                arrive(&branch, &env, changes).await?;
            }
            let reader = naming(&branch, &env).await?;
            let read = reader
                .ask("(select (l:1 :z/whole ?v) (l:1 :list/name _))")
                .await?
                .0;
            let (rows, drawn, said) = reader.ask("(select (l:1 :z/whole {:html ?html}))").await?;
            let ([read], [row]) = (read.as_slice(), rows.as_slice()) else {
                bail!("{listed}: {read:?} and {rows:?}, {said:?}");
            };
            let full = |row: &str| row.contains("Milk") && row.contains("Eggs");
            assert_eq!(
                (full(read), full(row)),
                (!view_last, !view_last),
                "{read} {row}"
            );
            assert_eq!(drawn, !view_last, "{listed}: {said:?}");
            assert_eq!(
                said.iter()
                    .any(|said| said.contains("the rule that collects a list for it was set aside")),
                view_last,
                "{said:?}"
            );
        }
    }
    Ok(())
}

/// A page opened on a replica that holds nothing waits for few trips before its
/// first draw: one for each level of the tree, one for the rules' texts, one
/// for each view behind a view, and one for the facts, which lie together. The
/// engine is asked which rules answer beside the walk from view to view, so that
/// takes none.
///
/// How many levels the tree has follows from the keys drawn for this run, so
/// the trips are counted from there, and each run waits for just as many.
#[dialog_common::test]
async fn it_draws_a_page_in_few_trips() -> Result<()> {
    let several = "
        (concept :part/a :the app.part/a :as {:html any})
        (concept :part/b :the app.part/b :as {:html any})
        (concept :part/c :the app.part/c :as {:html any})
        (concept :part/d :the app.part/d :as {:html any})
        (view/html (?l :part/a [:h1 ?n]) (?l :list/name ?n))
        (view/html (?l :part/b [:h2 ?n]) (?l :list/name ?n))
        (view/html (?l :part/c [:h3 ?n]) (?l :list/name ?n))
        (view/html (?l :part/d [:div ?a ?b]) (?l :part/a {:html ?a}) (?l :part/b {:html ?b}))
        (view/html (?l :list/view [:section ?c ?d]) (?l :part/c {:html ?c}) (?l :part/d {:html ?d}))";
    for (views, below) in [(HEADED, 2), (several, 3), (VIEWS, 3)] {
        let origin = Origin::new().await?;
        let mut author = Program::open(&origin.branch, &origin.writer).await?;
        let knows = author.analyzer.clone();
        author.write(FACTS).await?;
        // Rules and facts enough that what a page reads is in blocks apart.
        // The list and its items lie amid the facts, half of them named before
        // `i:` and half after `l:`: beside the rules, they shared a block with one
        // in most runs and not in all.
        let rules: String = (0..150)
            .map(|at| {
                format!(
                    "(concept :x{at}/a :the app.x{at}/a :as text)
                     (concept :x{at}/b :the app.x{at}/b :as text)
                     (rule (deduce (?i :x{at}/b ?t)) (?i :x{at}/a ?t))"
                )
            })
            .collect();
        author.write(&rules).await?;
        let mut changes = Changes::new();
        for at in 0..6000 {
            let side = if at < 3000 { "h" } else { "m" };
            Meta {
                the: format!("app.x{}/a", at % 150).parse()?,
                of: format!("{side}:{at}").parse()?,
                is: Value::String(format!("a text that takes some room {at}")),
            }
            .assert(&mut changes);
        }
        arrive(&origin.branch, &origin.writer, changes).await?;
        author.write(views).await?;

        let (reader, branch) = origin.replica().await?;
        let env = Counting::new(reader);
        let program = Program {
            branch: &branch,
            analyzer: knows,
            env: &env,
        };
        let (page, opened) = env
            .rounds(Order::Together, Page::open(&program, SHOWN))
            .await;
        let mut page = page?;
        let (did, drawn) = env.rounds(Order::Together, page.poll(&env)).await;
        assert_eq!(did?, Did::Drawn, "{views}");
        let levels = levels(&origin.branch, &origin.writer).await?;
        assert_eq!(
            opened.len() + drawn.len(),
            levels + below,
            "{opened:?} then {drawn:?}, {levels} levels: {views}"
        );
    }
    Ok(())
}

/// Rules a peer stores that fold a view into the very view leave an open page
/// as it is: it goes on with its view, and a fact that changes is one
/// edit.
#[dialog_common::test]
async fn it_goes_on_beside_a_rule_that_folds_its_view() -> Result<()> {
    let folds = [
        "(rule (deduce (?l :list/many (count ?v))) (?l :list/view ?v))",
        "(rule (deduce (?l :list/many (max ?v))) (?l :list/view {:html ?v}))",
    ];
    for fold in folds {
        let origin = Origin::new().await?;
        let mut author = Program::open(&origin.branch, &origin.writer).await?;
        author.write(FACTS).await?;
        author.write(VIEWS).await?;
        let (env, branch) = origin.replica().await?;
        let mut page = Page::open(&Program::open(&branch, &env).await?, SHOWN).await?;
        assert_eq!(page.poll(&env).await?, Did::Drawn);
        let shown = page.html();

        // Each of a program of its own: none is let to write the circle.
        let back = "(rule (deduce (?l :list/view {:html ?n})) (?l :list/many ?n))";
        let mut changes = Changes::new();
        for rule in [fold, back] {
            let many = "(concept :list/many :the app.list/many :as any)";
            let other = Program::open(&branch, &env).await?;
            let checked = other.check(&format!("{many}\n{rule}")).await?;
            let mut stored = 0;
            for step in checked.steps() {
                if let Step::Deduce(rule) = step {
                    rule.rule.clone().assert(&mut changes);
                    stored += 1;
                }
            }
            assert!(stored > 0, "{rule}: {:?}", checked.steps());
        }
        arrive(&origin.branch, &origin.writer, changes).await?;
        sync(&origin, &branch, &env).await?;
        assert_eq!(
            page.poll(&env).await?,
            Did::Nothing,
            "{fold}: {:?}",
            page.said()
        );
        assert_eq!(page.html(), shown, "{fold}");
        author.write("(assert (i:1 :item/title \"Rye\"))").await?;
        sync(&origin, &branch, &env).await?;
        assert_eq!(page.poll(&env).await?, Did::Edited(1), "{fold}");
    }
    Ok(())
}

/// What a peer stores as a view of `relation`: `body` under the entity `rule`,
/// and `form` beside it.
fn as_view(rule: &str, relation: &str, body: Value, form: &Value) -> Result<Changes> {
    let rule: Entity = rule.parse()?;
    let mut changes = Changes::new();
    let on = on_entity(&relation.parse()?).context("a relation")?;
    changes.associate(
        derives_attr(),
        rule.clone(),
        Value::Entity(on),
        Cardinality::Many,
    );
    Meta {
        the: source_attr(),
        of: rule.clone(),
        is: body,
    }
    .assert(&mut changes);
    beside(&rule, form)?.assert(&mut changes);
    Ok(changes)
}

/// The rule of the view `checked` makes of `relation`.
fn rule_of(checked: &Checked, relation: &str) -> Result<DeductiveRule> {
    let rule = checked.steps().iter().find_map(|step| match step {
        Step::Shaped(shaped) if shaped.name == relation => shaped.rule(),
        _ => None,
    });
    Ok(rule.context("the rule of the view")?.clone())
}

/// A view of the item that a peer stores says it reads the list, and its rule
/// does not, or there is no such rule. No circle is there, so the list is drawn
/// though it was stored later, and the item as the peer's rule or the author's
/// says.
#[dialog_common::test]
async fn it_draws_a_list_whatever_a_peers_view_of_its_item_says_it_reads() -> Result<()> {
    for ((item, item_the), (list, list_the)) in [
        ((":a/part", "app.a/part"), (":z/whole", "app.z/whole")),
        ((":z/whole", "app.z/whole"), (":a/part", "app.a/part")),
    ] {
        for what in ["bytes", "no bytes", "a number", "a rule", "another's rule"] {
            let (env, peer) = test_session_with_peer().await;
            let repo = test_repo(&env, &peer).await;
            let branch = repo.branch("main").open().perform(&env).await?;
            let mut author = naming(&branch, &env).await?;
            author.write(FACTS).await?;
            let both = views(item, list);
            let (item_view, list_view) = both.split_once("\n").context("two views")?;
            let first = author.write(item_view).await?;
            let false_one = reading(form_of(&first, item_the)?, list_the)?;
            let no_rule = |body| as_view("rule:none", item_the, body, &false_one);
            let changes = match what {
                "bytes" => no_rule(Value::Bytes(vec![1]))?,
                "no bytes" => no_rule(Value::Bytes(vec![]))?,
                "a number" => no_rule(Value::UnsignedInt(1))?,
                // A rule that reads the list and concludes another relation.
                "another's rule" => {
                    let elsewhere = repo.branch("elsewhere").open().perform(&env).await?;
                    let mut other = naming(&elsewhere, &env).await?;
                    other.write(&both).await?;
                    other
                        .write("(concept :b/other :the app.b/other :as {:html any})")
                        .await?;
                    let text = format!(
                        "(view/html (?l :b/other [:p ?h]) (?l :list/name _) \
                         (?l {list} {{:html ?h}}))"
                    );
                    let rule = rule_of(&other.check(&text).await?, "app.b/other")?;
                    let body = Value::Bytes(rule.encode());
                    as_view(&rule.this().to_string(), item_the, body, &false_one)?
                }
                _ => {
                    let text = format!("(view/html (?i {item} [:p ?t]) (?i :item/title ?t))");
                    let other = author.check(&text).await?;
                    let rule = rule_of(&other, item_the)?;
                    let mut changes = Changes::new();
                    (&rule).assert(&mut changes);
                    let false_one = reading(form_of(&other, item_the)?, list_the)?;
                    beside(&rule.this(), &false_one)?.assert(&mut changes);
                    changes
                }
            };
            arrive(&branch, &env, changes).await?;
            author.write(list_view).await?;
            let reader = naming(&branch, &env).await?;
            for page in [
                format!("(select (l:1 {list} {{:html ?html}}))"),
                format!("(select (i:1 {item} {{:html ?html}}))"),
            ] {
                let (rows, drawn, said) = reader.ask(&page).await?;
                assert_eq!((rows.len(), drawn), (1, true), "{page}, {what}: {said:?}");
            }
        }
    }
    Ok(())
}

/// Of a circle the page gives up the view the engine sets aside, the one whose
/// rule is stored since the latest commit. The list's rule written again while
/// it stands, as an app does that installs its views each time it starts, is no
/// later for it.
#[dialog_common::test]
async fn it_draws_a_list_stored_again_after_a_view_that_closes_a_circle() -> Result<()> {
    for ((item, item_the), (list, list_the)) in [
        ((":a/part", "app.a/part"), (":z/whole", "app.z/whole")),
        ((":z/whole", "app.z/whole"), (":a/part", "app.a/part")),
    ] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let branch = repo.branch("main").open().perform(&env).await?;
        let mut author = naming(&branch, &env).await?;
        author.write(FACTS).await?;
        let both = views(item, list);
        author.write(&both).await?;
        let whole = format!("(select (l:1 {list} ?v) (l:1 :list/name _))");
        let page = format!("(select (l:1 {list} {{:html ?html}}))");
        let reader = naming(&branch, &env).await?;
        let read = reader.ask(&whole).await?.0;
        let before = reader.ask(&page).await?;
        assert_eq!((before.0.len(), before.1, read.len()), (1, true, 1));

        let elsewhere = repo.branch("elsewhere").open().perform(&env).await?;
        let mut other = naming(&elsewhere, &env).await?;
        let own = other.write(&both).await?;
        let apart = repo.branch("apart").open().perform(&env).await?;
        let second = closing(item, list, &other, &naming(&apart, &env).await?).await?;
        let rule = rule_of(&second, item_the)?;
        let mut closing = Changes::new();
        (&rule).assert(&mut closing);
        beside(&rule.this(), &form_of(&second, item_the)?)?.assert(&mut closing);
        let mut again = Changes::new();
        rule_of(&own, list_the)?.assert(&mut again);
        for changes in [closing, again] {
            arrive(&branch, &env, changes).await?;
            let reader = naming(&branch, &env).await?;
            assert_eq!(reader.ask(&whole).await?.0, read, "{whole}");
            let (rows, drawn, said) = reader.ask(&page).await?;
            assert_eq!((&rows, drawn), (&before.0, true), "{page}: {said:?}");
        }
    }
    Ok(())
}

/// However many views a peer stores beside one, it is drawn, and the warning
/// names a few of them and counts the rest.
#[dialog_common::test]
async fn it_names_a_few_of_many_views_that_are_not_drawn() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = naming(&branch, &env).await?;
    author.write(FACTS).await?;
    let own = author
        .write("(view/html (?i :a/part [:li ?t]) (?i :item/title ?t))")
        .await?;
    let own = form_of(&own, "app.a/part")?;
    let mut changes = Changes::new();
    for at in 0..100 {
        let rule = format!("rule:n{at}");
        changes.merge(as_view(&rule, "app.a/part", Value::Bytes(vec![1]), &own)?);
    }
    arrive(&branch, &env, changes).await?;
    let reader = naming(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask("(select (i:1 :a/part {:html ?html}))").await?;
    assert_eq!((rows.len(), drawn), (1, true), "{said:?}");
    let [said] = said.as_slice() else {
        panic!("one warning: {said:?}");
    };
    assert!(
        said.starts_with("101 rules conclude app.a/part")
            && said.matches("(uninstall rule:n").count() == 8
            && said.matches("is not drawn: its rule was set aside").count() == 8
            && said.matches(", and 92 more").count() == 2,
        "{said}"
    );
    Ok(())
}

/// What a failure of the pinned rules asks for.
const FORMAT: &str = "how a shape becomes rules is a stored format: a view stored before is drawn \
                      only while its form comes to these. Do not write the new rules here. Keep \
                      the old way beside the new one and give the new one a version \
                      (`src/view/stored.rs`)";

/// What the views of [`VIEWS`] are stored as. A page draws a view another
/// program stored only where its form still compiles to the very rule it
/// stands beside, so a change here leaves every view a branch holds undrawn.
#[dialog_common::test]
async fn it_stores_each_view_as_it_did() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let views = Program::open(&branch, &env).await?.write(VIEWS).await?;
    let item = stored(&views, "app.item/view")?.to_string();
    let list = stored(&views, "app.list/view")?.to_string();
    assert_eq!(
        [item.as_str(), list.as_str()],
        [
            "deduce:1:37deB3bXnDzktH5vpLmMH8pn9G5N9prBUYrRk5mTtQPf",
            "deduce:1:EQSF9sXpMFc6YRbYBC5XsUHZrNnbeMXjQRM12dh5HjqJ"
        ],
        "{FORMAT}"
    );
    Ok(())
}

/// A program that knows of `branch` alone: what its text does not claim is
/// what the branch holds by that name.
struct Asking<'a, E> {
    branch: &'a Branch,
    analyzer: Analyzer,
    env: &'a E,
}

impl<'a, E: Writer> Asking<'a, E> {
    fn new(branch: &'a Branch, env: &'a E) -> Result<Self> {
        Ok(Asking {
            branch,
            analyzer: Analyzer::new()?.with_policies(dialog_html::policies()),
            env,
        })
    }

    async fn check(&self, text: &str) -> Result<Checked> {
        let checked = check_on(&self.analyzer, self.branch, text, self.env).await?;
        if let Some(refused) = checked.refusals().next() {
            bail!("{text}: {}", refused.message);
        }
        Ok(checked)
    }

    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = self.check(text).await?;
        apply(&mut self.analyzer, self.branch, &checked, self.env).await?;
        Ok(())
    }

    /// The rows `text`, a select of a view, answers, where it is drawn.
    async fn drawn(&self, text: &str) -> Result<Vec<String>> {
        let checked = self.check(text).await?;
        if !matches!(checked.steps(), [Step::Subscribed(_)]) {
            bail!("{text}: not drawn, {:?}", checked.diagnostics());
        }
        let mut rows = Vec::new();
        for form in answer(self.branch, &checked, self.env).await.forms {
            rows.extend(form.answered?.iter().map(ToString::to_string));
        }
        rows.sort();
        Ok(rows)
    }
}

const TITLED: &str = "(concept :item/title :the app.item/title :as text)";
const PAGE: &str = "(view/html (?i :item/page [:p ?t]) (?i :item/title ?t))";
const PAGED: &str = "(select (i:1 :item/page {:html ?html}))";

/// A view needs no claim: it brings one for its name, and that is stored with
/// it, so a program that knows nothing but the branch asks for the view by its
/// name and has it drawn, and shows it in a view of its own that is the rule it
/// is for the author.
#[dialog_common::test]
async fn it_asks_for_a_stored_view_no_claim_declares() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Asking::new(&origin.branch, &origin.writer)?;
    author.write(TITLED).await?;
    author.write(PAGE).await?;
    author.write(r#"(assert (i:1 :item/title "Milk"))"#).await?;
    let expected = author.drawn(PAGED).await?;
    assert_eq!(expected.len(), 1);

    let (env, branch) = origin.replica().await?;
    let mut reader = Asking::new(&branch, &env)?;
    assert_eq!(reader.drawn(PAGED).await?, expected);

    let list = "(view/html (?i :item/box [:div ?p]) (?i :item/page {:html ?p}))";
    let relation = "concept.item/box";
    assert_eq!(
        stored(&author.check(list).await?, relation)?,
        stored(&reader.check(list).await?, relation)?
    );
    reader.write(list).await?;
    let boxed = reader
        .drawn("(select (i:1 :item/box {:html ?html}))")
        .await?;
    assert!(boxed[0].contains("Milk"), "{boxed:?}");
    Ok(())
}

/// A member a view does not show is refused where the view is known by its
/// stored claim as where it was written.
#[dialog_common::test]
async fn it_refuses_a_member_a_stored_view_does_not_show() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Asking::new(&branch, &env)?;
    author.write(TITLED).await?;
    author.write(PAGE).await?;
    let reader = Asking::new(&branch, &env)?;
    let text = "(select (?i :item/page {:htm ?html}))";
    let refused = |checked: Checked| -> Vec<String> {
        let refusals = checked.refusals();
        refusals.map(|refused| refused.message.clone()).collect()
    };
    let theirs = refused(check_on(&author.analyzer, &branch, text, &env).await?);
    let ours = refused(check_on(&reader.analyzer, &branch, text, &env).await?);
    assert_eq!(theirs, ours);
    assert!(!ours.is_empty());
    Ok(())
}

/// A view's relation has no place for a fact, by its name or in the primitive
/// form, for a program that knows the view by its stored claim as for the one
/// that wrote it.
#[dialog_common::test]
async fn it_refuses_a_fact_of_a_stored_views_relation() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Asking::new(&branch, &env)?;
    author.write(TITLED).await?;
    author.write(PAGE).await?;
    let reader = Asking::new(&branch, &env)?;
    let named = r#"(assert (i:2 :item/page {:html "Eggs"}))"#;
    let primitive = "(assert (:memory claim-one {:the :concept.item/page :of i:2 \
                     :is {:html \"Eggs\"}}))";
    let programs = [&author, &reader].into_iter();
    for (program, text) in programs.flat_map(|program| [(program, named), (program, primitive)]) {
        let checked = check_on(&program.analyzer, &branch, text, &env).await?;
        let refused: Vec<_> = checked
            .refusals()
            .filter_map(|said| said.refusal.as_ref())
            .collect();
        assert!(
            matches!(refused.as_slice(), [Error::Derived(derived)] if derived.relation == ":item/page"),
            "{refused:?}"
        );
    }
    Ok(())
}

/// The claim a view brought stands in the way of none an author writes, of
/// whatever type: what that holds is asked by it, for the program that wrote it
/// and for one that knows the branch alone. What it does not hold is still
/// asked of the view.
#[dialog_common::test]
async fn it_asks_by_a_claim_of_another_type_written_after_the_view() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let whole = "(select (i:1 :item/page ?page))";
    for (at, (written, asked, own)) in [
        ("any", PAGED, true),
        ("any", whole, true),
        ("{:html any :note (option text)}", PAGED, true),
        ("text", whole, false),
        ("text", PAGED, true),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo.branch(format!("b{at}")).open().perform(&env).await?;
        let mut author = Asking::new(&branch, &env)?;
        author.write(TITLED).await?;
        author.write(PAGE).await?;
        author.write(r#"(assert (i:1 :item/title "Milk"))"#).await?;
        let mut other = Asking::new(&branch, &env)?;
        let claim = format!("(concept :item/page :the app.item/page :as {written})");
        other.write(&claim).await?;
        match written {
            "text" => other.write(r#"(assert (i:1 :item/page "Page"))"#).await?,
            _ => other.write(PAGE).await?,
        }
        let reader = Asking::new(&branch, &env)?;
        for program in [&other, &reader] {
            let checked = program.check(asked).await?;
            let mut rows = Vec::new();
            for form in answer(&branch, &checked, &env).await.forms {
                rows.extend(form.answered?.iter().map(ToString::to_string));
            }
            let shows = if own { "Milk" } else { "Page" };
            assert!(
                matches!(rows.as_slice(), [row] if row.contains(shows)),
                "{written} {asked}: {rows:?}"
            );
        }
    }
    Ok(())
}

/// A claim another program writes of the name later is what the name means to
/// whoever reads both, and the view is of its relation once that program
/// writes it.
#[dialog_common::test]
async fn it_asks_by_the_claim_written_after_the_view() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Asking::new(&branch, &env)?;
    author.write(TITLED).await?;
    author.write(PAGE).await?;
    author.write(r#"(assert (i:1 :item/title "Milk"))"#).await?;
    let mut other = Asking::new(&branch, &env)?;
    other
        .write(&format!(
            "(concept :item/page :the app.item/page :as {{:html any}})\n{PAGE}"
        ))
        .await?;
    let reader = Asking::new(&branch, &env)?;
    let checked = reader.check(PAGED).await?;
    let taken: Vec<_> = checked.taken().iter().map(|taken| &taken.claim).collect();
    assert_eq!(taken.len(), 1, "{taken:?}");
    assert!(taken[0].contains("app.item/page"), "{taken:?}");
    assert_eq!(reader.drawn(PAGED).await?.len(), 1);
    assert_eq!(reader.drawn(PAGED).await?, other.drawn(PAGED).await?);
    // The program that wrote the view first goes on asking for its own.
    assert_eq!(reader.drawn(PAGED).await?, author.drawn(PAGED).await?);
    Ok(())
}

/// A form says which way it was turned into rules once there is another: one
/// of a later release is answered whole, and the page is told that. One of
/// this way, and one with a key no release knows yet, are drawn.
#[dialog_common::test]
async fn it_says_that_a_newer_release_wrote_a_view() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for (at, (key, value, drawn)) in [
        ("version", Value::UnsignedInt(1), true),
        ("other", Value::UnsignedInt(2), true),
        ("version", Value::UnsignedInt(2), false),
        ("version", Value::Float(2.5), false),
    ]
    .into_iter()
    .enumerate()
    {
        let branch = repo.branch(format!("b{at}")).open().perform(&env).await?;
        let mut author = Program::open(&branch, &env).await?;
        let view = author
            .write("(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))")
            .await?;
        author.write(FACTS).await?;
        let rule = stored(&view, "app.list/view")?;
        let written = form(&view)?;
        let Value::Composite(held) = &written else {
            bail!("a form is a map");
        };
        let added = (Value::String(key.into()), value.clone());
        let entries = held.entries().chain([added]);
        let mut changes = Changes::new();
        beside(&rule, &written)?.retract(&mut changes);
        beside(&rule, &Value::Composite(Composite::map(entries)?))?.assert(&mut changes);
        arrive(&branch, &env, changes).await?;

        let page = Program::open(&branch, &env).await?;
        let (rows, drew, said) = page.ask(SHOWN).await?;
        assert_eq!((rows.len(), drew), (1, drawn), "{key} {value:?}: {said:?}");
        match drawn {
            true => assert!(said.is_empty(), "{said:?}"),
            false => assert!(
                matches!(&said[..], [said] if said.contains("a newer release")),
                "{said:?}"
            ),
        }
    }
    Ok(())
}

/// A page that follows [`SHOWN`], drawn as HTML text.
struct Page {
    followed: Followed,
    /// The view on the page. `None` where a select no view is drawn for is
    /// shown by its answers, `rows`.
    drawn: Option<(Mount, HtmlMount<StringHost>)>,
    rows: Vec<String>,
}

/// What one poll did to a [`Page`].
#[derive(Debug, PartialEq)]
enum Did {
    Nothing,
    /// The edits made to the view on it.
    Edited(usize),
    /// Drawn from nothing.
    Drawn,
    /// Shown by its answers.
    Told,
}

impl Page {
    async fn open<E: Writer>(program: &Program<'_, E>, text: &str) -> Result<Page> {
        let live = Live::from(program.branch);
        let followed = live.follow(&program.analyzer, text, program.env).await?;
        Ok(Page {
            followed,
            drawn: None,
            rows: Vec::new(),
        })
    }

    async fn poll<E: Reader>(&mut self, env: &E) -> Result<Did> {
        Ok(match self.followed.poll(env).await? {
            Shown::Unchanged => Did::Nothing,
            Shown::Rows(rows) => {
                self.drawn = None;
                self.rows = rows.iter().map(ToString::to_string).collect();
                Did::Told
            }
            Shown::Drawn { places, frame } => {
                let mut mount = Mount::new(places.chains().to_vec())?;
                let mut html = HtmlMount::new(StringHost::default(), *places)?;
                html.apply(&mount.apply(frame)?)?;
                self.drawn = Some((mount, html));
                self.rows.clear();
                Did::Drawn
            }
            Shown::Changed(frame) => {
                let (mount, html) = self.drawn.as_mut().context("a view to change")?;
                let edits = mount.apply(frame)?;
                html.apply(&edits)?;
                Did::Edited(edits.len())
            }
        })
    }

    fn html(&self) -> String {
        let drawn = self.drawn.as_ref();
        drawn.map_or(String::new(), |(_, html)| html.host().html())
    }

    fn said(&self) -> Vec<&str> {
        let said = self.followed.said().iter();
        said.map(|said| said.message.as_str()).collect()
    }
}

/// What a page opened now by a program that knows no view shows.
async fn afresh<E: Writer>(branch: &Branch, env: &E) -> Result<(String, Vec<String>)> {
    let mut page = Page::open(&Program::open(branch, env).await?, SHOWN).await?;
    page.poll(env).await?;
    Ok((page.html(), page.rows))
}

/// Views of a list, and one of an item, that differ from [`VIEWS`].
const HEADED: &str = "(view/html (?l :list/view [:h2 ?n]) (?l :list/name ?n))";
const BOLD: &str = "(view/html (?i :item/view [:li [:b ?t]]) (?i :item/title ?t))";

/// A page open before any view is there shows each that syncs in, the one that
/// replaces it, one placed in it that changes, and none once it is
/// retracted: what is on it is always what a page opened then shows. A fact
/// that changes is one edit, before and after.
#[dialog_common::test]
async fn it_follows_a_view_through_every_sync() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(FACTS).await?;
    let (env, branch) = origin.replica().await?;
    let mut page = Page::open(&Program::open(&branch, &env).await?, SHOWN).await?;
    assert_eq!(page.poll(&env).await?, Did::Told);
    assert!(page.rows.is_empty(), "{:?}", page.rows);

    let title = |title: &str| format!("(assert (i:1 :item/title \"{title}\"))");
    let steps = [
        (VIEWS.to_string(), Did::Drawn),
        (title("Oat milk"), Did::Edited(1)),
        // The view of an item, which the list's places.
        (BOLD.to_string(), Did::Drawn),
        // It shows no item, only the name: another row stands for another name.
        (title("Rye"), Did::Edited(2)),
        (HEADED.to_string(), Did::Drawn),
        // An item is on the page no more.
        (title("Bread"), Did::Nothing),
        (
            r#"(assert (l:1 :list/name "Shopping"))"#.into(),
            Did::Edited(1),
        ),
    ];
    let mut last = None;
    for (text, did) in steps {
        let written = author.write(&text).await?;
        last = stored(&written, "app.list/view").ok().or(last);
        sync(&origin, &branch, &env).await?;
        assert_eq!(page.poll(&env).await?, did, "{text}");
        assert_eq!(page.html(), afresh(&branch, &env).await?.0, "{text}");
        assert!(!page.html().is_empty(), "{text}");
        assert_eq!(page.poll(&env).await?, Did::Nothing, "{text}");
        assert!(page.said().is_empty(), "{:?}", page.said());
    }
    assert_eq!(page.html(), "<h2>Shopping</h2>");

    author
        .write(&format!("(uninstall {})", last.context("a view")?))
        .await?;
    sync(&origin, &branch, &env).await?;
    assert_eq!(page.poll(&env).await?, Did::Told);
    assert!(page.html().is_empty() && page.rows.is_empty());
    Ok(())
}

/// The view a page's own program defines gives way to one that another
/// device stores later, with a warning that says which stand. The program
/// started again stores nothing, so the newer view stays until it is
/// uninstalled.
#[dialog_common::test]
async fn it_follows_the_newest_view_over_its_own_programs() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(FACTS).await?;
    let (env, branch) = origin.replica().await?;
    let mut own = Program::open(&branch, &env).await?;
    own.write(VIEWS).await?;
    let mut page = Page::open(&own, SHOWN).await?;
    assert_eq!(page.poll(&env).await?, Did::Drawn);
    let first = page.html();
    assert!(first.starts_with("<section>"), "{first}");
    assert_eq!(page.poll(&env).await?, Did::Nothing);

    // The other device has seen that one when it stores its own. Of two stored
    // at once either may be the last, the same one on every replica.
    let pushed = branch.push().perform(&env).await?;
    pushed.context("the page's program pushes")?;
    let pulled = (origin.branch.pull(Download::MinimalRanges)).perform(&origin.writer);
    pulled.await?.context("the other device pulls")?;
    // A program of its own, so the first view stays beside this one.
    let mut other = Program::open(&origin.branch, &origin.writer).await?;
    let headed = other.write(HEADED).await?;
    sync(&origin, &branch, &env).await?;
    assert_eq!(page.poll(&env).await?, Did::Drawn);
    assert_eq!(page.html(), "<h2>Groceries</h2>");
    assert_eq!(page.said().len(), 1, "{:?}", page.said());

    // The app starts again and applies the view it has always had. It is stored
    // already, so nothing is written and the newer one stays, on the open page
    // and on one opened after.
    let head = branch.revision();
    let mut again = Program::open(&branch, &env).await?;
    again.write(VIEWS).await?;
    assert_eq!(branch.revision(), head, "nothing new is written");
    assert_eq!(page.poll(&env).await?, Did::Nothing);
    let mut reloaded = Page::open(&again, SHOWN).await?;
    assert_eq!(reloaded.poll(&env).await?, Did::Drawn);
    assert_eq!(page.html(), "<h2>Groceries</h2>");
    assert_eq!(page.html(), reloaded.html());
    assert_eq!(page.html(), afresh(&branch, &env).await?.0);

    // The older one is drawn once the newer is uninstalled.
    let headed = stored(&headed, "app.list/view")?;
    again.write(&format!("(uninstall {headed})")).await?;
    assert_eq!(page.poll(&env).await?, Did::Drawn);
    assert_eq!(reloaded.poll(&env).await?, Did::Drawn);
    assert_eq!((page.html(), reloaded.html()), (first.clone(), first));
    assert_eq!(page.html(), afresh(&branch, &env).await?.0);
    Ok(())
}

/// Whatever another device stores last for the view on a page, a rule that
/// gives no markup, a form that is another rule's or one the page's policy
/// refuses, the page goes on: it shows the last view that it can draw, says
/// why, and a fact that changes is still one edit.
#[dialog_common::test]
async fn it_goes_on_beside_what_it_cannot_draw() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(FACTS).await?;
    author.write(HEADED).await?;
    let (env, branch) = origin.replica().await?;
    let mut page = Page::open(&Program::open(&branch, &env).await?, SHOWN).await?;
    assert_eq!(page.poll(&env).await?, Did::Drawn);

    let rows = "(rule (deduce (?l :list/view {:name ?n :items [... (distinct {:title ?t})]}))
                  (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))";
    let sums = "(rule (deduce (?l :list/view {:name ?n :many (count ?i)}))
                  (?l :list/name ?n) (?i :item/list ?l))";
    let plain = "(rule (deduce (?l :list/view {:html ?n})) (?l :list/name ?n))";
    // Of another program's policy: this page's takes no script.
    let evil = r#"(view/html (?l :list/view [:script ?n]) (?l :list/name ?n))"#;
    let loose = CLAIMS.replace(
        ":the app.list/view :as {:html any}",
        ":the app.list/view :as any",
    );
    for (text, policies, title) in [
        (rows, dialog_html::policies(), "Rows"),
        (sums, dialog_html::policies(), "Sums"),
        (plain, dialog_html::policies(), "Plain"),
        (evil, Policies::new().with("ui", Careless), "Evil"),
    ] {
        let mut other = Program::open(&origin.branch, &origin.writer).await?;
        other.analyzer = Analyzer::new()?.with_policies(policies);
        other.write(&loose).await?;
        other.write(text).await?;
        sync(&origin, &branch, &env).await?;
        assert_eq!(page.poll(&env).await?, Did::Nothing, "{text}");
        assert_eq!(page.said().len(), 1, "{:?}", page.said());
        author
            .write(&format!("(assert (l:1 :list/name \"{title}\"))"))
            .await?;
        sync(&origin, &branch, &env).await?;
        assert_eq!(page.poll(&env).await?, Did::Edited(1), "{text}");
        assert_eq!(page.html(), format!("<h2>{title}</h2>"));
        assert_eq!(page.html(), afresh(&branch, &env).await?.0);
    }
    Ok(())
}
/// A view that reads a shape whose rows are records is drawn by a program that
/// knows neither.
#[dialog_common::test]
async fn it_draws_a_view_of_rows_that_are_records() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    author
        .write(
            "(concept :list/rows :the app.list/rows :as any)
                (rule (deduce (?l :list/rows {:name ?n :items [... (distinct {:title ?t})]}))
                  (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))",
        )
        .await?;
    author
        .write("(view/html (?l :list/view [:p ?n]) (?l :list/rows {:name ?n}))")
        .await?;
    let reader = Program::open(&branch, &env).await?;
    let (rows, drawn, said) = reader.ask(SHOWN).await?;
    assert!(drawn && said.is_empty(), "{said:?}");
    assert_eq!(rows, [r#"(l:1 :list/view {:html [:p "Groceries"]})"#]);
    Ok(())
}

/// A page whose select is written by a macro that another device takes away
/// goes on with the view it shows, and says why.
#[dialog_common::test]
async fn it_keeps_its_view_where_its_select_is_refused_later() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(FACTS).await?;
    author.write(HEADED).await?;
    let by = "(deduce {:when #{(?f :syntax-form `(app/show ?l ?html))}
                       :assert #{(?f :syntax-expansion* `(select (?l :list/view {:html ?html})))}})";
    author.write(by).await?;
    let (env, branch) = origin.replica().await?;
    let mut page = Page::open(&Program::open(&branch, &env).await?, "(app/show l:1 ?html)").await?;
    assert_eq!(page.poll(&env).await?, Did::Drawn);
    assert_eq!(page.html(), "<h2>Groceries</h2>");

    let macros = Selector::new().the("dialog.rule/operator".parse::<Relation>()?);
    let macros = origin.branch.claims().select(macros);
    let macros: Vec<_> = macros.perform(&origin.writer).await?.try_collect().await?;
    let [stored] = macros.as_slice() else {
        bail!("one macro");
    };
    let stored = stored.to_owned()?.of;
    author.write(&format!("(uninstall {stored})")).await?;
    let mut other = Program::open(&origin.branch, &origin.writer).await?;
    other
        .write("(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))")
        .await?;
    sync(&origin, &branch, &env).await?;
    assert_eq!(page.poll(&env).await?, Did::Nothing);
    assert!(
        page.said()
            .iter()
            .any(|said| said.contains("keeps the view")),
        "{:?}",
        page.said()
    );
    author
        .write(r#"(assert (l:1 :list/name "Shopping"))"#)
        .await?;
    sync(&origin, &branch, &env).await?;
    assert_eq!(page.poll(&env).await?, Did::Edited(1));
    assert_eq!(page.html(), "<h2>Shopping</h2>");
    Ok(())
}

/// A count beside rows that send a command naming their item counts the
/// titles of this list, for its author and for another program.
#[dialog_common::test]
async fn it_counts_beside_rows_that_name_their_item() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    author
        .write(r#"(assert (l:2 :list/name "Market")) (assert (i:3 :item/list l:2 :item/title "Nails"))"#)
        .await?;
    author
        .write(
            r#"(view/html (?l :list/view [:section [:p (count ?t)] [:nav ... (distinct [:a ?t])]
                 [:ul ... (distinct [:li ?t [:button {:onclick (:item/check! {:item ?i})} "Done"]])]])
               (?l :list/name _) (?i :item/list ?l) (?i :item/title ?t))"#,
        )
        .await?;
    let reader = Program::open(&branch, &env).await?;
    for program in [&author, &reader] {
        let (rows, drawn, said) = program
            .ask("(select (l:2 :list/view {:html ?html}))")
            .await?;
        assert!(drawn && said.is_empty(), "{said:?}");
        let [row] = rows.as_slice() else {
            bail!("one list: {rows:?}");
        };
        assert!(
            row.contains("[:p 1] [:nav [:a \"Nails\"]] [:ul [:li"),
            "{row}"
        );
    }
    Ok(())
}

/// A page that shows a rule's value as data, since no form stands beside the
/// rule, draws the view once a program applies it: the rule is there already,
/// and only its form is new.
#[dialog_common::test]
async fn it_draws_a_view_whose_form_comes_after_its_rule() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    let written = author.write(HEADED).await?;
    let mut changes = Changes::new();
    beside(&stored(&written, "app.list/view")?, &form(&written)?)?.retract(&mut changes);
    arrive(&branch, &env, changes).await?;

    let mut page = Page::open(&Program::open(&branch, &env).await?, SHOWN).await?;
    assert_eq!(page.poll(&env).await?, Did::Told);
    assert_eq!(page.rows.len(), 1, "{:?}", page.rows);
    let mut again = Program::open(&branch, &env).await?;
    again.write(HEADED).await?;
    assert_eq!(page.poll(&env).await?, Did::Drawn);
    assert_eq!(page.html(), "<h2>Groceries</h2>");
    Ok(())
}

/// Whatever three programs define, retract and change, and however many of it
/// a poll takes at once, an open page shows what one opened then does.
#[dialog_common::test]
async fn it_shows_what_a_page_opened_now_shows() -> Result<()> {
    let list = "(?l :list/name _) (?i :item/list ?l)";
    let views = [
        HEADED.to_string(),
        BOLD.to_string(),
        "(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))".into(),
        format!(
            "(view/html (?l :list/view [:section [:p (count ?i)] [:ul ... (distinct [:li ?t])]])
               {list} (?i :item/title ?t))"
        ),
        format!(
            "(view/html (?l :list/view [:ul ... (distinct ?row)]) {list} (?i :item/view {{:html ?row}}))"
        ),
        "(view/html (?i :item/view [:li ?t]) (?i :item/title ?t))".into(),
        // Not a view, and one that the policy of the page refuses.
        "(rule (deduce (?l :list/view {:html ?n})) (?l :list/name ?n))".into(),
        "(view/html (?l :list/view [:script ?n]) (?l :list/name ?n))".into(),
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    for seed in 1..=20u64 {
        let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut pick = |of: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % of as u64) as usize
        };
        let branch = repo.branch(format!("seed{seed}")).open();
        let branch = branch.perform(&env).await?;
        let mut programs = Vec::new();
        for _ in 0..2 {
            programs.push(Program::open(&branch, &env).await?);
        }
        let mut careless = Program::open(&branch, &env).await?;
        careless.analyzer = Analyzer::new()?.with_policies(Policies::new().with("ui", Careless));
        careless.write(CLAIMS).await?;
        programs.push(careless);
        programs[0].write(FACTS).await?;
        let mut pages = vec![Page::open(&programs[0], SHOWN).await?];
        let mut said = Vec::new();
        for step in 0..16 {
            let text = match pick(8) {
                0..=3 => views[pick(views.len())].clone(),
                4 => format!("(assert (i:1 :item/title \"Title {step}\"))"),
                5 => format!("(assert (l:1 :list/name \"Name {step}\"))"),
                6 => format!("(assert (i:{step} :item/list l:1 :item/title \"New {step}\"))"),
                _ => {
                    let rules = said_of(&branch, &env, "dialog.rule/derives").await?;
                    match rules.is_empty() {
                        true => continue,
                        false => format!("(uninstall {})", rules[pick(rules.len())]),
                    }
                }
            };
            // A program may refuse one, a view its page's policy does not take.
            if programs[pick(3)].write(&text).await.is_ok() {
                said.push(text);
            }
            if step == 6 {
                pages.push(Page::open(&programs[1], SHOWN).await?);
            }
            if pick(4) == 0 {
                continue;
            }
            let fresh = afresh(&branch, &env).await?;
            for page in &mut pages {
                page.poll(&env).await?;
                let shown = (page.html(), page.rows.clone());
                assert_eq!(shown, fresh, "seed {seed}, after {said:#?}");
            }
        }
    }
    Ok(())
}

/// What an embedder draws of its own whatever is written to the space: a view
/// its program is told and never applies, kept by [`Live::watch`]. Another's
/// view of the same relation, stored before or after, does not take its place,
/// on the open page or on one opened again, and nothing of it is stored.
#[dialog_common::test]
async fn it_keeps_a_view_the_embedder_never_stores() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut author = Program::open(&branch, &env).await?;
    author.write(FACTS).await?;
    let mut embedder = Program::open(&branch, &env).await?;
    let told = embedder.check(HEADED).await?;
    embedder.analyzer.applied(&told);
    assert!(
        said_of(&branch, &env, "dialog.rule/derives")
            .await?
            .is_empty()
    );

    let mut leveled = Live::from(&branch).watch(&embedder.subscribed(SHOWN).await?)?;
    let mut mount = Mount::new(leveled.chains().to_vec())?;
    mount.apply(leveled.poll(&env).await?)?;
    author
        .write("(view/html (?l :list/view [:h1 ?n]) (?l :list/name ?n))")
        .await?;
    assert!(mount.apply(leveled.poll(&env).await?)?.is_empty());
    let own = r#"(l:1 :list/view {:html [:h2 "Groceries"]})"#;
    assert_eq!(embedder.ask(SHOWN).await?.0, [own]);

    // The facts it shows are the space's.
    author
        .write(r#"(assert (l:1 :list/name "Shopping"))"#)
        .await?;
    assert_eq!(mount.apply(leveled.poll(&env).await?)?.len(), 1);

    // Followed, the same select shows the space's view.
    let mut page = Page::open(&embedder, SHOWN).await?;
    page.poll(&env).await?;
    assert_eq!(page.html(), "<h1>Shopping</h1>");
    Ok(())
}

/// Two lists side by side, the second of what a recursion answers, which the
/// test makes fail as blocks out of reach would. The poll that fails for the
/// second keeps what the first said, and the next poll that does not fail
/// tells it. A receiver that joined between the two by a snapshot holds that
/// change already: its mount refuses the frame and takes a snapshot again.
#[dialog_common::test]
async fn it_tells_later_what_one_list_said_while_another_failed() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("halves").open().perform(&env).await?;
    let mut program = Program::open(&branch, &env).await?;
    program
        .write("(concept :list/step :the app.list/step :as integer)")
        .await?;
    program.write(FACTS).await?;
    program.write("(assert (l:1 :list/step* 1))").await?;
    let climb = r#"(rule (deduce (?l :list/step* ?m)) (?l :list/step* ?n) (?n < 3)
  ({:of ?n :with 1} math-sum ?m))"#;
    let climbing = program.write(climb).await?;
    let climbing = climbing.steps().iter().find_map(|step| match step {
        Step::Deduce(rule) => Some(rule.this()),
        _ => None,
    });
    let climbing = climbing.context("the rule that climbs")?;
    let halves = r#"(view/html (?l :list/view [:div [:h2 ... (distinct [:b ?t])] [:ul ... (distinct [:li ?n])]])
  (?l :list/name _) (?l :list/name ?t) (?l :list/step* ?n))"#;
    program.write(halves).await?;

    let mut page = Page::open(&program, SHOWN).await?;
    assert_eq!(page.poll(&env).await?, Did::Drawn);
    let mut watched = Live::from(&branch).watch(&program.subscribed(SHOWN).await?)?;
    let mut there = Mount::new(watched.chains().to_vec())?;
    there.apply(watched.poll(&env).await?)?;

    fail_recursion(&branch, "app.list/step");
    program
        .write(r#"(assert (l:1 :list/name "Later")) (assert (l:1 :list/step* 0))"#)
        .await?;
    assert!(page.poll(&env).await.is_err());
    assert!(watched.poll(&env).await.is_err());
    let mut late = Mount::new(watched.chains().to_vec())?;
    late.apply(watched.snapshot()?)?;

    program.write(&format!("(uninstall {climbing})")).await?;
    page.poll(&env).await?;
    assert_eq!(page.html(), afresh(&branch, &env).await?.0);
    assert!(page.html().contains("Later"), "{}", page.html());

    let frame = watched.poll(&env).await?;
    assert!(!there.apply(frame.clone())?.is_empty());
    let refused = late.apply(frame);
    assert!(
        matches!(refused, Err(MountError::Generation { .. })),
        "{refused:?}"
    );
    late.apply(watched.snapshot()?)?;
    Ok(())
}

/// A host drops a poll at each place it can wait, while another view of the
/// list and another name are on their way. The next poll shows both.
#[dialog_common::test]
async fn it_shows_after_a_dropped_poll_what_that_poll_had_read() -> Result<()> {
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(FACTS).await?;
    author.write(VIEWS).await?;
    // Enough beside the page that its rows are in blocks of their own.
    let others: String = (0..1_500)
        .map(|at| format!("(assert (o:{at} :item/list l:2 :item/title \"Other {at}\"))"))
        .collect();
    author.write(&others).await?;
    let (env, branch) = origin.replica().await?;
    let mut page = Page::open(&Program::open(&branch, &env).await?, SHOWN).await?;
    page.poll(&env).await?;
    for waits in 0.. {
        // The rows take more reads than the view does.
        let view = format!(
            "(view/html (?l :list/view [:div [:h2 \"{waits} \" ?n] [:ul ... (distinct [:li ?t])]])
               (?l :list/name ?n) (?i :item/list ?l) (?i :item/title ?t))"
        );
        let facts = format!(
            "(assert (l:1 :list/name \"Name {waits}\"))
             (assert (new:{waits} :item/list l:1 :item/title \"Item {waits}\"))"
        );
        author.write(&view).await?;
        author.write(&facts).await?;
        sync(&origin, &branch, &env).await?;

        let late = Counting::new(env.clone()).late();
        let ended = {
            let mut poll = pin!(page.poll(&late));
            let mut waited = 0;
            poll_fn(|context| match poll.as_mut().poll(context) {
                Poll::Ready(did) => Poll::Ready(Some(did)),
                Poll::Pending if waited == waits => Poll::Ready(None),
                Poll::Pending => {
                    waited += 1;
                    Poll::Pending
                }
            })
            .await
        };
        let ended = ended.transpose()?.is_some();
        if !ended {
            page.poll(&env).await?;
        }
        let html = page.html();
        assert_eq!(
            html,
            afresh(&branch, &env).await?.0,
            "dropped after {waits} waits"
        );
        for shown in [
            format!("<h2>{waits} Name {waits}</h2>"),
            format!("Item {waits}<"),
        ] {
            assert!(html.contains(&shown), "{shown}: {html}");
        }
        assert_eq!(page.poll(&env).await?, Did::Nothing);
        if ended {
            assert!(waits > 3, "{waits} waits");
            break;
        }
    }
    Ok(())
}

/// A warning goes with what it warned of: of two views one is uninstalled
/// between the check and the first poll, which finds the one that is drawn
/// alone.
#[dialog_common::test]
async fn it_stops_warning_of_a_view_that_went_before_the_first_poll() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let branch = repo.branch("warned").open().perform(&env).await?;
    let mut program = Program::open(&branch, &env).await?;
    program.write(FACTS).await?;
    let first = stored(&program.write(HEADED).await?, "app.list/view")?;
    let second = HEADED.replace(":h2", ":h3");
    // A program of its own, so the first view stays beside this one.
    let mut other = Program::open(&branch, &env).await?;
    other.write(&second).await?;
    let mut page = Page::open(&Program::open(&branch, &env).await?, SHOWN).await?;
    assert_eq!(page.said().len(), 1, "{:?}", page.said());
    program.write(&format!("(uninstall {first})")).await?;
    page.poll(&env).await?;
    assert_eq!(page.said(), Vec::<&str>::new());
    assert_eq!(page.html(), afresh(&branch, &env).await?.0);
    Ok(())
}

/// The rows of the one list that `rows`, the answer of a select of a view,
/// holds, each as text.
fn listed(rows: &[Syntax]) -> Result<Vec<String>> {
    fn list(tree: &Syntax) -> Option<&[Syntax]> {
        match tree {
            Syntax::Tuple(items) => match items.first() {
                Some(tag) if tag.to_string() == ":ul" => Some(&items[1..]),
                _ => items.iter().find_map(list),
            },
            Syntax::Map(entries) => entries.iter().find_map(|(_, entry)| list(entry)),
            Syntax::Application(_, operand) => operand
                .items
                .iter()
                .chain(operand.terms.values())
                .find_map(list),
            _ => None,
        }
    }
    let [row] = rows else {
        bail!("one page: {rows:?}");
    };
    let rows = list(row).with_context(|| format!("a list: {row}"))?;
    Ok(rows.iter().map(ToString::to_string).collect())
}

/// What an element shows tells no row apart while the element is left out: a
/// set holds what a list with a row for each item holds, each row once. So for
/// the program that wrote the view, for one that synced it and for one that
/// only reads what is stored, after every one of a run of writes, on a page
/// kept as on one opened now.
#[dialog_common::test]
async fn it_tells_no_row_apart_by_what_is_not_drawn() -> Result<()> {
    const NOTED: &str = "
(concept :z/o :the app.z/o :as text) (concept :z/p :the app.z/p :as text)
(concept :z/q :the app.z/q :as text) (concept :z/tag :the app.z/tag :as text)
(concept :z/set :the app.z/set :as {:html any}) (concept :z/each :the app.z/each :as {:html any})";
    const READS: &str = "(?l :list/name _) (?i :item/list ?l) (?i :item/title ?t)
  (?i :z/o (option ?o)) (?i :z/p (option ?p)) (?i :z/q (option ?q))";
    let rows = [
        "[:li ?t (option [:em ?o ?p])]",
        "[:li (option [:em ?p ?o]) ?t]",
        "[:li ?t (option [:em ?o (option [:b ?p])])]",
        "[:li ?t (option [:em ?o (option [:b ?p (option [:i ?q])])])]",
        "[:li ?t (option [:em ?o (option ?p)])]",
        "[:li ?t (option [:em {:class ?p} ?o])]",
        "[:li ?t (option [:em {:title (option [\"by \" ?p ?q])} ?o])]",
        "[:li {:title (option [\"by \" ?o ?p])} ?t]",
        "[:li ?t (option [:i {:title ?i} [:em ?o]])]",
        "[:li ?t (option [:button {:onclick (:item/check! {:item ?i})} ?o])]",
        "[:li ?t [:button {:onclick (option (:item/remark! {:item ?i :note ?o}))} \"x\"]]",
        "[:li ?t (option [:em ?o ?p]) (option [:b ?p ?q])]",
        "[:li ?t (option [:em ?o ?p]) (option ?p)]",
        "[:li (option [:em ?o ?p]) ?t (option [:b ?q])]",
        "[:li ?t (option [:em ?o ?p]) (option [:b ?o])]",
        "[:li ?t (option [:i ?o (option [:em ?p ?q])])]",
        "[:li ?t [:i {:title ?i} (option [:em ?o ?p])]]",
    ];
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let mut wrong = Vec::new();
    for (at, row) in rows.into_iter().enumerate() {
        let branch = repo.branch(format!("undrawn{at}")).open().perform(&env);
        let branch = branch.await?;
        let mut author = Program::open(&branch, &env).await?;
        author.write(NOTED).await?;
        author
            .write(
                "(concept :item/check :the app.item/check :as {:item entity})
(concept :item/remark :the app.item/remark :as {:item entity :note text})",
            )
            .await?;
        author
            .write(&format!(
                "(view/html (?l :z/set [:ul ... (distinct {row})]) {READS})
(view/html (?l :z/each [:ul ... (distinct [:p {{:id ?i}} {row}])]) {READS})
(assert (l:9 :list/name \"Shop\"))
(assert (e:1 :item/list l:9 :item/title \"T0\" :z/o \"a\" :z/p \"a\"))
(assert (e:2 :item/list l:9 :item/title \"T0\" :z/p \"b\" :z/q \"a\"))
(assert (e:3 :item/list l:9 :item/title \"T0\"))"
            ))
            .await
            .with_context(|| row.to_string())?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(NOTED).await?;
        // One with no page to draw on is answered what is stored.
        let mut plain = Program {
            branch: &branch,
            analyzer: Analyzer::new()?,
            env: &env,
        };
        plain.write(CLAIMS).await?;
        plain.write(NOTED).await?;
        let set = "(select (l:9 :z/set ?v))";
        let mut kept = [
            Page::open(&author, set).await?,
            Page::open(&reader, set).await?,
        ];
        let mut state = at as u64 + 1;
        let mut next = |below: u64| {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (state >> 33) % below
        };
        for step in 0..8 {
            let item = next(3) + 1;
            let field = ["z/o", "z/p", "z/q", "item/title", "item/list"][next(5) as usize];
            let value = match field {
                "item/list" => "l:9".to_string(),
                "item/title" => format!("\"T{}\"", next(2)),
                _ => format!("\"{}\"", ["a", "b"][next(2) as usize]),
            };
            let word = match next(3) == 0 {
                true => "retract",
                false => "assert",
            };
            // What is there first is read before anything is written.
            let write = format!("({word} (e:{item} :{field} {value}))");
            if step > 0 {
                author.write(&write).await?;
            }
            let mut answers = Vec::new();
            for program in [&author, &reader, &plain] {
                let each = listed(&program.rows("(select (l:9 :z/each ?v))").await?)?;
                // Each without what names its item.
                let inner = |held: &String| {
                    let row = held
                        .split_once("} ")
                        .and_then(|(_, row)| row.strip_suffix(']'));
                    row.map(|row| row.replace("'(", "("))
                        .with_context(|| format!("a row of an item: {held}"))
                };
                let mut expected = each.iter().map(inner).collect::<Result<Vec<_>>>()?;
                expected.sort();
                expected.dedup();
                // A handler is stored as the form it sends, quoted.
                let shown = listed(&program.rows(set).await?)?;
                let shown: Vec<String> = shown.iter().map(|row| row.replace("'(", "(")).collect();
                let mut held = shown.clone();
                held.sort();
                if held != expected {
                    wrong.push(format!(
                        "{row}, step {step} {write}: {shown:?}, not {expected:?}"
                    ));
                }
                answers.push(shown);
            }
            if answers[0] != answers[1] || answers[0] != answers[2] {
                wrong.push(format!(
                    "{row}, step {step} {write}: programs differ, {answers:?}"
                ));
            }
            let mut fresh = Page::open(&reader, set).await?;
            fresh.poll(&env).await?;
            let fresh = fresh.html();
            for page in &mut kept {
                page.poll(&env).await?;
                if page.html() != fresh {
                    let html = page.html();
                    wrong.push(format!(
                        "{row}, step {step} {write}: kept {html}, now {fresh}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {}", wrong.len(), wrong.join("\n"));
    Ok(())
}

/// A page that shows each list's view, which shows each item's.
const DEEP: &str = r#"
(concept :board/list :the app.board/list :as entity)
(concept :board/view :the app.board/view :as {:html any})
(view/html (?b :board/view [:main ... (distinct ?part)])
  (?b :board/list ?l) (?l :list/view {:html ?part}))
(assert (b:1 :board/list l:1))
"#;

/// What a stored view compiled to is kept from one check to the next, and a
/// view changed inside it is seen at any depth, though the rule of the view
/// between them, and its form, stay as they are: at once where it is written,
/// and on another replica once it is pulled. Each time what is shown is what
/// the author's own program shows, and going back shows the first again.
#[dialog_common::test]
async fn it_draws_a_view_changed_deep_inside_a_kept_one() -> Result<()> {
    const BOARD: &str = "(select (b:1 :board/view {:html ?html}))";
    let row = |item: &str| {
        let list = format!("[:section [:h1 \"Groceries\"] [:ul {item}]]");
        [format!("(b:1 :board/view {{:html [:main {list}]}})")]
    };
    const ITEM: &str = "(view/html (?i :item/view [:li ?t]) (?i :item/title ?t))";
    let origin = Origin::new().await?;
    let mut author = Program::open(&origin.branch, &origin.writer).await?;
    author.write(&format!("{VIEWS} {DEEP}")).await?;
    author.write(FACTS).await?;
    author.write("(retract (i:2 :item/list l:1))").await?;
    author.write(ITEM).await?;
    let (env, branch) = origin.replica().await?;
    let declared = "(concept :board/view :the app.board/view :as {:html any})";
    let plain = row(r#"[:li "Milk"]"#);
    let bold = row(r#"[:li [:b "Milk"]]"#);

    let mut last = None;
    for (item, shown) in [(None, &plain), (Some(BOLD), &bold), (Some(ITEM), &plain)] {
        if let Some(item) = item {
            // The view between them is stored as before.
            author.write(item).await?;
            sync(&origin, &branch, &env).await?;
        }
        for (branch, env) in [(&origin.branch, &origin.writer), (&branch, &env)] {
            // Twice, so that the second finds what the first kept.
            for _ in 0..2 {
                let text = format!("{declared} {BOARD}");
                let checked = Program::open(branch, env).await?.check(&text).await?;
                let subscribed = |step: &Step| matches!(step, Step::Subscribed(_));
                assert!(checked.steps().iter().any(subscribed));
                let mut rows = Vec::new();
                for form in answer(branch, &checked, env).await.forms {
                    rows.extend(form.answered?.iter().map(ToString::to_string));
                }
                assert_eq!(&rows, shown, "{item:?}, after {last:?}");
            }
        }
        last = item;
    }
    Ok(())
}

/// A rule that reads the entries of `app.part` by a key and derives `the` of
/// it, and an effect that writes `app.sent/key` of it where `app.sent/go` is.
fn keyed(the: &str) -> Result<(DeductiveRule, InductiveRule)> {
    let var = |name: &str| json!({ "?": { "name": name } });
    let key = json!({ "?": { "name": "k", "type": { "type": { "text": {} } } } });
    let entry = json!({
        "assert": { "the": { "domain": "app.part", "keyed": "dictionary" }, "cardinality": "many" },
        "where": { "of": var("e"), "is": var("v"), "key": key }
    });
    let go = json!({
        "assert": { "the": { "symbol:": "app.sent/go" }, "cardinality": "one" },
        "where": { "of": var("e"), "is": var("g") }
    });
    let head = |the: &str| {
        json!([{
            "attribute": { "the": the, "cardinality": "one" }, "of": var("e"), "is": var("k")
        }])
    };
    let deduced: DeduceDescriptor =
        serde_json::from_value(json!({ "deduce": head(the), "when": [entry] }))?;
    let induced: InduceDescriptor = serde_json::from_value(json!({
        "induce": { "assert": head("app.sent/key") }, "when": [entry, go]
    }))?;
    Ok((deduced.compile()?, induced.compile()?))
}

/// `value` with the variable for the key of each entry it reads, which is a
/// text, said to be an entity.
fn of_an_entity(value: &Value) -> Result<Value> {
    let Value::Composite(composite) = value else {
        return Ok(value.clone());
    };
    let items = || composite.items().map(|item| of_an_entity(&item));
    Ok(Value::Composite(match composite.kind() {
        CompositeKind::Map => {
            let name = Value::String("name".into());
            let entries = composite.entries().map(|(key, value)| {
                let value = match key == name {
                    true => {
                        let entity = Value::Symbol("/entity".parse()?);
                        Value::Composite(Composite::tuple([entity, value])?)
                    }
                    false => of_an_entity(&value)?,
                };
                Ok((key, value))
            });
            Composite::map(entries.collect::<Result<Vec<_>>>()?)?
        }
        CompositeKind::Tuple => Composite::tuple(items().collect::<Result<Vec<_>>>()?)?,
        CompositeKind::List => Composite::list(items().collect::<Result<Vec<_>>>()?)?,
        CompositeKind::Set => Composite::set(items().collect::<Result<Vec<_>>>()?)?,
    }))
}

/// The facts `rule` is stored as, and where: with the key it names an entity
/// where it is `bad`, under the name such a rule has, which no release writes
/// and a peer can.
fn stored_as(
    rule: impl Statement,
    (of, body): (Entity, Value),
    bad: bool,
) -> Result<(Changes, Entity)> {
    let mut stored = Changes::new();
    rule.assert(&mut stored);
    if !bad {
        return Ok((stored, of));
    }
    let other = of_an_entity(&body)?;
    assert_ne!(other, body, "the body says what the key is");
    let named = NamedDefinition::of(&other)?.entity().clone();
    let facts = stored.into_iter().map(|written| match written {
        Instruction::Assert(mut fact, cardinality) if fact.of == of => {
            fact.of = named.clone();
            if fact.is == body {
                fact.is = other.clone();
            }
            Instruction::Assert(fact, cardinality)
        }
        written => written,
    });
    Ok((facts.collect(), named))
}

/// A peer stores a rule, an effect or a rule for a view whose named key says
/// it is an entity (#2712), and another replica pulls it. That replica reads,
/// draws and writes as it did, what the bad rule would derive or write is not
/// there, the write the effect waits on lands, and `dialog.rule/invalid` names
/// the rule. The same rule and effect whose key says it is a text work, so
/// what is missing is missing for the key alone.
#[dialog_common::test]
async fn it_works_on_beside_a_pulled_rule_whose_key_says_it_is_an_entity() -> Result<()> {
    const MORE: &str = "(concept :part/key :the app.part-key/is :as text)
        (concept :sent/go :the app.sent/go :as text)
        (concept :sent/key :the app.sent/key :as text)
        (concept :rule/invalid :the dialog.rule/invalid :as text)";
    const ITEMS: &str = "(select (?i :item/view {:html ?html}))";
    const DERIVED: &str = "(select (l:1 :part/key ?key))";
    const SENT: &str = "(select (l:1 :sent/key ?key))";

    let (rule, effect) = keyed("app.part-key/is")?;
    let (view, _) = keyed("app.item/view")?;
    for (what, bad) in [
        ("rule", true),
        ("effect", true),
        ("view", true),
        ("rule", false),
        ("effect", false),
    ] {
        let origin = Origin::new().await?;
        let mut author = Program::open(&origin.branch, &origin.writer).await?;
        author.write(VIEWS).await?;
        author.write(FACTS).await?;
        let (list, items) = (author.ask(SHOWN).await?.0, author.ask(ITEMS).await?.0);
        assert_eq!((list.len(), items.len()), (1, 2));

        let (mut stored, of) = match what {
            "effect" => stored_as(effect.clone(), (effect.this(), effect.stored()), bad)?,
            _ => {
                let rule = if what == "view" { &view } else { &rule };
                stored_as(rule.clone(), (rule.this(), rule.stored()), bad)?
            }
        };
        let part = Value::String("one".into());
        let first: Relation = "app.part/first".parse()?;
        stored.associate(first, "l:1".parse()?, part, Cardinality::One);
        arrive(&origin.branch, &origin.writer, stored).await?;

        let (env, branch) = origin.replica().await?;
        let mut reader = Program::open(&branch, &env).await?;
        reader.write(MORE).await?;
        let named = reader.ask("(select (?rule :rule/invalid* ?why))").await?.0;
        match (bad, named.as_slice()) {
            (true, [named]) => assert!(named.contains(&of.to_string()), "{what}: {named}"),
            (false, []) => {}
            _ => bail!("{what}, bad: {bad}: {named:?}"),
        }
        for (text, shown) in [(SHOWN, &list), (ITEMS, &items)] {
            let (rows, drawn, said) = reader.ask(text).await?;
            assert!(drawn, "{what}: {said:?}");
            assert_eq!(&rows, shown, "{what}");
        }
        let derived = reader.ask(DERIVED).await?.0;
        let derives = what == "rule" && !bad;
        assert_eq!(derived.len(), usize::from(derives), "{what}: {derived:?}");

        reader.write(r#"(assert (l:2 :list/name "Other"))"#).await?;
        reader.write(r#"(assert (l:1 :sent/go "now"))"#).await?;
        let names = reader.ask("(select (?list :list/name ?name))").await?.0;
        assert_eq!(names.len(), 2, "{what}: {names:?}");
        let went = reader.ask("(select (?list :sent/go ?go))").await?.0;
        assert_eq!(went, [r#"(l:1 :sent/go "now")"#], "{what}");
        let sent = reader.ask(SENT).await?.0;
        let sends = what == "effect" && !bad;
        assert_eq!(sent.len(), usize::from(sends), "{what}: {sent:?}");
    }
    Ok(())
}
