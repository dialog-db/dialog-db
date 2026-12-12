//! The layered todo notebook (`tests/fixtures/layered-todo.clj`), driven
//! through every row of milestone 1's interaction table
//! (`design/notation-integration.md`, "Milestone 1 — top visible layer
//! wins") on the volatile provider and, natively, on the filesystem one.
//!
//! The notebook is kept by the example's host
//! (`examples/layered_todo/host.rs`), the code the browser page talks
//! to. Each step a rendered control takes is taken by firing that
//! control's binding in the page the host drew, as the page sends it,
//! and the composed list is read back off the page drawn after. A step
//! that needs typed text (naming a layer, a todo's title) is sent as the
//! notation command a person types into the page's command field: a
//! handler in a view cannot yet read what was typed (see `main.rs`).

use anyhow::{Context, Result, bail, ensure};
use dialog_html::{Datum, Fired};
use dialog_notation::apply::Writer;
use dialog_repository::Branch;

#[path = "../examples/layered_todo/host.rs"]
mod host;
use host::{Drawn, Host, elements};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const NOTEBOOK: &str = include_str!("fixtures/layered-todo.clj");

/// One todo as the page shows it.
#[derive(Debug, Clone, PartialEq)]
struct Todo {
    item: String,
    title: String,
    source: String,
    done: bool,
}

/// One layer as the sidebar shows it.
#[derive(Debug, Clone, PartialEq)]
struct Layer {
    layer: String,
    label: String,
    visible: bool,
    editing: bool,
}

/// The first element after `at` in `all` whose class is `class`.
fn after<'a>(all: &'a [Drawn], at: usize, class: &str) -> Result<&'a Drawn> {
    all[at + 1..]
        .iter()
        .find(|el| el.attribute("class") == Some(class))
        .with_context(|| format!("no {class} after {:?}", all[at]))
}

/// The todos the page shows, by their entity: the list stands in the
/// order of its rows' identities, which says nothing a person reads.
fn todos(host: &Host) -> Result<Vec<Todo>> {
    let all = elements(&host.frame().ops);
    let mut shown: Vec<Todo> = all
        .iter()
        .enumerate()
        .filter(|(_, el)| el.attribute("class") == Some("todo"))
        .map(|(at, row)| {
            Ok(Todo {
                item: row.attribute("data-item").context("data-item")?.into(),
                title: after(&all, at, "title")?.text.clone(),
                source: after(&all, at, "source")?.text.clone(),
                done: row.attribute("data-done") == Some("true"),
            })
        })
        .collect::<Result<_>>()?;
    shown.sort_by(|a, b| a.item.cmp(&b.item));
    Ok(shown)
}

/// The titles the page shows, each with the label of its layer.
fn titles(host: &Host) -> Result<Vec<(String, String)>> {
    Ok(todos(host)?
        .into_iter()
        .map(|todo| (todo.title, todo.source))
        .collect())
}

/// The layers the sidebar shows, in the order shown.
fn layers(host: &Host) -> Result<Vec<Layer>> {
    let all = elements(&host.frame().ops);
    all.iter()
        .enumerate()
        .filter(|(_, el)| el.attribute("class") == Some("layer"))
        .map(|(at, row)| {
            Ok(Layer {
                layer: row.attribute("data-layer").context("data-layer")?.into(),
                label: after(&all, at, "label")?.text.clone(),
                visible: row.attribute("data-visible") == Some("true"),
                editing: row.attribute("data-editing") == Some("true"),
            })
        })
        .collect()
}

/// The labels of the layers the sidebar shows, in order.
fn labels(host: &Host) -> Result<Vec<String>> {
    Ok(layers(host)?.into_iter().map(|l| l.label).collect())
}

/// The generation of the page drawn now, and the binding of the control
/// of `class` in its row whose `attribute` is `value`.
fn control(host: &Host, attribute: &str, value: &str, class: &str) -> Result<(u64, u32)> {
    let all = elements(&host.frame().ops);
    let at = all
        .iter()
        .position(|el| el.attribute(attribute) == Some(value))
        .with_context(|| format!("no row with {attribute}={value}"))?;
    let control = after(&all, at, class)?;
    let [(_, binding)] = control.events.as_slice() else {
        bail!("{class} binds one event: {control:?}");
    };
    Ok((host.frame().generation, *binding))
}

/// Fire the control of `class` in the row whose `attribute` is `value`,
/// as the page sends it: the binding's id, and nothing read.
async fn fire<E: Writer>(
    host: &mut Host,
    attribute: &str,
    value: &str,
    class: &str,
    env: &E,
) -> Result<()> {
    let (generation, binding) = control(host, attribute, value, class)?;
    let fired = Fired {
        binding,
        data: Vec::new(),
    };
    host.fire(generation, &fired, env).await
}

/// Fire the control of `class` in the sidebar row of `layer`.
async fn on_layer<E: Writer>(host: &mut Host, layer: &str, class: &str, env: &E) -> Result<()> {
    fire(host, "data-layer", layer, class, env).await
}

/// Fire the control of `class` in the row of the todo `item`.
async fn on_todo<E: Writer>(host: &mut Host, item: &str, class: &str, env: &E) -> Result<()> {
    fire(host, "data-item", item, class, env).await
}

/// The title of `item` one layer holds, read from that layer alone.
async fn title_in<E: Writer>(
    host: &mut Host,
    layer: &str,
    item: &str,
    env: &E,
) -> Result<Vec<String>> {
    host.rows(
        &format!("(select ({layer} claim/one {{:the :app.todo/title :of {item} :is ?title}}))"),
        env,
    )
    .await
}

/// T's title in Base, Draft and Review, each read alone.
async fn titles_of_t<E: Writer>(host: &mut Host, env: &E) -> Result<Vec<Vec<String>>> {
    let mut read = Vec::new();
    for layer in [":memory", "memory:draft", "memory:review"] {
        read.push(title_in(host, layer, "todo:t", env).await?);
    }
    Ok(read)
}

/// A single-layer read of `item`'s title, as the select answers it.
fn titled(item: &str, title: &str) -> Vec<String> {
    vec![format!(r#"(app.todo {item} title: "{title}")"#)]
}

/// Creating a layer, as typed.
fn create(layer: &str, label: &str) -> String {
    format!(r#"(:todo/create-layer! {{:layer {layer} :label "{label}"}})"#)
}

/// Titling a todo, as typed.
fn rename(item: &str, title: &str) -> String {
    format!(r#"(:todo/rename! {{:item {item} :title "{title}"}})"#)
}

fn pair(title: &str, source: &str) -> (String, String) {
    (title.to_string(), source.to_string())
}

/// Rows 1 to 5 of the table and reordering, on `branch`; the host after,
/// for a reopen to compare with.
async fn interaction_table<E: Writer>(branch: Branch, env: &E) -> Result<Host> {
    let mut host = Host::open(branch, NOTEBOOK, true, env).await?;
    ensure!(todos(&host)?.is_empty(), "the notebook starts empty");
    assert_eq!(
        layers(&host)?,
        [Layer {
            layer: "memory".into(),
            label: "Base".into(),
            visible: true,
            editing: true,
        }],
        "Base alone, shown, edits going to it"
    );

    // Row 1. Base holds T = "Milk", open: its status ticked and unticked
    // in Base. Create Draft above Base and select Draft.
    host.send(&rename("todo:t", "Milk"), env).await?;
    on_todo(&mut host, "todo:t", "done", env).await?;
    assert!(todos(&host)?[0].done);
    on_todo(&mut host, "todo:t", "done", env).await?;
    assert_eq!(
        host.rows(
            "(select (:memory claim/one {:the :app.todo/done :of todo:t :is ?done}))",
            env
        )
        .await?,
        ["(app.todo todo:t done: false)"],
        "Base holds T open"
    );
    host.send(&create("memory:draft", "Draft"), env).await?;
    let before = todos(&host)?;
    on_layer(&mut host, "memory:draft", "edit", env).await?;
    assert_eq!(todos(&host)?, before, "selecting changes nothing shown");
    assert_eq!(
        layers(&host)?
            .iter()
            .map(|l| (l.label.as_str(), l.editing))
            .collect::<Vec<_>>(),
        [("Base", false), ("Draft", true)],
        "the sidebar shows both, Draft above Base and selected"
    );
    assert!(
        title_in(&mut host, "memory:draft", "todo:t", env)
            .await?
            .is_empty(),
        "Draft alone has no title for T"
    );

    // Row 2. Rename T to "Oat milk" and add U = "Bread".
    host.send(&rename("todo:t", "Oat milk"), env).await?;
    host.send(&rename("todo:u", "Bread"), env).await?;
    assert_eq!(
        todos(&host)?,
        [
            Todo {
                item: "todo:t".into(),
                title: "Oat milk".into(),
                source: "Draft".into(),
                done: false,
            },
            Todo {
                item: "todo:u".into(),
                title: "Bread".into(),
                source: "Draft".into(),
                done: false,
            },
        ],
        "T once, Draft's title beside Base's status; U appears"
    );
    assert_eq!(
        host.rows(
            "(select (?todo :todo/completed {:layer ?layer :done ?done}))",
            env
        )
        .await?,
        ["(concept.todo todo:t completed: {:done false :layer :memory :rank 0})"],
        "T's status is Base's"
    );
    assert_eq!(
        title_in(&mut host, ":memory", "todo:t", env).await?,
        titled("todo:t", "Milk"),
        "Base still holds Milk"
    );
    assert!(
        title_in(&mut host, ":memory", "todo:u", env)
            .await?
            .is_empty(),
        "Base has no U"
    );

    // Row 3. Create Review above Draft, select it and rename T to "Tea".
    host.send(&create("memory:review", "Review"), env).await?;
    on_layer(&mut host, "memory:review", "edit", env).await?;
    host.send(&rename("todo:t", "Tea"), env).await?;
    assert_eq!(
        titles(&host)?,
        [pair("Tea", "Review"), pair("Bread", "Draft")],
        "Tea from Review; U still from Draft"
    );

    // Row 4. Hide Review, then Draft, then show Review while Draft stays
    // hidden; then show Draft again.
    on_layer(&mut host, "memory:review", "visible", env).await?;
    assert_eq!(
        titles(&host)?,
        [pair("Oat milk", "Draft"), pair("Bread", "Draft")]
    );
    on_layer(&mut host, "memory:draft", "visible", env).await?;
    assert_eq!(titles(&host)?, [pair("Milk", "Base")], "U goes with Draft");
    on_layer(&mut host, "memory:review", "visible", env).await?;
    assert_eq!(titles(&host)?, [pair("Tea", "Review")]);
    assert_eq!(
        layers(&host)?
            .iter()
            .map(|l| (l.label.as_str(), l.visible))
            .collect::<Vec<_>>(),
        [("Base", true), ("Draft", false), ("Review", true)],
        "a hidden layer stays in the sidebar"
    );
    on_layer(&mut host, "memory:draft", "visible", env).await?;
    assert_eq!(
        titles(&host)?,
        [pair("Tea", "Review"), pair("Bread", "Draft")],
        "showing Draft restores U and leaves Tea on top"
    );

    // Row 5. All three shown, select Base and rename T to "Coffee".
    let before = titles(&host)?;
    on_layer(&mut host, "memory", "edit", env).await?;
    assert_eq!(titles(&host)?, before, "selection alone changes no title");
    host.send(&rename("todo:t", "Coffee"), env).await?;
    assert_eq!(
        titles_of_t(&mut host, env).await?,
        [
            titled("todo:t", "Coffee"),
            titled("todo:t", "Oat milk"),
            titled("todo:t", "Tea")
        ],
        "the rename wrote Base and nothing else"
    );
    assert_eq!(
        titles(&host)?,
        [pair("Tea", "Review"), pair("Bread", "Draft")],
        "the composed title stays Tea"
    );
    on_layer(&mut host, "memory:review", "visible", env).await?;
    on_layer(&mut host, "memory:draft", "visible", env).await?;
    assert_eq!(titles(&host)?, [pair("Coffee", "Base")]);
    on_layer(&mut host, "memory:review", "visible", env).await?;
    on_layer(&mut host, "memory:draft", "visible", env).await?;
    assert_eq!(
        titles(&host)?,
        [pair("Tea", "Review"), pair("Bread", "Draft")]
    );

    // Reordering: Review moved below Draft trades their ranks, and
    // Draft's title wins T; moved up again, Review's does.
    on_layer(&mut host, "memory:review", "lower", env).await?;
    assert_eq!(labels(&host)?, ["Base", "Review", "Draft"]);
    assert_eq!(
        host.rows("(select (?layer :layer/rank ?rank))", env)
            .await?,
        [
            "(app.layer :memory rank: 0)",
            "(app.layer memory:draft rank: 2)",
            "(app.layer memory:review rank: 1)"
        ],
        "the two ranks traded"
    );
    assert_eq!(
        titles(&host)?,
        [pair("Oat milk", "Draft"), pair("Bread", "Draft")]
    );
    on_layer(&mut host, "memory:review", "raise", env).await?;
    assert_eq!(
        titles(&host)?,
        [pair("Tea", "Review"), pair("Bread", "Draft")]
    );
    // The top layer raised, and the bottom one lowered, stay put.
    on_layer(&mut host, "memory:review", "raise", env).await?;
    on_layer(&mut host, "memory", "lower", env).await?;
    assert_eq!(labels(&host)?, ["Base", "Draft", "Review"]);

    // Completion is elected apart from the title: ticked in Review, T is
    // done while Review is shown, and its title and status both fall to
    // the layers below when Review is hidden.
    on_layer(&mut host, "memory:review", "edit", env).await?;
    on_todo(&mut host, "todo:t", "done", env).await?;
    let t = todos(&host)?.remove(0);
    assert_eq!((t.title.as_str(), t.done), ("Tea", true));
    on_layer(&mut host, "memory:review", "visible", env).await?;
    let t = todos(&host)?.remove(0);
    assert_eq!((t.title.as_str(), t.done), ("Oat milk", false));
    on_layer(&mut host, "memory:review", "visible", env).await?;
    Ok(host)
}

#[dialog_common::test]
async fn it_runs_the_interaction_table_on_a_volatile_stack() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    interaction_table(branch, &env).await?;
    Ok(())
}

/// A control's event fired from a page drawn before is refused, not
/// taken for the control that now has its id, and nothing is sent. A
/// control whose handler reads nothing off its event is refused when the
/// page sends something read.
#[dialog_common::test]
async fn it_refuses_an_event_from_a_stale_page() -> Result<()> {
    let (env, peer) = dialog_peer::helpers::test_session_with_peer().await;
    let repo = dialog_peer::helpers::test_repo(&env, &peer).await;
    let branch = repo.branch("main").open().perform(&env).await?;
    let mut host = Host::open(branch, NOTEBOOK, true, &env).await?;
    host.send(&create("memory:draft", "Draft"), &env).await?;
    let (generation, binding) = control(&host, "data-layer", "memory:draft", "edit")?;
    on_layer(&mut host, "memory:draft", "visible", &env).await?;
    let fired = Fired {
        binding,
        data: Vec::new(),
    };
    let stale = host.fire(generation, &fired, &env).await;
    ensure!(stale.is_err(), "a stale page's event is refused");
    assert!(
        layers(&host)?
            .iter()
            .all(|l| l.label == "Base" || !l.editing),
        "Draft was not selected"
    );
    let (generation, binding) = control(&host, "data-layer", "memory:draft", "edit")?;
    let read = Fired {
        binding,
        data: vec![Datum::Text("memory:review".into())],
    };
    let refused = host.handler(generation, &read);
    ensure!(refused.is_err(), "{refused:?}");
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "../examples/layered_todo/store.rs"]
mod store;

/// The table on the filesystem provider, then row 6: the notebook closed
/// and opened again from its directory holds the same layers, contents
/// and identities, and opening writes nothing: no document applied
/// again, no rule installed, no layer list rebuilt by the host. What
/// `session:` held, which layers were hidden and where edits went, is a
/// run's own and starts over: every layer shown, edits going to Base.
/// Native only: the filesystem provider is the native one; the web run
/// of the volatile test covers rows 1 to 5 in the browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_runs_the_interaction_table_and_reopens_on_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, branch) = store::open(root.path()).await?;
    let mut host = interaction_table(branch, &env).await?;
    let all = titles(&host)?;
    let catalog = host
        .rows("(select (?layer :layer/label ?label))", &env)
        .await?;
    let held = titles_of_t(&mut host, &env).await?;
    drop(host);
    drop(env);

    let (env, branch) = store::open(root.path()).await?;
    let revision = branch.revision();
    ensure!(revision.is_some(), "the branch is there again");
    let mut host = Host::open(branch.clone(), NOTEBOOK, false, &env).await?;
    assert_eq!(branch.revision(), revision, "opening wrote nothing");
    assert_eq!(titles(&host)?, all);
    assert_eq!(
        host.rows("(select (?layer :layer/label ?label))", &env)
            .await?,
        catalog
    );
    assert_eq!(titles_of_t(&mut host, &env).await?, held);
    assert!(
        layers(&host)?.iter().all(|l| l.visible),
        "every layer shown again"
    );
    // The layers opened again take writes as before.
    on_layer(&mut host, "memory:draft", "edit", &env).await?;
    host.send(&rename("todo:u", "Rye bread"), &env).await?;
    assert_eq!(
        title_in(&mut host, "memory:draft", "todo:u", &env).await?,
        titled("todo:u", "Rye bread")
    );
    Ok(())
}
