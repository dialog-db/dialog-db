//! An agreed page, kept as the subscription of its shape, drawn from a
//! real branch on a wire host: after the first frame a change to the data gives the ops for
//! what changed and nothing else, never a page rebuilt. A handler reading
//! what was typed builds its command from the read and the row, and the
//! command is the send a person would type.
#![cfg(feature = "wire")]

use anyhow::Result;
use dialog_corpus::Value;
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{
    Command, Datum, Field, Fired, HtmlMount, HtmlNode, Property, Read, Refused, SendError,
};
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::Subscription;
use dialog_notation::{Analyzer, Checked, Step, check, parse, stage};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Items with a title, a list of them with a field to rename each, a
/// list of the done ones, and a page that holds both.
const NOTEBOOK: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :item/title :the app.item/title :as text)
(concept :item/done :the app.item/done :as boolean)
(concept :item/rename :the app.item/rename :as {:item entity :title text})
(induce {:when   #{(_ :item/rename! {:item ?item :title ?title})}
         :assert #{(?item :item/title ?title)}})
(assert (app:main :app/name "Items"))

(view/html (app:main :app/list ?html)
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:ul {:class "items"}
             ... (distinct [:li {:data-item ?item}
                    [:span {:class "title"} ?title]
                    [:input {:onchange (:item/rename! {:item ?item :title .target.value})}]])]))

(view/html (app:main :app/done ?html)
  (app:main :app/name _)
  (?item :item/done true)
  (?item :item/title ?title)
  (?html = [:ol {:class "done"}
             ... (distinct [:li {:data-item ?item} ?title])]))

(view/html (app:main :app/page ?html)
  (app:main :app/list {:html ?list})
  (app:main :app/done {:html ?done})
  (?html = [:main ?list ?done]))
"#;

type Operator =
    dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;

async fn checked(
    analyzer: &Analyzer,
    branch: &dialog_repository::Branch,
    text: &str,
    operator: &Operator,
) -> Result<Checked> {
    let checked = check(analyzer, branch, text, operator).await?;
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("refused: {} {:?}", refused.message, refused.path);
    }
    Ok(checked)
}

/// The page, drawn from a branch on a wire host.
struct Drawn {
    analyzer: Analyzer,
    operator: Operator,
    _peer: dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace>,
    branch: dialog_repository::Branch,
    leveled: Leveled,
    mount: Mount,
    html: HtmlMount<WireHost>,
}

impl Drawn {
    /// The notebook applied to a fresh branch, `writes` written, and the
    /// page drawn: its first frame's ops are taken.
    async fn new(writes: &[&str]) -> Result<Self> {
        Self::of(NOTEBOOK, writes).await
    }

    /// `notebook` applied to a fresh branch, `writes` written, and its
    /// `:app/page` drawn: its first frame's ops are taken.
    async fn of(notebook: &str, writes: &[&str]) -> Result<Self> {
        let (operator, peer) = dialog_peer::helpers::test_session_with_peer().await;
        let repository = dialog_peer::helpers::test_repo(&operator, &peer).await;
        let branch = repository.branch("main").open().perform(&operator).await?;
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let notebook = checked(&analyzer, &branch, notebook, &operator).await?;
        dialog_notation::apply(&mut analyzer, &branch, &notebook, &operator).await?;
        let select = "(select (?page :app/page {:html ?html}))";
        let select = checked(&analyzer, &branch, select, &operator).await?;
        let subscription: Subscription = select
            .steps()
            .iter()
            .find_map(|step| match step {
                Step::Subscribed(subscription) => Some((**subscription).clone()),
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("no view: {:?}", select.steps()))?;
        let places = Places::shaped(&subscription.shaped, &dialog_html::policies())?;
        let stack = branch.stack().perform(&operator).await?;
        let leveled = Live::over(stack).watch(&subscription)?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        let html = HtmlMount::new(WireHost::new(), places)?;
        let mut drawn = Self {
            analyzer,
            operator,
            _peer: peer,
            branch,
            leveled,
            mount,
            html,
        };
        for write in writes {
            drawn.write(write).await?;
        }
        drawn.frame().await?;
        Ok(drawn)
    }

    /// `text` written to the branch.
    async fn write(&mut self, text: &str) -> Result<()> {
        let checked = checked(&self.analyzer, &self.branch, text, &self.operator).await?;
        let stack = self.branch.stack().perform(&self.operator).await?;
        let (transaction, _) = stage(
            stack.transaction(),
            &self.analyzer,
            &checked,
            &self.operator,
        )
        .await?;
        transaction
            .commit()
            .publish()
            .perform(&self.operator)
            .await?;
        self.branch.refresh(&self.operator).await?;
        Ok(())
    }

    /// The next frame, applied: the ops it gave.
    async fn frame(&mut self) -> Result<Vec<WireOp>> {
        let edits = self.mount.apply(self.leveled.poll(&self.operator).await?)?;
        self.html.apply(&edits)?;
        Ok(self.html.host_mut().take())
    }

    /// `text` written, and the ops of the frame after.
    async fn change(&mut self, text: &str) -> Result<Vec<WireOp>> {
        self.write(text).await?;
        self.frame().await
    }
}

fn rename(item: &str, title: &str) -> String {
    format!(r#"(:item/rename! {{:item item:{item} :title "{title}"}})"#)
}

/// Each `<li>` the ops create, by its `data-item`.
fn items_created(ops: &[WireOp]) -> Vec<String> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element {
                    tag, attributes, ..
                },
                ..
            } if tag == "li" => attributes
                .iter()
                .find(|(name, _)| name == "data-item")
                .and_then(|(_, value)| value.clone()),
            _ => None,
        })
        .collect()
}

/// Each binding of an `<input>` the ops create, in order.
fn inputs(ops: &[WireOp]) -> Vec<dialog_html::Binding> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element { tag, events, .. },
                ..
            } if tag == "input" => Some(events.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// The id of the text node the ops create holding `text`.
fn text_node(ops: &[WireOp], text: &str) -> Option<u32> {
    ops.iter().find_map(|op| match op {
        WireOp::Create {
            id,
            node: HtmlNode::Text(held),
            ..
        } if held == text => Some(*id),
        _ => None,
    })
}

/// A title changed: one op, setting the node that held the old title
/// to the new one; nothing begun, created or removed.
#[dialog_common::test]
async fn a_changed_title_sets_its_text_and_nothing_else() -> Result<()> {
    let mut drawn = Drawn::new(&[]).await?;
    let ops = drawn.change(&rename("a", "Milk")).await?;
    let milk = text_node(&ops, "Milk").ok_or_else(|| anyhow::anyhow!("{ops:?}"))?;
    drawn.change(&rename("b", "Bread")).await?;
    let ops = drawn.change(&rename("a", "Oat milk")).await?;
    assert_eq!(
        ops,
        vec![WireOp::Set {
            id: milk,
            node: HtmlNode::Text("Oat milk".into())
        }]
    );
    Ok(())
}

/// An item added: the ops create its row's nodes and place them, and
/// touch no other row.
#[dialog_common::test]
async fn an_added_item_creates_its_row_only() -> Result<()> {
    let mut drawn = Drawn::new(&[&rename("a", "Milk")]).await?;
    let ops = drawn.change(&rename("b", "Bread")).await?;
    assert!(
        !ops.iter().any(|op| matches!(
            op,
            WireOp::Begin { .. } | WireOp::Remove { .. } | WireOp::Set { .. }
        )),
        "{ops:?}"
    );
    assert_eq!(items_created(&ops), vec!["item:b".to_string()], "{ops:?}");
    assert!(text_node(&ops, "Bread").is_some(), "{ops:?}");
    assert!(text_node(&ops, "Milk").is_none(), "{ops:?}");
    Ok(())
}

/// An item removed: one removal, of its row, and nothing else.
#[dialog_common::test]
async fn a_removed_item_is_one_removal() -> Result<()> {
    let mut drawn = Drawn::new(&[&rename("a", "Milk"), &rename("b", "Bread")]).await?;
    let ops = drawn
        .change(r#"(retract (item:b :item/title "Bread"))"#)
        .await?;
    assert!(matches!(ops.as_slice(), [WireOp::Remove { .. }]), "{ops:?}");
    Ok(())
}

/// A change fired on an item's input builds the rename from the row's
/// item and what was typed, and the command is the send a person would
/// type, which checks and renames the item.
#[dialog_common::test]
async fn a_fired_change_builds_the_send_from_the_read_and_the_row() -> Result<()> {
    let mut drawn = Drawn::new(&[&rename("a", "Milk")]).await?;
    let ops = drawn.change(&rename("b", "Bread")).await?;
    let [binding] = inputs(&ops)
        .try_into()
        .map_err(|all| anyhow::anyhow!("{all:?}"))?;
    assert_eq!(binding.kind, "change");
    assert_eq!(binding.reads, vec![Read::Target(Property::Value)]);
    assert!(!binding.prevent_default && !binding.stop_propagation);
    let command = drawn.html.fired(&Fired {
        binding: binding.binding,
        data: vec![Datum::Text("Rye bread".into())],
        command: None,
    })?;
    assert_eq!(command.name, "item/rename!");
    assert_eq!(
        command.fields,
        vec![
            (
                "item".to_string(),
                Field::Value(Value::Entity("item:b".parse()?))
            ),
            (
                "title".to_string(),
                Field::Read(Datum::Text("Rye bread".into()))
            ),
        ]
    );
    let send = command.send()?;
    assert_eq!(
        vec![send],
        parse(r#"(:item/rename! {:item item:b :title "Rye bread"})"#)?
    );
    let text = command.text()?;
    assert_eq!(text, r#"(:item/rename! {:item item:b :title "Rye bread"})"#);
    let ops = drawn.change(&text).await?;
    assert!(
        ops.iter().any(
            |op| matches!(op, WireOp::Set { node: HtmlNode::Text(text), .. } if text == "Rye bread")
        ),
        "{ops:?}"
    );
    Ok(())
}

/// A read that does not convert to the field's declared type is refused
/// where the send is checked, naming the field, and nothing is written:
/// the host sends the command's tree and checks it as any send is
/// (`check_trees`), so the command's claim types each field
/// (`design/views/event-bindings.md`, §5 and test 8). A number read where
/// the rename declares `:title text` is such a read.
#[dialog_common::test]
async fn a_fired_read_that_does_not_convert_is_refused_naming_the_field() -> Result<()> {
    let mut drawn = Drawn::new(&[&rename("a", "Milk")]).await?;
    let ops = drawn.change(&rename("b", "Bread")).await?;
    let [binding] = inputs(&ops)
        .try_into()
        .map_err(|all| anyhow::anyhow!("{all:?}"))?;
    let command = drawn.html.fired(&Fired {
        binding: binding.binding,
        data: vec![Datum::Number(3.0)],
        command: None,
    })?;
    let send = command.send()?;
    let checked =
        dialog_notation::check_trees(&drawn.analyzer, &drawn.branch, vec![send], &drawn.operator)
            .await?;
    let refused: Vec<_> = checked
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect();
    assert!(
        refused.iter().any(
            |error| matches!(error, dialog_notation::Error::Refused(said)
            if said.contains(":title 3") && said.contains("`3` is no text"))
        ),
        "{refused:?}"
    );
    assert!(checked.steps().is_empty(), "{:?}", checked.steps());
    // Nothing was renamed: the next frame changes nothing.
    let ops = drawn.frame().await?;
    assert!(ops.is_empty(), "{ops:?}");
    Ok(())
}

/// A list whose rows can be dragged over and dropped on: `dragover`
/// only prevents the default, which a drop needs, and posts nothing;
/// `drop` posts a rename, prevents the default and stops the event.
const DROPPABLE: &str = r#"
(concept :app/name :the app.app/name :as text)
(concept :item/title :the app.item/title :as text)
(concept :item/rename :the app.item/rename :as {:item entity :title text})
(induce {:when   #{(_ :item/rename! {:item ?item :title ?title})}
         :assert #{(?item :item/title ?title)}})
(assert (app:main :app/name "Items"))

(view/html (app:main :app/page ?html)
  (app:main :app/name _)
  (?item :item/title ?title)
  (?html = [:ul
             ... (distinct [:li {:data-item ?item
                         :ondragover {:prevent-default true}
                         :ondrop {:assert (:item/rename! {:item ?item :title "dropped"})
                                  :prevent-default true
                                  :stop-propagation true}}
                    ?title])]))
"#;

/// The bindings of each `<li>` the ops create.
fn rows_bound(ops: &[WireOp]) -> Vec<dialog_html::Binding> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element { tag, events, .. },
                ..
            } if tag == "li" => Some(events.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// An event's options reach the page's binding as written in the
/// notation: `{:prevent-default true}` with no `:assert` binds an event
/// the page prevents and never sends back, and a fired one is refused,
/// `Refused::Silent`, building nothing; `:prevent-default` and
/// `:stop-propagation` beside an `:assert` bind an event the page
/// prevents, stops and sends, whose command builds.
#[dialog_common::test]
async fn an_events_options_reach_its_binding_from_the_notation() -> Result<()> {
    let mut drawn = Drawn::of(DROPPABLE, &[]).await?;
    let ops = drawn.change(&rename("a", "Milk")).await?;
    let bound = rows_bound(&ops);
    let over = bound
        .iter()
        .find(|binding| binding.kind == "dragover")
        .ok_or_else(|| anyhow::anyhow!("dragover bound: {bound:?}"))?;
    assert!(!over.posts, "dragover posts nothing: {over:?}");
    assert!(over.prevent_default && !over.stop_propagation, "{over:?}");
    assert!(over.reads.is_empty(), "{over:?}");
    let refused = drawn.html.fired(&Fired {
        binding: over.binding,
        data: Vec::new(),
        command: None,
    });
    assert!(
        matches!(refused, Err(Refused::Silent(binding)) if binding == over.binding),
        "{refused:?}"
    );
    let drop = bound
        .iter()
        .find(|binding| binding.kind == "drop")
        .ok_or_else(|| anyhow::anyhow!("drop bound: {bound:?}"))?;
    assert!(drop.posts, "{drop:?}");
    assert!(drop.prevent_default && drop.stop_propagation, "{drop:?}");
    let command = drawn.html.fired(&Fired {
        binding: drop.binding,
        data: Vec::new(),
        command: None,
    })?;
    assert_eq!(
        command.text()?,
        r#"(:item/rename! {:item item:a :title "dropped"})"#
    );
    Ok(())
}

/// An event's options that post nothing and say nothing the page does
/// with it bind nothing, and are refused at the check as inert
/// (`Error::Inert`), nothing kept: `{}` and `{:prevent-default false}`.
#[dialog_common::test]
fn an_event_that_posts_and_does_nothing_is_refused() -> Result<()> {
    for options in [
        "{}",
        "{:prevent-default false}",
        "{:stop-propagation false}",
    ] {
        let text = DROPPABLE.replace("{:prevent-default true}\n", &format!("{options}\n"));
        assert_ne!(text, DROPPABLE, "{options} put in");
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = dialog_notation::compiler::check(&analyzer, &text);
        let refusal = checked
            .refusals()
            .find_map(|diagnostic| diagnostic.refusal.clone());
        assert!(
            matches!(&refusal, Some(dialog_notation::Error::Inert(handler))
                if handler.contains(options)),
            "{options}: {refusal:?}"
        );
        assert!(checked.steps().is_empty(), "{options}: nothing is kept");
    }
    Ok(())
}

/// A read the page could not say as text, a number or a boolean is no
/// send; a read of nothing leaves its field out.
#[dialog_common::test]
async fn an_unreadable_read_is_no_send() -> Result<()> {
    let mut drawn = Drawn::new(&[&rename("a", "Milk")]).await?;
    let ops = drawn.change(&rename("b", "Bread")).await?;
    let [binding] = inputs(&ops)
        .try_into()
        .map_err(|all| anyhow::anyhow!("{all:?}"))?;
    let command = drawn.html.fired(&Fired {
        binding: binding.binding,
        data: vec![Datum::Unreadable],
        command: None,
    })?;
    assert!(matches!(command.send(), Err(SendError::Unreadable { field, .. }) if field == "title"));
    let command = drawn.html.fired(&Fired {
        binding: binding.binding,
        data: vec![Datum::Absent],
        command: None,
    })?;
    assert_eq!(command.text()?, "(:item/rename! {:item item:b})");
    Ok(())
}

/// A command's text reads back as its send and nothing else, or is
/// refused: an entity holding what ends a word or starts a comment,
/// `urn:x(1)` or `x:a;`, has no such text, and its send, the tree, is
/// whole. Text with a quote, a backslash, a newline or a semicolon is a
/// string, and reads back as itself.
#[test]
fn a_commands_text_reads_back_as_its_send_or_is_refused() -> Result<()> {
    let command = |item: &str, title: &str| -> Result<Command> {
        Ok(Command {
            name: "item/rename!".into(),
            fields: vec![
                ("item".into(), Field::Value(Value::Entity(item.parse()?))),
                ("title".into(), Field::Read(Datum::Text(title.into()))),
            ],
        })
    };
    for title in [
        r#"say "hi""#,
        r"back\slash",
        "two\nlines",
        r#"")"#,
        "a; (:item/rename! {:item item:z})",
    ] {
        let built = command("item:a", title)?;
        assert_eq!(parse(&built.text()?)?, vec![built.send()?], "{title:?}");
    }
    let mut refused = 0;
    for item in ["urn:x(1)", "x:a;", "x:a\"b"] {
        let Ok(built) = command(item, "t") else {
            continue;
        };
        refused += 1;
        assert!(built.send().is_ok(), "{item}: the send is whole");
        assert!(
            matches!(built.text(), Err(SendError::Unwritable { .. })),
            "{item}: {:?}",
            built.text()
        );
    }
    assert!(refused >= 2, "entities holding ( and ; are entities");
    Ok(())
}

/// The binding of a removed item is stale: firing it builds nothing.
#[dialog_common::test]
async fn a_removed_items_binding_is_stale() -> Result<()> {
    let mut drawn = Drawn::new(&[&rename("a", "Milk")]).await?;
    let ops = drawn.change(&rename("b", "Bread")).await?;
    let [binding] = inputs(&ops)
        .try_into()
        .map_err(|all| anyhow::anyhow!("{all:?}"))?;
    drawn
        .change(r#"(retract (item:b :item/title "Bread"))"#)
        .await?;
    let refused = drawn.html.fired(&Fired {
        binding: binding.binding,
        data: vec![Datum::Text("Rye".into())],
        command: None,
    });
    assert!(
        matches!(refused, Err(Refused::Stale(id)) if id == binding.binding),
        "{refused:?}"
    );
    Ok(())
}
