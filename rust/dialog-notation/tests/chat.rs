//! The chat, `fixtures/chat.clj`, in the agreed spelling: the chat of
//! `feat/chat-fixture` ported, so that windowed views have a long list
//! to run against. The document stores; a post through its command
//! writes the message, its entry in the channel's log, the channel's
//! newest key and its count, in the layer the stack has selected, the
//! page's channel in `session:` and the command in `control:`; a query
//! of the notation answers a page's messages in the order of the log's
//! keys; every form shows back and reads back, and every rule it stores
//! reads back as the rule written; a view that does not repeat draws
//! through `dialog-html`, and its handler opens a channel.
//!
//! What repeats a part of a view once per row, `fixtures/chat-list.clj`,
//! waits on #992: it is expanded and resolved here, and not stored.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow, bail, ensure};
use dialog_notation::apply::Writer;
use dialog_notation::phase::{self, Core, Definition, Kind, Relations, engine};
use dialog_notation::{Analyzer, Answer, Error, Step, Syntax, apply, check, check_forms, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_query::{DeductiveRule, InductiveRule};
use dialog_repository::{Branch, Stack};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}

/// The chat.
const CHAT: &str = include_str!("fixtures/chat.clj");

/// The chat's lists, read after the chat.
const LIST: &str = include_str!("fixtures/chat-list.clj");

/// Ada, Bob and Cy, and the channel `general`, its log begun at `a`.
const PEOPLE: &str = r#"(person:ada :person/name "ada")
(person:bob :person/name "bob")
(person:cy :person/name "cy")
(:chat/create {:channel channel:general :name "general" :position "a"})"#;

/// A post to `general` from page:1, saying `text`, by `author`, at
/// `position`.
fn post(text: &str, nonce: &str, author: &str, position: &str) -> String {
    format!(
        r#"(:chat/post {{:channel channel:general :text "{text}" :page page:1 :nonce "{nonce}"
                       :author {author} :time 10 :position "{position}"}})"#
    )
}

/// A notebook holding the chat, with nothing said of it.
async fn chat() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(CHAT).await?;
    ensure!(said.is_empty(), "{said:?}");
    Ok(notebook)
}

/// The rows `select` answers, sorted.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    Ok(notebook.submit(select).await?.0)
}

/// Every form of the chat is accepted, and the document stores with
/// nothing said of it.
#[dialog_common::test]
async fn it_accepts_and_stores_every_form_of_the_chat() -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check_forms(&mut analyzer, CHAT);
    ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    assert_eq!(phase::read(CHAT)?.len(), 32);
    chat().await?;
    Ok(())
}

/// The rules a primitive form compiles to.
fn rules(definition: &Definition) -> Result<Vec<Step>> {
    Ok(phase::compile(definition)?
        .steps
        .into_iter()
        .filter(|step| matches!(step, Step::Deduce(_) | Step::Induce(_)))
        .collect())
}

/// The stored body of `rule`, read back and shown as a primitive form.
fn stored(rule: &Step) -> Result<Definition> {
    match rule {
        Step::Deduce(rule) => {
            let back = DeductiveRule::read(&rule.encode())?;
            let deduce = back
                .definition()
                .ok_or_else(|| anyhow!("a rule of writes"))?
                .deduce;
            Ok(engine::shown(
                Kind::Deduce,
                &deduce.when,
                &deduce.unless,
                &deduce.assert,
                &[],
            )?)
        }
        Step::Induce(rule) => {
            let induce = InductiveRule::read(&rule.encode())?.descriptor().induce;
            Ok(engine::shown(
                Kind::Induce,
                &induce.when,
                &induce.unless,
                &induce.assert,
                &induce.retract,
            )?)
        }
        other => bail!("{other:?} is no rule"),
    }
}

/// The entity of each rule in `steps`.
fn entities(steps: &[Step]) -> Vec<String> {
    steps
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(format!("deduce {}", rule.this())),
            Step::Induce(rule) => Some(format!("induce {}", rule.this())),
            _ => None,
        })
        .collect()
}

/// Each form of `text`, read after `before`, shown and read again, at
/// each phase: the form as written, its core form and its primitive
/// form each read back as themselves. Each definition is given with the
/// rules it compiles to, none where compiling it is refused.
fn shown_back(before: &str, text: &str) -> Result<Vec<(Definition, Vec<Step>)>> {
    let mut relations = Relations::new();
    let refused = phase::declare(&phase::read(&format!("{before}\n{text}"))?, &mut relations);
    ensure!(refused.is_empty(), "{refused:?}");
    let mut definitions = Vec::new();
    for form in phase::read(text)? {
        let shown = form.to_string();
        assert_eq!(phase::read(&shown)?, std::slice::from_ref(&form), "{shown}");
        // A claim and a command declare, and are no definitions.
        if matches!(form.applies(), Some("claim" | "command")) {
            continue;
        }
        let Some(core) = phase::expand(&form).map_err(|(_, error)| error)? else {
            continue;
        };
        let back = Core::read(&core.form())
            .map_err(|(_, error)| error)?
            .ok_or_else(|| anyhow!("{} reads as no core form", core.form()))?;
        assert_eq!(back.form(), core.form(), "{shown}");
        let resolved = phase::resolve(&core, &relations).map_err(|(_, error)| error)?;
        let primitive = resolved.primitive;
        assert_eq!(
            Definition::read(&primitive.form())
                .map_err(|(_, error)| error)?
                .form(),
            primitive.form(),
            "{shown}"
        );
        let steps = rules(&primitive).unwrap_or_default();
        definitions.push((primitive, steps));
    }
    Ok(definitions)
}

/// Every form of the chat shows back as a form that reads as itself, as
/// written, expanded and resolved; every rule it compiles to, stored and
/// read back as a primitive form, compiles to the same rule, the same
/// entity. The two concepts, the two views and the five short-form rules
/// are the nine rules; a query has no primitive form, and is shown back
/// as written.
#[dialog_common::test]
fn it_shows_every_form_back_and_reads_it_again() -> Result<()> {
    let definitions = shown_back("", CHAT)?;
    let mut compiled = 0;
    for (primitive, steps) in &definitions {
        for rule in steps {
            let back = stored(rule)?;
            assert_eq!(
                entities(&rules(&back)?),
                entities(std::slice::from_ref(rule)),
                "{} stored reads back as {}",
                primitive.form(),
                back.form()
            );
            compiled += 1;
        }
    }
    assert_eq!(compiled, 9);
    Ok(())
}

/// The chat's lists expand and resolve, and every form shows back and
/// reads back; the two that fold their rows, `(list ?row by: ?key)`, are
/// refused where they are compiled, as this branch does not store a fold
/// (#992 does), and nothing is stored. The page that reads them compiles.
#[dialog_common::test]
async fn it_resolves_the_chat_lists_and_does_not_store_a_fold_yet() -> Result<()> {
    let definitions = shown_back(CHAT, LIST)?;
    let folds: Vec<String> = definitions
        .iter()
        .map(|(primitive, _)| primitive.form().to_string())
        .filter(|form| form.contains("(list ?"))
        .collect();
    assert_eq!(folds.len(), 2, "{folds:?}");
    for (primitive, steps) in &definitions {
        let refused = phase::compile(primitive);
        match primitive.form().to_string().contains("(list ?") {
            true => assert!(
                matches!(&refused, Err(Error::Refused(message))
                    if message.starts_with("(list ?") && message.contains("is not a term")),
                "{refused:?}"
            ),
            false => assert_eq!(steps.len(), 1, "{}", primitive.form()),
        }
    }

    // Submitted, the document is refused whole at the first fold, and
    // nothing of it is stored.
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    let submitted = notebook.submitted(LIST).await;
    assert!(
        submitted.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<Error>(),
            Some(Error::Refused(message)) if message.starts_with("(list ?line by: ?k)")
        )),
        "{submitted:?}"
    );
    for (asked, name) in [
        ("(select (?p :chat/ui {:html ?h}))", ":chat/ui"),
        ("(select (?c :channel/lines ?l))", ":channel/lines"),
    ] {
        let refused = notebook.submitted(asked).await;
        assert!(
            refused.as_ref().is_err_and(|error| matches!(
                error.downcast_ref::<Error>(),
                Some(Error::Undeclared(undeclared)) if undeclared == name
            )),
            "{asked}: {refused:?}"
        );
    }
    Ok(())
}

/// A post's messages, in the order of the log's keys: posted out of that
/// order, by authors and with texts whose order is neither, the page's
/// window holds what is between its keys, in key order, and the page's
/// transcript, a query of the notation that repeats a line per message,
/// draws them in key order. A scroll moves the window. The system's
/// message, whose author has no name, is no line, as before.
#[dialog_common::test]
async fn it_answers_a_pages_messages_in_the_order_of_the_log() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    for posted in [
        post("apple", "1", "person:bob", "d"),
        post("zebra", "2", "person:ada", "b"),
        post("mango", "3", "person:cy", "c"),
    ] {
        let (_, said) = notebook.submit(&posted).await?;
        ensure!(said.is_empty(), "{said:?}");
    }
    notebook
        .submit(
            r#"(:chat/open {:page page:1 :channel channel:general})
               (:chat/scroll {:page page:1 :from "b" :to "d"})"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?c :chat/channel ?r))").await?,
        [r#"(xyz.chat channel:general channel: {:head 3 :last "c" :name "general"})"#]
    );
    let line = |key: &str, author: &str, text: &str| {
        format!(
            r#"[:li {{:class "chat-line" :data-key "{key}"}} [:span {{:class "chat-author"}} "{author}"] [:span {{:class "chat-text"}} "{text}"]]"#
        )
    };
    let transcript = |lines: &[String]| {
        vec![format!(
            r##"(chat/transcript page:1 is: [:section {{:class "chat-channel-view"}} [:h2 "#" "general"] [:ol {{:class "chat-log"}} {}]])"##,
            lines.join(" ")
        )]
    };
    assert_eq!(
        rows(&mut notebook, "(select (?p :chat/transcript ?v))").await?,
        transcript(&[line("b", "ada", "zebra"), line("c", "cy", "mango")])
    );
    notebook
        .submit(r#"(:chat/scroll {:page page:1 :from "a" :to "z"})"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?p :chat/transcript ?v))").await?,
        transcript(&[
            line("b", "ada", "zebra"),
            line("c", "cy", "mango"),
            line("d", "bob", "apple")
        ])
    );
    Ok(())
}

/// The old fixture's second way to page, a segment of the log asked with
/// its keys as constants, has no spelling in the agreed one: a query
/// whose record holds bounds no premise binds is stored, and asked with
/// constants for them it is refused, `Error::Refused`, its premises not
/// binding what its head concludes. The same segment in the older
/// spelling, its bounds parameters of its head, answers the entries
/// between the constants, in the chat's own attributes.
#[dialog_common::test]
async fn it_has_no_segment_asked_with_constant_bounds_in_the_agreed_spelling() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    for posted in [
        post("zebra", "1", "person:ada", "b"),
        post("mango", "2", "person:cy", "c"),
        post("apple", "3", "person:bob", "d"),
    ] {
        notebook.submit(&posted).await?;
    }
    notebook
        .submit(
            "(query (?c :chat/span {:from ?lo :to ?hi :key ?k :text ?x})
               (?c :channel/log {?k ?m})
               (?lo <= ?k)
               (?k < ?hi)
               (?m :message/text ?x))",
        )
        .await?;
    let refused = notebook
        .submitted(r#"(select (channel:general :chat/span {:from "b" :to "d" :key ?k :text ?x}))"#)
        .await;
    assert!(
        refused.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<Error>(),
            Some(Error::Refused(message))
                if message.contains("its premises do not bind what its head concludes")
        )),
        "{refused:?}"
    );

    notebook
        .submit(
            "(query (chat/span ?c from: ?lo to: ?hi is: ?x)
               (xyz.chat.channel.log/?k of: ?c is: ?m as: :entity by: :name)
               (<= ?lo : ?k)
               (< ?k : ?hi)
               (xyz.chat.message/text of: ?m is: ?x as: :text))",
        )
        .await?;
    assert_eq!(
        rows(
            &mut notebook,
            r#"(select (chat/span channel:general from: "b" to: "d" is: ?x))"#
        )
        .await?,
        [
            r#"(chat/span channel:general from: "b" is: "mango" to: "d")"#,
            r#"(chat/span channel:general from: "b" is: "zebra" to: "d")"#,
        ]
    );
    Ok(())
}

/// A create makes a channel once: one for a channel that has a count
/// already writes nothing, neither its name nor a second system message.
#[dialog_common::test]
async fn it_creates_a_channel_once() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    let before = (
        rows(&mut notebook, "(select (?c :chat/channel ?r))").await?,
        rows(&mut notebook, "(select (?m :chat/message ?r))").await?,
    );
    assert_eq!(
        before.0,
        [r#"(xyz.chat channel:general channel: {:head 0 :last "a" :name "general"})"#]
    );
    assert_eq!(before.1.len(), 1, "{before:?}");
    assert!(before.1[0].contains(r#":text "created" :author chat:system"#));
    notebook
        .submit(r#"(:chat/create {:channel channel:general :name "other" :position "a0"})"#)
        .await?;
    assert_eq!(
        (
            rows(&mut notebook, "(select (?c :chat/channel ?r))").await?,
            rows(&mut notebook, "(select (?m :chat/message ?r))").await?,
        ),
        before
    );
    Ok(())
}

/// Every row `text`'s selects answer on `branch`, as text, sorted.
async fn answers<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>> {
    let checked = check(analyzer, text);
    let applied = apply(branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        if let Answer::Rows(answered) = form.answered? {
            rows.extend(answered.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// `text` staged into a transaction of `stack` and committed.
async fn staged<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    stack: &Stack,
    operator: &E,
    text: &str,
) -> Result<()> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        bail!("{text} was refused: {refused:?}");
    }
    let (transaction, _) = stage(stack.transaction(), &checked, operator).await?;
    transaction.commit().publish().perform(operator).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// The values of `the` the ephemeral layer `layer` of `stack` holds, each
/// `of is` where `of` is said, else `is`, sorted.
fn held(stack: &Stack, layer: &dialog_corpus::Entity, the: &str, of: bool) -> Result<Vec<String>> {
    let own = stack
        .layer(layer)
        .and_then(|layer| layer.ephemeral())
        .ok_or_else(|| anyhow!("the layer {layer}"))?;
    let mut held: Vec<String> = own
        .scan(&dialog_corpus::Selector::new().the(the.parse::<dialog_corpus::Relation>()?))
        .into_iter()
        .map(|fact| match of {
            true => format!("{} {:?}", fact.of, fact.is),
            false => format!("{:?}", fact.is),
        })
        .collect();
    held.sort();
    Ok(held)
}

/// A post through a stack: with no layer selected, its message, its
/// entry, the channel's newest key and its count land in the primary;
/// with a layer selected, the next post's land in that layer and not in
/// the primary. Whatever is selected, the page's channel lands in the
/// stack's `session:` and not in the primary, and the command, resolved
/// to a write in `control:`, is not kept in the primary.
async fn sends_into_the_layer_a_stack_selects<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, CHAT).await?;
    let selectable: dialog_corpus::Entity = "session:chat".parse()?;
    branch
        .transaction()
        .assert(dialog_repository::LayerDeclaration::new(
            selectable.clone(),
            dialog_repository::LayerType::Session,
        ))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let stack = branch.stack().perform(operator).await?;

    // The send is a write in `control:`.
    let mut relations = Relations::new();
    let refused = phase::declare(&phase::read(CHAT)?, &mut relations);
    ensure!(refused.is_empty(), "{refused:?}");
    let [send] = phase::read(&post("hello", "1", "person:ada", "b"))?
        .try_into()
        .map_err(|_| anyhow!("one form"))?;
    let core = phase::expand(&send)
        .map_err(|(_, error)| error)?
        .ok_or_else(|| anyhow!("a core form"))?;
    let written = phase::resolve(&core, &relations)
        .map_err(|(_, error)| error)?
        .primitive
        .form()
        .to_string();
    assert!(
        written.contains("(:control claim/many {:the :xyz.chat/post"),
        "{written}"
    );

    let primary = |name: &str| format!("(select (?e :{name} ?v))");
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &format!("{PEOPLE}\n(:chat/open {{:page page:1 :channel channel:general}})"),
    )
    .await?;
    // A post reads the count the create wrote, so it is a commit of its
    // own.
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &post("hello", "1", "person:ada", "b"),
    )
    .await?;
    assert_eq!(
        answers(&mut analyzer, branch, operator, &primary("message/text"))
            .await?
            .len(),
        2,
        "the system's message and the post's land in the primary"
    );
    assert_eq!(
        answers(&mut analyzer, branch, operator, &primary("chat/channel")).await?,
        [r#"(xyz.chat channel:general channel: {:head 1 :last "b" :name "general"})"#]
    );
    assert_eq!(
        held(
            &stack,
            &dialog_repository::session_layer(),
            "xyz.chat.page/channel",
            true
        )?,
        ["page:1 Entity(channel:general)"],
        "the page's channel is in session:"
    );
    assert!(
        answers(&mut analyzer, branch, operator, &primary("page/channel"))
            .await?
            .is_empty(),
        "and not in the primary"
    );
    assert!(
        answers(
            &mut analyzer,
            branch,
            operator,
            "(select (?i :chat/post {:text ?b}))"
        )
        .await?
        .is_empty(),
        "the command is not kept in the primary"
    );
    assert!(held(&stack, &selectable, "xyz.chat.message/text", false)?.is_empty());

    // A layer selected: the next post lands there.
    stack
        .select(Some(selectable.clone()))
        .perform(operator)
        .await?;
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &post("again", "2", "person:bob", "c"),
    )
    .await?;
    assert_eq!(
        held(&stack, &selectable, "xyz.chat.message/text", false)?,
        [r#"String("again")"#],
        "the message lands in the selected layer"
    );
    assert_eq!(
        held(&stack, &selectable, "xyz.chat.channel.log/c", true)?.len(),
        1
    );
    assert_eq!(
        held(&stack, &selectable, "xyz.chat.channel/last", true)?,
        [r#"channel:general String("c")"#]
    );
    assert_eq!(
        held(&stack, &selectable, "xyz.chat.channel/head", true)?,
        ["channel:general UnsignedInt(2)"]
    );
    let texts = answers(&mut analyzer, branch, operator, &primary("message/text")).await?;
    assert_eq!(texts.len(), 2, "{texts:?}");
    assert!(texts.iter().all(|row| !row.contains("again")), "{texts:?}");
    assert_eq!(
        answers(&mut analyzer, branch, operator, &primary("chat/channel")).await?,
        [r#"(xyz.chat channel:general channel: {:head 1 :last "b" :name "general"})"#],
        "the primary's channel is as it was"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_sends_into_the_layer_a_stack_selects_on_a_volatile_stack() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    sends_into_the_layer_a_stack_selects(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser the web run of
/// `it_sends_into_the_layer_a_stack_selects_on_a_volatile_stack` pins the
/// same placement there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sends_into_the_layer_a_stack_selects_on_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    sends_into_the_layer_a_stack_selects(&branch, &operator).await
}

/// `text` read as one form.
fn one(text: &str) -> Result<Syntax> {
    dialog_notation::parse(text)?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("one form"))
}

/// The markup of a row of a view, the value of its record's `:html`.
fn markup(row: &str, relation: &str) -> Result<Syntax> {
    let Syntax::Application(_, operand) = one(row)? else {
        bail!("{row} is no row");
    };
    let Some(Syntax::Map(entries)) = operand.terms.get(relation) else {
        bail!("{row} has no record");
    };
    entries
        .iter()
        .find_map(|(key, value)| (key == &Syntax::Reference("html".into())).then(|| value.clone()))
        .ok_or_else(|| anyhow!("{row} has no :html"))
}

/// `markup` drawn by `dialog-html` on its wire host, and the ops a page
/// is sent.
fn drawn(
    markup: &Syntax,
) -> Result<(
    dialog_html::markup::Markup<dialog_html::wire::WireHost>,
    Vec<dialog_html::wire::WireOp>,
)> {
    let mut drawn = dialog_html::markup::Markup::new(dialog_html::wire::WireHost::new());
    drawn.draw(markup)?;
    let ops = drawn.host_mut().take();
    Ok((drawn, ops))
}

/// The events the ops bind, and the text they put on the page.
fn bound(ops: &[dialog_html::wire::WireOp]) -> (Vec<dialog_html::Binding>, Vec<String>) {
    let (mut events, mut texts) = (Vec::new(), Vec::new());
    for op in ops {
        if let dialog_html::wire::WireOp::Create { node, .. } = op {
            match node {
                dialog_html::HtmlNode::Element { events: own, .. } => {
                    events.extend(own.iter().cloned())
                }
                dialog_html::HtmlNode::Text(text) => texts.push(text.clone()),
            }
        }
    }
    (events, texts)
}

/// A message's line, a view that does not repeat, drawn by `dialog-html`
/// binds no event; a channel's item in a page's list of channels binds
/// one click, the page sent its id and nothing of the command. The click
/// fired, the mount gives back the handler's fact, which sent opens the
/// channel on the page; the item's handler changed after the view built
/// it, its payload naming another page, is refused as forged where it is
/// sent, and nothing is written.
#[dialog_common::test]
async fn it_draws_a_channel_item_and_opens_the_channel_through_its_handler() -> Result<()> {
    use dialog_html::Fired;

    let mut notebook = chat().await?;
    notebook
        .submit(&format!(
            "{PEOPLE}
             (:chat/create {{:channel channel:random :name \"random\" :position \"a\"}})
             (:chat/open {{:page page:1 :channel channel:general}})"
        ))
        .await?;
    notebook
        .submit(&post("hello", "1", "person:ada", "b"))
        .await?;

    let [line] = rows(&mut notebook, "(select (?m :chat/line {:html ?h}))")
        .await?
        .try_into()
        .map_err(|found| anyhow!("one line: {found:?}"))?;
    let (_, ops) = drawn(&markup(&line, "line")?)?;
    let (events, texts) = bound(&ops);
    assert!(events.is_empty(), "{events:?}");
    assert_eq!(texts, ["ada", "hello"]);

    let items = rows(
        &mut notebook,
        "(select (?p :chat/channel-item {:channel ?c :html ?h}))",
    )
    .await?;
    let random = items
        .iter()
        .find(|row| row.contains(":channel channel:random"))
        .ok_or_else(|| anyhow!("{items:?}"))?;
    assert_eq!(items.len(), 2, "{items:?}");
    let (page, ops) = drawn(&markup(random, "channel-item")?)?;
    let (events, texts) = bound(&ops);
    assert!(
        matches!(events.as_slice(), [binding] if binding.kind == "click" && binding.reads.is_empty()),
        "{events:?}"
    );
    assert_eq!(texts, ["#", "random", "0"]);
    assert!(
        !format!("{ops:?}").contains("xyz.chat/open"),
        "the page is sent nothing of the command"
    );
    let handler = page.fired(&Fired {
        binding: events[0].binding,
        data: Vec::new(),
    })?;
    let send = phase::handler::send(&handler)?;
    let (_, said) = notebook.submit(&send.form().to_string()).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?p :page/channel ?c))").await?,
        ["(xyz.chat.page page:1 channel: channel:random)"]
    );

    // Forged: the payload names page:2 under page:1's invocation.
    let forged = random.replace(":page page:1}", ":page page:2}");
    assert_ne!(&forged, random);
    let (page, _) = drawn(&markup(&forged, "channel-item")?)?;
    let handler = page.fired(&Fired {
        binding: events[0].binding,
        data: Vec::new(),
    })?;
    let refused = phase::handler::send(&handler);
    assert!(
        matches!(&refused, Err(Error::Forged(fact)) if fact.contains("page:2")),
        "{refused:?}"
    );
    assert_eq!(
        rows(&mut notebook, "(select (?p :page/channel ?c))").await?,
        ["(xyz.chat.page page:1 channel: channel:random)"],
        "nothing is written for page:2"
    );
    Ok(())
}

/// What the chat refuses, each as its own variant, and nothing written:
/// a post that leaves out a member its command holds, a command no claim
/// declares, and a message written into `_`, any layer.
#[dialog_common::test]
async fn it_refuses_what_the_chat_does_not_say() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    let before = (
        rows(&mut notebook, "(select (?m :message/text ?x))").await?,
        rows(&mut notebook, "(select (?c :channel/log {?k ?m}))").await?,
    );
    for (text, refused) in [
        (
            r#"(:chat/post {:channel channel:general :text "hi" :page page:1 :nonce "1"
                           :author person:ada :time 10})"#,
            (|error: &Error| {
                matches!(error, Error::Refused(message)
                    if message.contains("writes `:chat/post` with no `:position`"))
            }) as fn(&Error) -> bool,
        ),
        (
            "(:chat/delete {:channel channel:general})",
            |error| matches!(error, Error::Undeclared(name) if name == ":chat/delete"),
        ),
        (
            r#"(induce {:assert #{(_ claim/one {:the :xyz.chat.message/text :of message:1 :is "hi"})}})"#,
            |error| matches!(error, Error::Unplaced(_)),
        ),
    ] {
        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&mut analyzer, &format!("{CHAT}\n{text}"));
        let refusals: Vec<_> = checked.refusals().collect();
        assert!(
            matches!(refusals.as_slice(), [one] if one.refusal.as_ref().is_some_and(refused)),
            "{text}: {refusals:?}"
        );
        let submitted = notebook.submitted(text).await;
        assert!(
            submitted
                .as_ref()
                .is_err_and(|error| error.downcast_ref::<Error>().is_some_and(refused)),
            "{text}: {submitted:?}"
        );
        assert_eq!(
            (
                rows(&mut notebook, "(select (?m :message/text ?x))").await?,
                rows(&mut notebook, "(select (?c :channel/log {?k ?m}))").await?,
            ),
            before,
            "{text} wrote nothing"
        );
    }
    Ok(())
}

/// A command whose payload has a member named as a type word, `:text`,
/// is sent and received as any other. The old chat's post said `text:`.
#[dialog_common::test]
async fn it_sends_a_command_whose_member_is_named_as_a_type_word() -> Result<()> {
    let mut notebook = chat().await?;
    notebook
        .submit(
            "(command (:chat/say {:text text}) {:the :xyz.chat/say})
             (assert (person:ada :person/name ?text) (_ :chat/say {:text ?text}))",
        )
        .await?;
    notebook.submit(r#"(:chat/say {:text "ada"})"#).await?;
    assert_eq!(
        rows(&mut notebook, "(select (?p :person/name ?n))").await?,
        [r#"(xyz.chat.person person:ada name: "ada")"#]
    );
    Ok(())
}

/// Every word a claim types a value by: a member may be named as any of
/// them, `:text`, and the word written bare as a key, `{text entity}`, is
/// a keyed collection's key type.
const TYPE_WORDS: [&str; 22] = [
    "text",
    "natural",
    "integer",
    "float",
    "boolean",
    "entity",
    "bytes",
    "symbol",
    "natural8",
    "natural16",
    "natural32",
    "natural64",
    "natural128",
    "integer8",
    "integer16",
    "integer32",
    "integer64",
    "integer128",
    "float32",
    "float64",
    "keyword",
    "any",
];

/// A document whose every place a record's member is named names one
/// `:{word}`: a claim's record type, a command's payload, a send written
/// in a handler, a read of the command in a rule, a concept's head, a
/// view's head and a query's head.
fn named_as(word: &str) -> String {
    format!(
        r#"(claim (:doc/meta {{:{word} text :title text}})
  {{:the :demo.doc/meta :cardinality :one}})
(command (:doc/say {{:{word} text}}) {{:the :demo.doc/say}})
(assert (?d :doc/meta {{:{word} ?t :title "said"}})
  :name :doc/said
  (_ :doc/say {{:{word} ?t}})
  ({{:{word} ?t}} entity/from ?d))
(claim (:doc/card {{:{word} text}}) {{:the :demo.doc/card :cardinality :many}})
(concept (?d :doc/card {{:{word} ?t}})
  (?d :doc/meta {{:{word} ?t}}))
(claim (:doc/row {{:{word} text :html any}}) {{:the :demo.doc/row :cardinality :many}})
(view (?d :doc/row {{:{word} ?t :html ?view}})
  (?d :doc/meta {{:{word} ?t}})
  (?view = [:button {{:onclick (:doc/say {{:{word} ?t}})}} ?t]))
(query (?d :doc/seen {{:{word} ?t}})
  (?d :doc/meta {{:{word} ?t}}))"#
    )
}

/// A member named as a type word, `:text`, is the member it names in
/// every place a member is named, for every type word, and never the
/// keyed collection's key type the bare word is: each form shows back and
/// reads back as itself as written, expanded and resolved, and no
/// primitive form says the bare word where the member is; a send written
/// as data is received by the rule that reads the command, `(_ :doc/say
/// {:text ?t})`, which writes the record, and the
/// concept, the view and the query each answer it; the view's handler,
/// fired, sends the same command, which names the same record.
#[dialog_common::test]
async fn it_keeps_a_member_named_as_a_type_word_in_every_place() -> Result<()> {
    use dialog_html::Fired;

    for word in TYPE_WORDS {
        assert!(phase::is_type_word(word), "{word}");
        let document = named_as(word);
        for (primitive, _) in shown_back("", &document)? {
            let shown = primitive.form().to_string();
            for bare in [
                format!("{{{word} "),
                format!(" {word} ?"),
                format!(" {word} \""),
            ] {
                assert!(!shown.contains(&bare), "{word}: {shown}");
            }
        }
        let mut notebook = Notebook::open().await?;
        let (_, said) = notebook.submit(&document).await?;
        assert!(said.is_empty(), "{word}: {said:?}");
        let (_, said) = notebook
            .submit(&format!(r#"(:doc/say {{:{word} "hi"}})"#))
            .await?;
        assert!(said.is_empty(), "{word}: {said:?}");
        let [meta] = rows(
            &mut notebook,
            &format!("(select (?d :doc/meta {{:{word} ?t}}))"),
        )
        .await?
        .try_into()
        .map_err(|found| anyhow!("{word}: one record: {found:?}"))?;
        assert!(meta.contains(&format!(r#":{word} "hi""#)), "{word}: {meta}");
        for read in [
            format!("(select (?d :doc/card {{:{word} ?t}}))"),
            format!("(select (?d :doc/seen {{:{word} ?t}}))"),
        ] {
            let answered = rows(&mut notebook, &read).await?;
            assert!(
                matches!(answered.as_slice(), [one] if one.contains(&format!(r#":{word} "hi""#))),
                "{word}: {read}: {answered:?}"
            );
        }
        let [row] = rows(&mut notebook, "(select (?d :doc/row {:html ?h}))")
            .await?
            .try_into()
            .map_err(|found| anyhow!("{word}: one row: {found:?}"))?;
        let (page, ops) = drawn(&markup(&row, "row")?)?;
        let (events, _) = bound(&ops);
        let [binding] = events.as_slice() else {
            bail!("{word}: one click: {events:?}");
        };
        let handler = page.fired(&Fired {
            binding: binding.binding,
            data: Vec::new(),
        })?;
        let send = phase::handler::send(&handler)?.form().to_string();
        assert!(send.contains(&format!(r#":{word} "hi""#)), "{word}: {send}");
        let (_, said) = notebook.submit(&send).await?;
        assert!(said.is_empty(), "{word}: {said:?}");
        assert_eq!(
            rows(
                &mut notebook,
                &format!("(select (?d :doc/meta {{:{word} ?t}}))")
            )
            .await?,
            [meta],
            "{word}: the same send names the same record"
        );
    }
    Ok(())
}

/// A query that reads another query's record and bounds a member of it
/// by a comparison answers the rows between the bounds, as the same
/// query written over the stored relations does.
#[dialog_common::test]
async fn it_reads_a_query_whose_member_a_comparison_bounds() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    notebook
        .submit(&format!(
            "{}
             (query (?c :chat/entry {{:key ?k :text ?x}})
               (?c :channel/log {{?k ?m}})
               (?m :message/text ?x))
             (query (?c :chat/after {{:key ?k :text ?x}})
               (?c :chat/entry {{:key ?k :text ?x}})
               (?k > \"a\"))",
            post("hello", "1", "person:ada", "b")
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?c :chat/entry ?e))")
            .await?
            .len(),
        2
    );
    assert_eq!(
        rows(&mut notebook, "(select (?c :chat/after ?e))").await?,
        [r#"(chat/after channel:general is: {:key "b" :text "hello"})"#]
    );
    Ok(())
}

/// Each comparison of what a query it reads binds holds of the rows it
/// holds of: `<`, `<=`, `>` and `>=`, a constant on either side; two
/// members of the record read compared; a member compared with what a
/// read of the query's own binds, the page's window; and numbers, by
/// value. The keys are `a`, the channel's creation, `b` and `c`.
#[dialog_common::test]
async fn it_checks_each_comparison_of_what_a_query_it_reads_binds() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    notebook
        .submit(&format!(
            "{}
             {}
             (:chat/open {{:page page:1 :channel channel:general}})
             (:chat/scroll {{:page page:1 :from \"b\" :to \"c\"}})
             (query (?c :chat/entry {{:key ?k :text ?x}})
               (?c :channel/log {{?k ?m}})
               (?m :message/text ?x))
             (query (?m :chat/stamp {{:time ?t}})
               (?m :message/time ?t))",
            post("hello", "1", "person:ada", "b"),
            post("bye", "2", "person:bob", "c")
        ))
        .await?;
    let keys = |answered: Vec<String>| -> Vec<String> {
        answered
            .iter()
            .filter_map(|row| {
                let (_, key) = row.split_once(":key \"")?;
                Some(key.split('"').next()?.to_string())
            })
            .collect()
    };
    for (at, (subject, premises, expected)) in [
        ("?c", r#"(?c :chat/entry {:key ?k}) (?k < "b")"#, vec!["a"]),
        (
            "?c",
            r#"(?c :chat/entry {:key ?k}) (?k <= "b")"#,
            vec!["a", "b"],
        ),
        ("?c", r#"(?c :chat/entry {:key ?k}) (?k > "b")"#, vec!["c"]),
        (
            "?c",
            r#"(?c :chat/entry {:key ?k}) (?k >= "b")"#,
            vec!["b", "c"],
        ),
        ("?c", r#"(?c :chat/entry {:key ?k}) ("b" < ?k)"#, vec!["c"]),
        (
            "?c",
            "(?c :chat/entry {:key ?k :text ?x}) (?k > ?x)",
            vec!["c"],
        ),
        (
            "?p",
            "(?p :page/channel ?c :window/from ?lo :window/to ?hi)
             (?c :chat/entry {:key ?k})
             (?lo <= ?k)
             (?k < ?hi)",
            vec!["b"],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let (_, said) = notebook
            .submit(&format!(
                "(query ({subject} :chat/bounded-{at} {{:key ?k}}) {premises})"
            ))
            .await?;
        assert!(said.is_empty(), "{premises}: {said:?}");
        assert_eq!(
            keys(
                rows(
                    &mut notebook,
                    &format!("(select (?s :chat/bounded-{at} ?r))")
                )
                .await?
            ),
            expected,
            "{premises}"
        );
    }
    notebook
        .submit(
            "(query (?m :chat/late {:time ?t})
               (?m :chat/stamp {:time ?t})
               (?t > 5))",
        )
        .await?;
    let late = rows(&mut notebook, "(select (?m :chat/late ?r))").await?;
    assert_eq!(
        late.len(),
        2,
        "the two posts at 10, not the creation at 0: {late:?}"
    );
    assert!(late.iter().all(|row| row.contains(":time 10")), "{late:?}");
    Ok(())
}

/// An inequality of what a query it reads binds, `(?k != "b")` where
/// `?k` is a member of `:chat/entry`'s answer, is checked of each row the
/// call joins, as Dialog-DB decides `!=`. An equality is not moved, and
/// needs no moving: the analysis joins the call on the value or the
/// variable it equates. A formula computed from what only the call binds
/// is refused when the query is defined, saying which formula and why.
#[dialog_common::test]
async fn it_checks_an_inequality_of_what_a_query_it_reads_binds() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    notebook
        .submit(&format!(
            "{}
             {}
             {}
             (:chat/open {{:page page:1 :channel channel:general}})
             (query (?c :chat/entry {{:key ?k :text ?x}})
               (?c :channel/log {{?k ?m}})
               (?m :message/text ?x))",
            post("hello", "1", "person:ada", "b"),
            post("bye", "2", "person:bob", "c"),
            post("d", "3", "person:bob", "d")
        ))
        .await?;
    let keys = |answered: Vec<String>| -> Vec<String> {
        answered
            .iter()
            .filter_map(|row| {
                let (_, key) = row.split_once(":key \"")?;
                Some(key.split('"').next()?.to_string())
            })
            .collect()
    };
    for (at, (premises, expected)) in [
        (
            r#"(?c :chat/entry {:key ?k}) (?k != "b")"#,
            vec!["a", "c", "d"],
        ),
        (
            r#"(?c :chat/entry {:key ?k}) ("b" != ?k)"#,
            vec!["a", "c", "d"],
        ),
        (
            "(?c :chat/entry {:key ?k :text ?x}) (?k != ?x)",
            vec!["a", "b", "c"],
        ),
        (r#"(?c :chat/entry {:key ?k}) (?k = "b")"#, vec!["b"]),
        ("(?c :chat/entry {:key ?k :text ?x}) (?k = ?x)", vec!["d"]),
    ]
    .into_iter()
    .enumerate()
    {
        let (_, said) = notebook
            .submit(&format!(
                "(query (?c :chat/unequal-{at} {{:key ?k}}) {premises})"
            ))
            .await?;
        assert!(said.is_empty(), "{premises}: {said:?}");
        assert_eq!(
            keys(
                rows(
                    &mut notebook,
                    &format!("(select (?s :chat/unequal-{at} ?r))")
                )
                .await?
            ),
            expected,
            "{premises}"
        );
    }
    let computed = notebook
        .submitted(
            "(query (?c :chat/next {:key ?more})
               (?c :chat/entry {:key ?k})
               ({:of ?k :with 1} math/sum ?more))",
        )
        .await;
    assert!(
        computed.as_ref().is_err_and(|error| matches!(
            error.downcast_ref::<Error>(),
            Some(Error::Refused(message))
                if message.contains("math/sum")
                    && message.contains("computes from ?k, which only a query this one reads binds")
        )),
        "{computed:?}"
    );
    Ok(())
}
