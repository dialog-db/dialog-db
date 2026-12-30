//! The chat, `fixtures/chat.clj`, in the agreed spelling: the chat of
//! `feat/chat-fixture` ported, so that windowed views have a long list
//! to run against. The document stores; a post through its command
//! writes the message, its entry in the channel's log, the channel's
//! newest key and its count, in the layer the stack has selected, the
//! page's channel in `session:` and the command in `channel:`; a view
//! answers a page's messages in the order of the log's keys; every form
//! shows back and reads back, and every rule it stores reads back as the
//! rule written. What repeats a part of a view once
//! per row, `fixtures/chat-list.clj`, is kept as the shape of its value:
//! the page is answered as its subscription's fold, and a page of the
//! channel list draws through `dialog-html`, where a click opens a
//! channel.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow, bail, ensure};
use dialog_notation::apply::Writer;
use dialog_notation::compiler::{check, check_forms};
use dialog_notation::phase::{self, Core, Definition, Kind, Relations, engine};
use dialog_notation::{Analyzer, Error, Step, apply, stage};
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
const PEOPLE: &str = r#"(assert (person:ada :person/name "ada"))
(assert (person:bob :person/name "bob"))
(assert (person:cy :person/name "cy"))
(:chat/create! {:channel channel:general :name "general" :position "a"})"#;

/// A post to `general` from page:1, saying `text`, by `author`, at
/// `position`.
fn post(text: &str, nonce: &str, author: &str, position: &str) -> String {
    format!(
        r#"(:chat/post! {{:channel channel:general :text "{text}" :page page:1 :nonce "{nonce}"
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
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check_forms(&analyzer, CHAT);
    ensure!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );
    assert_eq!(phase::read(CHAT)?.len(), 31);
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

/// `shown` with the attribute `rule` fires on, as an effect writes it:
/// `:on`, part of what the rule is, which its body holds beside what it
/// reads and writes.
fn labeled(mut shown: Definition, rule: &InductiveRule) -> Result<Definition> {
    if let Some(trigger) = &rule.label().trigger {
        let relations: Vec<String> = (trigger.relations())
            .map(|relation| format!(":{relation}"))
            .collect();
        let on = match relations.as_slice() {
            [one] => one.clone(),
            several => format!("#{{{}}}", several.join(" ")),
        };
        let [keyword] = dialog_notation::parse(&on)?
            .try_into()
            .map_err(|_| anyhow!("one form"))?;
        shown.keys.push(("on".into(), keyword));
    }
    Ok(shown)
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
            let back = InductiveRule::read(&rule.encode())?;
            let induce = back.descriptor().induce;
            labeled(
                engine::shown(
                    Kind::Induce,
                    &induce.when,
                    &induce.unless,
                    &induce.assert,
                    &induce.retract,
                )?,
                &back,
            )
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
        if matches!(form.applies(), Some("concept" | "command")) {
            continue;
        }
        // What is said of a form is no part of what it expands to.
        let form = match form {
            dialog_notation::Syntax::Said(form, _) => *form,
            form => form,
        };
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
/// entity. The three concepts and the five effects are the
/// eight rules; each view is kept as a shape and stores none.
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
    assert_eq!(compiled, 8);
    Ok(())
}

/// The page, its channel list and its lines each a repeat, stores no
/// rule; a select of it answers its subscription's fold: the channels in
/// the order of their names, and the open channel's lines in the order
/// of its log's keys, each line the line view called in.
#[dialog_common::test]
async fn it_answers_the_chat_page_as_the_fold_of_its_subscription() -> Result<()> {
    let definitions = shown_back(CHAT, LIST)?;
    assert!(
        definitions.iter().all(|(_, steps)| steps.is_empty()),
        "{:?}",
        definitions
            .iter()
            .map(|(form, _)| form.form().to_string())
            .collect::<Vec<_>>()
    );
    let mut notebook = chat().await?;
    notebook.submit(LIST).await?;
    notebook
        .submit(&format!(
            "{PEOPLE}
             (:chat/create! {{:channel channel:random :name \"random\" :position \"a\"}})
             (:chat/open! {{:page page:1 :channel channel:general}})"
        ))
        .await?;
    notebook
        .submit(&post("world", "2", "person:bob", "c"))
        .await?;
    notebook
        .submit(&post("hello", "1", "person:ada", "b"))
        .await?;
    let [page] = rows(&mut notebook, "(select (page:1 :chat/ui {:html ?h}))")
        .await?
        .try_into()
        .map_err(|found| anyhow!("one page: {found:?}"))?;
    // `world` was posted first, at a later key than `hello`.
    assert_eq!(
        page,
        concat!(
            r##"(page:1 :chat/ui {:html [:div {:class "chat-page"} "##,
            r##"[:ul {:class "chat-channels"} "##,
            r##"[:li {:class "chat-channel"} [:a {:onclick (:chat/open! {:channel channel:general :page page:1})} "#" "general"] [:span {:class "chat-count"} 2]] "##,
            r##"[:li {:class "chat-channel"} [:a {:onclick (:chat/open! {:channel channel:random :page page:1})} "#" "random"] [:span {:class "chat-count"} 0]]] "##,
            r##"[:section {:class "chat-channel-view"} [:h2 "#" "general"] "##,
            r##"[:ol {:class "chat-log" :style "height: 1000px; overflow-y: auto;"} "##,
            r##"[:li {:class "chat-line" :style "height: 20px;"} [:span {:class "chat-author"} "ada"] [:span {:class "chat-text"} "hello"]] "##,
            r##"[:li {:class "chat-line" :style "height: 20px;"} [:span {:class "chat-author"} "bob"] [:span {:class "chat-text"} "world"]]] "##,
            r##"[:form {:class "chat-post"} [:input {:name "text"}]]]]})"##
        )
    );
    Ok(())
}

/// A post's messages, in the order of the log's keys: posted out of that
/// order, by authors and with texts whose order is neither, the page's
/// window holds what is between its keys, in key order, and the page's
/// transcript, a view that repeats a line per message, answers them in
/// key order, as `:chat/visible*`, a concept reading the same window,
/// answers their records. A scroll moves the window. The system's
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
            r#"(:chat/open! {:page page:1 :channel channel:general})
               (:chat/scroll! {:page page:1 :from "b" :to "d"})"#,
        )
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?c :chat/channel ?r))").await?,
        [r#"(channel:general :chat/channel {:head 3 :last "c" :name "general"})"#]
    );
    let line = |key: &str, author: &str, text: &str| {
        format!(
            r#"[:li {{:class "chat-line" :data-key "{key}"}} [:span {{:class "chat-author"}} "{author}"] [:span {{:class "chat-text"}} "{text}"]]"#
        )
    };
    let transcript = |lines: &[String]| {
        vec![format!(
            r##"(page:1 :chat/transcript {{:html [:section {{:class "chat-channel-view"}} [:h2 "#" "general"] [:ol {{:class "chat-log"}} {}]]}})"##,
            lines.join(" ")
        )]
    };
    assert_eq!(
        rows(&mut notebook, "(select (?p :chat/transcript {:html ?v}))").await?,
        transcript(&[line("b", "ada", "zebra"), line("c", "cy", "mango")])
    );
    assert_eq!(
        rows(&mut notebook, "(select (?p :chat/visible* ?v))").await?,
        [
            r#"(page:1 :chat/visible* {:author "ada" :key "b" :text "zebra"})"#,
            r#"(page:1 :chat/visible* {:author "cy" :key "c" :text "mango"})"#,
        ]
    );
    notebook
        .submit(r#"(:chat/scroll! {:page page:1 :from "a" :to "z"})"#)
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?p :chat/transcript {:html ?v}))").await?,
        transcript(&[
            line("b", "ada", "zebra"),
            line("c", "cy", "mango"),
            line("d", "bob", "apple")
        ])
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
        [r#"(channel:general :chat/channel {:head 0 :last "a" :name "general"})"#]
    );
    assert_eq!(before.1.len(), 1, "{before:?}");
    assert!(
        before.1[0].contains(":author chat:system") && before.1[0].contains(r#":text "created""#),
        "{before:?}"
    );
    notebook
        .submit(r#"(:chat/create! {:channel channel:general :name "other" :position "a0"})"#)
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
    let applied = apply(analyzer, branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        let answered = form.answered?;
        rows.extend(answered.iter().map(ToString::to_string));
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
    let (transaction, _) = stage(stack.transaction(), analyzer, &checked, operator).await?;
    analyzer.applied(&checked);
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

/// A post through a stack: its message, its entry, the channel's newest
/// key and its count land in the primary, where a write naming no layer
/// lands (there is no selected layer). The page's channel lands in the
/// stack's `session:` and not in the primary, and the command, resolved
/// to a write in `channel:`, is not kept in the primary.
async fn sends_into_the_primary_through_a_stack<E: Writer>(
    branch: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, branch, operator, CHAT).await?;
    let stack = branch.stack().perform(operator).await?;

    // The send is a write in `channel:`.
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
        written.contains("(:channel claim-one {:the :xyz.chat/post"),
        "{written}"
    );

    let primary = |name: &str| format!("(select (?e :{name} ?v))");
    staged(
        &mut analyzer,
        branch,
        &stack,
        operator,
        &format!("{PEOPLE}\n(:chat/open! {{:page page:1 :channel channel:general}})"),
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
        [r#"(channel:general :chat/channel {:head 1 :last "b" :name "general"})"#]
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
            "(select (?i :chat/post! {:text ?b}))"
        )
        .await?
        .is_empty(),
        "the command is not kept in the primary"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_sends_into_the_primary_through_a_stack_on_a_volatile_stack() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    sends_into_the_primary_through_a_stack(&branch, &operator).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser the web run of
/// `it_sends_into_the_primary_through_a_stack_on_a_volatile_stack` pins the
/// same placement there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sends_into_the_primary_through_a_stack_on_a_filesystem_stack() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    sends_into_the_primary_through_a_stack(&branch, &operator).await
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
/// binds no event; a page's list of channels binds one click a channel,
/// the page sent its id and nothing of the command. The click on
/// `#random` fired, the mount gives back the command of that row, which
/// sent opens the channel on the page.
#[dialog_common::test]
async fn it_draws_a_channel_item_and_opens_the_channel_through_its_handler() -> Result<()> {
    use dialog_html::Fired;
    use dialog_html::wire::WireHost;

    let mut notebook = chat().await?;
    notebook.submit(LIST).await?;
    notebook
        .submit(&format!(
            "{PEOPLE}
             (:chat/create! {{:channel channel:random :name \"random\" :position \"a\"}})
             (:chat/open! {{:page page:1 :channel channel:general}})"
        ))
        .await?;
    notebook
        .submit(&post("hello", "1", "person:ada", "b"))
        .await?;

    let mut lines = notebook
        .page("(select (?m :chat/line {:html ?h}))", WireHost::new())
        .await?;
    notebook.frame(&mut lines).await?;
    let (events, texts) = bound(&lines.html.host_mut().take());
    assert!(events.is_empty(), "{events:?}");
    assert_eq!(texts, ["ada", "hello"]);

    let mut list = notebook
        .page(
            "(select (page:1 :chat/channels {:html ?h}))",
            WireHost::new(),
        )
        .await?;
    notebook.frame(&mut list).await?;
    let ops = list.html.host_mut().take();
    let (events, texts) = bound(&ops);
    assert!(
        matches!(events.as_slice(), [general, random]
            if general.kind == "click" && random.kind == "click"
                && general.reads.is_empty() && random.reads.is_empty()),
        "{events:?}"
    );
    assert_eq!(texts, ["#", "general", "1", "#", "random", "0"]);
    assert!(
        !format!("{ops:?}").contains("chat/open"),
        "the page is sent nothing of the command"
    );
    let command = list.html.fired(&Fired {
        binding: events[1].binding,
        data: Vec::new(),
        command: None,
    })?;
    let (_, said) = notebook.submit(&command.text()?).await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?p :page/channel ?c :in :session))").await?,
        ["(page:1 :page/channel channel:random)"]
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
            r#"(:chat/post! {:channel channel:general :text "hi" :page page:1 :nonce "1"
                           :author person:ada :time 10})"#,
            (|error: &Error| {
                matches!(error, Error::Refused(message)
                    if message.contains("writes `:chat/post!` with no `:position`"))
            }) as fn(&Error) -> bool,
        ),
        (
            "(:chat/delete! {:channel channel:general})",
            |error| matches!(error, Error::Undeclared(name) if name == ":chat/delete!"),
        ),
        (
            r#"(induce {:assert #{(_ claim-one {:the :xyz.chat.message/text :of message:1 :is "hi"})}})"#,
            |error| matches!(error, Error::Unplaced(_)),
        ),
    ] {
        let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
        let checked = check(&analyzer, &format!("{CHAT}\n{text}"));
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
            "(concept :chat/say :the xyz.chat/say :as {:text text})
             (induce {:when   #{(_ :chat/say! {:text ?text})}
                      :assert #{(person:ada :person/name ?text)}})",
        )
        .await?;
    notebook.submit(r#"(:chat/say! {:text "ada"})"#).await?;
    assert_eq!(
        rows(&mut notebook, "(select (?p :person/name ?n))").await?,
        [r#"(person:ada :person/name "ada")"#]
    );
    Ok(())
}

/// Every word a claim types a value by: a member may be named as any of
/// them, `:text`, and the word written bare as a key, `{text entity}`, is
/// a keyed collection's key type.
const TYPE_WORDS: [&str; 20] = [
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
    "keyword",
    "any",
];

/// A document whose every place a record's member is named names one
/// `:{word}`: a claim's record type, a command's payload, a send written
/// in a handler, a read of the command in a rule, a concept's head, a
/// view's premise, a concept's head that reads another concept, and a
/// concept written by hand whose head holds its markup under `:html`
/// beside the member. A view's head holds its markup alone, which the
/// macro puts under `:html`.
fn named_as(word: &str) -> String {
    format!(
        r#"(concept :doc/meta :the demo.doc/meta :as {{:{word} text :title text}})
(concept :doc/say :the demo.doc/say :as {{:{word} text}})
(rule (_ :doc/say! {{:{word} ?t}})
  @name :doc/said
  ({{:{word} ?t}} entity-from ?d)
  (assert (?d :doc/meta {{:{word} ?t :title "said"}})))
(concept :doc/card :the demo.doc/card :as {{:{word} text}})
(rule (deduce (?d :doc/card {{:{word} ?t}}))
  (?d :doc/meta {{:{word} ?t}}))
(concept :doc/row :the demo.doc/row :as {{:html any}})
(view/html (?d :doc/row ?view)
  (?d :doc/meta {{:{word} ?t}})
  (?view = [:button {{:onclick (:doc/say! {{:{word} ?t}})}} ?t]))
(concept :doc/seen :the demo.doc/seen :as {{:{word} text}})
(rule (deduce (?d :doc/seen {{:{word} ?t}}))
  (?d :doc/card {{:{word} ?t}}))
(concept :doc/panel :the demo.doc/panel :as {{:{word} text :html any}})
(rule (deduce (?d :doc/panel {{:{word} ?t :html ?view}}))
  (?d :doc/meta {{:{word} ?t}})
  (?view = [:p ?t]))"#
    )
}

/// A member named as a type word, `:text`, is the member it names in
/// every place a member is named, for every type word, and never the
/// keyed collection's key type the bare word is: each form shows back and
/// reads back as itself as written, expanded and resolved, and no
/// primitive form says the bare word where the member is; a send written
/// as data is received by the rule that reads the command, `(_ :doc/say!
/// {:text ?t})`, which writes the record, and the
/// two concepts and the view each answer it; the view's handler,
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
            .submit(&format!(r#"(:doc/say! {{:{word} "hi"}})"#))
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
        // The concept whose head holds markup beside the member answers
        // both, the member as written.
        let read = format!("(select (?d :doc/panel {{:{word} ?t :html ?h}}))");
        let answered = rows(&mut notebook, &read).await?;
        assert!(
            matches!(answered.as_slice(), [one]
                if one.contains(&format!(r#":{word} "hi""#)) && one.contains(r#"[:p "hi"]"#)),
            "{word}: {read}: {answered:?}"
        );
        let mut page = notebook
            .page(
                "(select (?d :doc/row {:html ?h}))",
                dialog_html::wire::WireHost::new(),
            )
            .await?;
        notebook.frame(&mut page).await?;
        let (events, _) = bound(&page.html.host_mut().take());
        let [binding] = events.as_slice() else {
            bail!("{word}: one click: {events:?}");
        };
        let send = page
            .html
            .fired(&Fired {
                binding: binding.binding,
                data: Vec::new(),
                command: None,
            })?
            .text()?;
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

/// A concept that reads another concept's record and bounds a member of
/// it by a comparison answers the rows between the bounds, as the same
/// concept written over the stored relations does.
#[dialog_common::test]
async fn it_reads_a_concept_whose_member_a_comparison_bounds() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    notebook
        .submit(&format!(
            "{}
             (concept :chat/entry :the xyz.chat/entry :as {{:key text :text text}})
             (rule (deduce (?c :chat/entry* {{:key ?k :text ?x}}))
               (?c :channel/log {{?k ?m}})
               (?m :message/text ?x))
             (concept :chat/after :the xyz.chat/after :as {{:key any :text any}})
             (rule (deduce (?c :chat/after* {{:key ?k :text ?x}}))
               (?c :chat/entry* {{:key ?k :text ?x}})
               (?k > \"a\"))",
            post("hello", "1", "person:ada", "b")
        ))
        .await?;
    assert_eq!(
        rows(&mut notebook, "(select (?c :chat/entry* ?e))")
            .await?
            .len(),
        2
    );
    assert_eq!(
        rows(&mut notebook, "(select (?c :chat/after* ?e))").await?,
        [r#"(channel:general :chat/after* {:key "b" :text "hello"})"#]
    );
    Ok(())
}

/// Each comparison of what a concept it reads binds holds of the rows it
/// holds of: `<`, `<=`, `>` and `>=`, a constant on either side; two
/// members of the record read compared; a member compared with what a
/// read of the concept's own binds, the page's window; and numbers, by
/// value. The keys are `a`, the channel's creation, `b` and `c`.
#[dialog_common::test]
async fn it_checks_each_comparison_of_what_a_concept_it_reads_binds() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    notebook
        .submit(&format!(
            "{}
             {}
             (:chat/open! {{:page page:1 :channel channel:general}})
             (:chat/scroll! {{:page page:1 :from \"b\" :to \"c\"}})
             (concept :chat/entry :the xyz.chat/entry :as {{:key text :text text}})
             (rule (deduce (?c :chat/entry* {{:key ?k :text ?x}}))
               (?c :channel/log {{?k ?m}})
               (?m :message/text ?x))
             (concept :chat/stamp :the xyz.chat/stamp :as {{:time natural}})
             (rule (deduce (?m :chat/stamp {{:time ?t}}))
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
        ("?c", r#"(?c :chat/entry* {:key ?k}) (?k < "b")"#, vec!["a"]),
        (
            "?c",
            r#"(?c :chat/entry* {:key ?k}) (?k <= "b")"#,
            vec!["a", "b"],
        ),
        ("?c", r#"(?c :chat/entry* {:key ?k}) (?k > "b")"#, vec!["c"]),
        (
            "?c",
            r#"(?c :chat/entry* {:key ?k}) (?k >= "b")"#,
            vec!["b", "c"],
        ),
        ("?c", r#"(?c :chat/entry* {:key ?k}) ("b" < ?k)"#, vec!["c"]),
        (
            "?c",
            "(?c :chat/entry* {:key ?k :text ?x}) (?k > ?x)",
            vec!["c"],
        ),
        (
            "?p",
            "(?p :page/channel ?c :in :session)
             (?p :window/from ?lo :in :session)
             (?p :window/to ?hi :in :session)
             (?c :chat/entry* {:key ?k})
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
                "(concept :chat/bounded-{at} :the xyz.chat/bounded-{at} :as {{:key any}})
                 (rule (deduce ({subject} :chat/bounded-{at}* {{:key ?k}})) {premises})"
            ))
            .await?;
        assert!(said.is_empty(), "{premises}: {said:?}");
        assert_eq!(
            keys(
                rows(
                    &mut notebook,
                    &format!("(select (?s :chat/bounded-{at}* ?r))")
                )
                .await?
            ),
            expected,
            "{premises}"
        );
    }
    notebook
        .submit(
            "(concept :chat/late :the xyz.chat/late :as {:time any}) (rule (deduce (?m :chat/late {:time ?t}))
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

/// An inequality of what a concept it reads binds, `(unless (?k = "b"))`
/// where `?k` is a member of `:chat/entry*`'s answer, is checked of each
/// row the read joins, as Dialog-DB decides an equality under `unless`. An equality is not moved, and
/// needs no moving: the analysis joins the read on the value or the
/// variable it equates.
#[dialog_common::test]
async fn it_checks_an_inequality_of_what_a_concept_it_reads_binds() -> Result<()> {
    let mut notebook = chat().await?;
    notebook.submit(PEOPLE).await?;
    notebook
        .submit(&format!(
            "{}
             {}
             {}
             (:chat/open! {{:page page:1 :channel channel:general}})
             (concept :chat/entry :the xyz.chat/entry :as {{:key text :text text}})
             (rule (deduce (?c :chat/entry* {{:key ?k :text ?x}}))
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
            r#"(?c :chat/entry* {:key ?k}) (unless (?k = "b"))"#,
            vec!["a", "c", "d"],
        ),
        (
            r#"(?c :chat/entry* {:key ?k}) (unless ("b" = ?k))"#,
            vec!["a", "c", "d"],
        ),
        (
            "(?c :chat/entry* {:key ?k :text ?x}) (unless (?k = ?x))",
            vec!["a", "b", "c"],
        ),
        (r#"(?c :chat/entry* {:key ?k}) (?k = "b")"#, vec!["b"]),
        ("(?c :chat/entry* {:key ?k :text ?x}) (?k = ?x)", vec!["d"]),
    ]
    .into_iter()
    .enumerate()
    {
        let (_, said) = notebook
            .submit(&format!(
                "(concept :chat/unequal-{at} :the xyz.chat/unequal-{at} :as {{:key any}})
                 (rule (deduce (?c :chat/unequal-{at}* {{:key ?k}})) {premises})"
            ))
            .await?;
        assert!(said.is_empty(), "{premises}: {said:?}");
        assert_eq!(
            keys(
                rows(
                    &mut notebook,
                    &format!("(select (?s :chat/unequal-{at}* ?r))")
                )
                .await?
            ),
            expected,
            "{premises}"
        );
    }
    Ok(())
}

/// A formula computing from what a concept it reads binds, `math-sum` of
/// a member of another concept's answer, is accepted and answers: the
/// concept reading it is a rule like any other, its premises one
/// conjunction. (A `query` refused it, "computes from ?k, which only a
/// query this one reads binds", as its reads were answered apart.)
#[dialog_common::test]
async fn it_computes_from_what_a_concept_it_reads_binds() -> Result<()> {
    let mut notebook = chat().await?;
    let (_, said) = notebook
        .submit(
            "(concept :seat/number :the xyz.seat/number :as integer)
             (concept :seat/entry :the xyz.seat/entry :as {:n integer})
             (rule (deduce (?s :seat/entry {:n ?n})) (?s :seat/number ?n))
             (concept :seat/next :the xyz.seat/next :as {:n any})
             (rule (deduce (?s :seat/next {:n ?more}))
               (?s :seat/entry {:n (integer ?n)})
               ({:of ?n :with 1} math-sum ?more))
             (assert (seat:1 :seat/number 1))
             (assert (seat:2 :seat/number 41))",
        )
        .await?;
    assert!(said.is_empty(), "{said:?}");
    assert_eq!(
        rows(&mut notebook, "(select (?s :seat/next ?r))").await?,
        ["(seat:1 :seat/next {:n 2})", "(seat:2 :seat/next {:n 42})"]
    );
    Ok(())
}
