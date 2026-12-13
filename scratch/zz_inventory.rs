//! Scratch: every view of every fixture, selected alone through an
//! analyzer that keeps views as plans, and the plan-only rewrites of the
//! value compositions.

use dialog_notation::live::Live;
use dialog_notation::view::mount::Mount;
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Step, check};

const CHAT: &str = include_str!("fixtures/chat.clj");
const CHAT_LIST: &str = include_str!("fixtures/chat-list.clj");
const TODO: &str = include_str!("fixtures/haiku-todo.clj");
const LIST: &str = include_str!("fixtures/haiku-list.clj");

/// chat/ui as one view: two repeats, each a called view inside it.
const CHAT_UI: &str = r##"
(claim (:chat/ui2 {:html any}) {:the :xyz.chat/ui2 :cardinality :many})
(view (?p :chat/ui2 {:html ?view})
  (?p :page/channel ?c)
  (?c :channel/name ?name)
  (?p :chat/channel-item {:channel ?d :html ?item})
  (?c :channel/log {?k ?m})
  (?m :chat/line {:html ?line})
  (?view = [:div {:class "chat-page"}
             [:ul {:class "chat-channels"} (... ?item)]
             [:section {:class "chat-channel-view"}
               [:h2 "#" ?name]
               [:ol {:class "chat-log"} (... ?line)]]]))
"##;

/// chat/ui with only the lines repeat, a called view in it.
const CHAT_LINES: &str = r##"
(claim (:chat/lines2 {:html any}) {:the :xyz.chat/lines2 :cardinality :many})
(view (?p :chat/lines2 {:html ?view})
  (?p :page/channel ?c)
  (?c :channel/name ?name)
  (?c :channel/log {?k ?m})
  (?m :chat/line {:html ?line})
  (?view = [:section [:h2 "#" ?name] [:ol {:class "chat-log"} (... ?line)]]))
"##;

/// chat/ui with only the lines repeat, inline markup.
const CHAT_LINES_INLINE: &str = r##"
(claim (:chat/lines3 {:html any}) {:the :xyz.chat/lines3 :cardinality :many})
(view (?p :chat/lines3 {:html ?view})
  (?p :page/channel ?c)
  (?c :channel/name ?name)
  (?c :channel/log {?k ?m})
  (?m :message/text ?x)
  (?view = [:section [:h2 "#" ?name] [:ol (... [:li ?x])]]))
"##;

/// the transcript query as a view.
const TRANSCRIPT: &str = r##"
(claim (:chat/transcript2 {:html any}) {:the :xyz.chat/transcript2 :cardinality :many})
(view (?p :chat/transcript2 {:html ?view})
  (?p :page/channel ?c)
  (?c :channel/name ?name)
  (?p :chat/visible {:key ?k :author ?author :text ?x})
  (?view = [:section {:class "chat-channel-view"}
             [:h2 "#" ?name]
             [:ol {:class "chat-log"}
               (... [:li {:class "chat-line" :data-key ?k}
                      [:span {:class "chat-author"} ?author]
                      [:span {:class "chat-text"} ?x]])]]))
"##;

/// haiku-todo's pages as views.
const PAGES: &str = r##"
(claim (:list/page2 {:html any}) {:the :app.list/page2 :cardinality :many})
(view (?site :list/page2 {:html ?view})
  (?site :site/param {:list ?list})
  (?list :list/name ?name)
  (?list :list/remaining ?count)
  (?list :list/entry {:todo ?todo :title ?title})
  (?view = [:section [:h1 ?name] [:p ?count " to do"]
             [:ul (... [:li [:a {:href (str "/todos/" ?todo)} ?title]])]]))
(claim (:todo/page2 {:html any}) {:the :app.todo/page2 :cardinality :many})
(view (?site :todo/page2 {:html ?view})
  (?site :site/param {:todo ?todo})
  (?todo :todo/card {:title ?title :status ?status})
  (?view = [:article [:h1 ?title] [:p ?status]
             [:button {:onclick (:todo/complete {:todo ?todo})} "Done"]]))
"##;

/// A nested repeat: lists, each with its todos.
const NESTED: &str = r##"
(claim (:site/lists2 {:html any}) {:the :app.site/lists2 :cardinality :many})
(view (?site :site/lists2 {:html ?view})
  (?site :site/param _)
  (?list :list/name ?name)
  (?list :list/entry {:todo ?todo :title ?title})
  (?view = [:div (... [:section [:h1 ?name] [:ul (... [:li ?title])]])]))
"##;

fn run(name: &str, documents: &[&str], selects: &[&str]) {
    let mut analyzer = Analyzer::new()
        .unwrap()
        .with_policies(dialog_html::policies())
        .with_view_plans();
    println!("== {name}");
    for document in documents {
        let checked = check(&mut analyzer, document);
        for r in checked.refusals() {
            println!("   REFUSED ON CHECK: {}", r.message);
        }
    }
    for select in selects {
        let checked = check(&mut analyzer, select);
        let refused: Vec<String> = checked.refusals().map(|r| r.message.clone()).collect();
        let plan = checked.steps().iter().find_map(|step| match step {
            Step::View(plan) => Some((**plan).clone()),
            _ => None,
        });
        let mounted = plan.as_ref().map(|plan| {
            let places = Places::of(plan).map(|_| ()).map_err(|e| e.to_string());
            places
        });
        println!(
            "   {select}: plan={} places={mounted:?} refused={refused:?}",
            plan.is_some()
        );
        let steps: Vec<&str> = checked
            .steps()
            .iter()
            .map(|s| match s {
                Step::View(_) => "View",
                Step::Query(_) => "Query",
                _ => "other",
            })
            .collect();
        println!("      steps {steps:?}");
    }
    let _ = (Live::over, Mount::new);
}

#[test]
fn inventory() {
    run(
        "chat + chat-list",
        &[CHAT, CHAT_LIST],
        &[
            "(select (?m :chat/line {:html ?h}))",
            "(select (?p :chat/channel-item {:channel ?c :html ?h}))",
            "(select (?p :chat/channel-item {:html ?h}))",
            "(select (?p :chat/ui {:html ?h}))",
            "(select (?p :chat/transcript ?h))",
        ],
    );
    run(
        "chat rewrites",
        &[CHAT, CHAT_UI, CHAT_LINES, CHAT_LINES_INLINE, TRANSCRIPT],
        &[
            "(select (?p :chat/ui2 {:html ?h}))",
            "(select (?p :chat/lines2 {:html ?h}))",
            "(select (?p :chat/lines3 {:html ?h}))",
            "(select (?p :chat/transcript2 {:html ?h}))",
        ],
    );
    run(
        "haiku-todo + haiku-list",
        &[TODO, LIST],
        &[
            "(select (?list :list/view {:html ?h}))",
            "(select (?site :list/page ?h))",
            "(select (?site :todo/page ?h))",
        ],
    );
    run(
        "haiku rewrites",
        &[TODO, PAGES, NESTED],
        &[
            "(select (?site :list/page2 {:html ?h}))",
            "(select (?site :todo/page2 {:html ?h}))",
            "(select (?site :site/lists2 {:html ?h}))",
        ],
    );
}
