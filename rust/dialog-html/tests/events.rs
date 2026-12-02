//! What a page is given of an event, and the command built when it
//! fires (`design/views/event-bindings.md`). A page is given an id and
//! what to read off the event, never the command or a row's values;
//! the mount builds the command from the binding as it stands, with the
//! row's values as they are now, and refuses an id it ended or never
//! issued.
#![cfg(feature = "wire")]

use anyhow::Result;
use dialog_corpus::Value;
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Datum, Field, Fired, HtmlMount, HtmlNode, Read, Refused};
use dialog_notation::view::mount::{
    Broadcast, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, Mount, RowKey,
};
use dialog_notation::view::places::Places;
use dialog_notation::{Analyzer, Plan, Step, compile_with, parse};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// Cards, each a button that rates it: the card and its title from the
/// row, a number and an entity written in the binding, and what the
/// button holds read off the event.
const CARDS: &str = r#"
    (concept (card ?c title: ?title)
      (xyz.card/title of: ?c is: ?title as: :text cardinality: :one))
    (concept (card/rate card: ?c title: ?t stars: ?s tag: ?g said: ?x)
      (xyz.card.rate/card of: ?r is: ?c as: :entity in: :control cardinality: :one)
      (xyz.card.rate/title of: ?r is: ?t as: :text in: :control cardinality: :one)
      (xyz.card.rate/stars of: ?r is: ?s as: :natural in: :control cardinality: :one)
      (xyz.card.rate/tag of: ?r is: ?g as: :entity in: :control cardinality: :one)
      (xyz.card.rate/said of: ?r is: ?x as: :text in: :control cardinality: :one))
    (query (card/item ?c is: ?item)
      (card ?c title: ?title)
      (view ?item
        [:button {:title ?title
                  :on/click (card/rate card: ?c title: ?title stars: 3 tag: :work
                                       said: .target.value)}
          ?title]))
    (select (card/item ?c is: ?item))"#;

fn plan() -> Result<Plan> {
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(CARDS)?);
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(tree, &dialog_html::policies())?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!("no view: {:?}", analysis.diagnostics))
}

/// A card's row: keyed by the card, its title `title`, absent where it
/// is `None`.
fn card(name: &str, title: Option<&str>) -> Result<LevelRow> {
    let card = Value::Entity(format!("card:{name}").parse()?);
    let holes: Holes = [
        ("c".to_string(), Some(card.clone())),
        (
            "title".to_string(),
            title.map(|title| Value::String(title.into())),
        ),
    ]
    .into_iter()
    .collect();
    Ok(LevelRow {
        key: RowKey::new([("c", Some(card))]),
        holes,
        children: Vec::new(),
    })
}

/// A view of cards drawn on a wire host, and the mount its frames go
/// through.
struct Drawn {
    chain: String,
    mount: Mount,
    html: HtmlMount<WireHost>,
}

impl Drawn {
    fn new(rows: Vec<LevelRow>) -> Result<Self> {
        let places = Places::of(&plan()?)?;
        let [chain] = places.chains() else {
            anyhow::bail!("one chain: {:?}", places.chains());
        };
        let chain = chain.id.clone();
        let mut drawn = Self {
            mount: Mount::new(places.chains().to_vec())?,
            html: HtmlMount::new(WireHost::new(), places)?,
            chain: chain.clone(),
        };
        let edits = drawn.mount.apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain,
            generation: 0,
            lineage: None,
            rows,
        })])?;
        drawn.html.apply(&edits)?;
        Ok(drawn)
    }

    fn change(&mut self, generation: u64, changes: Vec<LevelChange>) -> Result<()> {
        let edits = self.mount.apply(vec![Broadcast::Batch(LevelBatch {
            chain: self.chain.clone(),
            from: generation,
            to: generation + 1,
            from_lineage: None,
            lineage: None,
            changes,
        })])?;
        self.html.apply(&edits)?;
        Ok(())
    }

    /// The ops since the last take.
    fn ops(&mut self) -> Vec<WireOp> {
        self.html.host_mut().take()
    }
}

/// Each binding the ops give a button, by the button's title, in order.
fn buttons(ops: &[WireOp]) -> Vec<(Option<String>, dialog_html::Binding)> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Create { node, .. } | WireOp::Set { node, .. } => Some(node),
            _ => None,
        })
        .filter_map(|node| match node {
            HtmlNode::Element {
                tag,
                attributes,
                events,
            } if tag == "button" => {
                let title = attributes
                    .iter()
                    .find(|(name, _)| name == "title")
                    .and_then(|(_, value)| value.clone());
                Some(
                    events
                        .iter()
                        .map(move |event| (title.clone(), event.clone())),
                )
            }
            _ => None,
        })
        .flatten()
        .collect()
}

fn the_binding(ops: &[WireOp]) -> Result<u32> {
    match buttons(ops).as_slice() {
        [(_, binding)] => Ok(binding.binding),
        other => anyhow::bail!("one button bound: {other:?}"),
    }
}

/// A click builds the command from the binding: the row's values as they
/// are, a number written in the binding as a number and an entity as an
/// entity, never their text, and what the page read in its place. The
/// page was told to read `.target.value`, and nothing else.
#[dialog_common::test]
fn it_builds_the_command_a_click_posts() -> Result<()> {
    let mut drawn = Drawn::new(vec![card("1", Some("Milk"))?])?;
    let ops = drawn.ops();
    let [(_, binding)] = buttons(&ops)
        .try_into()
        .map_err(|all| anyhow::anyhow!("one button bound: {all:?}"))?;
    assert_eq!(binding.kind, "click");
    assert_eq!(
        binding.reads,
        vec![Read::Target(dialog_html::Property::Value)]
    );
    assert!(!binding.prevent_default && !binding.stop_propagation);
    let command = drawn.html.fired(&Fired {
        binding: binding.binding,
        data: vec![Datum::Text("five".into())],
    })?;
    assert_eq!(command.name, "card/rate");
    let field = |label: &str| {
        command
            .fields
            .iter()
            .find(|(name, _)| name == label)
            .map(|(_, field)| field.clone())
    };
    assert_eq!(
        field("card"),
        Some(Field::Value(Value::Entity("card:1".parse()?)))
    );
    assert_eq!(
        field("title"),
        Some(Field::Value(Value::String("Milk".into())))
    );
    assert!(
        matches!(field("stars"), Some(Field::Value(Value::UnsignedInt(3)))),
        "{:?}",
        field("stars")
    );
    assert_eq!(
        field("tag"),
        Some(Field::Value(Value::Entity("work:".parse()?)))
    );
    assert_eq!(
        field("said"),
        Some(Field::Read {
            read: Datum::Text("five".into()),
            typed: Some("text".into()),
        }),
        "the read carries the type its field declares"
    );
    Ok(())
}

/// A row value the command uses that is absent is left out of the
/// command, not given as empty text.
#[dialog_common::test]
fn it_leaves_an_absent_row_value_out_of_the_command() -> Result<()> {
    let mut drawn = Drawn::new(vec![card("1", None)?])?;
    let binding = the_binding(&drawn.ops())?;
    let command = drawn.html.fired(&Fired {
        binding,
        data: vec![Datum::Absent],
    })?;
    assert!(
        command.fields.iter().all(|(name, _)| name != "title"),
        "{command:?}"
    );
    assert!(command.fields.iter().any(|(name, _)| name == "card"));
    Ok(())
}

/// A click on a card whose row a frame removed is refused as stale, and
/// an id no mount issued as unknown: neither builds a command, for that
/// card or for the one drawn after it, and nothing is sent to the page.
#[dialog_common::test]
fn it_refuses_a_click_on_a_removed_card_and_an_id_never_issued() -> Result<()> {
    let mut drawn = Drawn::new(vec![card("1", Some("Milk"))?])?;
    let gone = the_binding(&drawn.ops())?;
    let key = card("1", Some("Milk"))?.key;
    drawn.change(
        0,
        vec![
            LevelChange::Retracted {
                parents: Vec::new(),
                key,
            },
            LevelChange::Asserted {
                parents: Vec::new(),
                row: card("2", Some("Eggs"))?,
            },
        ],
    )?;
    let drawn_after = the_binding(&drawn.ops())?;
    assert_ne!(drawn_after, gone, "a card drawn after has an id of its own");
    let stale = drawn.html.fired(&Fired {
        binding: gone,
        data: vec![Datum::Absent],
    });
    assert!(
        matches!(stale, Err(Refused::Stale(id)) if id == gone),
        "{stale:?}"
    );
    let unknown = drawn.html.fired(&Fired {
        binding: drawn_after + 100,
        data: vec![Datum::Absent],
    });
    assert!(
        matches!(unknown, Err(Refused::Unknown(id)) if id == drawn_after + 100),
        "{unknown:?}"
    );
    assert!(drawn.ops().is_empty(), "a refusal sends the page nothing");
    Ok(())
}

/// A `Set` gives a card's binding again under the same id, and a click
/// after it builds the command from the row as it is then: a title that
/// changed between the draw and the click is the new one. This is the
/// cost of keeping ids across a `Set`, pinned so it is deliberate: the
/// command is built from what the row holds when the click lands, which
/// may not be what the person saw.
#[dialog_common::test]
fn it_keeps_a_binding_across_a_set_and_builds_from_the_row_as_it_is() -> Result<()> {
    let mut drawn = Drawn::new(vec![card("1", Some("Milk"))?])?;
    let drawn_first = the_binding(&drawn.ops())?;
    drawn.change(
        0,
        vec![LevelChange::Changed {
            parents: Vec::new(),
            key: card("1", None)?.key,
            holes: [("title".to_string(), Some(Value::String("Oat milk".into())))]
                .into_iter()
                .collect(),
        }],
    )?;
    let ops = drawn.ops();
    assert!(
        ops.iter().any(|op| matches!(op, WireOp::Set { .. })),
        "the title is set: {ops:?}"
    );
    assert_eq!(the_binding(&ops)?, drawn_first, "the same id after the set");
    let command = drawn.html.fired(&Fired {
        binding: drawn_first,
        data: vec![Datum::Absent],
    })?;
    assert!(
        command.fields.contains(&(
            "title".into(),
            Field::Value(Value::String("Oat milk".into()))
        )),
        "{command:?}"
    );
    Ok(())
}

/// A page that sends back a different number of reads than the binding
/// asks builds nothing.
#[dialog_common::test]
fn it_refuses_a_fired_event_whose_reads_do_not_match() -> Result<()> {
    let mut drawn = Drawn::new(vec![card("1", Some("Milk"))?])?;
    let binding = the_binding(&drawn.ops())?;
    let refused = drawn.html.fired(&Fired {
        binding,
        data: Vec::new(),
    });
    assert!(
        matches!(
            refused,
            Err(Refused::Shape {
                reads: 1,
                sent: 0,
                ..
            })
        ),
        "{refused:?}"
    );
    Ok(())
}

/// Nothing in what a page is sent of an event names the command, a
/// field, a row's value or a value the binding writes: an event is its
/// kind, an id and what to read. The row's title still reaches the page,
/// in the attribute and the text the view shows: that is drawing.
#[dialog_common::test]
fn it_sends_a_page_no_command_and_no_row_value_through_an_event() -> Result<()> {
    let mut drawn = Drawn::new(vec![card("1", Some("Milk"))?])?;
    let ops = drawn.ops();
    let events: Vec<String> = buttons(&ops)
        .iter()
        .map(|(_, binding)| serde_json::to_string(binding))
        .collect::<Result<_, _>>()?;
    assert!(!events.is_empty());
    for said in &events {
        for secret in [
            "card/rate",
            "card:1",
            "Milk",
            "stars",
            "said",
            "work",
            "title",
        ] {
            assert!(!said.contains(secret), "{secret} in {said}");
        }
    }
    let all = serde_json::to_string(&ops)?;
    assert!(all.contains("Milk"), "the title is drawn");
    Ok(())
}

/// A command a click builds is typed by the types its command declares:
/// the read for a `:text` field is its text, and a read of another type
/// is refused naming the field, never guessed.
#[dialog_common::test]
fn it_types_a_clicks_command_by_its_declared_fields() -> Result<()> {
    let mut drawn = Drawn::new(vec![card("1", Some("Milk"))?])?;
    let binding = the_binding(&drawn.ops())?;
    let fields = dialog_notation::view::typed(drawn.html.fired(&Fired {
        binding,
        data: vec![Datum::Text("five".into())],
    })?)?;
    assert!(fields.contains(&("said".into(), Value::String("five".into()))));
    assert!(fields.contains(&("stars".into(), Value::UnsignedInt(3))));
    let refused = dialog_notation::view::typed(drawn.html.fired(&Fired {
        binding,
        data: vec![Datum::Number(5.0)],
    })?);
    assert!(
        matches!(&refused, Err(dialog_notation::Error::Refused(why))
            if why.contains("`said:` is declared :text, and the event read 5")),
        "{refused:?}"
    );
    Ok(())
}
