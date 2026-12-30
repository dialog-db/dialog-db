//! What the views of a space become.

use std::collections::{BTreeMap, BTreeSet};

use tonk_migration::{
    Attribute, Concept, Converted, Event, Kept, Note, Origin, Space, View, convert,
};

/// The space tonk 0.9.5 wrote of a concept with eight facets. The text was
/// applied to 0.6 beside the same facts, and for three plants each facet
/// made the elements and texts that `tonk render` did.
#[test]
fn it_converts_views() {
    let space: Space = serde_json::from_str(include_str!("stores/plants.json")).expect("a space");
    let text: String = convert(&space)
        .into_iter()
        .map(|outcome| outcome.result.expect("a text").text)
        .collect();
    assert_eq!(text, include_str!("stores/plants.clj"));
}

fn attribute(id: &str, kind: &str, pick: &str) -> Attribute {
    Attribute {
        id: id.into(),
        kind: kind.into(),
        pick: pick.into(),
        ..Attribute::default()
    }
}

/// A door with a name, and a bell that is rung by whom and how loud.
fn doors(facet: &str, template: &str) -> Space {
    let fields = |fields: &[(&str, &str)]| {
        fields
            .iter()
            .map(|(label, address)| (label.to_string(), address.to_string()))
            .collect()
    };
    Space {
        names: BTreeMap::from([
            ("door".into(), "concept:door".into()),
            ("ring".into(), "concept:ring".into()),
            ("on/ring".into(), "event:ring".into()),
            ("on/listen".into(), "event:listen".into()),
        ]),
        concepts: BTreeMap::from([
            (
                "concept:door".into(),
                Concept {
                    fields: fields(&[("name", "the:name"), ("sign", "the:sign")]),
                    ..Concept::default()
                },
            ),
            (
                "concept:ring".into(),
                Concept {
                    command: true,
                    fields: fields(&[("door", "the:door"), ("loud", "the:loud")]),
                    optional: vec!["loud".into()],
                    ..Concept::default()
                },
            ),
        ]),
        attributes: BTreeMap::from([
            (
                "the:name".into(),
                attribute("xyz.house.door/name", "text:", "last:"),
            ),
            (
                "the:sign".into(),
                attribute("xyz.house.door/sign", "text:", "all:"),
            ),
            (
                "the:door".into(),
                attribute("xyz.house.ring/door", "entity:", "last:"),
            ),
            (
                "the:loud".into(),
                attribute("xyz.house.ring/loud", "natural:", "last:"),
            ),
        ]),
        events: BTreeMap::from([
            (
                "event:ring".into(),
                Event {
                    kind: "click".into(),
                    sources: BTreeMap::from([("door".into(), "{this}".into())]),
                    ..Event::default()
                },
            ),
            (
                "event:listen".into(),
                Event {
                    kind: "ring".into(),
                    sources: BTreeMap::from([("door".into(), ".detail.door".into())]),
                    ..Event::default()
                },
            ),
        ]),
        views: BTreeMap::from([(
            "concept:door".into(),
            View {
                facets: BTreeMap::from([(facet.into(), template.into())]),
                ..View::default()
            },
        )]),
        ..Space::default()
    }
}

fn shown(space: &Space) -> Result<Converted, Kept> {
    convert(space)
        .into_iter()
        .find(|outcome| matches!(outcome.of, Origin::View(..)))
        .expect("an outcome of the view")
        .result
}

/// A handler of 0.6 gives every field of its command, so one that the event
/// has no source for reads a relation that nothing writes.
#[test]
fn it_sends_a_command_without_its_optional_field() {
    let text = shown(&doors("ui", "<b on:ring=ring>{name}</b>"))
        .expect("a text")
        .text;
    assert_eq!(
        text,
        "(concept :unsaid/natural :the xyz.tonk.unsaid/natural :as natural)\n\
         (concept :door-view/ui :the xyz.house.door.view/ui :as {:html any})\n\
         (view/html (?this :door-view/ui ?markup-of-view)\n  \
         (?this :house/door {:name ?name})\n  \
         (?this :unsaid/natural (option ?unsaid-natural))\n  \
         (?markup-of-view = [:b {:onclick (:house/ring! \
         {:door ?this :loud (option ?unsaid-natural)})} ?name]))\n"
    );
}

/// Two rows of the same markup are one row in 0.6, so each says its entity.
#[test]
fn it_keeps_rows_apart() {
    let text = shown(&doors("directory", "<ul><li id={this}>{name}</li></ul>")).expect("a text");
    assert!(
        text.text
            .contains("[:ul ... (distinct [:li {:id ?this} ?name])]"),
        "{}",
        text.text
    );
    let text = shown(&doors("directory", "<p>{name}</p>")).expect("a text");
    assert!(
        text.text
            .contains("... (distinct [:p {:data-entity ?this} ?name])"),
        "{}",
        text.text
    );
}

/// A directory of no field is there before the first entity is.
#[test]
fn it_shows_a_directory_without_rows() {
    let text = shown(&doors("directory", "<tonk-display model=door />"))
        .expect("a text")
        .text;
    assert!(
        text.ends_with(
            "(view/html (tonk:house/door :door-view/directory ?markup-of-view)\n  \
             (?markup-of-view = [:tonk-display {:model :xyz.house/door}]))\n"
        ),
        "{text}"
    );
}

#[test]
fn it_keeps_a_view_it_can_not_say() {
    let said = |said: &str| Kept::NoCounterpart { said: said.into() };
    let missing = |name: &str| Kept::Missing { name: name.into() };
    for (facet, template, kept) in [
        ("ui", "<script>1</script>", said("<script> in a view")),
        (
            "ui",
            "<b onclick='x()'>a</b>",
            said("a script under `onclick`, which 0.5 does not run"),
        ),
        (
            "ui",
            "<b style='color: {name}'>a</b>",
            said("a style that a value writes, `color: {name}`"),
        ),
        (
            "ui",
            "<b on:listen=ring>a</b>",
            said("an entity read off the event, `.detail.door`"),
        ),
        (
            "ui",
            "<b title={dom.host/view}>a</b>",
            said("{dom.host/view}, which reads the element around the view"),
        ),
        (
            "ui",
            "<b on:ring=ring on:ring=ring>a</b>",
            said("two commands for one `click`"),
        ),
        (
            "directory",
            "<b>{name}</b><i>{name}</i>",
            said("a directory whose rows are several elements side by side"),
        ),
        ("ui", "<b>{color}</b>", missing("{color}")),
        ("ui", "<b on:knock=ring>a</b>", missing("on/knock")),
        ("ui", "<b on:ring=knock>a</b>", missing("knock")),
        ("ui", "<tonk-display model=window />", missing("window")),
    ] {
        assert_eq!(shown(&doors(facet, template)), Err(kept), "{template}");
    }
}

/// The older way to invoke a command, `onclick=<command>`, whose fields say
/// where in the event each is read, and what is done to the event.
#[test]
fn it_converts_a_handler_of_the_older_way() {
    let ring = |facet: &str, ids: [&str; 2]| {
        let mut space = doors("ui", facet);
        let ring = space.concepts.get_mut("concept:ring").expect("a command");
        ring.fields = BTreeMap::from([
            ("door".into(), "the:one".into()),
            ("does".into(), "the:two".into()),
        ]);
        let one = attribute(ids[0], "entity:", "last:");
        let two = attribute(ids[1], "boolean:", "last:");
        space.attributes.insert("the:one".into(), one);
        space.attributes.insert("the:two".into(), two);
        shown(&space).map(|converted| converted.text)
    };
    let dataset = "dom.event.current-target.dataset/the-door";
    let text = ring(
        "<b data-the-door={this} onclick=ring>a</b>",
        [dataset, "dom.event.do/prevent-default"],
    );
    let text = text.expect("a text");
    assert!(
        text.contains(
            "[:b {:data-the-door ?this :onclick {:assert (:space/ring! {:door ?this}) \
             :prevent-default true}} \"a\"]"
        ),
        "{text}"
    );
    let text = ring(
        "<b data-the-door={this} onchange=ring>a</b>",
        [dataset, "dom.event.current-target/checked"],
    );
    let text = text.expect("a text");
    assert!(
        text.contains(":onchange (:space/ring! {:does .currentTarget.checked :door ?this})"),
        "{text}"
    );
    let said = |said: &str| Err(Kept::NoCounterpart { said: said.into() });
    assert_eq!(
        ring(
            "<b data-the-door={this} onclick=ring>a</b>",
            [dataset, "dom.event.current-target.do/reset"],
        ),
        said("a command that does something to the page, `dom.event.current-target.do/reset`")
    );
}

/// A view of a concept that the space does not hold, and one of a concept
/// that is kept itself.
#[test]
fn it_keeps_a_view_with_its_concept() {
    let mut space = doors("ui", "<b>{name}</b>");
    space.attributes.remove("the:name");
    assert_eq!(
        shown(&space),
        Err(Kept::Needs {
            origin: Origin::Concept("concept:door".into())
        })
    );
    space.concepts.remove("concept:door");
    assert_eq!(
        shown(&space),
        Err(Kept::Missing {
            name: "concept:door".into()
        })
    );
}

/// What the text does not carry over is said beside it.
#[test]
fn it_notes_what_it_leaves_out() {
    let mut space = doors(
        "ui",
        "<style>b { color: red }</style><wa-copy-button copy-label=a value={name} />",
    );
    let view = space.views.get_mut("concept:door").expect("the view");
    view.styles
        .insert("night".into(), "b { color: blue }".into());
    let converted = shown(&space).expect("a text");
    assert!(!converted.text.contains("color"), "{}", converted.text);
    assert_eq!(
        converted.notes,
        [
            Note::Style(None),
            Note::Attribute {
                element: "wa-copy-button".into(),
                name: "copy-label".into()
            },
            Note::Style(Some("night".into())),
        ]
    );
}

/// A view that names the library's concepts names them as 0.6's library
/// does: `xyz.tonk/table`, whose views are `xyz.tonk.table.view/ui` and the
/// rest, and not the one claim that 0.5's concept was.
#[test]
fn it_names_the_library() {
    let mut space = doors("ui", "<tonk-display model=table entity={this} />");
    space.names.insert("table".into(), "tonk:table".into());
    space.library = BTreeSet::from(["tonk:table".to_string(), "the:table".to_string()]);
    space.attributes.insert(
        "the:table".into(),
        attribute("xyz.tonk.table/name", "text:", "last:"),
    );
    space.concepts.insert(
        "tonk:table".into(),
        Concept {
            fields: BTreeMap::from([("name".into(), "the:table".into())]),
            ..Concept::default()
        },
    );
    let text = shown(&space).expect("a text").text;
    assert!(
        text.contains("[:tonk-display {:model :xyz.tonk/table :entity ?this}]"),
        "{text}"
    );
}

/// The library's text is declared beside a space's own, so a short name of
/// it is not given to another concept, claim or view.
#[test]
fn it_takes_no_name_of_the_library() {
    let mut space = doors("ui", "<b>{name}</b>");
    // `:hub-view/ui` is the library's `xyz.tonk.hub.view/ui`.
    space.names = BTreeMap::from([("hub".into(), "concept:door".into())]);
    let text = shown(&space).expect("a text").text;
    assert!(
        text.starts_with("(concept :door-hub-view/ui :the xyz.house.door.hub.view/ui :as"),
        "{text}"
    );
    // `xyz.tonk/hub` is the library's, and this is another concept of it.
    for (address, id) in [
        ("the:name", "xyz.tonk.hub/name"),
        ("the:sign", "xyz.tonk.hub/sign"),
    ] {
        space
            .attributes
            .insert(address.into(), attribute(id, "text:", "last:"));
    }
    let text = shown(&space).expect("a text").text;
    assert!(text.contains(":tonk/hub-own {:name ?name}"), "{text}");
}

/// A person's change to a view of the library takes that one's name and place.
#[test]
fn it_converts_a_changed_view_of_the_library() {
    let mut space = doors("ui", "<b>{name}</b>");
    space.names = BTreeMap::from([("member".into(), "concept:door".into())]);
    space.library.insert("concept:door".into());
    space.library.extend(space.attributes.keys().cloned());
    let changed = shown(&space).expect("a text");
    let instead_of = ("member-view/ui".into(), "xyz.tonk.member.view/ui".into());
    assert_eq!(changed.instead_of, Some(instead_of));
    let text = changed.text;
    assert!(
        text.starts_with("(concept :member-view/ui :the xyz.tonk.member.view/ui "),
        "{text}"
    );
    // One the library does not have is the person's.
    let view = space.views.values_mut().next().expect("a view");
    view.facets = BTreeMap::from([("badge".into(), "<b>{name}</b>".into())]);
    let text = shown(&space).expect("a text").text;
    assert!(text.starts_with("(concept :member-view/badge "), "{text}");
}

/// A drawing has the names SVG spells, however they were written, and what a
/// drawing program writes on its files is left out.
#[test]
fn it_converts_a_drawing() {
    let drawn = concat!(
        r#"<svg version="1.1" xmlns:xlink="http://www.w3.org/1999/xlink" viewbox="0 0 9 9">"#,
        r#"<linearGradient id="g" gradientunits="userSpaceOnUse"><stop offset="0"/>"#,
        r#"</linearGradient><circle r="{name}"/></svg>"#,
    );
    let text = shown(&doors("ui", drawn)).expect("a text").text;
    let markup = concat!(
        r#"[:svg {:viewBox "0 0 9 9"} "#,
        r#"[:linearGradient {:id "g" :gradientUnits "userSpaceOnUse"} [:stop {:offset "0"}]] "#,
        r#"[:circle {:r ?name}]]"#,
    );
    assert!(text.contains(markup), "{text}");
}

/// `html:data-lit={lit}` is there where the field is true, and is not there
/// where it is false.
#[test]
fn it_shows_a_flag_by_its_being_there() {
    let mut space = doors("ui", "<b html:data-lit={name} html:hidden={name}>x</b>");
    let attribute = space.attributes.get_mut("the:name").expect("a field");
    attribute.kind = "boolean:".into();
    let text = shown(&space).expect("a text").text;
    for part in [
        r#"(rule (deduce (?this :door-view/ui-name "")) (?this :door/name true :in _))"#,
        "\n  (?this :door-view/ui-name (option ?name-holds))",
        "[:b {:data-lit (option ?name-holds) :hidden ?name} \"x\"]",
    ] {
        assert!(text.contains(part), "{part} in {text}");
    }
}

/// A view that draws the page a space opens on draws whichever that is.
#[test]
fn it_draws_the_home_of_a_space() {
    let drawn = "<tonk-display model=tonk/space entity={this} />";
    let text = shown(&doors("ui", drawn)).expect("a text").text;
    assert!(text.contains(":model ?home-of-space"), "{text}");
    let home = "\n  (id:tonk/space :name/referent ?home-of-space)";
    assert!(text.contains(home), "{text}");
}
