//! Where a view's chains stand in its markup: each chain's level is one
//! place of the template, each hole of a row lands in one slot, and a
//! plan with a repeat that cannot be placed is refused by a typed error.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::view::mount::{Chain, Mount};
use dialog_notation::view::places::{Lands, PlaceError, Places, Repeat};
use dialog_notation::{Analyzer, Attribute, Element, Node, Piece, Plan, Step, compile_with, parse};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

/// Two places under one `li` each hold the author: two sibling repeats.
const APART: &str = r#"
    (concept (todo ?t title: ?title)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (todo/author ?t name: ?name)
      (xyz.todo/author of: ?t is: ?name as: :text cardinality: :many))
    (query (todo/apart ?t is: ?line)
      (todo ?t title: ?title)
      (todo/author ?t name: ?name)
      (view ?line [:li {:title ?title} [:b ?name] [:i ?name]]))"#;

fn plan_of(text: &str) -> Result<Plan> {
    let analysis = Analyzer::new()?
        .with_policies(dialog_html::policies())
        .analyze(&parse(text)?);
    let refused: Vec<String> = analysis
        .diagnostics
        .iter()
        .filter_map(|diagnostic| diagnostic.refusal.as_ref().map(ToString::to_string))
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(tree, &dialog_html::policies())?.as_slice() {
            return Ok((**plan).clone());
        }
    }
    Err(anyhow::anyhow!("no query whose answer is markup"))
}

fn paged() -> Result<Plan> {
    plan_of(&format!("{PAGED}\n{LISTS}\n(select (list/page ?w is: ?p))"))
}

fn apart() -> Result<Plan> {
    plan_of(&format!("{APART}\n(select (todo/apart ?t is: ?line))"))
}

/// The element at a path under an element.
fn element_at<'a>(element: &'a Element, path: &[usize]) -> Option<&'a Element> {
    match path.split_first() {
        None => Some(element),
        Some((index, rest)) => match element.children.get(*index)? {
            Node::Element(child) => element_at(child, rest),
            _ => None,
        },
    }
}

/// The variable at the slot a hole lands in.
fn landed(repeat: &Repeat, element: &[usize], lands: &Lands) -> Option<String> {
    let element = element_at(&repeat.markup, element)?;
    let attribute = |name: &str| {
        element
            .attributes
            .iter()
            .find(|(held, _)| held == name)
            .map(|(_, value)| value)
    };
    match lands {
        Lands::Text(index) => match element.children.get(*index)? {
            Node::Variable(name) => Some(name.clone()),
            _ => None,
        },
        Lands::Attribute(name) => match attribute(name)? {
            Attribute::Variable(variable) => Some(variable.clone()),
            _ => None,
        },
        Lands::Part {
            attribute: name,
            index,
        } => match attribute(name)? {
            Attribute::Parts(parts) => match parts.get(*index)? {
                Piece::Variable(variable) => Some(variable.clone()),
                _ => None,
            },
            _ => None,
        },
        Lands::Event { kind, field } => element
            .events
            .iter()
            .find(|event| &event.kind == kind)?
            .fields
            .iter()
            .find(|(name, _)| name == field)
            .and_then(|(_, input)| match input {
                dialog_notation::Input::Variable(variable) => Some(variable.clone()),
                _ => None,
            }),
    }
}

/// Every repeating place of the plan is one chain's level, every chain
/// level is one place, and every hole of a row is one slot of the row's
/// markup holding the hole's field.
fn assert_placed(plan: &Plan, places: &Places) {
    let repeating: BTreeSet<usize> = plan
        .elements
        .iter()
        .enumerate()
        .filter(|(index, place)| {
            matches!(place.placed, dialog_notation::Placed::Element(_))
                && (*index == 0 || !place.key.is_empty())
        })
        .map(|(index, _)| index)
        .collect();
    let mut seen = BTreeSet::new();
    for ((chain, level), repeat) in places.iter() {
        assert!(
            places.chains().iter().any(|held| &held.id == chain),
            "{chain} is no chain"
        );
        assert!(
            seen.insert(repeat.place),
            "place {} is two levels",
            repeat.place
        );
        assert_eq!(places.get(chain, *level), Some(repeat));
        let mut slots = BTreeSet::new();
        for hole in &repeat.holes {
            assert_eq!(
                landed(repeat, &hole.element, &hole.lands).as_deref(),
                Some(hole.field.as_str()),
                "{hole:?} lands on no slot holding it"
            );
            assert!(
                slots.insert((hole.element.clone(), format!("{:?}", hole.lands))),
                "two holes land in {hole:?}"
            );
        }
    }
    assert_eq!(seen, repeating);
}

/// The paged list is one chain of two levels: the `ol`, and the
/// `list-row` it holds at its first child. Each row's attributes are
/// its holes.
#[dialog_common::test]
fn it_places_the_paged_list_as_one_chain_of_two_levels() -> Result<()> {
    let plan = paged()?;
    let places = Places::of(&plan)?;
    assert_placed(&plan, &places);
    let [
        Chain {
            id,
            parent: None,
            shared: 0,
            order,
        },
    ] = places.chains()
    else {
        panic!("{:?}", places.chains());
    };
    assert!(order.is_empty(), "a plan's rows stand in key order");
    let root = places.get(id, 0).expect("the root");
    assert_eq!(root.markup.tag, "ol");
    assert_eq!(
        (root.within.clone(), root.at.as_slice(), root.slot),
        (None, &[][..], 0)
    );
    assert!(
        matches!(root.holes.as_slice(), [hole] if hole.lands == Lands::Attribute("data-list".into()))
    );
    assert_eq!(root.nested, vec![(id.clone(), 1)]);
    let row = places.get(id, 1).expect("a row");
    assert_eq!(row.markup.tag, "list-row");
    assert_eq!(row.within, Some((id.clone(), 0)));
    assert_eq!((row.at.as_slice(), row.slot), (&[][..], 0));
    let attributes: Vec<_> = row.holes.iter().map(|hole| hole.lands.clone()).collect();
    assert_eq!(
        attributes,
        ["subject", "data-key", "data-view"].map(|name| Lands::Attribute(name.into()))
    );
    assert!(places.get(id, 2).is_none());
    Mount::new(places.chains().to_vec())?;
    Ok(())
}

/// `[:li {:title ?title} [:b ?name] [:i ?name]]`: the `b`s are the
/// `li`'s chain's second level, the `i`s a chain of their own hanging
/// from it, sharing its first. Each stands at its own slot of the `li`,
/// and the title is a hole of the `li`'s row, not theirs.
#[dialog_common::test]
fn it_places_two_sibling_repeats_as_two_chains() -> Result<()> {
    let plan = apart()?;
    let places = Places::of(&plan)?;
    assert_placed(&plan, &places);
    let [first, second] = places.chains() else {
        panic!("{:?}", places.chains());
    };
    assert_eq!((first.parent.as_ref(), first.shared), (None, 0));
    assert_eq!(
        (second.parent.as_ref(), second.shared),
        (Some(&first.id), 1)
    );
    let li = places.get(&first.id, 0).expect("the li");
    assert_eq!(li.markup.tag, "li");
    assert_eq!(
        li.holes.iter().map(|hole| &hole.lands).collect::<Vec<_>>(),
        [&Lands::Attribute("title".into())]
    );
    assert_eq!(
        li.nested,
        vec![(first.id.clone(), 1), (second.id.clone(), 1)]
    );
    for (chain, tag, slot) in [(&first.id, "b", 0), (&second.id, "i", 1)] {
        let repeat = places.get(chain, 1).expect("a repeat");
        assert_eq!(repeat.markup.tag, tag);
        assert_eq!(repeat.within, Some((first.id.clone(), 0)));
        assert_eq!((repeat.at.as_slice(), repeat.slot), (&[][..], slot));
        assert!(matches!(repeat.holes.as_slice(), [hole] if hole.lands == Lands::Text(0)));
    }
    assert!(
        places.get(&second.id, 0).is_none(),
        "a shared level is its parent's"
    );
    Mount::new(places.chains().to_vec())?;
    Ok(())
}

/// A repeat whose path names no element of the template is refused,
/// with the place and the path it gives. `Plan::of` makes no such plan;
/// this one is altered after.
#[dialog_common::test]
fn it_refuses_a_repeat_it_cannot_place() -> Result<()> {
    let mut plan = apart()?;
    let index = plan
        .elements
        .iter()
        .position(|place| place.placed == dialog_notation::Placed::Element("i".into()))
        .expect("the i");
    plan.elements[index].path = vec![7];
    assert!(matches!(
        Places::of(&plan),
        Err(PlaceError::Unplaced { place, ref path }) if place == index && path == &vec![7]
    ));
    Ok(())
}

/// The checked template tree is a renderer's input under the `markup`
/// feature, which needs no repository: a template read through
/// `view::template` is the tree `Places` hands out. That the crate
/// builds so is checked by `cargoChecks.notationMarkup` (`nix/rust.nix`),
/// since these tests always build with the repository.
#[dialog_common::test]
fn it_reads_a_template_into_the_tree_a_renderer_walks() -> Result<()> {
    let [form] = parse(r#"[:li {:title ?title} "by " ?name]"#)?
        .try_into()
        .map_err(|forms| anyhow::anyhow!("{forms:?}"))?;
    let Node::Element(Element {
        tag,
        attributes,
        children,
        ..
    }) = dialog_notation::view::template(&form, "ui", &dialog_html::policies())?
    else {
        anyhow::bail!("no element");
    };
    assert_eq!(tag, "li");
    assert_eq!(
        attributes,
        vec![("title".to_string(), Attribute::Variable("title".into()))]
    );
    assert_eq!(
        children,
        vec![Node::Text("by ".into()), Node::Variable("name".into())]
    );
    Ok(())
}
