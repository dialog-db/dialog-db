//! Where a view's chains stand in its markup: each chain's level is one
//! place of the template, each hole of a row lands in one slot, and a
//! shape with a repeat that cannot be placed is refused by a typed error.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::view::mount::{Chain, Mount};
use dialog_notation::view::places::{Lands, PlaceError, Places, Repeat};
use dialog_notation::view::shape::Shaped;
use dialog_notation::{Analyzer, Attribute, Element, Node, Piece, Step, Syntax, parse};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const PAGED: &str = include_str!("fixtures/paged-query.clj");
const LISTS: &str = include_str!("fixtures/paged-query-lists.clj");

/// Two places under one `li` each hold the author: two sibling repeats.
const APART: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/author :the xyz.todo/author :as text)
    (concept :todo/apart :the xyz.todo/apart :as {:html any})
    (view/html (?t :todo/apart ?line)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:li {:title ?title} ... (distinct [:b ?name]) ... (distinct [:i ?name])]))"#;

/// The shape of the view the select at the end of `text` asks.
fn shaped(text: &str) -> Result<Shaped> {
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
    let refused: Vec<String> = checked
        .refusals()
        .map(|diagnostic| diagnostic.message.clone())
        .collect();
    anyhow::ensure!(refused.is_empty(), "{refused:?}");
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some(subscription.shaped.clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no select of a view"))
}

fn paged() -> Result<Shaped> {
    shaped(&format!(
        "{PAGED}\n{LISTS}\n(select (?w :list/page {{:html ?p}}))"
    ))
}

fn apart() -> Result<Shaped> {
    shaped(&format!(
        "{APART}\n(select (?t :todo/apart {{:html ?line}}))"
    ))
}

fn places(shaped: &Shaped) -> Result<Places, PlaceError> {
    Places::shaped(shaped, &dialog_html::policies())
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
        Lands::Style(property) => match attribute("style")? {
            Attribute::Style(properties) => {
                let (_, value) = properties.iter().find(|(held, _)| held == property)?;
                match value.shown() {
                    Attribute::Variable(variable) => Some(variable.clone()),
                    _ => None,
                }
            }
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

/// Every part of the shape, its root and each repeat, is one chain's
/// level, every chain level is one part, and every hole of a row is one
/// slot of the row's markup holding the hole's field.
fn assert_placed(shaped: &Shaped, places: &Places) {
    let repeating: BTreeSet<usize> = (0..shaped.parts.len()).collect();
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
/// `list-row` it holds at its first child, ordered by the key of the
/// list's entry each row is. Each row's attributes are its holes.
#[dialog_common::test]
fn it_places_the_paged_list_as_one_chain_of_two_levels() -> Result<()> {
    let shaped = paged()?;
    let places = places(&shaped)?;
    assert_placed(&shaped, &places);
    let [
        Chain {
            id,
            parent: None,
            shared: 0,
            order,
            gathered: None,
        },
    ] = places.chains()
    else {
        panic!("{:?}", places.chains());
    };
    assert_eq!(
        order,
        &[Vec::new(), vec!["k".to_string()]],
        "the rows stand in the order of the key of the entry each is"
    );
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
    let shaped = apart()?;
    let places = places(&shaped)?;
    assert_placed(&shaped, &places);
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
/// with the place and the path it gives. The check keeps no such shape;
/// this one is altered after, its `i`s' row a bare name where the
/// template has no element.
#[dialog_common::test]
fn it_refuses_a_repeat_it_cannot_place() -> Result<()> {
    let mut shaped = apart()?;
    let index = places(&shaped)?
        .iter()
        .find_map(|(_, repeat)| (repeat.markup.tag == "i").then_some(repeat.place))
        .expect("the i");
    // The `i`s' row, `[:i ?name]`, made the bare name `?name`.
    fn bare(tree: &mut Syntax) {
        match tree {
            Syntax::Application(_, operand) => {
                for item in &mut operand.items {
                    if matches!(item, Syntax::Tuple(row)
                        if row.first().is_some_and(|tag| tag.to_string() == ":i"))
                    {
                        *item = Syntax::Variable("name".into());
                    } else {
                        bare(item);
                    }
                }
            }
            Syntax::Tuple(items) => items.iter_mut().for_each(bare),
            Syntax::Map(entries) => entries.iter_mut().for_each(|(_, value)| bare(value)),
            _ => {}
        }
    }
    bare(&mut shaped.value);
    assert!(
        matches!(
            places(&shaped),
            Err(PlaceError::Unplaced { place, ref path }) if place == index && path == &vec![1]
        ),
        "{:?}",
        places(&shaped)
    );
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
