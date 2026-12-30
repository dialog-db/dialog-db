//! The routes of a space: which page a path opens.
//!
//! 0.5 stores a route under an entity of its own, its path as one text,
//! `/space/{id}/{*rest}`, and the address of its page. 0.6 stores the path on
//! the page's name, as a list: `[:space ?id (text ?rest)]`.
//!
//! - `{name}` is `?name`, one part between two slashes.
//! - `{*name}` is `(text ?name)`: whatever there is up to the fixed text after
//!   it, or to the end, slashes too.
//! - A fixed part is a keyword, or a text where no keyword says it, or where
//!   it stands beside a variable: `[(text ?entity) "@" (text ?model)]`.
//!
//! Two items have a slash between them unless one of them is a text, which has
//! its slashes in it: `/my page/a` is `["my page/" :a]`.

use dialog_corpus::{Entity, Value};
use dialog_notation::Syntax;

use crate::names::Names;
use crate::{Converted, Kept, Origin, Outcome, Space};

/// The path of a page, in the domain of Dialog's router.
pub(crate) const DOMAIN: &str = "router.dialog";
/// The name of the relation in it.
pub(crate) const PATH: &str = "path";

/// The word around a variable that takes slashes.
const SPAN: &str = "text";

/// What stands between the page and its path in the text of a route.
const SAYS: &str = " :page/path* '";

/// Every route of `space`. One of the library's own whose page the library of
/// 0.6 has no more, or the space does not hold, is left out.
pub(crate) fn outcomes(space: &Space, names: &Names) -> Vec<Outcome> {
    let mut out = Vec::new();
    for (address, route) in &space.routes {
        let page = names.page(space, &route.page);
        let short = page.map(|page| match names.concepts.get(page) {
            _ if space.library.contains(page) => names.library.get(page).ok_or(None),
            Some(Ok(record)) => Ok(&record.short),
            _ => Err(Some(page)),
        });
        let result = match short {
            Some(Ok(page)) => path(&route.path).map(|path| Converted {
                text: format!("(assert (:{page}{SAYS}{path}))"),
                ..Converted::default()
            }),
            Some(Err(Some(page))) => Err(Kept::Needs {
                origin: Origin::Concept(page.clone()),
            }),
            None | Some(Err(None)) if route.library || route.page.ends_with(':') => continue,
            None | Some(Err(None)) => Err(Kept::Missing {
                name: route.page.clone(),
            }),
        };
        out.push(Outcome {
            of: Origin::Route(address.clone()),
            result,
        });
    }
    out
}

/// The fact that the text of a route says: the page's name, and the list.
pub(crate) fn fact(text: &str) -> Option<(Entity, Value)> {
    let said = text.strip_prefix("(assert (:")?.strip_suffix("))")?;
    let (page, path) = said.split_once(SAYS)?;
    Some((format!("{page}:").parse().ok()?, value(path)?))
}

/// The value the notation stores for `'` and `path`.
fn value(path: &str) -> Option<Value> {
    let forms = dialog_notation::read(path).ok()?;
    let [form] = forms.as_slice() else {
        return None;
    };
    Syntax::try_from(form).ok()?.value().ok()
}

/// A part of a path of 0.5.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Piece<'a> {
    Fixed(&'a str),
    /// `{name}`.
    One(&'a str),
    /// `{*name}`.
    Span(&'a str),
}

/// The pieces of a path, or what is wrong with it: tonk's router reads none
/// with a brace left open, and such a route opened no page.
fn pieces(path: &str) -> Result<Vec<Piece<'_>>, String> {
    let mut pieces = Vec::new();
    let mut rest = path;
    while !rest.is_empty() {
        let fixed = rest.find(['{', '}']).unwrap_or(rest.len());
        if fixed > 0 {
            pieces.push(Piece::Fixed(&rest[..fixed]));
            rest = &rest[fixed..];
            continue;
        }
        let Some((name, after)) = rest.strip_prefix('{').and_then(|rest| rest.split_once('}'))
        else {
            return Err(format!("{path} has a brace without its other one"));
        };
        let (name, piece) = match name.strip_prefix('*') {
            Some(name) => (name, Piece::Span(name)),
            None => (name, Piece::One(name)),
        };
        let named = name.starts_with(|first: char| first.is_ascii_alphabetic())
            && (name.chars()).all(|part| part.is_ascii_alphanumeric() || "-_".contains(part));
        if !named {
            return Err(format!("{path} has a variable {{{name}}}"));
        }
        pieces.push(piece);
        rest = after;
    }
    Ok(pieces)
}

/// The list that says `path`.
fn path(path: &str) -> Result<String, Kept> {
    let unsaid = |said: String| Kept::NoCounterpart { said };
    let Some(rest) = path.strip_prefix('/') else {
        return Err(unsaid(format!(
            "{path}, a path that doesn't begin with a slash, which no address fits"
        )));
    };
    if rest.is_empty() {
        return Ok("[]".into());
    }
    if rest.ends_with('/') {
        return Err(unsaid(format!(
            "{path}, a path that ends in a slash, which no address fits"
        )));
    }
    let pieces = pieces(rest).map_err(unsaid)?;
    let mut names: Vec<&str> = Vec::new();
    for (at, piece) in pieces.iter().enumerate() {
        let (Piece::One(name) | Piece::Span(name)) = piece else {
            continue;
        };
        if names.contains(name) {
            return Err(unsaid(format!("{path} has {{{name}}} twice")));
        }
        names.push(name);
        if matches!(pieces.get(at + 1), Some(Piece::One(_) | Piece::Span(_))) {
            return Err(unsaid(format!(
                "{path} has two variables with nothing between them"
            )));
        }
    }

    let mut items: Vec<Item> = Vec::new();
    // Whether a slash stands before the next item, unsaid so far.
    let mut slash = false;
    for (at, piece) in pieces.iter().enumerate() {
        let text = match piece {
            Piece::Fixed(text) => text,
            Piece::One(name) => {
                push(&mut items, Item::Form(format!("?{name}")), &mut slash);
                continue;
            }
            Piece::Span(name) => {
                let form = format!("({SPAN} ?{name})");
                push(&mut items, Item::Form(form), &mut slash);
                continue;
            }
        };
        let parts: Vec<&str> = text.split('/').collect();
        for (part, name) in parts.iter().enumerate() {
            slash |= part > 0;
            // An empty part between two slashes, `//`, is a slash of its own.
            if name.is_empty() {
                if part > 0 && part + 1 < parts.len() {
                    push(&mut items, Item::Text(String::new()), &mut slash);
                }
                continue;
            }
            let alone = (part > 0 || at == 0) && (part + 1 < parts.len() || at + 1 == pieces.len());
            let item = match alone && is_keyword(name) {
                true => Item::Form(format!(":{name}")),
                false => Item::Text(name.to_string()),
            };
            push(&mut items, item, &mut slash);
        }
    }
    let items: Vec<String> = items.iter().map(Item::said).collect();
    let said = format!("[{}]", items.join(" "));
    match value(&said) {
        Some(_) => Ok(said),
        None => Err(unsaid(format!("{path}, as {said}"))),
    }
}

/// An item of a list.
#[derive(Debug)]
enum Item {
    /// A keyword or a variable.
    Form(String),
    /// A fixed text, with its slashes.
    Text(String),
}

impl Item {
    fn said(&self) -> String {
        match self {
            Item::Form(form) => form.clone(),
            Item::Text(text) => {
                format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
            }
        }
    }
}

/// Puts `item` last, with a `slash` before it where one stands there: beside a
/// text the slash is in that text.
fn push(items: &mut Vec<Item>, item: Item, slash: &mut bool) {
    let slash = std::mem::take(slash);
    match (items.last_mut(), item) {
        (Some(Item::Text(last)), Item::Text(text)) => {
            if slash {
                last.push('/');
            }
            last.push_str(&text);
        }
        (Some(Item::Text(last)), item) => {
            if slash {
                last.push('/');
            }
            items.push(item);
        }
        (Some(Item::Form(_)), Item::Text(text)) if slash => {
            items.push(Item::Text(format!("/{text}")));
        }
        (_, item) => items.push(item),
    }
}

/// Whether a keyword says the fixed part `name`.
fn is_keyword(name: &str) -> bool {
    name.starts_with(|first: char| first.is_ascii_lowercase())
        && (name.chars())
            .all(|part| part.is_ascii_lowercase() || part.is_ascii_digit() || part == '-')
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dialog_corpus::Value;

    use super::{Piece, path, pieces, value};
    use crate::{Concept, Kept, Origin, Route, Space, convert};

    /// Each path of tonk's libraries from v0.6.16 to v0.9.5, and those beside
    /// them that a person may have.
    const PATHS: &[(&str, &str)] = &[
        ("/", "[]"),
        ("/account", "[:account]"),
        ("/console/history", "[:console :history]"),
        (
            "/console/history/{*entity}",
            "[:console :history (text ?entity)]",
        ),
        ("/console/tasks", "[:console :tasks]"),
        ("/console/tree", "[:console :tree]"),
        ("/console/tree/{*entity}", "[:console :tree (text ?entity)]"),
        ("/diagnose", "[:diagnose]"),
        ("/inspector", "[:inspector]"),
        ("/join", "[:join]"),
        ("/join/{*url}", "[:join (text ?url)]"),
        ("/notebook", "[:notebook]"),
        ("/notebook/{*entity}", "[:notebook (text ?entity)]"),
        ("/seed/{*url}", "[:seed (text ?url)]"),
        ("/settings", "[:settings]"),
        ("/settings/agent", "[:settings :agent]"),
        ("/settings/link", "[:settings :link]"),
        ("/space/{id}", "[:space ?id]"),
        ("/space/{id}/{*rest}", "[:space ?id (text ?rest)]"),
        (
            "/{*entity}@{*model}!{*view}",
            "[(text ?entity) \"@\" (text ?model) \"!\" (text ?view)]",
        ),
        (
            "/{*entity}@{*model}",
            "[(text ?entity) \"@\" (text ?model)]",
        ),
        ("/{*model}", "[(text ?model)]"),
        ("/{*rest}", "[(text ?rest)]"),
        // The slashes beside a text are in it.
        ("/my page/a", "[\"my page/\" :a]"),
        ("/x/2024/{id}", "[:x \"/2024/\" ?id]"),
        ("/x/2024", "[:x \"/2024\"]"),
        ("/2024/12/{day}", "[\"2024/12/\" ?day]"),
        ("/über/a", "[\"über/\" :a]"),
        ("/x/{a}-{b}/y", "[:x ?a \"-\" ?b :y]"),
        ("/x/a-{b}/y", "[:x \"/a-\" ?b :y]"),
        ("/x/{a}-b/y", "[:x ?a \"-b/\" :y]"),
        ("/{a}/b@{*c}", "[?a \"/b@\" (text ?c)]"),
        ("/{*a}/edit", "[(text ?a) :edit]"),
        ("/a//b", "[:a \"//\" :b]"),
        ("/say \"hi\"", "[\"say \\\"hi\\\"\"]"),
        ("/Notes/{Id}", "[\"Notes/\" ?Id]"),
    ];

    /// Each address with what a route may take of it.
    const ADDRESSES: &[&str] = &[
        "/",
        "/notebook",
        "/notebook/tonk:notebook/a/b",
        "/notebookx",
        "/id:a/b@tonk/person!a/b",
        "/id:a@b@c",
        "/id:a@b",
        "/space/did%3Akey%3Az1",
        "/space/did:key:z1",
        "/space/a/b",
        "/space/a/b/c",
        "/space",
        "/spacex/a",
        "/console/tree",
        "/console/tree/id:a/b",
        "/console",
        "/settings/link",
        "/settingslink",
        "/join/https://tonk.network/space/a",
        "/my page/a",
        "/my pagea",
        "/x/2024/a",
        "/x2024/a",
        "/x/2024",
        "/2024/12/3",
        "/über/a",
        "/x/a-b/y",
        "/x/a-b-c/y",
        "/x/a-/y",
        "/xa-b/y",
        "/x/a-by",
        "/a/b@c/d",
        "/a/b/edit",
        "/a/edit",
        "/aedit",
        "/a//b",
        "/a/b",
        "/say \"hi\"",
        "/Notes/a",
    ];

    type Taken = Option<BTreeMap<String, String>>;

    /// One item to match: a text, or a variable and whether it takes slashes.
    enum Match {
        Text(String),
        Variable(String, bool),
    }

    /// What `items` take of `address`, as tonk's router of 0.5 does.
    fn taken(items: &[Match], address: &str) -> Taken {
        let mut taken = BTreeMap::new();
        let mut rest = address;
        for (at, item) in items.iter().enumerate() {
            match item {
                Match::Text(text) => rest = rest.strip_prefix(text.as_str())?,
                Match::Variable(name, slashes) => {
                    let run = match slashes {
                        true => rest,
                        false => rest.split('/').next()?,
                    };
                    let next = items[at + 1..].iter().find_map(|item| match item {
                        Match::Text(text) => Some(text),
                        Match::Variable(..) => None,
                    });
                    let end = match next {
                        Some(text) => rest.find(text.as_str()).filter(|end| *end <= run.len())?,
                        None => run.len(),
                    };
                    if end == 0 {
                        return None;
                    }
                    taken.insert(name.clone(), rest[..end].to_string());
                    rest = &rest[end..];
                }
            }
        }
        rest.is_empty().then_some(taken)
    }

    fn before(path: &str) -> Vec<Match> {
        let pieces = pieces(path).expect("a path");
        let pieces = pieces.iter().map(|piece| match piece {
            Piece::Fixed(text) => Match::Text(text.to_string()),
            Piece::One(name) => Match::Variable(name.to_string(), false),
            Piece::Span(name) => Match::Variable(name.to_string(), true),
        });
        pieces.collect()
    }

    /// The stored list, read as #2501 says a router reads it.
    fn now(list: &str) -> Vec<Match> {
        let list = value(list).expect("a value");
        let items = dialog_notation::value::list(&list).expect("a list");
        let mut out = vec![Match::Text("/".into())];
        // Whether what came last asks for a slash before the next.
        let mut apart = false;
        for item in items.unwrap_or_default() {
            let symbol = |value: &Value| match value {
                Value::Symbol(symbol) => symbol.to_string().trim_start_matches('/').to_string(),
                other => panic!("{other:?}"),
            };
            let (item, is_text) = match &item {
                Value::String(text) => (Match::Text(text.clone()), true),
                Value::Entity(name) => {
                    let name = name.to_string();
                    (Match::Text(name.trim_end_matches(':').into()), false)
                }
                Value::Symbol(_) => (Match::Variable(symbol(&item)[1..].into(), false), false),
                other => {
                    let form = dialog_notation::value::list(other).expect("a form");
                    let form = form.unwrap_or_default();
                    let [word, name] = form.as_slice() else {
                        panic!("{other:?}");
                    };
                    assert_eq!(symbol(word), "text");
                    (Match::Variable(symbol(name)[1..].into(), true), false)
                }
            };
            if apart && !is_text {
                out.push(Match::Text("/".into()));
            }
            apart = !is_text;
            out.push(item);
        }
        // Fixed texts side by side are one, as they are in a path.
        let mut joined: Vec<Match> = Vec::new();
        for item in out {
            match (joined.last_mut(), item) {
                (Some(Match::Text(last)), Match::Text(text)) => last.push_str(&text),
                (_, item) => joined.push(item),
            }
        }
        joined
    }

    #[test]
    fn it_says_a_path_as_a_list() {
        for (was, list) in PATHS {
            assert_eq!(path(was).as_deref(), Ok(*list), "{was}");
        }
    }

    /// The list takes the addresses the path did, and the same of each.
    #[test]
    fn it_opens_the_same_addresses() {
        let mut opened = 0;
        for (was, list) in PATHS {
            let (before, now) = (before(was), now(list));
            for address in ADDRESSES {
                let taken = (taken(&before, address), taken(&now, address));
                assert_eq!(taken.0, taken.1, "{address} by {was}, {list}");
                opened += usize::from(taken.0.is_some());
            }
        }
        assert!(opened > ADDRESSES.len(), "{opened}");
        let of = |path: &str, address| taken(&now(path), address).unwrap_or_default();
        let artifact = of("[(text ?entity) \"@\" (text ?model)]", "/id:a@b@c");
        assert_eq!((&*artifact["entity"], &*artifact["model"]), ("id:a", "b@c"));
        let space = of("[:space ?id]", "/space/did%3Akey%3Az1");
        assert_eq!(space["id"], "did%3Akey%3Az1");
    }

    /// A person's route whose page is gone or not converted says so. One of
    /// the library's whose page 0.6 has no more is left out.
    #[test]
    fn it_brings_a_route_where_its_page_is() {
        let route = |path: &str, page: &str, library| Route {
            path: path.into(),
            page: page.into(),
            library,
        };
        let mut space = Space::default();
        for address in ["id:my/page", "tonk:diagnose/route", "id:odd"] {
            space.concepts.insert(address.into(), Concept::default());
        }
        space.names.insert("my/page".into(), "id:my/page".into());
        space.library.insert("tonk:diagnose/route".into());
        space.unreadable.insert("id:odd".into(), "a field".into());
        space.routes = BTreeMap::from([
            ("r:1".into(), route("/mine/{id}", "id:my/page", false)),
            (
                "r:2".into(),
                route("/diagnose", "tonk:diagnose/route", true),
            ),
            ("r:3".into(), route("/debug", "tonk:diagnose/route", false)),
            ("r:4".into(), route("/lost", "id:lost", false)),
            ("r:5".into(), route("/odd", "id:odd", false)),
            ("r:6".into(), route("/mine/", "id:my/page", false)),
        ]);
        let mut routes = BTreeMap::new();
        for outcome in convert(&space) {
            if let Origin::Route(address) = outcome.of {
                routes.insert(address, outcome.result.map(|converted| converted.text));
            }
        }
        let missing = |name: &str| Err(Kept::Missing { name: name.into() });
        assert_eq!(routes.len(), 5, "{routes:?}");
        let mine = routes["r:1"].as_deref();
        assert_eq!(mine, Ok("(assert (:my/page :page/path* '[:mine ?id]))"));
        assert_eq!(routes["r:3"], missing("tonk:diagnose/route"));
        assert_eq!(routes["r:4"], missing("id:lost"));
        let origin = Origin::Concept("id:odd".into());
        assert_eq!(routes["r:5"], Err(Kept::Needs { origin }));
        assert!(matches!(routes["r:6"], Err(Kept::NoCounterpart { .. })));
    }

    /// What opened no page before, or says two things, has no list.
    #[test]
    fn it_keeps_a_path_that_no_list_says() {
        for (was, why) in [
            ("notes", "begin with a slash"),
            ("/notes/", "ends in a slash"),
            ("/{id", "a brace"),
            ("/id}", "a brace"),
            ("/{}", "a variable"),
            ("/{a b}", "a variable"),
            ("/{a}{*b}", "nothing between"),
            ("/{a}/{a}", "twice"),
        ] {
            let kept = path(was).map_err(|kept| kept.to_string());
            assert!(
                matches!(&kept, Err(said) if said.contains(why)),
                "{was}: {kept:?}"
            );
        }
    }
}
