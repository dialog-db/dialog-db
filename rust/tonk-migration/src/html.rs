//! A template of 0.5 as a tree: HTML as an author writes it, with `{field}`
//! where a value goes.

/// An element, or the text between two.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Node {
    Element(Element),
    Text(String),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Element {
    pub name: String,
    /// In their order; one with no `=` has no value.
    pub attributes: Vec<(String, Option<String>)>,
    pub children: Vec<Node>,
}

impl Element {
    pub fn attribute(&self, name: &str) -> Option<&str> {
        self.attributes
            .iter()
            .find(|(held, _)| held == name)
            .and_then(|(_, value)| value.as_deref())
    }
}

/// The names of a drawing that SVG spells with capitals. HTML has none, and a
/// browser gives them back however they were written.
const CASED: [&str; 14] = [
    "clipPath",
    "clipPathUnits",
    "gradientTransform",
    "gradientUnits",
    "lengthAdjust",
    "linearGradient",
    "maskContentUnits",
    "maskUnits",
    "pathLength",
    "preserveAspectRatio",
    "radialGradient",
    "spreadMethod",
    "textLength",
    "viewBox",
];

/// The name of an element or an attribute as a page has it.
pub(crate) fn spelled(name: &str) -> String {
    let cased = CASED.iter().find(|cased| cased.eq_ignore_ascii_case(name));
    cased.map_or_else(|| name.to_ascii_lowercase(), ToString::to_string)
}

/// The elements with no end tag.
const VOID: [&str; 14] = [
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "param", "source",
    "track", "wbr",
];

/// Read `text`. As a browser does, this reads anything: an end tag with no
/// start is passed over, and one that is missing is where its parent ends.
pub(crate) fn parse(text: &str) -> Vec<Node> {
    let mut open: Vec<Element> = vec![Element::default()];
    let mut rest = text;
    while !rest.is_empty() {
        if let Some(comment) = rest.strip_prefix("<!--") {
            rest = comment.split_once("-->").map_or("", |(_, after)| after);
        } else if rest.starts_with("<!") {
            rest = rest.split_once('>').map_or("", |(_, after)| after);
        } else if let Some(end) = rest.strip_prefix("</") {
            let (name, after) = end.split_once('>').unwrap_or((end, ""));
            close(&mut open, &spelled(name.trim()));
            rest = after;
        } else if rest.starts_with('<')
            && rest[1..].starts_with(|letter: char| letter.is_ascii_alphabetic())
        {
            let (mut element, closed, after) = start(&rest[1..]);
            rest = after;
            while open.len() > 1
                && open
                    .last()
                    .is_some_and(|last| ends(&last.name, &element.name))
            {
                fold(&mut open);
            }
            if element.name == "style" || element.name == "script" {
                let end = format!("</{}", element.name);
                let (raw, after) = rest.split_once(end.as_str()).unwrap_or((rest, ">"));
                element.children.push(Node::Text(raw.to_string()));
                rest = after.split_once('>').map_or("", |(_, after)| after);
                add(&mut open, Node::Element(element));
            } else if closed || VOID.contains(&element.name.as_str()) {
                add(&mut open, Node::Element(element));
            } else {
                open.push(element);
            }
        } else {
            let next = rest
                .char_indices()
                .skip(1)
                .find(|(_, letter)| *letter == '<');
            let end = next.map_or(rest.len(), |(at, _)| at);
            write(&mut open, &unescape(&rest[..end]));
            rest = &rest[end..];
        }
    }
    while open.len() > 1 {
        fold(&mut open);
    }
    open.pop().map(|root| root.children).unwrap_or_default()
}

fn add(open: &mut [Element], node: Node) {
    if let Some(last) = open.last_mut() {
        last.children.push(node);
    }
}

fn write(open: &mut [Element], text: &str) {
    if let Some(last) = open.last_mut() {
        match last.children.last_mut() {
            Some(Node::Text(held)) => held.push_str(text),
            _ => last.children.push(Node::Text(text.to_string())),
        }
    }
}

/// End the innermost open element.
fn fold(open: &mut Vec<Element>) {
    if let Some(mut element) = open.pop() {
        if element.name == "table" {
            element.children = bodied(element.children);
        }
        add(open, Node::Element(element));
    }
}

/// Whether an open `last` ends where a `next` starts, with no end tag.
fn ends(last: &str, next: &str) -> bool {
    match last {
        "li" => next == "li",
        "option" => matches!(next, "option" | "optgroup"),
        "dt" | "dd" => matches!(next, "dt" | "dd"),
        "td" | "th" => matches!(next, "td" | "th" | "tr" | "tbody" | "tfoot"),
        "tr" => matches!(next, "tr" | "tbody" | "tfoot"),
        "thead" | "tbody" => matches!(next, "tbody" | "tfoot"),
        "p" => BLOCK.contains(&next),
        _ => false,
    }
}

/// The elements that end an open paragraph.
const BLOCK: [&str; 29] = [
    "address",
    "article",
    "aside",
    "blockquote",
    "details",
    "div",
    "dl",
    "fieldset",
    "figure",
    "footer",
    "form",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "header",
    "hr",
    "main",
    "menu",
    "nav",
    "ol",
    "p",
    "pre",
    "section",
    "summary",
    "table",
    "ul",
];

/// The children of a table with its bare rows in a body, as a browser
/// reads them.
fn bodied(children: Vec<Node>) -> Vec<Node> {
    let mut out: Vec<Node> = Vec::new();
    let mut made = false;
    for child in children {
        let row = matches!(&child, Node::Element(element) if element.name == "tr");
        let blank = matches!(&child, Node::Text(text) if text.trim().is_empty());
        match out.last_mut() {
            Some(Node::Element(body)) if made && (row || blank) => body.children.push(child),
            _ => {
                made = row;
                out.push(match row {
                    true => Node::Element(Element {
                        name: "tbody".into(),
                        attributes: Vec::new(),
                        children: vec![child],
                    }),
                    false => child,
                });
            }
        }
    }
    out
}

fn close(open: &mut Vec<Element>, name: &str) {
    let held = open
        .iter()
        .skip(1)
        .rposition(|element| element.name == name);
    if let Some(at) = held {
        while open.len() > at + 1 {
            fold(open);
        }
    }
}

/// A start tag after its `<`: the element, whether it closes itself, and
/// what follows.
fn start(text: &str) -> (Element, bool, &str) {
    let end = text
        .find(|letter: char| letter.is_whitespace() || letter == '>' || letter == '/')
        .unwrap_or(text.len());
    let mut element = Element {
        name: spelled(&text[..end]),
        ..Element::default()
    };
    let mut rest = text[end..].trim_start();
    loop {
        if let Some(after) = rest.strip_prefix('>') {
            return (element, false, after);
        }
        if let Some(after) = rest.strip_prefix("/>") {
            return (element, true, after);
        }
        if rest.is_empty() {
            return (element, false, rest);
        }
        if let Some(after) = rest.strip_prefix('/') {
            rest = after.trim_start();
            continue;
        }
        let end = rest
            .char_indices()
            .skip(1)
            .find(|(_, letter)| letter.is_whitespace() || matches!(letter, '=' | '>' | '/'))
            .map_or(rest.len(), |(at, _)| at);
        // An event's name may hold a `/`, `on:todo/move`.
        let end = match rest.starts_with("on:") {
            true => rest
                .find(|letter: char| letter.is_whitespace() || matches!(letter, '=' | '>'))
                .unwrap_or(rest.len()),
            false => end,
        };
        let name = rest[..end].to_string();
        rest = rest[end..].trim_start();
        let value = match rest.strip_prefix('=') {
            None => None,
            Some(after) => {
                let after = after.trim_start();
                let (value, after) = match after.chars().next() {
                    Some(quote @ ('"' | '\'')) => {
                        after[1..].split_once(quote).unwrap_or((&after[1..], ""))
                    }
                    _ => {
                        let end = bare(after);
                        (&after[..end], &after[end..])
                    }
                };
                rest = after.trim_start();
                Some(unescape(value))
            }
        };
        element.attributes.push((name, value));
    }
}

/// Where a value with no quotes ends. One in braces may hold a space.
fn bare(text: &str) -> usize {
    let mut depth = 0;
    for (at, letter) in text.char_indices() {
        match letter {
            '{' => depth += 1,
            '}' => depth -= 1,
            '>' if depth <= 0 => return at,
            '/' if depth <= 0 && text[at..].starts_with("/>") => return at,
            letter if letter.is_whitespace() && depth <= 0 => return at,
            _ => {}
        }
    }
    text.len()
}

/// The character references a template is written with.
fn unescape(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        rest = &rest[at..];
        let ends = rest
            .char_indices()
            .take(12)
            .find(|(_, letter)| *letter == ';');
        let Some((end, _)) = ends else {
            out.push('&');
            rest = &rest[1..];
            continue;
        };
        let name = &rest[1..end];
        let letter = match name {
            "amp" => Some('&'),
            "lt" => Some('<'),
            "gt" => Some('>'),
            "quot" => Some('"'),
            "apos" => Some('\''),
            "nbsp" => Some('\u{a0}'),
            "times" => Some('×'),
            "middot" => Some('·'),
            "hellip" => Some('…'),
            "ndash" => Some('–'),
            "mdash" => Some('—'),
            "larr" => Some('←'),
            "rarr" => Some('→'),
            "copy" => Some('©'),
            _ => match name.strip_prefix("#x").or(name.strip_prefix("#X")) {
                Some(code) => u32::from_str_radix(code, 16).ok(),
                None => name.strip_prefix('#').and_then(|code| code.parse().ok()),
            }
            .and_then(char::from_u32),
        };
        match letter {
            Some(letter) => {
                out.push(letter);
                rest = &rest[end + 1..];
            }
            None => {
                out.push('&');
                rest = &rest[1..];
            }
        }
    }
    out.push_str(rest);
    out
}

/// A piece of a text with fields in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Segment {
    Text(String),
    Field(String),
}

/// `text` parted at each `{field}`. A `{` with no `}` is text.
pub(crate) fn segments(text: &str) -> Vec<Segment> {
    let mut out = Vec::new();
    let mut held = String::new();
    let mut rest = text;
    while let Some(at) = rest.find('{') {
        let Some(end) = rest[at..].find('}') else {
            break;
        };
        held.push_str(&rest[..at]);
        if !held.is_empty() {
            out.push(Segment::Text(std::mem::take(&mut held)));
        }
        out.push(Segment::Field(rest[at + 1..at + end].to_string()));
        rest = &rest[at + end + 1..];
    }
    held.push_str(rest);
    if !held.is_empty() {
        out.push(Segment::Text(held));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn told(nodes: &[Node]) -> String {
        nodes
            .iter()
            .map(|node| match node {
                Node::Text(text) => format!("{text:?}"),
                Node::Element(element) => {
                    let attributes: String = element
                        .attributes
                        .iter()
                        .map(|(name, value)| format!(" {name}={value:?}"))
                        .collect();
                    format!("[{}{attributes} {}]", element.name, told(&element.children))
                }
            })
            .collect()
    }

    #[test]
    fn it_reads_what_an_author_writes() {
        for (text, tree) in [
            ("<p>a &lt; b</p>", r#"[p "a < b"]"#),
            (
                "<input type=checkbox checked={done} hidden>x",
                r#"[input type=Some("checkbox") checked=Some("{done}") hidden=None ]"x""#,
            ),
            (
                "<tonk-display model=task /><b>x</b>",
                r#"[tonk-display model=Some("task") ][b "x"]"#,
            ),
            (
                "<a href=/x/{this}>y</a>",
                r#"[a href=Some("/x/{this}") "y"]"#,
            ),
            (
                "<button on:todo/move=todo/move data-a='1 2'>m</button>",
                r#"[button on:todo/move=Some("todo/move") data-a=Some("1 2") "m"]"#,
            ),
            ("a<!-- <b> -->b", r#""ab""#),
            ("<style>a > b { }</style>", r#"[style "a > b { }"]"#),
            ("<ul><li>a</ul>b</i>", r#"[ul [li "a"]]"b""#),
            ("1 < 2", r#""1 < 2""#),
            (
                "<table><tr><td>a<td>b<tr><td>c</table>",
                r#"[table [tbody [tr [td "a"][td "b"]][tr [td "c"]]]]"#,
            ),
            ("<p>a<p>b<div>c</div>", r#"[p "a"][p "b"][div "c"]"#),
            ("<ul><li>a<li><b>b</b></ul>", r#"[ul [li "a"][li [b "b"]]]"#),
        ] {
            assert_eq!(told(&parse(text)), tree, "{text}");
        }
    }

    #[test]
    fn it_reads_anything() {
        for text in [
            "<",
            "<a",
            "<a b",
            "<a b=",
            "<a b='",
            "</",
            "<!--",
            "<style>",
            "{",
            "&#xffffffff;",
            "é<é",
        ] {
            parse(text);
            segments(text);
        }
    }
}
