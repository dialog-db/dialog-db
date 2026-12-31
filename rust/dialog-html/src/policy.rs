//! The HTML renderer's policy for the `ui` display: which elements and
//! attributes a page accepts of a view, and the shapes through which a
//! row's values would reach script, refused.
//!
//! A template makes only the elements of one flat table, `ELEMENTS`: the
//! HTML elements of sections and text, lists, tables, forms and media,
//! and custom elements, which the page defines. `[:svg …]` and what is in
//! it is a drawing's, under a list of its own ([`svg`]). Every other element
//! is refused, MathML's among them. Of the attributes, it refuses the
//! shapes known to let a row's values reach script: a name or local name
//! `on…` that is no `on/` event, `xml/base`, `srcdoc`, a `style` whose text
//! a value writes, and an attribute that takes a URL (`URLS`) unless fixed text
//! settles its scheme as `http`, `https` or `mailto` or starts it with a
//! path, a query or a fragment (`/`, `?`, `#`), a constant included. A
//! `srcset` a value is written into is refused, since each of its URLs
//! follows a comma; a constant one has each of its URLs checked. Names
//! are compared in any case, a namespaced one written with `/` as the
//! page reads it, `xlink:href`, and a fixed start with a control
//! character or a space is refused. This is a refusal of known dangerous
//! shapes and no sanitizer: the back end stays the boundary.
//!
//! The rules were the notation's until 2026-12-01, when the maintainer
//! decided a renderer chooses what it accepts: "I would imagine
//! renderrer chooses what to accept and what to reject". They are
//! unchanged.

use std::collections::{BTreeMap, BTreeSet};

use dialog_notation::view::policy::{Policies, Policy, UI};
use dialog_notation::view::{Attribute, Namespace, Piece, attribute};
use dialog_notation::{Error, Syntax};

pub(crate) mod style;
pub(crate) mod svg;

/// The HTML renderer's policy, for the `ui` display.
///
/// It takes a hyphenated attribute that is not `data-…`, `aria-…` or
/// HTML's own only on the custom element the page lists it for
/// ([`Html::listing`]), or on one that is not the page's, where it says
/// which are ([`Html::owning`]). The default lists none and says nothing.
#[derive(Clone, Debug, Default)]
pub struct Html {
    /// The hyphenated attributes each custom element takes.
    listed: BTreeMap<String, BTreeSet<String>>,
    /// How the names of the page's own custom elements begin, beside those
    /// listed, where it says so.
    owned: Option<BTreeSet<String>>,
}

impl Html {
    /// This policy, taking the hyphenated `attributes` of the custom
    /// element `element` too, `copy-label` of `wa-copy-button`: the page
    /// that defines an element knows the names it reads.
    ///
    /// ```no_run
    /// # fn main() -> Result<(), dialog_notation::Error> {
    /// use dialog_html::Html;
    /// use dialog_notation::view::policy::{Policies, UI};
    ///
    /// let html = Html::default()
    ///     .listing("wa-copy-button", ["copy-label", "success-label"])?
    ///     .listing("tonk-blob-media", ["content-type"])?;
    /// let analyzer =
    ///     dialog_notation::Analyzer::new()?.with_policies(Policies::new().with(UI, html));
    /// # let _ = analyzer;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A listed name is taken on that element alone, and its value is
    /// written as text, whatever it is: list no name whose value the
    /// element runs, puts in the page as markup, or loads as a URL. A
    /// page's places are read under the same policies as its analyzer's
    /// views.
    ///
    /// Refused here, and never at a view: an `element` that is no custom
    /// element, as `Error::Refused`; and a name no list opens, as
    /// `Error::Unsafe`: one with no hyphen, which needs no list and whose
    /// value is checked whoever defines the element (`style`, `href`); a
    /// handler's, `on-…`; one not lowercase words joined by hyphens; and
    /// one a script library reads as code on any element, `x-…`, `hx-…`,
    /// `v-…` and `ng-…`. Any other name a library on the page reads is the
    /// page's to leave out.
    pub fn listing<'a>(
        mut self,
        element: &str,
        attributes: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, Error> {
        if !custom(element) {
            return Err(Error::Refused(format!(
                "{element} is no custom element, a lowercase name with a `-`: a page lists the \
                 attributes of the elements it defines"
            )));
        }
        let names = self.listed.entry(element.to_string()).or_default();
        for name in attributes {
            let refused = |why: &str| {
                Error::Unsafe(format!("{name} listed as an attribute of {element}: {why}"))
            };
            shaped(name).map_err(refused)?;
            if !name.contains('-') {
                return Err(refused(
                    "a name with no hyphen is taken without a list, and its value is checked \
                     as any element's is",
                ));
            }
            if directive(name) {
                return Err(refused(
                    "a script library reads a name that starts so as code, on any element",
                ));
            }
            names.insert(name.to_string());
        }
        Ok(self)
    }

    /// This policy, for a page that shows elements other people define too.
    /// Its own custom elements are those listed ([`Html::listing`], with no
    /// attributes where they take none) and those whose name begins with
    /// one of `prefixes`, `tonk-`: they take the hyphenated attributes
    /// listed and no other. Every other custom element takes any, except the
    /// names no list opens, so that `:start-at` of somebody's `my-card` needs
    /// nobody's list.
    ///
    /// ```no_run
    /// # fn main() -> Result<(), dialog_notation::Error> {
    /// use dialog_html::Html;
    ///
    /// let html = Html::default()
    ///     .owning(["tonk-", "wa-"])?
    ///     .listing("wa-copy-button", ["copy-label"])?
    ///     .listing("blob-media", ["content-type"])?
    ///     .listing("prose-editor", [])?;
    /// # let _ = html;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// An element the page defines and does not name here is taken for
    /// somebody else's. A value written into another's attribute is text, as
    /// it is in one with no hyphen: what the element does with it is its
    /// author's to answer for.
    ///
    /// Refused as `Error::Refused`: a prefix that is not lowercase letters,
    /// digits and hyphens, starting with a letter and ending with a `-`.
    pub fn owning<'a>(
        mut self,
        prefixes: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, Error> {
        let owned = self.owned.get_or_insert_default();
        for prefix in prefixes {
            if !prefix.ends_with('-') || !custom(prefix) {
                return Err(Error::Refused(format!(
                    "{prefix} begins no custom element's name as a page's own: write it with its \
                     hyphen, `tonk-`"
                )));
            }
            owned.insert(prefix.to_string());
        }
        Ok(self)
    }

    /// Whether the hyphenated attribute `name` is taken on the element `tag`:
    /// the page lists it there, or the element is somebody else's and no
    /// script library reads a name that starts so.
    fn lists(&self, tag: &str, name: &str) -> bool {
        let tag = tag.trim().to_ascii_lowercase();
        if let Some(names) = self.listed.get(&tag) {
            return names.contains(name);
        }
        self.owned.as_ref().is_some_and(|owned| {
            custom(&tag)
                && !owned.iter().any(|prefix| tag.starts_with(prefix.as_str()))
                && !directive(name)
        })
    }
}

/// The first words of the hyphenated names script libraries read as code:
/// Alpine's `x-init`, htmx's `hx-get`, Vue's `v-html` and AngularJS's
/// `ng-click`. No list opens them.
const LIBRARIES: [&str; 4] = ["x", "hx", "v", "ng"];

/// Whether `name` starts as the directives of [`LIBRARIES`] do.
fn directive(name: &str) -> bool {
    let first = name.split('-').next().unwrap_or_default();
    LIBRARIES.contains(&first)
}

impl Policy for Html {
    /// A view makes HTML's elements and SVG's, each by its own list.
    fn namespace(&self, _: &str, _: Namespace, _: &Syntax) -> Result<(), Error> {
        Ok(())
    }

    fn element(&self, tag: &str, namespace: Namespace, tree: &Syntax) -> Result<(), Error> {
        if namespace == Namespace::Svg {
            return svg::element(tag, tree);
        }
        if made(tag) {
            if void(tag) && holds(tree) {
                return Err(Error::Refused(format!(
                    "{tree}: [:{tag} …] holds nothing: a page reads it with no end tag, so \
                     what is written in it would stand after it"
                )));
            }
            return Ok(());
        }
        let said = format!(
            "{tree}: [:{tag} …] is no element a view makes: a view makes the HTML \
             elements of text, lists, tables, forms and media, custom elements, and \
             drawings, `[:svg …]`"
        );
        // Only an element that runs or loads what it holds, or moves
        // what every URL is read against, is a way to script.
        if scripted(tree) {
            return Err(Error::Unsafe(said));
        }
        // An attribute of it a row's values reach script by is said as
        // one.
        if let Syntax::Tuple(items) = tree
            && let Some(Syntax::Map(entries)) = items.get(1)
        {
            for (key, value) in entries {
                if let Syntax::Reference(name) = key
                    && let Ok(attribute) = attribute(name, value)
                {
                    safe(tag, name, &attribute, self.lists(tag, name))?;
                }
            }
        }
        Err(Error::Refused(said))
    }

    fn attribute(
        &self,
        tag: &str,
        namespace: Namespace,
        name: &str,
        value: &Attribute,
    ) -> Result<(), Error> {
        if namespace == Namespace::Svg {
            return svg::attribute(tag, name, value);
        }
        safe(tag, name, value, self.lists(tag, name))
    }
}

/// The HTML elements a view makes: those of sections and text, lists,
/// tables, forms and media. Nothing that runs, loads or embeds what it
/// names (`script`, `iframe`, `object`, `embed`, `frame`), nothing that
/// changes how the page around it is read (`style`, `link`, `meta`,
/// `base`, `html`, `head`, `body`), no `template`, and no MathML: every
/// element not here is refused. `[:svg …]` starts a drawing, whose elements
/// are [`svg`]'s.
const ELEMENTS: [&str; 94] = [
    // sections and grouping
    "div",
    "p",
    "section",
    "article",
    "aside",
    "header",
    "footer",
    "main",
    "nav",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "hgroup",
    "address",
    "blockquote",
    "figure",
    "figcaption",
    "hr",
    "pre",
    "details",
    "summary",
    "dialog",
    "search",
    // text
    "span",
    "a",
    "em",
    "strong",
    "small",
    "s",
    "cite",
    "q",
    "dfn",
    "abbr",
    "ruby",
    "rt",
    "rp",
    "data",
    "time",
    "code",
    "var",
    "samp",
    "kbd",
    "sub",
    "sup",
    "i",
    "b",
    "u",
    "mark",
    "bdi",
    "bdo",
    "br",
    "wbr",
    "ins",
    "del",
    // lists
    "ul",
    "ol",
    "li",
    "dl",
    "dt",
    "dd",
    "menu",
    // tables
    "table",
    "caption",
    "colgroup",
    "col",
    "thead",
    "tbody",
    "tfoot",
    "tr",
    "th",
    "td",
    // forms
    "form",
    "label",
    "input",
    "button",
    "select",
    "datalist",
    "optgroup",
    "option",
    "textarea",
    "output",
    "progress",
    "meter",
    "fieldset",
    "legend",
    // media
    "img",
    "picture",
    "source",
    "audio",
    "video",
    "track",
];

/// The names with a `-` that are SVG's and MathML's, not custom
/// elements.
const RESERVED: [&str; 8] = [
    "annotation-xml",
    "color-profile",
    "font-face",
    "font-face-src",
    "font-face-uri",
    "font-face-format",
    "font-face-name",
    "missing-glyph",
];

/// The elements not made that would let a row's values reach script:
/// each runs or loads what it holds, or, `base`, changes what every URL
/// on the page is read against.
/// `style`, `link` and `meta` load or move to what they name; the
/// animation elements and `foreignObject` set any attribute of another,
/// or hold HTML, inside SVG (gaps row 40).
const SCRIPTED: [&str; 18] = [
    "script",
    "iframe",
    "frame",
    "frameset",
    "object",
    "embed",
    "applet",
    "portal",
    "base",
    "style",
    "link",
    "meta",
    "set",
    "animate",
    "animatemotion",
    "animatetransform",
    "foreignobject",
    "noscript",
];

/// Whether `tree` is, or holds, an element of [`SCRIPTED`]: SVG or
/// MathML holding one is a way to script, and alone is only not made.
fn scripted(tree: &Syntax) -> bool {
    let mut open = vec![tree];
    while let Some(part) = open.pop() {
        if let Syntax::Tuple(items) = part {
            if let Some(tag) = items.first().and_then(Syntax::as_label)
                && SCRIPTED.contains(&tag.to_ascii_lowercase().as_str())
            {
                return true;
            }
            open.extend(items.iter());
        }
    }
    false
}

/// Whether a view makes the element `tag`: one of [`ELEMENTS`], or a
/// custom element, a lowercase name with a `-` that SVG and MathML do
/// not reserve, which the page defines.
fn made(tag: &str) -> bool {
    let tag = tag.trim().to_ascii_lowercase();
    ELEMENTS.contains(&tag.as_str()) || custom(&tag)
}

/// Whether `tag` is a custom element's name.
fn custom(tag: &str) -> bool {
    tag.starts_with(|first: char| first.is_ascii_lowercase())
        && tag.contains('-')
        && tag
            .chars()
            .all(|part| part.is_ascii_lowercase() || part.is_ascii_digit() || part == '-')
        && !RESERVED.contains(&tag)
}

/// The elements a page parses with no end tag, which hold nothing.
const VOID: [&str; 13] = [
    "area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta", "source", "track",
    "wbr",
];

/// Whether `tag` names a void element: one written with no end tag,
/// holding nothing.
pub(crate) fn void(tag: &str) -> bool {
    VOID.contains(&tag.trim().to_ascii_lowercase().as_str())
}

/// Whether an element's tree holds anything past its tag and its
/// attributes.
fn holds(tree: &Syntax) -> bool {
    match tree {
        Syntax::Tuple(items) => match items.get(1) {
            Some(Syntax::Map(_)) => items.len() > 2,
            _ => items.len() > 1,
        },
        _ => false,
    }
}

/// The attributes whose value is a URL a browser follows or loads, older
/// HTML's among them.
const URLS: [&str; 19] = [
    "href",
    "src",
    "srcset",
    "action",
    "formaction",
    "poster",
    "data",
    "ping",
    "background",
    "cite",
    "manifest",
    "lowsrc",
    "dynsrc",
    "longdesc",
    "usemap",
    "codebase",
    "classid",
    "profile",
    "archive",
];

/// Whether the attribute `name` takes a URL: what a value written into
/// it is percent-encoded for, where it is drawn.
pub(crate) fn takes_url(name: &str) -> bool {
    URLS.contains(&name)
}

/// The schemes a URL may name: the web's and mail's.
const SCHEMES: [&str; 3] = ["http", "https", "mailto"];

/// Whether the fixed start of a URL settles that it names no other
/// scheme than the web's or mail's, whatever follows it. `whole` says
/// the start is the whole URL. A start with a control character or a
/// space in it is refused outright, the classic ways round a check.
fn settled(start: &str, whole: bool) -> bool {
    if start.chars().any(|c| c.is_control() || c.is_whitespace()) {
        return false;
    }
    match start.find([':', '/', '?', '#']) {
        // A scheme is what comes before a `:` with no `/`, `?` or `#`
        // before it.
        Some(at) if start[at..].starts_with(':') => {
            SCHEMES.contains(&start[..at].to_ascii_lowercase().as_str())
        }
        // A path, a query or a fragment comes first: no scheme follows.
        Some(_) => true,
        // No sign yet: what follows could still make a scheme, unless
        // nothing follows.
        None => whole,
    }
}

/// The hyphenated names of HTML attributes that are neither `data-…`
/// nor `aria-…`.
const HYPHENATED: [&str; 1] = ["accept-charset"];

/// Whether `name` is an attribute name a view writes, by its shape alone:
/// lowercase letters and digits in segments joined by single hyphens,
/// the first starting with a letter; no segment `on…`, which is a
/// handler's; and a hyphenated name only `data-…`, `aria-…` or an HTML
/// attribute's. That leaves out every way a script library reads an
/// attribute as code that this crate knows of without naming the
/// library: `@click`, `:class`, `v-on:click`, `x-on:click` and
/// `hx-on:click` hold a `:` or `@`; `hx-on--click` an empty segment;
/// `x-data`, `x-init`, `hx-get`, `v-bind` and `ng-click` are hyphenated
/// with another first segment. A name with no hyphen is taken whatever
/// it is, an HTML attribute or a custom element's own (`subject`,
/// `draft`). What it cannot see is a library that reads `data-…` names
/// as code, htmx's `data-hx-…` among them: the page that loads such a
/// library is the boundary there.
fn named(name: &str, listed: bool) -> Result<(), &'static str> {
    shaped(name)?;
    let first = name.split('-').next().unwrap_or_default();
    if name.contains('-')
        && !matches!(first, "data" | "aria")
        && !HYPHENATED.contains(&name)
        && !listed
    {
        return Err(
            "a hyphenated name is data-…, aria-…, an HTML attribute's, or one the page lists for \
             its custom element: any other is a script library's directive",
        );
    }
    Ok(())
}

/// Whether `name` is shaped as an attribute's and is no handler's,
/// whoever defines it.
fn shaped(name: &str) -> Result<(), &'static str> {
    let segments: Vec<&str> = name.split('-').collect();
    let shaped = name.starts_with(|first: char| first.is_ascii_lowercase())
        && segments.iter().all(|segment| {
            !segment.is_empty()
                && segment
                    .chars()
                    .all(|part| part.is_ascii_lowercase() || part.is_ascii_digit())
        });
    if !shaped {
        return Err(
            "an attribute's name is lowercase letters and digits joined by single hyphens: \
             a name with `:`, `/`, `@`, `.`, an uppercase letter or an empty segment is a \
             namespace's or a script library's",
        );
    }
    // A handler: `onclick`, or a later segment that is `on` itself, as
    // Datastar's `data-on-click` and htmx's `data-hx-on`. A word that
    // only starts with it, `data-online`, is data.
    let handler = segments
        .first()
        .is_some_and(|first| first.starts_with("on"))
        || segments.iter().skip(1).any(|segment| *segment == "on");
    if handler {
        return Err(
            "an attribute named on… is a handler: a handler is a send under the event's \
             HTML key, `:onclick (:todo/pick! {:item ?t})`",
        );
    }
    Ok(())
}

/// Refuse an attribute through which a row's values could reach script:
/// one named `on…`, which is an inline handler, `srcdoc`, which is a
/// document, a `style` whose text a value writes, and a URL whose scheme is
/// not settled as the web's or mail's by fixed text. A `style` written as a
/// record takes values, each held to its own property ([`style`]). Names are
/// compared in any case. A value is written into the others as text, which the back
/// end escapes. A name the page `listed` for the element needs no other
/// leave for its hyphen.
fn safe(tag: &str, name: &str, attribute: &Attribute, listed: bool) -> Result<(), Error> {
    // What may be left out is as safe as what is drawn where it is not.
    let attribute = attribute.shown();
    let refuse = |why: &str| Err(Error::Unsafe(format!("[:{tag} {{:{name} …}}]: {why}")));
    let written = |attribute: &Attribute| match attribute {
        Attribute::Variable(_) => true,
        Attribute::Parts(pieces) => pieces
            .iter()
            .any(|piece| matches!(piece, Piece::Variable(_))),
        _ => false,
    };
    if let Err(why) = named(name, listed) {
        return refuse(why);
    }
    if name == "srcdoc" {
        return refuse("srcdoc is a document of its own");
    }
    if name == "style" && written(attribute) {
        return refuse(
            "a style a value writes: write the property it is for, `:style {:--tone ?color}`",
        );
    }
    if let Attribute::Style(properties) = attribute {
        return style::properties(tag, properties);
    }
    // A srcset is URLs separated by commas, so a value anywhere in it
    // could start one.
    if name == "srcset" && written(attribute) {
        return refuse("a srcset a value is written into: each of its URLs follows a comma");
    }
    if URLS.contains(&name) {
        let safe = match attribute {
            // Each candidate of a srcset is a URL and what it is drawn
            // at, after a comma.
            Attribute::Text(text) if name == "srcset" => text.split(',').all(|candidate| {
                let candidate = candidate.trim_start_matches([' ', '\t', '\n', '\r', '\x0c']);
                settled(
                    candidate
                        .split([' ', '\t', '\n', '\r', '\x0c'])
                        .next()
                        .unwrap_or_default(),
                    true,
                )
            }),
            Attribute::Text(text) => settled(text, true),
            Attribute::Parts(pieces) => match pieces.first() {
                Some(Piece::Text(text)) => settled(text, pieces.len() == 1),
                _ => false,
            },
            Attribute::Variable(_) | Attribute::Value(_) => false,
            Attribute::Present => true,
            Attribute::Option(..) | Attribute::Style(_) => false,
        };
        if !safe {
            return refuse(
                "a URL whose scheme fixed text does not settle as http, https or mailto: \
                 give it a fixed start, [\"/notebook/\" ?n]",
            );
        }
    }
    Ok(())
}

/// The policies of the HTML renderer: [`Html`] for `ui`. What an
/// analyzer that checks views a page draws is given:
/// `Analyzer::new()?.with_policies(dialog_html::policies())`. A page whose
/// custom elements take hyphenated attributes gives its own list,
/// [`Html::listing`], and one that shows other people's elements says which
/// are its own, [`Html::owning`].
pub fn policies() -> Policies {
    Policies::new().with(UI, Html::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dialog_notation::view::{Node, template};

    /// A template read for the `ui` display under this policy.
    fn read(text: &str) -> Result<Node, Error> {
        template(&dialog_notation::parse(text)?.remove(0), UI, &policies())
    }

    /// A void element, which a page parses with no end tag, holds
    /// nothing: one written holding something is refused, since the page's
    /// parse of the text would not hold it where the DOM does.
    #[test]
    fn it_refuses_a_void_element_that_holds_something() {
        for text in [
            "[:br \"x\"]",
            "[:img {:alt \"a\"} [:span]]",
            "[:input ?title]",
        ] {
            let refused = read(text);
            assert!(
                matches!(&refused, Err(Error::Refused(said)) if said.contains("holds nothing")),
                "{text}: {refused:?}"
            );
        }
        for text in ["[:br]", "[:img {:alt \"a\"}]", "[:input {:value ?title}]"] {
            assert!(read(text).is_ok(), "{text}");
        }
    }

    /// An HTML element written with `:xmlns` naming SVG's namespace would
    /// be made as an SVG element, and is held to SVG's list: `:xmlns` is no way
    /// past the elements a view makes.
    #[test]
    fn it_refuses_an_element_an_xmlns_would_make_in_svgs_namespace() {
        let svg = dialog_notation::view::SVG_NAMESPACE;
        for text in [
            format!("[:p {{:xmlns \"{svg}\"}} [:span \"t\"]]"),
            format!("[:div {{:xmlns \"{svg}\"}} [:br]]"),
        ] {
            let refused = read(&text);
            assert!(
                matches!(&refused, Err(Error::Refused(said)) if said.contains("no element of SVG")),
                "{text}: {refused:?}"
            );
        }
        let html = dialog_notation::view::HTML_NAMESPACE;
        assert!(
            read(&format!("[:div {{:xmlns \"{html}\"}} [:p \"x\"]]")).is_ok(),
            "HTML's namespace, named, is the HTML view's own"
        );
    }

    /// An element a view does not make is refused saying so; only one
    /// that runs or loads what it holds, or changes what every URL is read
    /// against, is refused as a way for a row's values to reach script.
    /// MathML is not made (gaps row 40).
    #[test]
    fn it_says_why_an_element_is_not_made() {
        for tag in ["math", "marquee", "blink"] {
            let refused = read(&format!("[:{tag}]"));
            assert!(
                matches!(&refused, Err(Error::Refused(said))
                    if said.contains("is no element a view makes") && !said.contains("script")),
                "{tag}: {refused:?}"
            );
        }
        for tag in [
            "script", "iframe", "frame", "frameset", "object", "embed", "applet", "base",
        ] {
            let refused = read(&format!("[:{tag}]"));
            assert!(
                matches!(&refused, Err(Error::Unsafe(_))),
                "{tag}: {refused:?}"
            );
        }
    }

    /// A template whose values could reach script is refused, naming the
    /// part: an element that runs what it holds, an attribute named
    /// `on…` that is no `on/` event, `srcdoc`, a `style` whose text a value
    /// writes, and a URL a variable writes from its start. A URL with a fixed
    /// start that cannot turn into a scheme, and text and attributes
    /// otherwise, are taken.
    #[test]
    fn it_refuses_a_template_that_lets_data_reach_script() {
        for (text, part) in [
            ("[:script ?title]", "script"),
            ("[:iframe {:title ?t}]", "iframe"),
            ("[:object]", "object"),
            ("[:embed {:src \"/x\"}]", "embed"),
            ("[:a {:onclick ?title}]", "onclick"),
            ("[:a {:onClick \"go()\"}]", "onClick"),
            ("[:iframe {:srcdoc ?title}]", "iframe"),
            ("[:div {:srcdoc \"<b>x</b>\"}]", "srcdoc"),
            ("[:div {:style ?css}]", "style"),
            ("[:div {:style [\"color: \" ?c]}]", "style"),
            ("[:a {:href ?url}]", "href"),
            ("[:img {:src ?url}]", "src"),
            ("[:form {:action ?url}]", "action"),
            ("[:button {:formaction ?url}]", "formaction"),
            ("[:a {:href [?scheme \"://x\"]}]", "href"),
            ("[:a {:href [\"java\" ?rest]}]", "href"),
        ] {
            assert!(
                matches!(read(text), Err(Error::Unsafe(said)) if said.contains(part)),
                "{text}: {:?}",
                read(text)
            );
        }
        for text in [
            "[:a {:href [\"/notebook/\" ?n]} ?title]",
            "[:a {:href [\"https://example.org/\" ?n]}]",
            "[:a {:href \"#top\"}]",
            "[:div {:style \"display: block;\" :class ?c :title ?t} ?text]",
            "[:button {:on/click (todo/add {:text ?t})} \"Add\"]",
        ] {
            assert!(read(text).is_ok(), "{text}: {:?}", read(text));
        }
    }

    /// The rest of the shapes a row's values reach script by: a tag or an
    /// attribute's name that is no fixed text, more elements that load or
    /// run, every attribute that takes a URL, a constant URL with a
    /// scheme other than the web's or mail's, names in any case, and a
    /// fixed start with a control character or a space before the scheme.
    #[test]
    fn it_refuses_the_rest_of_the_shapes_that_reach_script() {
        for text in ["[?tag \"x\"]", "[:a {?attr \"x\"}]"] {
            assert!(matches!(read(text), Err(Error::Refused(_))), "{text}");
        }
        for (text, part) in [
            ("[:style ?css]", "style"),
            ("[:link {:rel \"stylesheet\"}]", "link"),
            ("[:meta {:content ?c}]", "meta"),
            ("[:base {:href \"/\"}]", "base"),
            ("[:frame]", "frame"),
            ("[:frameset]", "frameset"),
            ("[:applet]", "applet"),
            ("[:SCRIPT ?x]", "SCRIPT"),
            ("[:a {:HREF ?url}]", "HREF"),
            ("[:img {:srcset ?url}]", "srcset"),
            ("[:video {:poster ?url}]", "poster"),
            ("[:a {:ping ?url}]", "ping"),
            ("[:td {:background ?url}]", "background"),
            ("[:q {:cite ?url}]", "cite"),
            ("[:html {:manifest ?url}]", "html"),
            ("[:a {:href \"javascript:alert(1)\"}]", "href"),
            ("[:a {:href \"JavaScript:go()\"}]", "href"),
            ("[:a {:href \"data:text/html,x\"}]", "href"),
            ("[:a {:href \" javascript:go()\"}]", "href"),
            ("[:a {:href \"java\tscript:go()\"}]", "href"),
            ("[:a {:href [\" /x/\" ?n]}]", "href"),
            ("[:a {:href [\"notes\" ?n]}]", "href"),
        ] {
            assert!(
                matches!(read(text), Err(Error::Unsafe(said)) if said.to_lowercase().contains(&part.to_lowercase())),
                "{text}: {:?}",
                read(text)
            );
        }
        for text in [
            "[:a {:href \"notes/today.html\"}]",
            "[:a {:href \"https://example.org\"}]",
            "[:a {:href \"mailto:a@example.org\"}]",
            "[:a {:href [\"notes/\" ?n]}]",
            "[:img {:src [\"/image/\" ?n] :alt ?t}]",
        ] {
            assert!(read(text).is_ok(), "{text}: {:?}", read(text));
        }
    }

    /// A `srcset` is a list of URLs, each after a comma, so a value
    /// written anywhere in it could start one: it is refused whenever a
    /// variable is written into it, and a constant keeps the check of its
    /// start. A fixed start that is a path, a query or a fragment
    /// settles that no scheme follows.
    #[test]
    fn it_refuses_a_srcset_a_value_is_written_into() {
        for text in [
            "[:img {:srcset [\"/a.png 1x, \" ?url]}]",
            "[:img {:srcset [\"/image/\" ?n \" 1x\"]}]",
            "[:img {:srcset \"javascript:go() 1x\"}]",
            "[:img {:srcset \"/a.png 1x, javascript:go() 2x\"}]",
            "[:img {:srcset \"/a.png 1x,\u{1}javascript:go() 2x\"}]",
        ] {
            assert!(
                matches!(read(text), Err(Error::Unsafe(said)) if said.contains("srcset")),
                "{text}: {:?}",
                read(text)
            );
        }
        for text in [
            "[:img {:srcset \"/a.png 1x, /b.png 2x\"}]",
            "[:a {:href [\"/notebook/\" ?n]}]",
            "[:a {:href [\"#\" ?id]}]",
            "[:a {:href [\"?page=\" ?n]}]",
            "[:img {:src [\"/image/\" ?n]}]",
        ] {
            assert!(read(text).is_ok(), "{text}: {:?}", read(text));
        }
    }

    /// A template read under a policy whose page lists `copy-label` for
    /// `wa-copy-button`.
    fn listed(text: &str) -> Result<Node, Error> {
        let html = Html::default().listing("wa-copy-button", ["copy-label"])?;
        template(
            &dialog_notation::parse(text)?.remove(0),
            UI,
            &Policies::new().with(UI, html),
        )
    }

    /// A hyphenated attribute the page lists for its custom element is
    /// taken there, with a constant and with a row's value, and nowhere
    /// else: another element and another name are refused as before
    /// (#2101).
    #[test]
    fn it_takes_a_hyphenated_attribute_on_the_element_the_page_lists_it_for() {
        for value in ["?v", "\"copy\"", "[\"copy \" ?v]"] {
            let text = format!("[:div [:wa-copy-button {{:copy-label {value}}}]]");
            assert!(listed(&text).is_ok(), "{text}: {:?}", listed(&text));
            assert!(matches!(read(&text), Err(Error::Unsafe(_))), "{text}");
        }
        for text in [
            "[:wa-button {:copy-label ?v}]",
            "[:button {:copy-label ?v}]",
            "[:wa-copy-button {:error-label ?v}]",
            "[:wa-copy-button {:x-init ?v}]",
            "[:wa-copy-button {:hx-get ?v}]",
            "[:wa-copy-button {:onclick \"go()\"}]",
            "[:wa-copy-button {:href ?v}]",
        ] {
            let refused = listed(text);
            assert!(
                matches!(refused, Err(Error::Unsafe(_))),
                "{text}: {refused:?}"
            );
        }
    }

    /// Where the page says which elements are its own, any other custom
    /// element takes a hyphenated attribute that nobody lists. The page's own
    /// take what is listed alone, one with no list and one named by its
    /// prefix among them, and so does an HTML element.
    #[test]
    fn it_takes_any_hyphenated_attribute_on_an_element_that_is_not_the_pages() -> Result<(), Error>
    {
        let html = Html::default()
            .owning(["tonk-", "wa-"])?
            .listing("wa-copy-button", ["copy-label"])?
            .listing("prose-editor", [])?;
        let owned = Policies::new().with(UI, html);
        let read = |text: &str| template(&dialog_notation::parse(text)?.remove(0), UI, &owned);
        for text in [
            "[:my-card {:start-at ?v}]",
            "[:div [:my-card {:start-at \"one\" :end-at [\"two \" ?v]}]]",
            "[:wa-copy-button {:copy-label ?v}]",
            "[:tonkish-card {:start-at ?v}]",
        ] {
            assert!(read(text).is_ok(), "{text}: {:?}", read(text));
        }
        for text in [
            "[:tonk-forgotten {:start-at ?v}]",
            "[:wa-button {:copy-label ?v}]",
            "[:wa-copy-button {:start-at ?v}]",
            "[:prose-editor {:auto-focus ?v}]",
            "[:div {:start-at ?v}]",
            "[:my-card {:x-init ?v}]",
            "[:my-card {:hx-get ?v}]",
            "[:my-card {:v-html ?v}]",
            "[:my-card {:ng-click ?v}]",
            "[:my-card {:on-click ?v}]",
            "[:my-card {:up-on-loaded ?v}]",
            "[:my-card {:onclick \"go()\"}]",
            "[:my-card {:href ?v}]",
            "[:my-card {:style ?v}]",
            "[:my-card {:srcdoc ?v}]",
        ] {
            let refused = read(text);
            assert!(
                matches!(refused, Err(Error::Unsafe(_))),
                "{text}: {refused:?}"
            );
        }
        Ok(())
    }

    /// A prefix is written with its hyphen and as a custom element's name
    /// begins, so that `tonk` does not take `tonkish-card` for the page's.
    #[test]
    fn it_refuses_a_prefix_that_begins_no_custom_elements_name() {
        for prefix in ["", "-", "tonk", "Tonk-", "tonk*-", "1-"] {
            let refused = Html::default().owning([prefix]);
            assert!(
                matches!(refused, Err(Error::Refused(_))),
                "{prefix}: {refused:?}"
            );
        }
    }

    /// What no page may list is refused at the list: a handler's name, a
    /// name script libraries read as code, one of no attribute's shape,
    /// and any name for an element that is not custom.
    #[test]
    fn it_refuses_a_list_that_would_open_a_way_to_script() {
        for name in [
            "x-init",
            "x-html",
            "hx-get",
            "hx-on",
            "v-html",
            "ng-click",
            "onclick",
            "srcdoc",
            "style",
            "href",
            "src",
            "on-click",
            "my-on-click",
            "copy--label",
            "copy-",
            "copy:label",
            "Copy-Label",
            "",
        ] {
            let refused = Html::default().listing("my-card", ["copy-label", name]);
            assert!(
                matches!(refused, Err(Error::Unsafe(_))),
                "{name}: {refused:?}"
            );
        }
        for element in [
            "button",
            "script",
            "annotation-xml",
            "My-Card",
            "my card",
            "",
        ] {
            let refused = Html::default().listing(element, ["copy-label"]);
            assert!(
                matches!(refused, Err(Error::Refused(_))),
                "{element}: {refused:?}"
            );
        }
    }

    /// An attribute's name is taken by its shape: script libraries'
    /// directives are refused whatever value they hold, a constant
    /// included, on an HTML element and a custom element alike, naming
    /// the attribute; and the names views write are taken. A name with a
    /// `:` (`hx-on:click`, `x-on:click`, `v-on:click`) is read as an
    /// entity and `@click` or `-x` as no name at all, so the reader
    /// refuses those before any policy sees them; they are pinned here
    /// too.
    #[test]
    fn it_refuses_the_names_script_libraries_read_as_code() {
        let refused_by_the_policy = [
            "hx-on--click",
            "hx-on-click",
            "hx-get",
            "hx-post",
            "hx-vals",
            "x-data",
            "x-init",
            "v-bind",
            "ng-click",
            "data-on-click",
            "onclick",
            "onClick",
            "HREF",
            "xlink/href",
            "xml/base",
            "a.b",
            "x_data",
            "x-",
        ];
        let refused_by_the_reader = [
            "hx-on:click",
            "x-on:click",
            "v-on:click",
            "@click",
            ":class",
            "-x",
        ];
        for tag in ["my-card", "div"] {
            for value in ["?v", "\"go()\""] {
                for name in refused_by_the_policy {
                    let text = format!("[:{tag} {{:{name} {value}}}]");
                    let read = read(&text);
                    assert!(
                        matches!(&read, Err(Error::Unsafe(said)) if said.contains(name)),
                        "{text}: {read:?}"
                    );
                }
                for name in refused_by_the_reader {
                    let text = format!("[:{tag} {{:{name} {value}}}]");
                    let read = read(&text);
                    assert!(matches!(&read, Err(Error::Refused(_))), "{text}: {read:?}");
                }
            }
        }
        for text in [
            "[:div {:class ?c :title ?t :id ?i :hidden true :lang \"en\"}]",
            "[:div {:data-key ?k :data-hx-x ?v :aria-label ?l :role \"list\"}]",
            "[:input {:type \"text\" :value ?v :placeholder ?p :tabindex 0}]",
            "[:form {:accept-charset \"utf-8\"}]",
            "[:div {:subject ?s :data-table ?t}]",
            "[:example-notebook {:draft true :with [?b \"@\" ?r] :data-subject ?s}]",
            "[:td {:colspan 2 :rowspan ?n}]",
        ] {
            assert!(read(text).is_ok(), "{text}: {:?}", read(text));
        }
    }

    /// A handler is a name whose first segment starts `on`, or a later
    /// segment that is `on` itself: Datastar's `data-on-click` and htmx
    /// 1.9's `data-hx-on` run their value. A word that only starts with
    /// `on`, `data-online`, is data.
    #[test]
    fn it_refuses_a_handler_segment_but_takes_a_word_starting_on() {
        for name in ["onclick", "on", "data-on-click", "data-hx-on", "aria-on"] {
            let text = format!("[:div {{:{name} ?v}}]");
            let read = read(&text);
            assert!(
                matches!(&read, Err(Error::Unsafe(said)) if said.contains(name)),
                "{text}: {read:?}"
            );
        }
        for name in ["data-online", "data-one", "data-only", "aria-onward"] {
            let text = format!("[:div {{:{name} ?v}}]");
            assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
        }
    }

    /// What the third review got past the denylist: an element outside
    /// the table of HTML elements a view may make (math, every
    /// animation element, anything unlisted), a namespaced attribute
    /// written with `/`, `xml/base`, and the URL attributes of older
    /// HTML. One case each.
    #[test]
    fn it_refuses_what_got_past_the_list_of_elements() {
        for (text, part) in [
            (
                "[:svg [:g [:set {:attributeName \"href\" :to ?url}]]]",
                "set",
            ),
            (
                "[:svg [:animate {:attributeName \"href\" :values ?url}]]",
                "animate",
            ),
            ("[:div [:set {:attributeName \"href\" :to ?url}]]", "set"),
            (
                "[:div [:animate {:attributeName \"href\" :values ?url}]]",
                "animate",
            ),
            ("[:a {:xlink/href ?u}]", "xlink/href"),
            ("[:a {:xml/base ?u}]", "xml/base"),
            ("[:a {:xml/base \"https://example.org/\"}]", "xml/base"),
            ("[:img {:lowsrc ?u}]", "lowsrc"),
            ("[:img {:dynsrc ?u}]", "dynsrc"),
            ("[:img {:longdesc ?u}]", "longdesc"),
            ("[:img {:usemap ?u}]", "usemap"),
            ("[:div {:codebase ?u}]", "codebase"),
            ("[:div {:classid ?u}]", "classid"),
            ("[:div {:profile ?u}]", "profile"),
            ("[:div {:archive ?u}]", "archive"),
            ("[:a {:xlink/onclick \"x\"}]", "xlink/onclick"),
        ] {
            assert!(
                matches!(read(text), Err(Error::Unsafe(said)) if said.contains(part)),
                "{text}: {:?}",
                read(text)
            );
        }
        // An element only not made says so, and nothing of script.
        for text in [
            "[:math [:mi ?x]]",
            "[:marquee ?x]",
            "[:template [:p ?x]]",
            "[:font-face]",
        ] {
            assert!(
                matches!(read(text), Err(Error::Refused(said)) if said.contains("is no element a view makes")),
                "{text}: {:?}",
                read(text)
            );
        }
        // The elements the fixtures and an embedder's tour make, custom ones
        // among them.
        for text in [
            "[:div [:section [:article [:h2 ?t] [:p ?x] [:ul [:li [:span ?s]]] [:ol [:li ?y]]]]]",
            "[:a {:href [\"/n/\" ?n]} [:img {:src [\"/i/\" ?n] :alt ?t}]]",
            "[:form [:button {:on/click (todo/add {:text ?t})} \"Add\"]]",
            "[:table [:tr [:td ?x]]]",
            "[:video {:poster [\"/p/\" ?n]}]",
            "[:example-notebook [:notebook-save] [:view-source ?s] [:example-table] [:example-notebook-index]]",
        ] {
            assert!(read(text).is_ok(), "{text}: {:?}", read(text));
        }
    }
}
