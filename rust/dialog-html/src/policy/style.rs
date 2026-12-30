//! What a page writes of an element's style, `:style {:--col-w ?width}`: each
//! property with a value that stays that property's and loads nothing.
//!
//! A row's value is written by whoever synced it. In a style it could end its
//! declaration and begin another, or name what the page then loads, which
//! tells a stranger that it is shown. So a value is taken by what is allowed:
//! closed quotes and brackets, no `\\`, `;`, `{` or `}`, and the functions of a
//! list, on which nothing loads. A constant is held to the same at the check,
//! and a row's where it is drawn.

use dialog_notation::Error;
use dialog_notation::view::{Attribute, Piece};

use super::svg;

/// The functions a value of a style may hold beside those of a drawing's paint
/// ([`svg::FUNCTIONS`]): lengths, transforms, gradients, filters, shapes and
/// easings. `url`, `src`, `image`, `image-set`, `cross-fade`, `element` and
/// `attr` are not among them, since each may load or name what does.
const FUNCTIONS: [&str; 54] = [
    "min",
    "max",
    "clamp",
    "minmax",
    "repeat",
    "fit-content",
    "env",
    "matrix",
    "matrix3d",
    "perspective",
    "rotate",
    "rotate3d",
    "rotatex",
    "rotatey",
    "rotatez",
    "scale",
    "scale3d",
    "scalex",
    "scaley",
    "scalez",
    "skew",
    "skewx",
    "skewy",
    "translate",
    "translate3d",
    "translatex",
    "translatey",
    "translatez",
    "linear-gradient",
    "radial-gradient",
    "conic-gradient",
    "repeating-linear-gradient",
    "repeating-radial-gradient",
    "repeating-conic-gradient",
    "blur",
    "brightness",
    "contrast",
    "drop-shadow",
    "grayscale",
    "hue-rotate",
    "invert",
    "opacity",
    "saturate",
    "sepia",
    "circle",
    "ellipse",
    "inset",
    "polygon",
    "cubic-bezier",
    "steps",
    "linear",
    "counter",
    "counters",
    "round",
];

/// What is said of a value that is not written.
pub(crate) const TAKES: &str = "a style takes text, numbers, colors and the functions that load \
                                nothing, with its quotes and brackets closed and no `;`, `{`, `}` \
                                or `\\`";

/// Refuse a style of an element `tag` where the fixed part of a value could
/// load something or end its declaration.
pub(super) fn properties(tag: &str, properties: &[(String, Attribute)]) -> Result<(), Error> {
    for (property, value) in properties {
        // What a value writes is checked where it is drawn too, by [`holds`]:
        // here it stands as a word, which settles nothing around it.
        let written = match value.shown() {
            Attribute::Text(text) => text.clone(),
            Attribute::Parts(pieces) => pieces
                .iter()
                .map(|piece| match piece {
                    Piece::Text(text) => text.as_str(),
                    Piece::Value(_) | Piece::Variable(_) => "x",
                })
                .collect(),
            _ => continue,
        };
        if !holds(&written) {
            return Err(Error::Unsafe(format!(
                "[:{tag} {{:style {{:{property} …}}}}]: {TAKES}"
            )));
        }
    }
    Ok(())
}

/// Whether `value` stays the value of the property it is written for, and
/// loads nothing.
pub(crate) fn holds(value: &str) -> bool {
    // What closes each bracket that is open, the innermost last.
    let mut open: Vec<char> = Vec::new();
    let mut quote: Option<char> = None;
    // The name that stands right before the character, a function's before `(`.
    let mut name = String::new();
    let mut before = ' ';
    for c in value.chars() {
        if c == '\\' || c.is_control() {
            return false;
        }
        if let Some(closing) = quote {
            if c == closing {
                quote = None;
            }
            continue;
        }
        match c {
            ';' | '{' | '}' => return false,
            '*' if before == '/' => return false,
            '"' | '\'' => quote = Some(c),
            '(' => {
                let function = name.to_ascii_lowercase();
                let known = |names: &[&str]| names.contains(&function.as_str());
                if !(name.is_empty() || known(&FUNCTIONS) || known(&svg::FUNCTIONS)) {
                    return false;
                }
                open.push(')');
            }
            '[' => open.push(']'),
            ')' | ']' if open.pop() != Some(c) => return false,
            _ => {}
        }
        if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') || !c.is_ascii() {
            name.push(c);
        } else {
            name.clear();
        }
        before = c;
    }
    open.is_empty() && quote.is_none()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::policies;
    use dialog_notation::view::policy::UI;
    use dialog_notation::view::{Node, template};

    /// A template read for the `ui` display under the page's policy.
    fn read(text: &str) -> Result<Node, Error> {
        template(&dialog_notation::parse(text)?.remove(0), UI, &policies())
    }

    /// What stays one property's value and loads nothing.
    #[test]
    fn it_takes_a_value_that_stays_its_propertys() {
        for value in [
            "",
            "240px",
            "teal",
            "#0a0b0c",
            "calc((100% - 2rem) / 3)",
            "var(--tone, light-dark(white, #111))",
            "translateX(10%) rotate(-3deg)",
            "linear-gradient(to right, red 10%, transparent)",
            "[full-start] 1fr [full-end]",
            "\"a; b { url(x) }\"",
            "'Fira Sans', sans-serif",
            "1 / 3",
            "1px solid red !important",
        ] {
            assert!(holds(value), "{value}");
        }
    }

    /// What would load, or end the declaration it stands in, by any spelling.
    #[test]
    fn it_takes_no_value_that_loads_or_begins_another() {
        for value in [
            "url(https://example.org/seen)",
            "URL(//example.org/seen)",
            "url(#a)",
            "u\\72l(//example.org/seen)",
            "image-set(\"//example.org/seen\" 1x)",
            "-webkit-image-set(\"//example.org/seen\" 1x)",
            "image(\"//example.org/seen\")",
            "src(\"//example.org/seen\")",
            "cross-fade(url(a), url(b))",
            "attr(data-x type(<url>))",
            "element(#a)",
            "expression(alert(1))",
            "é(1)",
            "red; background: blue",
            "red } body { color: blue",
            "red /* and",
            "rgb(1, 2, 3",
            "red)",
            "calc(1px]",
            "\"open",
            "'it\"s",
            "\"a\nb\"",
            "var(--x, url(//example.org/seen))",
        ] {
            assert!(!holds(value), "{value}");
        }
    }

    /// The fixed part of a style is checked where the view is defined, also in
    /// one that may be missing, and a style that a value writes whole is
    /// refused as it was, with the record as what to write.
    #[test]
    fn it_refuses_at_the_check_what_a_style_may_not_hold() {
        for text in [
            "[:p {:style {:background \"url(//example.org/seen)\"}}]",
            "[:p {:style {:background [\"url(\" ?at \")\"]}}]",
            "[:p {:style {:width [?w \"px; color: red\"]}}]",
            "[:p {:style {:width (option [\"calc(\" ?w])}}]",
            "[:p {:style ?css}]",
            "[:p {:style [\"color: \" ?c]}]",
        ] {
            let refused = read(text);
            assert!(
                matches!(&refused, Err(Error::Unsafe(said)) if said.contains("style")),
                "{text}: {refused:?}"
            );
        }
        for text in [
            "[:p {:style {:Width 1}}]",
            "[:p {:style {:-- 1}}]",
            "[:p {:style {:a/b 1}}]",
            "[:p {:style {:color true}}]",
            "[:p {:style {:style {:color \"red\"}}}]",
            "[:p {:style {:color {:r 1}}}]",
            "[:p {:style (option {:color ?c})}]",
            "[:p {:title {:color \"red\"}}]",
        ] {
            let refused = read(text);
            assert!(
                matches!(&refused, Err(Error::Refused(_))),
                "{text}: {refused:?}"
            );
        }
        for text in [
            "[:p {:style {:--col-w ?width}}]",
            "[:p {:style {:--Col_w ?width :width [?w \"%\"] :order 3}}]",
            "[:p {:style {:color (option ?c)}}]",
            "[:p {:style {}}]",
            "[:p {:style \"display: block;\"}]",
        ] {
            let read = read(text);
            assert!(read.is_ok(), "{text}: {read:?}");
        }
    }
}
