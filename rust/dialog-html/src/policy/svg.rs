//! What an HTML view draws of SVG: the elements that make a drawing, the
//! attributes they are drawn by, and the shapes that would load something
//! or reach script, refused.
//!
//! `[:svg …]` and everything in it is read under this list and not HTML's,
//! so `[:title …]` there is a drawing's and `[:p …]` is nothing. Names are
//! compared as SVG spells them, capitals too, since a page makes an element
//! of the SVG namespace by the exact name.
//!
//! Nothing here names a document or an image: no `script`, no
//! `foreignObject`, which holds HTML, no animation element, which sets any
//! attribute of another, no `use`, `image` or `a`, and no `href`. What is
//! left that can load is `url(…)` in a paint, a clip or a mask, and that
//! names an element of the page by its fragment, `url(#sky)`, or is refused.

use dialog_notation::view::{Attribute, Piece};
use dialog_notation::{Error, Syntax};

use crate::constant;

use super::{named, shaped};

/// The elements of a drawing: shapes, text, what groups them, and what
/// paints, clips and masks them.
const ELEMENTS: [&str; 19] = [
    "svg",
    "g",
    "path",
    "circle",
    "ellipse",
    "rect",
    "line",
    "polyline",
    "polygon",
    "text",
    "tspan",
    "title",
    "desc",
    "defs",
    "linearGradient",
    "radialGradient",
    "stop",
    "clipPath",
    "mask",
];

/// The elements of SVG that load, run or animate what they name or hold,
/// `script` and `style` among them, in lowercase: a view is told these are a
/// way to script or to load, and any other is only not drawn.
const ACTIVE: [&str; 17] = [
    "script",
    "style",
    "foreignobject",
    "set",
    "animate",
    "animatecolor",
    "animatemotion",
    "animatetransform",
    "discard",
    "mpath",
    "use",
    "image",
    "feimage",
    "handler",
    "listener",
    "iframe",
    "a",
];

/// The attributes a drawing is written with, `data-…` and `aria-…` beside
/// them.
const ATTRIBUTES: [&str; 86] = [
    // any element
    "id",
    "class",
    "role",
    "lang",
    "tabindex",
    // the drawing
    "viewBox",
    "preserveAspectRatio",
    "width",
    "height",
    // shapes
    "x",
    "y",
    "x1",
    "y1",
    "x2",
    "y2",
    "cx",
    "cy",
    "r",
    "rx",
    "ry",
    "d",
    "points",
    "pathLength",
    "transform",
    "transform-origin",
    // text
    "dx",
    "dy",
    "rotate",
    "textLength",
    "lengthAdjust",
    "text-anchor",
    "text-decoration",
    "text-rendering",
    "dominant-baseline",
    "alignment-baseline",
    "baseline-shift",
    "font-family",
    "font-size",
    "font-size-adjust",
    "font-stretch",
    "font-style",
    "font-variant",
    "font-weight",
    "letter-spacing",
    "word-spacing",
    "writing-mode",
    "direction",
    "unicode-bidi",
    // gradients
    "fx",
    "fy",
    "fr",
    "offset",
    "gradientUnits",
    "gradientTransform",
    "spreadMethod",
    "stop-color",
    "stop-opacity",
    // clips and masks
    "clipPathUnits",
    "maskUnits",
    "maskContentUnits",
    "mask-type",
    "clip-path",
    "clip-rule",
    "mask",
    // paint
    "color",
    "color-interpolation",
    "color-rendering",
    "fill",
    "fill-opacity",
    "fill-rule",
    "stroke",
    "stroke-dasharray",
    "stroke-dashoffset",
    "stroke-linecap",
    "stroke-linejoin",
    "stroke-miterlimit",
    "stroke-opacity",
    "stroke-width",
    "opacity",
    "paint-order",
    "vector-effect",
    "shape-rendering",
    "display",
    "visibility",
    "overflow",
    "pointer-events",
];

/// The attributes whose value may name another element, `url(#sky)`, or, if
/// nothing checked it, a document or an image to load.
const REFERENCES: [&str; 4] = ["fill", "stroke", "clip-path", "mask"];

/// Those of [`REFERENCES`] that take an element of the page or `none`, and no
/// paint: a color says nothing there.
const CUTS: [&str; 2] = ["clip-path", "mask"];

/// The functions a value of [`REFERENCES`] may hold beside `url(#…)`: those
/// that make a color, and a name the page's style sheet gives. No other is
/// taken, since `image-set(…)` and `src(…)` load as `url(…)` does.
pub(super) const FUNCTIONS: [&str; 14] = [
    "rgb",
    "rgba",
    "hsl",
    "hsla",
    "hwb",
    "lab",
    "lch",
    "oklab",
    "oklch",
    "color",
    "color-mix",
    "light-dark",
    "calc",
    "var",
];

/// Refuse the element `tree`, written `[:tag …]` in a drawing, unless a view
/// draws it.
pub(super) fn element(tag: &str, tree: &Syntax) -> Result<(), Error> {
    if ELEMENTS.contains(&tag) {
        // An HTML parser reads what a title or a description holds as HTML,
        // where a page made it as SVG.
        if matches!(tag, "title" | "desc")
            && let Syntax::Tuple(items) = tree
            && items.iter().any(|item| matches!(item, Syntax::Tuple(_)))
        {
            return Err(Error::Refused(format!(
                "{tree}: [:{tag} …] of a drawing holds text, and no element"
            )));
        }
        // Each level would multiply what the page paints: ten shapes a mask,
        // each masked by the mask before, are a million at the sixth.
        if matches!(tag, "mask" | "clipPath")
            && let Some(cut) = cut(tree)
        {
            return Err(Error::Refused(format!(
                "{tree}: `:{cut}` on or in [:{tag} …]: what clips or masks is not clipped or \
                 masked itself"
            )));
        }
        return Ok(());
    }
    if ACTIVE.contains(&tag.to_ascii_lowercase().as_str()) {
        return Err(Error::Unsafe(format!(
            "{tree}: [:{tag} …] in a drawing loads, runs or animates what it names or holds: a \
             view draws the shapes, text, gradients, clips and masks of SVG"
        )));
    }
    Err(Error::Refused(format!(
        "{tree}: [:{tag} …] is no element of SVG a view draws: it draws the shapes, text, \
         gradients, clips and masks{}",
        spelled(tag, &ELEMENTS)
    )))
}

/// Refuse the attribute `name` of the element `tag` of a drawing, unless a
/// view writes it with that value.
pub(super) fn attribute(tag: &str, name: &str, value: &Attribute) -> Result<(), Error> {
    let refuse = |why: &str| Err(Error::Unsafe(format!("[:{tag} {{:{name} …}}]: {why}")));
    if name.eq_ignore_ascii_case("href") || name.contains('/') {
        return refuse(
            "a drawing names nothing outside itself: no `href`, and no attribute of a namespace",
        );
    }
    if !ATTRIBUTES.contains(&name) {
        if name.starts_with("data-") || name.starts_with("aria-") {
            return named(name, false).or_else(refuse);
        }
        // A handler, `:onclick "go()"`, is said as one, in any case.
        shaped(&name.to_ascii_lowercase()).or_else(refuse)?;
        return Err(Error::Refused(format!(
            "[:{tag} {{:{name} …}}]: `:{name}` is no attribute of SVG a view writes{}",
            spelled(name, &ATTRIBUTES)
        )));
    }
    // What a value writes is checked where it is drawn too, by [`draws`]:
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
        Attribute::Value(value) if CUTS.contains(&name) => constant(value),
        Attribute::Present if CUTS.contains(&name) => String::new(),
        _ => return Ok(()),
    };
    if !draws(name, &written) {
        if CUTS.contains(&name) {
            return refuse("`none`, or an element of the page by its fragment, `url(#sky)`");
        }
        return refuse(
            "a color, or an element of the page by its fragment, `url(#sky)`: any other `url(…)` \
             or function could load what it names",
        );
    }
    Ok(())
}

/// The first of [`CUTS`] an element of `tree` is written with, itself or one
/// in it.
fn cut(tree: &Syntax) -> Option<&'static str> {
    let mut open = vec![tree];
    while let Some(part) = open.pop() {
        match part {
            Syntax::Tuple(items) => {
                if let Some(Syntax::Map(entries)) = items.get(1) {
                    for (key, _) in entries {
                        let written = |cut: &&&str| {
                            matches!(key, Syntax::Reference(name) if name == **cut)
                                || key.as_label() == Some(**cut)
                        };
                        if let Some(cut) = CUTS.iter().find(written) {
                            return Some(cut);
                        }
                    }
                }
                open.extend(items);
            }
            // An element that may be missing, `(option [:rect …])`.
            Syntax::Application(_, parts) => open.extend(&parts.items),
            _ => {}
        }
    }
    None
}

/// Whether `value` names one element of the page by its fragment and is
/// nothing else, `url(#sky)`.
fn fragment(value: &str) -> bool {
    let Some((function, rest)) = value.trim().split_once('(') else {
        return false;
    };
    let Some(named) = rest.strip_suffix(')') else {
        return false;
    };
    let named = ['"', '\'']
        .into_iter()
        .find_map(|quote| named.strip_prefix(quote)?.strip_suffix(quote))
        .unwrap_or(named);
    let ends = |c: char| c.is_whitespace() || c.is_control() || matches!(c, '"' | '\'' | '(' | ')');
    function.eq_ignore_ascii_case("url")
        && named
            .strip_prefix('#')
            .is_some_and(|name| !name.is_empty() && !name.contains(ends))
}

/// What a drawing takes in the attribute `name`, one of [`REFERENCES`]: what
/// is said of a value left out.
pub(crate) fn takes(name: &str) -> &'static str {
    if CUTS.contains(&name) {
        "a drawing takes `none` there, or an element of its page, `url(#sky)`"
    } else {
        "it could load something, and a drawing refers only to an element of its page, `url(#sky)`"
    }
}

/// Whether a page writes `value` into the attribute `name` of a drawing. A
/// row's value is written by whoever synced it, so one in [`REFERENCES`]
/// that could load something, or that is no clip or mask, is left out, as a value that is missing is, and
/// [`HtmlMount::left_out`](crate::HtmlMount::left_out) says so.
pub(crate) fn draws(name: &str, value: &str) -> bool {
    if !REFERENCES.contains(&name) {
        return true;
    }
    // An escape spells `url` without its letters, and a comment parts a
    // name from what it opens.
    if value.contains('\\') || value.contains("/*") {
        return false;
    }
    if CUTS.contains(&name) {
        return value.trim().eq_ignore_ascii_case("none") || fragment(value);
    }
    let mut rest = value;
    while let Some((before, inside)) = rest.split_once('(') {
        let start = before
            .rfind(|c: char| !(c.is_ascii_alphanumeric() || c == '-'))
            .and_then(|at| before[at..].chars().next().map(|c| at + c.len_utf8()))
            .unwrap_or(0);
        let function = before[start..].to_ascii_lowercase();
        let local = match function.as_str() {
            "url" => inside
                .strip_prefix(['"', '\''])
                .unwrap_or(inside)
                .starts_with('#'),
            other => FUNCTIONS.contains(&other),
        };
        if !local {
            return false;
        }
        rest = inside;
    }
    true
}

/// What to say of `name` where SVG has it with other capitals.
fn spelled(name: &str, names: &[&str]) -> String {
    names
        .iter()
        .find(|known| known.eq_ignore_ascii_case(name))
        .map(|known| format!("; SVG spells it `:{known}`"))
        .unwrap_or_default()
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

    /// Every element of the list is drawn, in an HTML element or as the root of
    /// a view, with its attributes as SVG spells them and a value a premise
    /// gives in them.
    #[test]
    fn it_draws_what_a_drawing_is_made_of() {
        for text in [
            "[:svg {:viewBox \"0 0 202 54\" :fill \"currentColor\" :role \"img\" :aria-label \"Tonk\"} \
             [:path {:d \"M1 1h4\"}] [:path {:d \"M9 1h4\"}]]",
            "[:button [:svg {:viewBox \"0 0 16 16\" :aria-hidden \"true\" :class ?c} \
             [:path {:d \"M4 6l4 4 4-4\" :stroke-width 2 :stroke-linecap \"round\"}]] \"Open\"]",
            "[:svg [:title \"Sales\"] [:desc ?said] [:g {:transform [\"translate(\" ?x \" 0)\"]} \
             [:rect {:x ?x :y 1 :width 4 :height ?h :rx 1}] [:circle {:cx 1 :cy 2 :r ?r}] \
             [:ellipse {:rx 1 :ry 2}] [:line {:x1 0 :y1 0 :x2 1 :y2 1}] [:polyline {:points ?p}] \
             [:polygon {:points \"0,0 1,1 0,1\"}] [:text {:text-anchor \"end\"} ?t [:tspan {:dx 2} ?u]]]]",
            "[:svg [:defs [:linearGradient {:id \"sky\" :gradientUnits \"userSpaceOnUse\"} \
             [:stop {:offset \"0%\" :stop-color ?from}]] [:radialGradient {:id \"sun\" :fx 1}] \
             [:clipPath {:id \"c\" :clipPathUnits \"userSpaceOnUse\"} [:rect]] \
             [:mask {:id \"m\" :maskUnits \"userSpaceOnUse\"} [:rect]]] \
             [:rect {:fill \"url(#sky)\" :clip-path \"url(#c)\" :mask \"url('#m')\"}]]",
            "[:circle {:xmlns \"http://www.w3.org/2000/svg\" :r 4}]",
        ] {
            assert!(read(text).is_ok(), "{text}: {:?}", read(text));
        }
    }

    /// Each element that loads, runs or animates is refused as a way to do so,
    /// whatever its capitals, wherever in the drawing it is.
    #[test]
    fn it_refuses_each_element_that_loads_runs_or_animates() {
        for tag in [
            "script",
            "style",
            "foreignObject",
            "set",
            "animate",
            "animateColor",
            "animateMotion",
            "animateTransform",
            "discard",
            "mpath",
            "use",
            "image",
            "feImage",
            "a",
            "iframe",
            "SCRIPT",
            "foreignobject",
        ] {
            for text in [
                format!("[:svg [:{tag}]]"),
                format!("[:div [:svg [:g [:{tag} {{:id \"x\"}}]]]]"),
                format!("[:{tag} {{:xmlns \"http://www.w3.org/2000/svg\"}}]"),
            ] {
                let refused = read(&text);
                assert!(
                    matches!(&refused, Err(Error::Unsafe(said))
                        if said.contains(&format!("[:{tag} …]"))),
                    "{text}: {refused:?}"
                );
            }
        }
    }

    /// Any other element is only not drawn: HTML's in a drawing, SVG's outside
    /// one, one SVG spells otherwise, which says how, and one in a title.
    #[test]
    fn it_refuses_what_is_no_element_of_a_drawing() {
        for (text, said) in [
            ("[:svg [:div]]", "no element of SVG"),
            ("[:svg [:my-icon]]", "no element of SVG"),
            ("[:svg [:filter]]", "no element of SVG"),
            ("[:svg [:lineargradient]]", "`:linearGradient`"),
            ("[:svg [:title [:rect]]]", "holds text"),
            ("[:div [:path]]", "no element a view makes"),
            ("[:div [:title \"x\"]]", "no element a view makes"),
            ("[:svg {:viewbox \"0 0 1 1\"}]", "`:viewBox`"),
            ("[:svg [:path {:style \"fill:red\"}]]", "`:style`"),
            ("[:svg [:path {:filter \"url(#f)\"}]]", "`:filter`"),
        ] {
            let refused = read(text);
            assert!(
                matches!(&refused, Err(Error::Refused(why)) if why.contains(said)),
                "{text}: {refused:?}"
            );
        }
    }

    /// No attribute of a drawing names what is outside it, or runs: `href` in
    /// each spelling, a namespace's, a handler written as text, and a script
    /// library's directive.
    #[test]
    fn it_refuses_an_attribute_that_names_a_document_or_runs() {
        for tag in ["svg", "linearGradient", "path"] {
            for (name, value) in [
                ("href", "\"#a\""),
                ("href", "?url"),
                ("HREF", "?url"),
                ("xlink/href", "\"#a\""),
                ("xlink/href", "?url"),
                ("xml/base", "\"/\""),
                ("onclick", "\"go()\""),
                ("onClick", "\"go()\""),
                ("onload", "?js"),
                ("onbegin", "\"go()\""),
                ("data-on-click", "\"go()\""),
                ("x-data", "\"go()\""),
            ] {
                let text = match tag {
                    "svg" => format!("[:svg {{:{name} {value}}}]"),
                    tag => format!("[:svg [:{tag} {{:{name} {value}}}]]"),
                };
                let refused = read(&text);
                match name {
                    "x-data" => assert!(
                        matches!(&refused, Err(Error::Refused(said)) if said.contains(name)),
                        "{text}: {refused:?}"
                    ),
                    _ => assert!(
                        matches!(&refused, Err(Error::Unsafe(said)) if said.contains(name)),
                        "{text}: {refused:?}"
                    ),
                }
            }
        }
    }

    /// The paints, clips and masks a page would load something by, and those
    /// it would not.
    const LOADS: [&str; 17] = [
        "url(https://example.org/a.svg#x)",
        "url(\"https://example.org/a.svg\")",
        "url('/a.svg#x')",
        "url(a.svg)",
        "url( https://example.org/x)",
        "url(\"'#x\")",
        "URL(//example.org/x)",
        "url(#a) , url(//example.org/x)",
        "u\\72l(//example.org/x)",
        "url/**/(//example.org/x)",
        "image-set(\"//example.org/x\" 1x)",
        "-webkit-image-set(url(#a) 1x)",
        "src(\"//example.org/x\")",
        "image(\"//example.org/x\")",
        "cross-fade(url(#a), red)",
        "var(--x, url(//example.org/x))",
        "url (//example.org/x)",
    ];
    const LOCAL: [&str; 9] = [
        "none",
        "url(#sky)",
        "url('#sky')",
        "URL(\"#sky\")",
        "red",
        "#ff0000",
        "currentColor",
        "rgb(1 2 3 / 50%)",
        "color-mix(in oklab, red, var(--ink))",
    ];

    /// A `url(…)` or another function that could load what it names is refused
    /// in each attribute a page would read it in, written whole or around a
    /// variable; a color and an element of the page are taken.
    #[test]
    fn it_refuses_a_url_that_leaves_the_page() {
        for name in REFERENCES {
            for value in LOADS {
                let quoted = value.replace('\\', "\\\\").replace('"', "\\\"");
                let text = format!("[:svg [:path {{:{name} \"{quoted}\"}}]]");
                let refused = read(&text);
                assert!(
                    matches!(&refused, Err(Error::Unsafe(said)) if said.contains(name)),
                    "{text}: {refused:?}"
                );
                assert!(!draws(name, value), "{value}");
            }
            // The first four name an element or nothing; a paint is a color too.
            let taken = if CUTS.contains(&name) { 4 } else { LOCAL.len() };
            for value in &LOCAL[..taken] {
                let text = format!(
                    "[:svg [:path {{:{name} \"{}\"}}]]",
                    value.replace('"', "\\\"")
                );
                assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
                assert!(draws(name, value), "{value}");
            }
            for parts in ["[\"url(\" ?x \")\"]", "[\"url(//example.org/\" ?x \")\"]"] {
                let text = format!("[:svg [:path {{:{name} {parts}}}]]");
                assert!(matches!(read(&text), Err(Error::Unsafe(_))), "{text}");
            }
            for parts in ["?paint", "[\"url(#sky-\" ?x \")\"]"] {
                let text = format!("[:svg [:path {{:{name} {parts}}}]]");
                assert!(read(&text).is_ok(), "{text}: {:?}", read(&text));
            }
        }
        // Read as text and never as a URL.
        assert!(read("[:svg {:aria-label \"see url(//x)\"}]").is_ok());
    }

    /// A clip or a mask is `none` or one element of the page and nothing
    /// beside it: a browser fails on some that say more. A paint may have a
    /// color to fall back on.
    #[test]
    fn it_takes_one_element_or_none_as_a_clip_or_a_mask() {
        for name in CUTS {
            for value in [
                "\"red\"",
                "\"url(#sky) red\"",
                "\"url(#sky) url(#sea)\"",
                "\"url(#sky\"",
                "\"url(#)\"",
                "\"url('#sky)\"",
                "\"url(#sky sea)\"",
                "\"var(--clip)\"",
                "\"\"",
                "[\"url(#\" ?x \") red\"]",
                "4",
                "true",
            ] {
                let text = format!("[:svg [:path {{:{name} {value}}}]]");
                let refused = read(&text);
                assert!(
                    matches!(&refused, Err(Error::Unsafe(said)) if said.contains("`none`")),
                    "{text}: {refused:?}"
                );
            }
            assert!(!draws(name, "url(#sky) red"));
        }
        assert!(read("[:svg [:path {:fill \"url(#sky) red\"}]]").is_ok());
    }

    /// What clips or masks is not clipped or masked itself, wherever in it that
    /// is written, so what a page paints grows with what is written alone.
    #[test]
    fn it_refuses_a_clip_or_a_mask_in_another() {
        for cutter in ["mask", "clipPath"] {
            for name in CUTS {
                for text in [
                    format!("[:svg [:{cutter} [:rect {{:{name} \"url(#a)\"}}]]]"),
                    format!("[:svg [:{cutter} [:g [:rect {{:{name} ?cut}}]]]]"),
                    format!("[:svg [:{cutter} (option [:rect {{:width ?w :{name} ?cut}}])]]"),
                    format!("[:svg [:{cutter} {{:{name} \"url(#a)\"}} [:rect]]]"),
                ] {
                    let refused = read(&text);
                    assert!(
                        matches!(&refused, Err(Error::Refused(said))
                            if said.contains("not clipped or masked itself")),
                        "{text}: {refused:?}"
                    );
                }
            }
            let beside = format!("[:svg [:{cutter} {{:id \"a\"}} [:rect]] [:g {{:mask ?cut}}]]");
            assert!(read(&beside).is_ok(), "{beside}: {:?}", read(&beside));
        }
    }
}
