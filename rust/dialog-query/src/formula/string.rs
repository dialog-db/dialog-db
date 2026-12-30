//! String manipulation formulas for the query system
//!
//! This module provides formulas for common string operations including
//! concatenation, length calculation, case conversion, and basic string processing.

pub use crate::Formula;
use crate::corpus::{Composite, Value};
use crate::formula::Input;

/// Concatenate formula that joins two strings
#[derive(Debug, Clone, Formula)]
pub struct Concatenate {
    /// First string
    pub first: String,
    /// Second string
    pub second: String,
    /// Concatenated string
    #[output(cost = 2)]
    pub is: String,
}

impl Concatenate {
    /// Concatenate `first` and `second` into `is`
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        vec![Concatenate {
            first: input.first.clone(),
            second: input.second.clone(),
            is: format!("{}{}", input.first, input.second),
        }]
    }
}

/// Length formula that computes the length of a string
#[derive(Debug, Clone, dialog_macros::Formula)]
pub struct Length {
    /// String to measure
    pub of: String,
    /// Length of string
    #[output]
    pub is: u32,
}

impl Length {
    /// Compute the length of the input string
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        vec![Length {
            of: input.of.clone(),
            is: input.of.len() as u32,
        }]
    }
}

/// Uppercase formula that converts a string to uppercase
#[derive(Debug, Clone, dialog_macros::Formula)]
pub struct Uppercase {
    /// String to convert
    pub of: String,
    /// Uppercase string
    #[output]
    pub is: String,
}

impl Uppercase {
    /// Convert the input string to uppercase
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        vec![Uppercase {
            of: input.of.clone(),
            is: input.of.to_uppercase(),
        }]
    }
}

/// Lowercase formula that converts a string to lowercase
#[derive(Debug, Clone, dialog_macros::Formula)]
pub struct Lowercase {
    /// String to convert
    pub of: String,
    /// Lowercase string
    #[output]
    pub is: String,
}

impl Lowercase {
    /// Convert the input string to lowercase
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        vec![Lowercase {
            of: input.of.clone(),
            is: input.of.to_lowercase(),
        }]
    }
}

/// Like formula that matches a string against a glob pattern.
///
/// Uses `*` for matching any number of characters and `?` for matching
/// a single character. Use `\` to escape `*`, `?`, or `\` itself.
///
/// Returns the matched text if the pattern matches, or no results if it
/// doesn't.
#[derive(Debug, Clone, Formula)]
pub struct Like {
    /// Text to match against
    pub text: String,
    /// Glob pattern (`*` = any chars, `?` = single char)
    pub pattern: String,
    /// The matched text (same as input text when pattern matches)
    #[output(cost = 3)]
    pub is: String,
}

impl Like {
    /// Match text against pattern, returning the matched text or empty on mismatch
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        if glob_match(&input.pattern, &input.text) {
            vec![Like {
                text: input.text.clone(),
                pattern: input.pattern.clone(),
                is: input.text.clone(),
            }]
        } else {
            vec![]
        }
    }
}

/// Suffix formula: the last `length` characters of a text, or all of it
/// when it is shorter. Registered as `text/suffix`.
///
/// A character is a Unicode scalar value, as [`CommonSuffixLength`] counts
/// them. [`Length`] counts bytes, so the two agree on ASCII text alone.
#[derive(Debug, Clone, Formula)]
pub struct Suffix {
    /// The text to cut
    pub of: String,
    /// How many characters to keep, from the end
    pub length: u128,
    /// The last `length` characters of `of`
    #[output]
    pub is: String,
}

impl Suffix {
    /// Cut `of` to its last `length` characters
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let count = input.of.chars().count();
        // A length past what a text can have keeps all of it.
        let keep = usize::try_from(input.length).unwrap_or(usize::MAX);
        let skip = count.saturating_sub(keep);
        let start = input
            .of
            .char_indices()
            .nth(skip)
            .map_or(input.of.len(), |(at, _)| at);
        vec![Suffix {
            of: input.of.clone(),
            length: input.length,
            is: input.of[start..].to_string(),
        }]
    }
}

/// Split formula: the pieces of a text between the texts of the list `at`,
/// each found at its first occurrence after the one before it. Registered as
/// `text/split`. One piece more than `at` holds; nothing where one of them is
/// not there, or is empty, or is no text.
#[derive(Debug, Clone, Formula)]
pub struct Split {
    /// The text to split
    pub of: String,
    /// The texts between the pieces, a list
    pub at: Value,
    /// The pieces, a list
    #[output]
    pub is: Value,
}

impl Split {
    /// Split `of` at each of `at`, in order
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let pieces = || {
            let Value::Composite(at) = &input.at else {
                return None;
            };
            if !at.is_tuple() {
                return None;
            }
            let mut left = input.of.as_str();
            let mut pieces = Vec::new();
            for text in at.items() {
                let Value::String(text) = text else {
                    return None;
                };
                if text.is_empty() {
                    return None;
                }
                let (piece, after) = left.split_once(text.as_str())?;
                pieces.push(Value::String(piece.to_string()));
                left = after;
            }
            pieces.push(Value::String(left.to_string()));
            Composite::tuple(pieces).ok()
        };
        pieces()
            .map(|is| Split {
                of: input.of.clone(),
                at: input.at.clone(),
                is: is.into(),
            })
            .into_iter()
            .collect()
    }
}

/// Join formula: the pieces `of` with the texts of the list `at` between
/// them, only where `text/split` takes the text apart into those pieces
/// again. Registered as `text/join`.
#[derive(Debug, Clone, Formula)]
pub struct Join {
    /// The pieces, a list
    pub of: Value,
    /// The texts between them, a list with one member less
    pub at: Value,
    /// The text
    #[output]
    pub is: String,
}

impl Join {
    /// Join `of` with `at`
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let texts = |value: &Value| match value {
            Value::Composite(held) if held.is_tuple() => held
                .items()
                .map(|item| match item {
                    Value::String(text) => Some(text),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>(),
            _ => None,
        };
        let (Some(pieces), Some(at)) = (texts(&input.of), texts(&input.at)) else {
            return Vec::new();
        };
        if pieces.len() != at.len() + 1 {
            return Vec::new();
        }
        let mut is = String::new();
        for (piece, text) in pieces.iter().zip(&at) {
            is.push_str(piece);
            is.push_str(text);
        }
        is.push_str(&pieces[at.len()]);
        let apart = Split::compute(Input::<Split> {
            of: is.clone(),
            at: input.at.clone(),
        });
        if apart.iter().any(|split| split.is == input.of) {
            vec![Join {
                of: input.of,
                at: input.at,
                is,
            }]
        } else {
            Vec::new()
        }
    }
}

/// Percent-decode formula: a text with each `%` and two hexadecimal digits
/// read as a byte. Nothing where the bytes are no UTF-8. Registered as
/// `text/percent-decode`.
#[derive(Debug, Clone, Formula)]
pub struct PercentDecode {
    /// The encoded text
    pub of: String,
    /// The text
    #[output]
    pub is: String,
}

impl PercentDecode {
    /// Decode `of`
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        percent_encoding::percent_decode_str(&input.of)
            .decode_utf8()
            .map(|is| PercentDecode {
                is: is.into_owned(),
                of: input.of.clone(),
            })
            .into_iter()
            .collect()
    }
}

/// Normalize formula: a text in Unicode's form C. Registered as
/// `text/normalize`.
#[derive(Debug, Clone, Formula)]
pub struct Normalize {
    /// The text
    pub of: String,
    /// It in form C
    #[output]
    pub is: String,
}

impl Normalize {
    /// `of` in form C
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        use unicode_normalization::UnicodeNormalization;
        vec![Normalize {
            is: input.of.nfc().collect(),
            of: input.of,
        }]
    }
}

/// Characters formula: a row for each character of a text, with what Unicode
/// says it is. Registered as `text/characters`.
#[derive(Debug, Clone, Formula)]
pub struct Characters {
    /// The text
    pub of: String,
    /// Its place, from 0
    #[output]
    pub at: u128,
    /// The character
    #[output]
    pub is: String,
    /// Its general category, `Lu`, `Zs`
    #[output]
    pub category: String,
    /// Its code point as Unicode writes it, `U+200B`
    #[output]
    pub code: String,
    /// Whether it is shown as nothing where it is not known
    #[output]
    pub ignorable: bool,
}

impl Characters {
    /// Each character of `of`
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        use icu_properties::props::{
            DefaultIgnorableCodePoint, GeneralCategory, NamedEnumeratedProperty as _,
        };
        use icu_properties::{CodePointMapData, CodePointSetData};
        let categories = CodePointMapData::<GeneralCategory>::new();
        let ignorable = CodePointSetData::new::<DefaultIgnorableCodePoint>();
        input
            .of
            .chars()
            .enumerate()
            .map(|(at, is)| Characters {
                of: input.of.clone(),
                at: at as u128,
                is: is.to_string(),
                category: categories.get(is).short_name().to_string(),
                code: format!("U+{:04X}", u32::from(is)),
                ignorable: ignorable.contains(is),
            })
            .collect()
    }
}

/// Common suffix length formula: the number of characters at the end
/// that two texts share. Registered as `text/common-suffix-length`.
#[derive(Debug, Clone, Formula)]
pub struct CommonSuffixLength {
    /// The first text
    pub of: String,
    /// The second text
    pub with: String,
    /// The number of characters at the end of both
    #[output]
    pub is: u32,
}

impl CommonSuffixLength {
    /// Count the characters that `of` and `with` share at their ends
    pub fn compute(input: Input<Self>) -> Vec<Self> {
        let shared = input
            .of
            .chars()
            .rev()
            .zip(input.with.chars().rev())
            .take_while(|(left, right)| left == right)
            .count();
        vec![CommonSuffixLength {
            of: input.of.clone(),
            with: input.with.clone(),
            is: u32::try_from(shared).unwrap_or(u32::MAX),
        }]
    }
}

/// Matches a string against a simple glob pattern.
///
/// `*` matches zero or more characters, `?` matches exactly one character.
/// `\` escapes the next character (so `\*` matches a literal `*`).
///
/// Uses an iterative backtracking algorithm. Runs in O(n*m) worst case
/// with no recursion.
fn glob_match(pattern: &str, text: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let text: Vec<char> = text.chars().collect();

    let mut pi = 0; // pattern index
    let mut ti = 0; // text index

    // Saved positions for backtracking on `*`
    let mut star_pi = usize::MAX;
    let mut star_ti = 0;

    while ti < text.len() {
        let (pat_char, pat_advance) = if pi < pattern.len() {
            if pattern[pi] == '\\' && pi + 1 < pattern.len() {
                // Escaped character: treat next char as literal
                (Some(pattern[pi + 1]), 2)
            } else {
                (Some(pattern[pi]), 1)
            }
        } else {
            (None, 0)
        };

        match pat_char {
            Some('*') if pat_advance == 1 => {
                // Record backtrack point
                star_pi = pi;
                star_ti = ti;
                // Try matching zero characters: advance pattern only
                pi += 1;
            }
            Some('?') if pat_advance == 1 => {
                // Single-char wildcard, consume one from each
                pi += 1;
                ti += 1;
            }
            Some(c) if c == text[ti] => {
                // Literal match (including escaped chars)
                pi += pat_advance;
                ti += 1;
            }
            _ => {
                // Mismatch: backtrack to last `*` if available
                if star_pi == usize::MAX {
                    return false;
                }
                // The `*` consumes one more character than before
                star_ti += 1;
                ti = star_ti;
                pi = star_pi + 1;
            }
        }
    }

    // Consume any trailing `*`s in pattern
    while pi < pattern.len() && pattern[pi] == '*' {
        pi += 1;
    }

    pi == pattern.len()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Value;

    use crate::formula::query::FormulaQuery;
    use crate::{Parameters, Query, Term, selection::Match};

    #[dialog_common::test]
    fn it_concatenates_strings() {
        let mut terms = Parameters::new();
        terms.insert("first".to_string(), Term::var("x"));
        terms.insert("second".to_string(), Term::var("y"));
        terms.insert("is".to_string(), Term::var("result"));

        let mut input = Match::new();
        input
            .bind(&Term::var("x"), "Hello".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("y"), " World".to_string().into())
            .unwrap();

        let app: FormulaQuery = Concatenate::apply(terms).expect("apply should work").into();
        let results = app.compute(input).expect("Concatenate failed");

        assert_eq!(results.len(), 1);
        let result = &results[0];
        assert_eq!(
            result
                .lookup(&Term::var("result"))
                .ok()
                .and_then(|b| b.content().ok())
                .and_then(|v| String::try_from(v).ok()),
            Some("Hello World".to_string())
        );
    }

    #[dialog_common::test]
    fn it_computes_string_length() {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("text"));
        terms.insert("is".to_string(), Term::var("len"));

        let mut input = Match::new();
        input
            .bind(&Term::var("text"), "Hello".to_string().into())
            .unwrap();

        let app: FormulaQuery = Length::apply(terms).expect("apply should work").into();
        let results = app.compute(input).expect("Length failed");

        assert_eq!(results.len(), 1);
        let result = &results[0];
        assert_eq!(
            result
                .lookup(&Term::var("len"))
                .ok()
                .and_then(|b| b.content().ok())
                .and_then(|v| u32::try_from(v).ok()),
            Some(5)
        );
    }

    #[dialog_common::test]
    fn it_converts_to_uppercase() {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("text"));
        terms.insert("is".to_string(), Term::var("upper"));

        let mut input = Match::new();
        input
            .bind(&Term::var("text"), "hello world".to_string().into())
            .unwrap();

        let app: FormulaQuery = Uppercase::apply(terms).expect("apply should work").into();
        let results = app.compute(input).expect("Uppercase failed");

        assert_eq!(results.len(), 1);
        let result = &results[0];
        assert_eq!(
            result
                .lookup(&Term::var("upper"))
                .ok()
                .and_then(|b| b.content().ok())
                .and_then(|v| String::try_from(v).ok()),
            Some("HELLO WORLD".to_string())
        );
    }

    #[dialog_common::test]
    fn it_converts_to_lowercase() {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("text"));
        terms.insert("is".to_string(), Term::var("lower"));

        let mut input = Match::new();
        input
            .bind(&Term::var("text"), "HELLO WORLD".to_string().into())
            .unwrap();

        let app: FormulaQuery = Lowercase::apply(terms).expect("apply should work").into();
        let results = app.compute(input).expect("Lowercase failed");

        assert_eq!(results.len(), 1);
        let result = &results[0];
        assert_eq!(
            result
                .lookup(&Term::var("lower"))
                .ok()
                .and_then(|b| b.content().ok())
                .and_then(|v| String::try_from(v).ok()),
            Some("hello world".to_string())
        );
    }

    #[dialog_common::test]
    fn it_returns_zero_for_empty_string() {
        let mut terms = Parameters::new();
        terms.insert("of".to_string(), Term::var("text"));
        terms.insert("is".to_string(), Term::var("len"));

        let mut input = Match::new();
        input
            .bind(&Term::var("text"), "".to_string().into())
            .unwrap();

        let app: FormulaQuery = Length::apply(terms).expect("apply should work").into();
        let results = app.compute(input).expect("Length of empty string failed");

        assert_eq!(results.len(), 1);
        let result = &results[0];
        assert_eq!(
            result
                .lookup(&Term::var("len"))
                .ok()
                .and_then(|b| b.content().ok())
                .and_then(|v| u32::try_from(v).ok()),
            Some(0)
        );
    }

    /// Each row `formula` gives for `inputs`, as the value of its `is`.
    fn is_of(name: &str, inputs: &[(&str, Value)]) -> Vec<Value> {
        let mut terms = Parameters::new();
        for (cell, value) in inputs {
            terms.insert(cell.to_string(), Term::Constant(value.clone()));
        }
        terms.insert("is".to_string(), Term::var("is"));
        let formula = FormulaQuery::named(name, terms)
            .expect("the formula is registered")
            .expect("its cells fit");
        let rows = formula.compute(Match::new()).expect("the formula runs");
        rows.iter()
            .map(|row| row.lookup(&Term::var("is")).unwrap().content().unwrap())
            .collect()
    }

    fn text(value: &str) -> Value {
        Value::String(value.to_string())
    }

    /// A suffix is cut by characters, not bytes, and one as long as the text
    /// or longer is the text, whatever number the length is.
    #[dialog_common::test]
    fn it_cuts_a_suffix() {
        let cases: &[(&str, u128, &str)] = &[
            ("did:key:z6Mkabc\u{E9}", 4, "abc\u{E9}"),
            ("\u{E9}\u{1F600}b", 2, "\u{1F600}b"),
            ("abc", 0, ""),
            ("", 3, ""),
            ("abc", 3, "abc"),
            ("abc", 4, "abc"),
            ("abc", u128::MAX, "abc"),
        ];
        for (of, length, is) in cases {
            assert_eq!(
                is_of(
                    "text/suffix",
                    &[("of", text(of)), ("length", Value::UnsignedInt(*length))]
                ),
                [text(is)],
                "{of:?} {length}"
            );
        }
    }

    /// A common suffix is counted in the characters a suffix is cut by.
    #[dialog_common::test]
    fn it_counts_a_common_suffix() {
        let cases: &[(&str, &str, u128)] = &[
            ("x2doK", "y2doK", 4),
            ("abc", "abd", 0),
            ("", "abc", 0),
            ("abc", "abc", 3),
            ("bc", "abc", 2),
            ("a\u{E9}\u{1F600}", "b\u{E9}\u{1F600}", 2),
            // One last byte in common, and no character.
            ("\u{E9}", "\u{129}", 0),
        ];
        for (of, with, is) in cases {
            for (of, with) in [(of, with), (with, of)] {
                assert_eq!(
                    is_of(
                        "text/common-suffix-length",
                        &[("of", text(of)), ("with", text(with))]
                    ),
                    [Value::UnsignedInt(*is)],
                    "{of:?} {with:?}"
                );
            }
        }
    }

    #[dialog_common::test]
    fn it_concatenates_empty_strings() {
        let mut terms = Parameters::new();
        terms.insert("first".to_string(), Term::var("x"));
        terms.insert("second".to_string(), Term::var("y"));
        terms.insert("is".to_string(), Term::var("result"));

        let mut input = Match::new();
        input.bind(&Term::var("x"), "".to_string().into()).unwrap();
        input
            .bind(&Term::var("y"), "World".to_string().into())
            .unwrap();

        let app: FormulaQuery = Concatenate::apply(terms).expect("apply should work").into();
        let results = app
            .compute(input)
            .expect("Concatenate with empty string failed");

        assert_eq!(results.len(), 1);
        let result = &results[0];
        assert_eq!(
            result
                .lookup(&Term::var("result"))
                .ok()
                .and_then(|b| b.content().ok())
                .and_then(|v| String::try_from(v).ok()),
            Some("World".to_string())
        );
    }

    #[dialog_common::test]
    fn it_chains_string_operations() -> anyhow::Result<()> {
        // Test Concatenate formula
        let mut concat_terms = Parameters::new();
        concat_terms.insert("first".to_string(), Term::var("fname"));
        concat_terms.insert("second".to_string(), Term::var("lname"));
        concat_terms.insert("is".to_string(), Term::var("full_name"));

        let concat_formula: FormulaQuery = Concatenate::apply(concat_terms)?.into();

        let mut concat_input = Match::new();
        concat_input
            .bind(&Term::var("fname"), "John".to_string().into())
            .unwrap();
        concat_input
            .bind(&Term::var("lname"), " Doe".to_string().into())
            .unwrap();

        let concat_results = concat_formula.compute(concat_input)?;
        assert_eq!(concat_results.len(), 1);
        assert_eq!(
            String::try_from(
                concat_results[0]
                    .lookup(&Term::var("full_name"))
                    .unwrap()
                    .content()
                    .unwrap()
            )
            .ok(),
            Some("John Doe".to_string())
        );

        // Test Length formula
        let mut length_terms = Parameters::new();
        length_terms.insert("of".to_string(), Term::var("text"));
        length_terms.insert("is".to_string(), Term::var("length"));

        let length_formula: FormulaQuery = Length::apply(length_terms)?.into();

        let mut length_input = Match::new();
        length_input
            .bind(&Term::var("text"), "Hello World".to_string().into())
            .unwrap();

        let length_results = length_formula.compute(length_input)?;
        assert_eq!(length_results.len(), 1);
        assert_eq!(
            u32::try_from(
                length_results[0]
                    .lookup(&Term::var("length"))
                    .unwrap()
                    .content()
                    .unwrap()
            )
            .ok(),
            Some(11)
        );

        // Test Uppercase formula
        let mut upper_terms = Parameters::new();
        upper_terms.insert("of".to_string(), Term::var("input"));
        upper_terms.insert("is".to_string(), Term::var("output"));

        let upper_formula: FormulaQuery = Uppercase::apply(upper_terms)?.into();

        let mut upper_input = Match::new();
        upper_input
            .bind(&Term::var("input"), "hello world".to_string().into())
            .unwrap();

        let upper_results = upper_formula.compute(upper_input)?;
        assert_eq!(upper_results.len(), 1);
        assert_eq!(
            String::try_from(
                upper_results[0]
                    .lookup(&Term::var("output"))
                    .unwrap()
                    .content()
                    .unwrap()
            )
            .ok(),
            Some("HELLO WORLD".to_string())
        );

        Ok(())
    }

    #[dialog_common::test]
    fn it_matches_like_exact() {
        let mut terms = Parameters::new();
        terms.insert("text".to_string(), Term::var("t"));
        terms.insert("pattern".to_string(), Term::var("p"));
        terms.insert("is".to_string(), Term::var("result"));

        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "hello".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "hello".to_string().into())
            .unwrap();

        let app: FormulaQuery = Like::apply(terms).expect("apply should work").into();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);
        assert_eq!(
            results[0]
                .lookup(&Term::var("result"))
                .ok()
                .and_then(|b| b.content().ok())
                .and_then(|v| String::try_from(v).ok()),
            Some("hello".to_string())
        );
    }

    #[dialog_common::test]
    fn it_matches_like_star_wildcard() {
        let mut terms = Parameters::new();
        terms.insert("text".to_string(), Term::var("t"));
        terms.insert("pattern".to_string(), Term::var("p"));
        terms.insert("is".to_string(), Term::var("result"));

        let app: FormulaQuery = Like::apply(terms).expect("apply should work").into();

        // Prefix match
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "hello world".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "hello*".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);

        // Suffix match
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "hello world".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "*world".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);

        // Contains match
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "hello world".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "*lo wo*".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);

        // No match
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "hello world".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "goodbye*".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 0);
    }

    #[dialog_common::test]
    fn it_matches_like_question_wildcard() {
        let mut terms = Parameters::new();
        terms.insert("text".to_string(), Term::var("t"));
        terms.insert("pattern".to_string(), Term::var("p"));
        terms.insert("is".to_string(), Term::var("result"));

        let app: FormulaQuery = Like::apply(terms).expect("apply should work").into();

        // Single char match
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "cat".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "c?t".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);

        // Too few chars
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "ct".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "c?t".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 0);
    }

    #[dialog_common::test]
    fn it_matches_like_with_escape() {
        let mut terms = Parameters::new();
        terms.insert("text".to_string(), Term::var("t"));
        terms.insert("pattern".to_string(), Term::var("p"));
        terms.insert("is".to_string(), Term::var("result"));

        let app: FormulaQuery = Like::apply(terms).expect("apply should work").into();

        // Escaped star matches literal *
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "a*b".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "a\\*b".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);

        // Without escape, * is a wildcard
        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "aXYZb".to_string().into())
            .unwrap();
        input
            .bind(&Term::var("p"), "a*b".to_string().into())
            .unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);
    }

    #[dialog_common::test]
    fn it_matches_like_star_all() {
        let mut terms = Parameters::new();
        terms.insert("text".to_string(), Term::var("t"));
        terms.insert("pattern".to_string(), Term::var("p"));
        terms.insert("is".to_string(), Term::var("result"));

        let app: FormulaQuery = Like::apply(terms).expect("apply should work").into();

        let mut input = Match::new();
        input
            .bind(&Term::var("t"), "anything".to_string().into())
            .unwrap();
        input.bind(&Term::var("p"), "*".to_string().into()).unwrap();
        let results = app.compute(input).expect("Like failed");
        assert_eq!(results.len(), 1);
    }

    #[dialog_common::test]
    fn it_matches_like_with_backtracking() {
        assert!(glob_match("*121", "12121"));
        assert!(glob_match("*113", "1113"));
        assert!(glob_match("*113", "11113"));
        assert!(glob_match("*ooo?ar", "foooobar"));
        assert!(glob_match("da*da*da*", "daaadabadmanda"));
        assert!(glob_match("*?2", "332"));
        assert!(glob_match("*?2", "3332"));
        assert!(!glob_match("*1?", "123"));
        assert!(!glob_match("*12", "122"));
    }

    #[dialog_common::test]
    fn it_handles_like_empty_inputs() {
        assert!(glob_match("*", ""));
        assert!(glob_match("", ""));
        assert!(!glob_match("?", ""));
        assert!(!glob_match("a", ""));
        assert!(!glob_match("", "a"));
    }

    #[dialog_common::test]
    fn it_matches_like_escaped_question() {
        assert!(glob_match("a\\?b", "a?b"));
        assert!(!glob_match("a\\?b", "axb"));
    }

    #[dialog_common::test]
    fn it_constructs_like_match_struct() {
        let pattern = Query::<Like> {
            text: Term::var("title"),
            pattern: Term::from("Hello*".to_string()),
            is: Term::var("matched"),
        };

        assert!(matches!(pattern.text, Term::Variable { .. }));
        assert!(matches!(pattern.is, Term::Variable { .. }));
        assert!(matches!(pattern.pattern, Term::Constant { .. }));
    }

    #[dialog_common::test]
    fn it_matches_like_escaped_backslash() {
        assert!(glob_match("a\\\\b", "a\\b"));
        assert!(!glob_match("a\\\\b", "axb"));
    }
}
