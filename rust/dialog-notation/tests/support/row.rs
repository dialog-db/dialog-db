//! What a question of one value a row answers, where a test is about the values
//! and not about what each is of.

#![allow(dead_code)]

/// The start of a row that is of nothing, `(my:row :my/row* [1 "a"])`.
const ROW: &str = "(my:row :my/row* ";

/// The value of `row`, where that is of nothing, and the row as it is where it
/// is a fact of something.
pub fn value(row: impl std::fmt::Display) -> String {
    let row = row.to_string();
    match row.strip_prefix(ROW).and_then(|row| row.strip_suffix(')')) {
        Some(value) => value.to_string(),
        None => row,
    }
}
