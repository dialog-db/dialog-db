//! A select over premises a test puts together, whatever they are.

#![allow(dead_code)]

/// The select over `premises`, which answers their first fact: the fact alone,
/// or, with conditions beside it, a list of what the fact says, so a row reads
/// `[x:1 :a/n 5]` where the fact alone reads `(x:1 :a/n 5)`. A `_` is left out,
/// with the layer it stands for, and a pattern that says which values it
/// takes, `([1 2] ?v)`, is the value.
pub fn asking(premises: &str) -> String {
    let forms = forms(premises);
    let fact = |form: &&&str| {
        let parts = self::forms(inside(form));
        form.starts_with('(') && parts.iter().skip(1).any(|part| part.starts_with(':'))
    };
    let first = forms.iter().find(fact).or(forms.first());
    match first {
        Some(first) if forms.len() > 1 => {
            let parts = self::forms(inside(first));
            let mut said = Vec::new();
            for part in parts {
                match value(part) {
                    Some(part) => said.push(part),
                    None if said.last().is_some_and(|key: &String| key == ":in") => {
                        said.pop();
                    }
                    None => {}
                }
            }
            format!(
                "(query (deduce (my:row :my/row* [{}])) {premises})",
                said.join(" ")
            )
        }
        _ => format!("{premises}"),
    }
}

/// [`asking`]'s rows as the fact each is of.
pub fn as_facts(rows: Vec<String>) -> Vec<String> {
    let said = |row: &str| {
        let whole = row.strip_prefix("(my:row :my/row* ");
        let list = whole.map_or(Some(row), |row| row.strip_suffix(')'))?;
        let list = list.strip_prefix('[')?.strip_suffix(']')?;
        Some(list.to_string())
    };
    let fact = |row: String| match said(&row) {
        Some(said) => format!("({said})"),
        None => row,
    };
    rows.into_iter().map(fact).collect()
}

/// What stands between the brackets of `form`.
fn inside(form: &str) -> &str {
    let within = form.char_indices().nth(1).map_or(0, |(at, _)| at);
    &form[within..form.len().saturating_sub(1).max(within)]
}

/// What `form` of a fact comes to in an answer.
fn value(form: &str) -> Option<String> {
    match form.chars().next()? {
        _ if ["_", "(option _)"].contains(&form) => None,
        '(' if !form.starts_with("(option ") => value(forms(inside(form)).last()?),
        '(' => {
            let held = value(forms(inside(form)).last()?)?;
            let twice = held.starts_with("(option ");
            Some(if twice {
                held
            } else {
                format!("(option {held})")
            })
        }
        '[' => {
            let items = forms(inside(form)).into_iter().filter_map(value);
            Some(format!("[{}]", items.collect::<Vec<_>>().join(" ")))
        }
        '{' => {
            let parts = forms(inside(form));
            // A head names its keys: an entry whose key is asked is a pair.
            if let [key, is] = parts.as_slice()
                && key.starts_with('?')
            {
                return Some(format!("[{} {}]", value(key)?, value(is)?));
            }
            let entries = parts.chunks(2).filter_map(|entry| match entry {
                [key, is] => Some(format!("{} {}", value(key)?, value(is)?)),
                _ => None,
            });
            Some(format!("{{{}}}", entries.collect::<Vec<_>>().join(" ")))
        }
        _ => Some(form.to_string()),
    }
}

/// The forms `text` is of, side by side.
fn forms(text: &str) -> Vec<&str> {
    let (mut found, mut from, mut depth) = (Vec::new(), None, 0usize);
    let (mut quoted, mut escaped) = (false, false);
    for (at, each) in text.char_indices() {
        if quoted {
            quoted = escaped || each != '"';
            escaped = !escaped && each == '\\';
            continue;
        }
        if each.is_whitespace() {
            if depth == 0 {
                found.extend(from.take().map(|from| &text[from..at]));
            }
            continue;
        }
        let opens = matches!(each, '(' | '[' | '{');
        if depth == 0 && matches!(each, '(' | '[' | '{' | '"') && !hashed(text, from, at) {
            found.extend(from.take().map(|from| &text[from..at]));
        }
        from = from.or(Some(at));
        quoted = each == '"';
        match each {
            _ if opens => depth += 1,
            ')' | ']' | '}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    found.extend(from.take().map(|from| &text[from..=at]));
                }
            }
            _ => {}
        }
    }
    found.extend(from.map(|from| &text[from..]));
    found
}

/// Whether what `text` holds from `from` to `at` is the mark of the bracket
/// after it, `#{…}` or a quoted form.
fn hashed(text: &str, from: Option<usize>, at: usize) -> bool {
    from.is_some_and(|from| matches!(&text[from..at], "#" | "`" | "'"))
}

/// `(unless read)` where `read` takes a value apart, as a rule and a query say
/// it: `read` in a rule of its own, and the `unless` of what that concludes of
/// the variables `said`, its subject the first. A `read` that takes nothing
/// apart is the `unless` of it alone.
pub fn unless(read: &str, said: &[&str]) -> (String, String) {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let parts = forms(inside(read));
    if !parts.iter().any(|part| part.starts_with(['{', '['])) {
        return (String::new(), format!("(unless {read})"));
    }
    let mut of = DefaultHasher::new();
    (read, said).hash(&mut of);
    let name = format!("apart/r{:x}", of.finish());
    let (subject, value) = match said {
        [subject] => (subject, "true".to_string()),
        [subject, value] => (subject, value.to_string()),
        _ => panic!("{said:?} names a subject and a value or none"),
    };
    let rule = format!(
        "(concept :{name} :the xyz.{name} :as any) (rule (deduce ({subject} :{name}* {value})) {read})"
    );
    (rule, format!("(unless ({subject} :{name}* {value}))"))
}
