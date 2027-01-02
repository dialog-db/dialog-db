//! Forms: the notation as data.
//!
//! A form is an atom or an application. An application has a head and
//! parts, in order. Reading a form gives it no meaning:
//! `(todo ?t {:text "x"})` is a head named `todo`, a variable and a
//! struct, nothing more.
//!
//! The words the notation uses: a label, `:done`, is what edn calls a
//! keyword, and is an entity; `done:` is that entity too, wherever it
//! stands, and names no part of a call; a field name, the `:title` of
//! `{:title "x"}`, names a key of a struct or a record.

use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};

use crate::Error;
use crate::pattern::REST;
use crate::primitive::VARIANT;
use crate::written::{Comment, Point, RecordArgument, Span};

/// A piece of notation.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Form {
    /// A name, a domain, an entity or an operator: `todo`, `xyz.todo`,
    /// `list:home`, `+`.
    Symbol(String),
    /// `?name`, held without its `?`.
    Variable(String),
    /// `_`.
    Blank,
    /// `:name`, held without its `:`. A label is the entity `name:`.
    Label(String),
    /// `"text"`.
    Text(String),
    /// A number as it was written.
    Number(String),
    /// `[a b]`.
    Vector(Vec<Form>),
    /// `{key value}` and `{:label value}`: entries in the order written.
    Map(Vec<(Form, Form)>),
    /// `(head part...)`.
    Application(Box<Form>, Vec<Part>),
}

/// One part of an application.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Part {
    /// A part in its place among the others.
    Bare(Form),
    /// A field of the struct a call is applied to alone,
    /// `(todo {:of ?t :state :done})`: its name, and what it holds. The
    /// struct is one part, and is written as one; the forms of the
    /// notation read it by field.
    Field(String, Form),
    /// A relation said of the form, `@name :app/greet`: its key as
    /// written, without its `@`, and its values, one where the key has no
    /// star. It is no part of the call: a pattern does not match it, and
    /// what the call means does not depend on it.
    Said(String, Vec<Form>),
}

/// The relation a key written `@key` names: one with no `/` is the
/// notation's own, `@name` that of `dialog.meta/name`, and any other is
/// named in full. The `*` of a key that holds several values is no part
/// of the name.
pub fn said_relation(key: &str) -> String {
    let name = key.strip_suffix('*').unwrap_or(key);
    match name.contains('/') {
        true => name.to_string(),
        false => format!("dialog.meta/{name}"),
    }
}

/// What kind of thing a symbol names, told from its spelling alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// A reverse-dotted domain, where facts live: `xyz.todo`.
    Domain,
    /// A URI: `list:home`, `did:key:z6Mk`.
    Entity,
    /// A domain and a name in it: `xyz.todo/text`.
    Attribute,
    /// Only operator characters: `+`, `<=`.
    Operator,
    /// Anything else: the name of a concept, a command or other syntax.
    Name,
}

/// The characters an operator is made of.
const OPERATOR: &str = "+-*/<>=!";

impl Kind {
    /// The kind of thing the symbol `name` names.
    pub fn of(name: &str) -> Kind {
        if !name.is_empty() && name.chars().all(|c| OPERATOR.contains(c)) {
            Kind::Operator
        } else if name.contains(':') {
            Kind::Entity
        } else if name.contains('/') {
            Kind::Attribute
        } else if name.contains('.') {
            Kind::Domain
        } else {
            Kind::Name
        }
    }
}

impl Form {
    /// An application of `head` to `parts`.
    pub fn application(head: Form, parts: Vec<Part>) -> Self {
        Form::Application(Box::new(head), parts)
    }

    /// The field name a map's key is written as, where it can be one: the
    /// name of a symbol that is not an entity or an operator. In a map
    /// it is spelled as a label, `:author`.
    pub fn field_name(&self) -> Option<&str> {
        match (self, self.kind()) {
            // `...` is a key like any other, and never written as a
            // label: `{:author ?who ... ?others}`.
            (Form::Symbol(name), Some(Kind::Name | Kind::Domain | Kind::Attribute))
                if name != "..." =>
            {
                Some(name)
            }
            _ => None,
        }
    }

    /// Every part of an application as it was written.
    pub fn parts(&self) -> &[Part] {
        self.as_application()
            .map(|(_, parts)| parts)
            .unwrap_or_default()
    }

    /// What the `:of` holds of the struct an application is applied to
    /// alone, beside another field. A struct of nothing else is the one part
    /// it is: `(:app/sum {:of 3})` is a fact of a record of one member, and
    /// `(:app/sum 3)` one of another value.
    pub(crate) fn of(&self) -> Option<&Form> {
        let fields = self.parts().iter().filter_map(|part| match part {
            Part::Field(name, form) => Some((name, form)),
            _ => None,
        });
        let alone = fields.clone().count() == 1;
        if alone {
            return None;
        }
        if self
            .parts()
            .iter()
            .any(|part| matches!(part, Part::Bare(_)))
        {
            return None;
        }
        fields
            .into_iter()
            .find_map(|(name, form)| (name == "of").then_some(form))
    }

    /// `... form`: `...` with the form it applies to, as one node, the
    /// application of `...` to it. The reader gives it wherever `...`
    /// is written, except as a map's key, where it is a key with its
    /// value.
    pub fn rest(form: Form) -> Self {
        Form::application(Form::symbol(REST), vec![Part::Bare(form)])
    }

    /// The form `...` applies to, where this is `... form`
    /// ([`Form::rest`]).
    pub fn as_rest(&self) -> Option<&Form> {
        match self {
            Form::Application(head, parts) => match (&**head, parts.as_slice()) {
                (Form::Symbol(name), [Part::Bare(form)]) if name == REST => Some(form),
                _ => None,
            },
            _ => None,
        }
    }

    /// A symbol.
    pub fn symbol(name: impl Into<String>) -> Self {
        Form::Symbol(name.into())
    }

    /// The head and parts of an application.
    pub fn as_application(&self) -> Option<(&Form, &[Part])> {
        match self {
            Form::Application(head, parts) => Some((head, parts)),
            _ => None,
        }
    }

    /// The symbol an application's head is, if it is one.
    pub fn head(&self) -> Option<&str> {
        match self.as_application()?.0 {
            Form::Symbol(name) => Some(name),
            _ => None,
        }
    }

    /// Whether this is an application whose head is the symbol `name`.
    pub fn is(&self, name: &str) -> bool {
        self.head() == Some(name)
    }

    /// The kind of thing a symbol names. `None` for anything but a symbol.
    pub fn kind(&self) -> Option<Kind> {
        match self {
            Form::Symbol(name) => Some(Kind::of(name)),
            _ => None,
        }
    }

    /// Whether this applies a relation: its head is a domain.
    pub fn is_read(&self) -> bool {
        self.as_application()
            .is_some_and(|(head, _)| head.kind() == Some(Kind::Domain))
    }

    /// Whether this applies a formula: its head is a label or an
    /// operator.
    pub fn is_formula(&self) -> bool {
        self.as_application().is_some_and(|(head, _)| {
            matches!(head, Form::Label(_)) || head.kind() == Some(Kind::Operator)
        })
    }

    /// The parts of an application in their places. Where it is applied to
    /// one struct, the one is what its `:of` holds, as the forms of the
    /// notation read it.
    pub fn bare(&self) -> Vec<&Form> {
        if let Some(primary) = self.of() {
            return vec![primary];
        }
        self.parts()
            .iter()
            .filter_map(|part| match part {
                Part::Field(..) | Part::Said(..) => None,
                Part::Bare(form) => Some(form),
            })
            .collect()
    }

    /// The fields of the struct an application is applied to alone, in
    /// the order written, without the `:of` that [`bare`](Self::bare) gives.
    pub fn named(&self) -> Vec<(&str, &Form)> {
        let primary = self.of().is_some();
        self.parts()
            .iter()
            .filter_map(|part| match part {
                Part::Field(label, _) if primary && label == "of" => None,
                Part::Field(label, form) => Some((label.as_str(), form)),
                Part::Bare(_) | Part::Said(..) => None,
            })
            .collect()
    }

    /// What the field `label` of that struct holds.
    pub fn at(&self, label: &str) -> Option<&Form> {
        self.named()
            .into_iter()
            .find_map(|(name, form)| (name == label).then_some(form))
    }
}

/// Every form in `text`, in order.
pub fn read(text: &str) -> Result<Vec<Form>, Error> {
    let (forms, _, misread) = read_marked(text);
    match misread.into_iter().next() {
        Some((error, _)) => Err(error),
        None => Ok(forms.into_iter().map(|(form, _)| form).collect()),
    }
}

/// How deep a form may nest: brackets and quotes, counted from the
/// top-level form. A form nested deeper is refused where it goes too deep.
pub(crate) const DEPTH: usize = 64;

/// What in a text is not forms, and where it is.
pub(crate) type Misread = (Error, Span);

/// What reading a form leaves out of it: where it is, how its token was
/// spelled, and the comments above it. One a form, in the form's shape.
#[derive(Clone, Debug, Default)]
pub(crate) struct Mark {
    /// Where the form is.
    pub span: Span,
    /// An atom's token as written. Empty for anything in brackets.
    pub raw: String,
    /// The comments above the form.
    pub comments: Vec<Comment>,
    /// The comments before its closing bracket.
    pub closing: Vec<Comment>,
    /// The comment that ends the line the form ends on.
    pub after: Option<Comment>,
    /// A mark a form inside: an application's head and then its parts,
    /// a vector's items, a map's keys and values in turn.
    pub parts: Vec<Mark>,
    /// For an application, a part at a time: where its field name is and the
    /// comments above the field name, when it is a field.
    pub labels: Vec<Option<(Point, Vec<Comment>)>>,
    /// The form was not written: the `_` a struct's last key has for
    /// its value when the struct ends on the key.
    pub implied: bool,
    /// The struct a call is applied to alone, `(todo {:of ?t :state :done})`:
    /// where its braces are. Its fields are the call's `parts`.
    pub record: Option<Box<RecordArgument>>,
    /// The commas inside the form that are blanks, or stand between the
    /// values of a relation said of it.
    pub commas: Vec<Point>,
}

/// The comments after the last form of a text, and where the text ends.
#[derive(Clone, Debug, Default)]
pub(crate) struct Tail {
    pub comments: Vec<Comment>,
    pub end: Point,
    /// The commas after the last token.
    commas: Vec<Span>,
}

/// Every form in `text`, in order, each with its mark, and everything
/// in it that is not forms. Reading goes on past what is not a form: the
/// top-level form it is in is left out, and what follows it is read.
pub(crate) fn read_marked(text: &str) -> (Vec<(Form, Mark)>, Tail, Vec<Misread>) {
    let (tokens, tail, unended) = tokens(text);
    let mut at = 0;
    let mut forms = Vec::new();
    let mut misread = Vec::new();
    while at < tokens.len() {
        let start = at;
        match no_comma(&tokens[at]).and_then(|()| form(&tokens, &mut at, 0, false)) {
            Ok(read) => forms.push(read),
            Err(not) => {
                misread.push(not);
                // Reading goes on after the form the refusal is in: at
                // the token after the bracket that closes what the
                // first token opened, or after the first token when it
                // opened nothing.
                let mut depth = 0i32;
                at = tokens.len();
                for (index, token) in tokens.iter().enumerate().skip(start) {
                    match token.text.as_str() {
                        // What it quotes is the rest of the form.
                        "'" | "`" => continue,
                        word if tag_name(word).is_some() => continue,
                        "(" | "[" | "{" | "#{" | "#[" => depth += 1,
                        ")" | "]" | "}" => depth -= 1,
                        _ => {}
                    }
                    if depth <= 0 {
                        at = index + 1;
                        break;
                    }
                }
            }
        }
    }
    misread.extend(tail.commas.iter().map(|comma| stray(*comma)));
    misread.extend(unended);
    (forms, tail, misread)
}

/// A token: a bracket, a text literal or a run of anything else.
struct Token {
    /// What it says: itself, or for a text literal `"` and then the
    /// text, its escapes read.
    text: String,
    /// The token as written.
    raw: String,
    span: Span,
    /// The comments between the token before it and it, but for one
    /// that ends the line a form ends on.
    comments: Vec<Comment>,
    /// The comment after it on its line, where the token ends a form.
    after: Option<Comment>,
    /// The commas between the token before it and it.
    commas: Vec<Span>,
}

/// The refusal of a comma where it is no blank and gives no value.
fn stray(comma: Span) -> Misread {
    (Error::StrayComma, comma)
}

/// Refuse a comma before `token`.
fn no_comma(token: &Token) -> Result<(), Misread> {
    match token.commas.first() {
        Some(comma) => Err(stray(*comma)),
        None => Ok(()),
    }
}

/// The tokens of `text`, each with where it is. A `;` starts a comment
/// that runs to the end of its line. A comment that ends a line is about
/// the form that ends before it on that line, and is kept on that form's
/// last token. Any other is about the form below it, and is kept on the
/// token below it.
///
/// A text that never ends is the last thing read: it is said, and the
/// tokens before it are given.
fn tokens(text: &str) -> (Vec<Token>, Tail, Option<Misread>) {
    let mut tokens = Vec::new();
    let mut comments = Vec::new();
    let mut commas = Vec::new();
    let mut chars = text.chars().peekable();
    let mut here = Point::default();
    let step = |c: char, here: &mut Point| {
        if c == '\n' {
            here.line += 1;
            here.column = 0;
        } else {
            here.column += 1;
        }
    };
    while let Some(&next) = chars.peek() {
        let start = here;
        let mut raw = String::new();
        let mut take = |chars: &mut std::iter::Peekable<std::str::Chars>, here: &mut Point| {
            let c = chars.next()?;
            step(c, here);
            raw.push(c);
            Some(c)
        };
        let said = match next {
            c if c.is_whitespace() => {
                take(&mut chars, &mut here);
                continue;
            }
            // A comma is no part of a word: what it is, a blank or what
            // stands between two values, the form it is in says.
            ',' => {
                take(&mut chars, &mut here);
                commas.push(Span { start, end: here });
                continue;
            }
            ';' => {
                while chars.peek().is_some_and(|&c| c != '\n') {
                    take(&mut chars, &mut here);
                }
                let comment = Comment {
                    text: raw.trim_end().to_string(),
                    at: start,
                };
                // A token that opens a form, names a part or is the key of
                // a relation ends no form, so a comment after it is about
                // what is below.
                match tokens.last_mut() {
                    Some(Token {
                        text, span, after, ..
                    }) if span.end.line == start.line
                        && after.is_none()
                        && !matches!(text.as_str(), "(" | "[" | "{" | "#{" | "#[")
                        && !text.starts_with('@')
                        && tag_name(text).is_none() =>
                    {
                        *after = Some(comment);
                    }
                    _ => comments.push(comment),
                }
                continue;
            }
            '(' | ')' | '[' | ']' | '{' | '}' | '\'' | '`' => {
                take(&mut chars, &mut here);
                next.to_string()
            }
            // `#{` opens a set, as edn writes one, and `#[` a choice. Any
            // other `#` is read as the start of a tag name.
            '#' => {
                take(&mut chars, &mut here);
                if matches!(chars.peek(), Some('{' | '[')) {
                    take(&mut chars, &mut here);
                } else {
                    while chars
                        .peek()
                        .is_some_and(|&c| !c.is_whitespace() && !"#()[]{};,\"".contains(c))
                    {
                        take(&mut chars, &mut here);
                    }
                }
                String::new()
            }
            // A text may span lines, as written: its newlines are kept.
            // `\"` is a quote and `\\` a backslash, as in a Clojure
            // string, and `\n`, `\t` and `\r` are what they are there.
            // Any other escape is refused, so a backslash is never lost.
            '"' => {
                take(&mut chars, &mut here);
                let mut literal = String::from('"');
                let mut ended = false;
                while let Some(c) = take(&mut chars, &mut here) {
                    match c {
                        '"' => {
                            ended = true;
                            break;
                        }
                        '\\' => {
                            let at = here;
                            match take(&mut chars, &mut here) {
                                Some('n') => literal.push('\n'),
                                Some('t') => literal.push('\t'),
                                Some('r') => literal.push('\r'),
                                Some(escaped @ ('"' | '\\')) => literal.push(escaped),
                                Some(other) => {
                                    let unknown = (
                                        Error::Read(format!(
                                            "`\\{other}` is no escape a text takes: a backslash \
                                             is written `\\\\`, a quote `\\\"`"
                                        )),
                                        Span {
                                            start: at,
                                            end: here,
                                        },
                                    );
                                    return (
                                        tokens,
                                        Tail {
                                            comments,
                                            end: here,
                                            commas,
                                        },
                                        Some(unknown),
                                    );
                                }
                                None => break,
                            }
                        }
                        c => literal.push(c),
                    }
                }
                if !ended {
                    let unended = (
                        Error::Read("a text that never ends".into()),
                        Span { start, end: here },
                    );
                    return (
                        tokens,
                        Tail {
                            comments,
                            end: here,
                            commas,
                        },
                        Some(unended),
                    );
                }
                literal
            }
            _ => {
                while chars
                    .peek()
                    .is_some_and(|&c| !c.is_whitespace() && !"()[]{};,\"".contains(c))
                {
                    take(&mut chars, &mut here);
                }
                String::new()
            }
        };
        tokens.push(Token {
            text: if said.is_empty() { raw.clone() } else { said },
            raw,
            span: Span { start, end: here },
            comments: std::mem::take(&mut comments),
            after: None,
            commas: std::mem::take(&mut commas),
        });
    }
    (
        tokens,
        Tail {
            comments,
            end: here,
            commas,
        },
        None,
    )
}

/// Whether `name` is a word a claim types a value by: a type, `keyword`
/// or `any`, or `position`, the key type of a positional relation,
/// `{position entity}`.
fn is_type_word(name: &str) -> bool {
    crate::phase::is_type_word(name)
}

/// What a struct's key spelled `list:`, or as a bare name,
/// `list`, is refused with: the spelling to write.
fn former_key(name: &str) -> Error {
    Error::Read(format!(
        "a struct's key is written as a keyword, `:{name}`, and not `{name}:` or `{name}`: \
         `{{:of ?t :{name} ?x}}`"
    ))
}

/// The name a token would give a struct's key as it was once written,
/// `list:`, and the empty name for `:` alone. Neither is a key.
fn former(token: &str) -> Option<&str> {
    let name = token.strip_suffix(':')?;
    (!token.starts_with('"') && !name.ends_with(':')).then_some(name)
}

/// The atom a token is. A symbol read back from data is told apart
/// the same way, by its spelling alone.
pub(crate) fn atom(token: &str) -> Form {
    if let Some(name) = token.strip_prefix('?') {
        Form::Variable(name.to_string())
    } else if token == "_" {
        Form::Blank
    } else if let Some(text) = token.strip_prefix('"') {
        Form::Text(text.to_string())
    } else if is_number(token) {
        Form::Number(token.to_string())
    } else if let Some(name) = token.strip_prefix(':') {
        Form::Label(name.to_string())
    } else {
        Form::Symbol(token.to_string())
    }
}

/// Whether a token is a number: digits, a fraction after a `.`, and an
/// exponent after an `e` or `E`, signed or not, as a float is printed.
fn is_number(token: &str) -> bool {
    let all_digits = |part: &str| !part.is_empty() && part.chars().all(|c| c.is_ascii_digit());
    let digits = token.strip_prefix('-').unwrap_or(token);
    let (mantissa, exponent) = match digits.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (digits, None),
    };
    let mut parts = mantissa.splitn(2, '.');
    let whole = parts.next().unwrap_or_default();
    all_digits(whole)
        && parts.next().is_none_or(all_digits)
        && exponent.is_none_or(|exponent| {
            all_digits(exponent.strip_prefix(['+', '-']).unwrap_or(exponent))
        })
}

/// The relation the key `key` of `@key` names, or why it names none. Of
/// those with no namespace, which are the notation's own, two are known.
pub(crate) fn said_key(key: &str) -> Result<String, Error> {
    let relation = said_relation(key);
    if key.strip_suffix('*').unwrap_or(key).is_empty() {
        return Err(Error::Unsaid(key.to_string()));
    }
    if !key.contains('/') && !matches!(key, "name" | "description") {
        return Err(Error::UnknownSaid(key.to_string()));
    }
    dialog_query::Relation::validate(&relation)
        .map_err(|invalid| Error::InvalidRelation(invalid.to_string()))?;
    Ok(relation)
}

fn record_argument(head: &Form, parts: &mut Vec<Part>, mark: &mut Mark) {
    // The struct a call is applied to alone, `(todo {:of ?t :state
    // :done})`, is held by field, for the forms of the notation
    // to read: each value keeps where it was written, and so
    // does each field name. It stays the one part it is. A type word
    // written bare as a key, `{text entity}`, is a keyed collection's
    // key type and no field name: `(:list/item {text entity})`, the
    // head of a claim, stays the collection it says. What `distinct`
    // is given is a member of the set and no list of its parts, so a
    // struct, `(distinct {:of ?t :key ?k})`, stays one.
    let member = matches!(head, Form::Symbol(word) if word == "distinct");
    if !member
        && let [Part::Bare(Form::Map(entries))] = parts.as_slice()
        && !entries.is_empty()
        && entries.iter().all(|(key, _)| {
            (matches!(key, Form::Symbol(name)
                        if !name.is_empty() && name != "..." && !is_type_word(name))
                && key.field_name().is_some())
                || matches!(key, Form::Label(name) if is_type_word(name))
        })
    {
        let entries = entries.clone();
        let written = mark.parts.pop().unwrap_or_default();
        mark.labels.pop();
        mark.commas.extend(written.commas);
        mark.record = Some(Box::new(RecordArgument {
            span: written.span,
            comments: written.comments,
            closing: written.closing,
            after: written.after,
        }));
        let mut inside = written.parts.into_iter();
        parts.clear();
        for (key, value) in entries {
            let key_mark = inside.next().unwrap_or_default();
            let mut value_mark = inside.next().unwrap_or_default();
            if let Some(comment) = key_mark.after {
                value_mark.comments.insert(0, comment);
            }
            let name = match &key {
                Form::Label(name) => name.clone(),
                key => key.field_name().unwrap_or_default().to_string(),
            };
            mark.parts.push(value_mark);
            mark.labels
                .push(Some((key_mark.span.start, key_mark.comments)));
            parts.push(Part::Field(name, value));
        }
    }
}

fn tag_name(token: &str) -> Option<&str> {
    let name = token.strip_prefix('#')?;
    application_tag(name).then_some(name)
}

/// Application tags also exclude Dialog's own operators under `dialog/`.
fn application_tag(name: &str) -> bool {
    name.contains('/')
        && !name.starts_with("dialog/")
        && !name.contains(['#', '?', '@', '\'', '`'])
        && matches!(
            crate::syntax::named(name),
            crate::syntax::Named::Declarable | crate::syntax::Named::Attribute
        )
}

/// Each adjacent form gives the call one argument.
/// All positions belong to the original parts, including the end of the last.
fn tagged(
    token: &Token,
    tokens: &[Token],
    at: &mut usize,
    depth: usize,
    mark: &mut Mark,
) -> Result<Form, Misread> {
    let Some(name) = tag_name(&token.text) else {
        return Err((
            Error::Read(format!(
                "`{}`: expected a tag such as #shop/price, a set #{{…}} or a \
                 choice #[…]",
                token.text
            )),
            token.span,
        ));
    };
    let Some(first) = tokens
        .get(*at)
        .filter(|next| !matches!(next.text.as_str(), ")" | "]" | "}"))
    else {
        return Err((
            Error::Read(format!("{} needs a form after it", token.text)),
            token.span,
        ));
    };
    no_comma(first)?;
    mark.raw = token.raw.clone();
    mark.parts.push(Mark {
        span: token.span,
        ..Mark::default()
    });
    let head = Form::symbol(name);
    let mut parts = Vec::new();
    loop {
        let (part, mut inside) = form(tokens, at, depth + 1, false)?;
        let more = tokens.get(*at).is_some_and(|next| {
            next.span.start == inside.span.end && !matches!(next.text.as_str(), ")" | "]" | "}")
        });
        if !more {
            mark.span.end = inside.span.end;
            mark.after = inside.after.take();
        }
        mark.parts.push(inside);
        mark.labels.push(None);
        parts.push(Part::Bare(part));
        if !more {
            break;
        }
    }
    record_argument(&head, &mut parts, mark);
    Ok(Form::application(head, parts))
}

/// The form at `at`. `word` says it stands where a name is written, a
/// map's key or the head of a call: there `...` is the word alone.
/// Anywhere else it is read with the form it applies to, as one node
/// ([`Form::rest`]).
fn form(
    tokens: &[Token],
    at: &mut usize,
    depth: usize,
    word: bool,
) -> Result<(Form, Mark), Misread> {
    // Where the text ends and a form was to come: after a quote, or as
    // what is applied.
    let token = tokens.get(*at).ok_or_else(|| {
        (
            Error::Read("a form that never closes".into()),
            tokens.last().map(|last| last.span).unwrap_or_default(),
        )
    })?;
    *at += 1;
    if depth > DEPTH {
        return Err((
            Error::Read(format!(
                "a form nested more than {DEPTH} deep: no stage after the reader takes it"
            )),
            token.span,
        ));
    }
    // A form that never closes is said where it opens.
    let ended = || (Error::Read("a form that never closes".into()), token.span);
    let mut mark = Mark {
        span: token.span,
        comments: token.comments.clone(),
        ..Mark::default()
    };
    // The bracket that closes what `token` opened: where the form
    // ends, and the comments no part of it is below.
    let close = |mark: &mut Mark, at: &mut usize| {
        if let Some(closer) = tokens.get(*at) {
            mark.span.end = closer.span.end;
            mark.closing = closer.comments.clone();
            mark.after = closer.after.clone();
        }
        *at += 1;
    };
    // Inside `[…]`, `{…}`, `#{…}` and `#[…]` a comma is a blank, as edn reads it.
    let blanks = |mark: &mut Mark, token: &Token| {
        mark.commas
            .extend(token.commas.iter().map(|comma| comma.start));
    };
    let read = match token.text.as_str() {
        "[" => {
            let mut items = Vec::new();
            loop {
                let next = tokens.get(*at).ok_or_else(ended)?;
                blanks(&mut mark, next);
                if next.text == "]" {
                    break;
                }
                let (item, inside) = form(tokens, at, depth + 1, false)?;
                items.push(item);
                mark.parts.push(inside);
            }
            close(&mut mark, at);
            Form::Vector(items)
        }
        "{" => {
            let mut entries = Vec::new();
            loop {
                let next = tokens.get(*at).ok_or_else(ended)?;
                blanks(&mut mark, next);
                if next.text == "}" {
                    break;
                }
                // A struct's key is a name spelled as a label,
                // `{:of ?t :list ?l}`.
                // The empty name, `:` alone, was a set's spelling, a map
                // with no names; a set is written `#{"errand" "home"}`.
                let named = match (former(&next.text), next.text.strip_prefix(':')) {
                    (Some(name), _) if !name.is_empty() => {
                        return Err((former_key(name), next.span));
                    }
                    // The spelling a set had, a map with no names.
                    (Some(_), _) | (None, Some("")) => {
                        return Err((
                            Error::Read(
                                "a map with no names: a set is written `#{1 2}`, as edn writes \
                                 one, and the empty set `#{}`"
                                    .into(),
                            ),
                            next.span,
                        ));
                    }
                    (None, Some(name)) => Some(name),
                    (None, None) => None,
                };
                let key = match named {
                    Some(name) => {
                        *at += 1;
                        mark.parts.push(Mark {
                            span: next.span,
                            raw: next.raw.clone(),
                            comments: next.comments.clone(),
                            after: next.after.clone(),
                            ..Mark::default()
                        });
                        // A member named as a type word, `{:text entity}`,
                        // stays the keyword it was written as: the bare
                        // word, `{text entity}`, is a dictionary's key
                        // type, and the two are told apart here.
                        match is_type_word(name) {
                            true => Form::Label(name.to_string()),
                            false => Form::symbol(name),
                        }
                    }
                    None => {
                        let start = next.span;
                        // `...` among a map's entries is a key, and what
                        // follows it its value: the two are one entry
                        // as they are.
                        let (key, inside) = form(tokens, at, depth + 1, next.text == REST)?;
                        // A type word stands bare as a key where a
                        // claim types a keyed collection, `{text entity}`.
                        if let Some(name) = key.field_name()
                            && !is_type_word(name)
                        {
                            return Err((former_key(name), start));
                        }
                        mark.parts.push(inside);
                        key
                    }
                };
                // A key the struct ends on has `_` for its value:
                // `{:author ?who ...}` is `{:author ?who ... _}`.
                let closes = tokens.get(*at).ok_or_else(ended)?;
                blanks(&mut mark, closes);
                if closes.text == "}" {
                    mark.parts.push(Mark {
                        span: Span {
                            start: closes.span.start,
                            end: closes.span.start,
                        },
                        implied: true,
                        ..Mark::default()
                    });
                    entries.push((key, Form::Blank));
                    break;
                }
                let (value, inside) = form(tokens, at, depth + 1, false)?;
                mark.parts.push(inside);
                entries.push((key, value));
            }
            close(&mut mark, at);
            Form::Map(entries)
        }
        // `'x` is `(quote x)`, and nothing more to the reader. A backtick
        // before a form is `(quasiquote form)` in the same way: syntax
        // that a rule about syntax holds, its pattern or its expansion
        // (specification 001, "Patterns and expansions").
        "'" | "`" => {
            no_comma(tokens.get(*at).ok_or_else(ended)?)?;
            let (quoted, inside) = form(tokens, at, depth + 1, false)?;
            let word = match token.raw.as_str() {
                "`" => crate::primitive::QUASIQUOTE,
                _ => "quote",
            };
            mark.raw = token.raw.clone();
            mark.span.end = inside.span.end;
            mark.after = inside.after.clone();
            mark.parts.push(Mark {
                span: token.span,
                ..Mark::default()
            });
            mark.parts.push(Mark {
                after: None,
                ..inside
            });
            mark.labels.push(None);
            Form::application(Form::symbol(word), vec![Part::Bare(quoted)])
        }
        "(" => {
            no_comma(tokens.get(*at).ok_or_else(ended)?)?;
            // `(... form)` written out is the node `... form` is sugar
            // for: its head is the word, and takes nothing.
            let word = tokens.get(*at).is_some_and(|next| next.text == REST);
            let (head, inside) = form(tokens, at, depth + 1, word)?;
            mark.parts.push(inside);
            let mut parts = Vec::new();
            // What is said of the form, each relation with the mark of its
            // values: no part of the call, so kept after the parts.
            let mut said: Vec<(Part, Mark, (Point, Vec<Comment>))> = Vec::new();
            // The relations said of the form, and whether each with its star.
            let mut relations = BTreeMap::new();
            loop {
                let next = tokens.get(*at).ok_or_else(ended)?;
                no_comma(next)?;
                if next.text == ")" {
                    break;
                }
                if let Some(key) = next.text.strip_prefix('@') {
                    let relation = said_key(key).map_err(|error| (error, next.span))?;
                    let several = key.ends_with('*');
                    // One relation is spelled one way on a form: both
                    // with its star, or it is said once.
                    let starred = relations.insert(relation, several);
                    if starred.is_some_and(|starred| !(several && starred)) {
                        let key = key.strip_suffix('*').unwrap_or(key);
                        return Err((Error::SaidTwice(key.to_string()), next.span));
                    }
                    *at += 1;
                    let mut values = Vec::new();
                    let mut inner = Mark::default();
                    loop {
                        let value = tokens.get(*at).ok_or_else(ended)?;
                        if matches!(value.text.as_str(), ")" | "]" | "}")
                            || value.text.starts_with('@')
                        {
                            return Err((Error::Unsaid(key.to_string()), next.span));
                        }
                        // The comma before the first value gives none.
                        if values.is_empty() {
                            no_comma(value)?;
                        }
                        let (value, inside) = form(tokens, at, depth + 1, false)?;
                        values.push(value);
                        inner.parts.push(inside);
                        let after = tokens.get(*at).ok_or_else(ended)?;
                        match after.commas.as_slice() {
                            [] => break,
                            [comma] if !several => {
                                return Err((Error::SaidTwice(key.to_string()), *comma));
                            }
                            [comma] => mark.commas.push(comma.start),
                            [_, second, ..] => return Err(stray(*second)),
                        }
                        // A comma nothing comes after.
                        if matches!(after.text.as_str(), ")" | "]" | "}")
                            || after.text.starts_with('@')
                        {
                            return Err(stray(after.commas[0]));
                        }
                    }
                    said.push((
                        Part::Said(key.to_string(), values),
                        inner,
                        (next.span.start, next.comments.clone()),
                    ));
                    continue;
                }
                let (part, inside) = form(tokens, at, depth + 1, false)?;
                mark.parts.push(inside);
                mark.labels.push(None);
                parts.push(Part::Bare(part));
            }
            close(&mut mark, at);
            record_argument(&head, &mut parts, &mut mark);
            for (part, inside, label) in said {
                parts.push(part);
                mark.parts.push(inside);
                mark.labels.push(Some(label));
            }
            Form::application(head, parts)
        }
        // A set, `#{1 2}`: a map whose keys are each the empty name,
        // and the empty set `#{}` one of a blank member, told apart from
        // the empty map `{}`. A blank is no member of a set otherwise.
        "#{" => {
            let mut entries = Vec::new();
            loop {
                let next = tokens.get(*at).ok_or_else(ended)?;
                blanks(&mut mark, next);
                if next.text == "}" {
                    break;
                }
                let start = next.span;
                let (member, inside) = form(tokens, at, depth + 1, false)?;
                if member == Form::Blank {
                    return Err((
                        Error::Read(
                            "a blank member of a set: a set's members are values, and the \
                             empty set is written `#{}`. A condition names a member by a \
                             variable, `#{?any}`"
                                .into(),
                        ),
                        start,
                    ));
                }
                mark.parts.push(Mark {
                    span: Span {
                        start: start.start,
                        end: start.start,
                    },
                    implied: true,
                    ..Mark::default()
                });
                mark.parts.push(inside);
                entries.push((Form::symbol(""), member));
            }
            if entries.is_empty() {
                let closes = tokens[*at].span;
                for _ in 0..2 {
                    mark.parts.push(Mark {
                        span: Span {
                            start: closes.start,
                            end: closes.start,
                        },
                        implied: true,
                        ..Mark::default()
                    });
                }
                entries.push((Form::symbol(""), Form::Blank));
            }
            close(&mut mark, at);
            Form::Map(entries)
        }
        // `#[:open :done]` is `(variant :open :done)`, as `'x` is
        // `(quote x)`.
        "#[" => {
            mark.raw = token.raw.clone();
            mark.parts.push(Mark {
                span: token.span,
                ..Mark::default()
            });
            let mut parts = Vec::new();
            loop {
                let next = tokens.get(*at).ok_or_else(ended)?;
                blanks(&mut mark, next);
                if next.text == "]" {
                    break;
                }
                let (part, inside) = form(tokens, at, depth + 1, false)?;
                mark.parts.push(inside);
                mark.labels.push(None);
                parts.push(Part::Bare(part));
            }
            close(&mut mark, at);
            Form::application(Form::symbol(VARIANT), parts)
        }
        other if other.starts_with('#') => tagged(token, tokens, at, depth, &mut mark)?,
        other if other.starts_with('@') => {
            return Err((Error::MisplacedSaid(other.to_string()), token.span));
        }
        closer @ (")" | "]" | "}") => {
            return Err((
                Error::Read(format!("a `{closer}` that closes nothing")),
                token.span,
            ));
        }
        // `...` takes the form after it: `... ?rest` is
        // `(... ?rest)`, one node, as `'x` is `(quote x)`. With nothing
        // after it in its collection it takes `_`: `...` is `... _`.
        // Written with no space, `...?rest`, it is the same node.
        dotted if !word && dotted.starts_with(REST) => {
            let joined = &dotted[REST.len()..];
            let takes = tokens
                .get(*at)
                .is_some_and(|next| !matches!(next.text.as_str(), ")" | "]" | "}"));
            let (taken, inside) = match (joined.is_empty(), takes) {
                (false, _) => (
                    atom(joined),
                    Mark {
                        span: token.span,
                        after: token.after.clone(),
                        ..Mark::default()
                    },
                ),
                (true, true) => form(tokens, at, depth + 1, false)?,
                (true, false) => (
                    Form::Blank,
                    Mark {
                        span: Span {
                            start: token.span.end,
                            end: token.span.end,
                        },
                        implied: true,
                        after: token.after.clone(),
                        ..Mark::default()
                    },
                ),
            };
            mark.raw = REST.to_string();
            mark.span.end = inside.span.end;
            mark.after = inside.after.clone();
            mark.parts.push(Mark {
                span: token.span,
                ..Mark::default()
            });
            mark.parts.push(Mark {
                after: None,
                ..inside
            });
            mark.labels.push(None);
            Form::rest(taken)
        }
        other => {
            mark.raw = token.raw.clone();
            mark.after = token.after.clone();
            atom(other)
        }
    };
    Ok((read, mark))
}

impl Display for Form {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Form::Symbol(name) => write!(f, "{name}"),
            Form::Variable(name) => write!(f, "?{name}"),
            Form::Blank => write!(f, "_"),
            Form::Label(name) => write!(f, ":{name}"),
            Form::Text(text) => {
                write!(f, "\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
            }
            Form::Number(number) => write!(f, "{number}"),
            Form::Vector(items) => {
                write!(f, "[")?;
                for (at, item) in items.iter().enumerate() {
                    if at > 0 {
                        write!(f, " ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, "]")
            }
            Form::Map(entries) if matches!(entries.as_slice(), [(key, Form::Blank)] if key.field_name() == Some("")) =>
            {
                write!(f, "#{{}}")
            }
            Form::Map(entries)
                if !entries.is_empty()
                    && entries.iter().all(|(key, _)| key.field_name() == Some("")) =>
            {
                write!(f, "#{{")?;
                for (at, (_, member)) in entries.iter().enumerate() {
                    if at > 0 {
                        write!(f, " ")?;
                    }
                    write!(f, "{member}")?;
                }
                write!(f, "}}")
            }
            Form::Map(entries) => {
                write!(f, "{{")?;
                for (at, (key, value)) in entries.iter().enumerate() {
                    if at > 0 {
                        write!(f, " ")?;
                    }
                    match key.field_name() {
                        // A type word standing bare is a dictionary's key
                        // type, `{text entity}`; a member named so is a
                        // label, `{:text entity}`.
                        Some(word) if is_type_word(word) => write!(f, "{word} {value}")?,
                        Some(label) => write!(f, ":{label} {value}")?,
                        None => write!(f, "{key} {value}")?,
                    }
                }
                write!(f, "}}")
            }
            Form::Application(head, parts) => {
                if let (Form::Symbol(name), [Part::Bare(quoted)]) = (&**head, parts.as_slice()) {
                    match name.as_str() {
                        "quote" => return write!(f, "'{quoted}"),
                        // `... form`, one node, is written as it is
                        // read; `...` alone is written `... _`.
                        REST => return write!(f, "... {quoted}"),
                        crate::primitive::QUASIQUOTE => return write!(f, "`{quoted}"),
                        _ => {}
                    }
                }
                if matches!(&**head, Form::Symbol(name) if name == VARIANT)
                    && parts.iter().all(|part| matches!(part, Part::Bare(_)))
                {
                    write!(f, "#[")?;
                    for (at, part) in parts.iter().enumerate() {
                        if let Part::Bare(part) = part {
                            write!(f, "{}{part}", if at > 0 { " " } else { "" })?;
                        }
                    }
                    return write!(f, "]");
                }
                write!(f, "({head}")?;
                let mut fields = parts
                    .iter()
                    .filter(|part| matches!(part, Part::Field(..)))
                    .count();
                let mut opened = false;
                for part in parts {
                    match part {
                        Part::Bare(form) => write!(f, " {form}")?,
                        Part::Field(name, form) => {
                            let opens = if opened { "" } else { "{" };
                            fields -= 1;
                            let closes = if fields == 0 { "}" } else { "" };
                            write!(f, " {opens}:{name} {form}{closes}")?;
                            opened = true;
                        }
                        Part::Said(key, values) => {
                            write!(f, " @{key}")?;
                            for (at, value) in values.iter().enumerate() {
                                write!(f, "{} {value}", if at > 0 { "," } else { "" })?;
                            }
                        }
                    }
                }
                write!(f, ")")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_reads_and_prints_a_form_the_same() {
        let text = r#"(rule (assert (xyz.counter {:of ?c :count (+ ?n 1)})) (increment (xyz.counter ?c)) (xyz.counter {:of ?c :count (:natural ?n)}))"#;
        let forms = read(text).unwrap();
        assert_eq!(forms.len(), 1);
        assert_eq!(forms[0].to_string(), text);
    }

    #[test]
    fn it_tells_a_label_from_an_entity_and_a_keyword() {
        let forms = read("(xyz.todo {:of todo:1 :list list:home :state :open})").unwrap();
        assert_eq!(
            forms[0].named(),
            vec![
                ("list", &Form::symbol("list:home")),
                ("state", &Form::Label("open".into()))
            ]
        );
        assert_eq!(forms[0].bare(), vec![&Form::symbol("todo:1")]);
    }

    #[test]
    fn it_tells_a_domain_from_a_name_by_its_spelling() {
        assert_eq!(Form::symbol("xyz.todo").kind(), Some(Kind::Domain));
        assert_eq!(Form::symbol("todo").kind(), Some(Kind::Name));
        assert_eq!(Form::symbol("list:home").kind(), Some(Kind::Entity));
        assert_eq!(Form::symbol("<=").kind(), Some(Kind::Operator));
        assert_eq!(Form::symbol("xyz.todo/text").kind(), Some(Kind::Attribute));
    }

    /// A word that ends in `:` is an entity wherever it stands, and names no
    /// part of the call it is in: `store: "Corner"` is two parts.
    #[test]
    fn it_reads_a_word_that_ends_in_a_colon_as_an_entity() {
        let form = &read(r#"(shop/list "milk" store: "Corner")"#).unwrap()[0];
        assert_eq!(form.named(), vec![]);
        assert_eq!(
            form.bare(),
            vec![
                &Form::Text("milk".into()),
                &Form::symbol("store:"),
                &Form::Text("Corner".into())
            ]
        );
        assert_eq!(Form::symbol("store:").kind(), Some(Kind::Entity));
    }

    /// The `:of` of the struct a call is applied to alone is found wherever
    /// it is written.
    #[test]
    fn it_reads_the_of_of_a_struct_in_any_place() {
        for text in [
            "(todo {:of ?t :state :open})",
            "(todo {:state :open :of ?t})",
        ] {
            let form = &read(text).unwrap()[0];
            assert_eq!(form.bare(), vec![&Form::Variable("t".into())]);
            assert_eq!(form.named(), vec![("state", &Form::Label("open".into()))]);
        }
    }

    /// A struct is a value like 5 beside another part: its entries are
    /// not those of what it is passed to.
    #[test]
    fn it_reads_a_struct_as_the_part_it_is() {
        let form = &read("(expand ?x {:note ?n})").unwrap()[0];
        let Form::Map(entries) = form.bare()[1] else {
            panic!("a struct");
        };
        assert_eq!(entries.len(), 1);
        assert!(form.named().is_empty());
    }

    /// A struct's key that is a name is spelled as a label, and is the
    /// name. Any other key is the form it is.
    #[test]
    fn it_reads_a_map_by_keyword_or_by_pair() {
        let text = r#"{:name "Ada" :xyz.person/age 36 "N1" true [1 2] ?x}"#;
        let forms = read(text).unwrap();
        let Form::Map(entries) = &forms[0] else {
            panic!("a map");
        };
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[0].0, Form::symbol("name"));
        assert_eq!(entries[1].0, Form::symbol("xyz.person/age"));
        assert_eq!(entries[2].0, Form::Text("N1".into()));
        assert_eq!(forms[0].to_string(), text);
    }

    /// The spelling a struct's key had, `list:`, and a bare name, are
    /// refused with the spelling to write, and so is a label with no
    /// name.
    #[test]
    fn it_refuses_a_structs_key_spelled_as_a_label() {
        for (text, name) in [
            ("{of: ?t list: ?l}", "of"),
            ("{:of ?t list: ?l}", "list"),
            ("{pinned}", "pinned"),
            ("(xyz.note {:of ?n :about {author: ?who}})", "author"),
        ] {
            assert!(
                matches!(read(text), Err(Error::Read(why))
                    if why.contains(&format!("is written as a keyword, `:{name}`"))),
                "{text}: {:?}",
                read(text)
            );
        }
        // A map with no names, the spelling a set had, is refused,
        // alone and beside named keys.
        for text in ["{: 1}", "{:a 1 : 2}"] {
            assert!(
                matches!(read(text), Err(Error::Read(why)) if why.contains("#{1 2}")),
                "{text}: {:?}",
                read(text)
            );
        }
        // A rest stays what it was.
        let rest = read("{:of ?t ... ?rest}").unwrap();
        let Form::Map(entries) = &rest[0] else {
            panic!("a map");
        };
        assert_eq!(entries[1].0, Form::symbol("..."));
        assert_eq!(rest[0].to_string(), "{:of ?t ... ?rest}");
    }

    /// Among the parts of a call `...` and the form after it are one
    /// part, with or without a backtick before them
    /// (`it_reads_the_dots_and_what_follows_as_one_node`); among the keys
    /// of a struct `...` is a key, and what follows it its value. With
    /// nothing after it, it applies to `_`, and is printed so.
    #[test]
    fn it_reads_three_dots_as_a_part_of_a_call_and_a_key_of_a_struct() {
        let forms =
            read("(form ?head ... ?more) {:author ?who ... ?others} (todo ?t ...)").unwrap();
        assert_eq!(
            forms[0].bare(),
            vec![
                &Form::Variable("head".into()),
                &Form::rest(Form::Variable("more".into())),
            ]
        );
        let Form::Map(entries) = &forms[1] else {
            panic!("a struct");
        };
        assert_eq!(entries[1].0, Form::symbol("..."));
        assert_eq!(entries[1].1, Form::Variable("others".into()));
        assert_eq!(forms[2].bare().last(), Some(&&Form::rest(Form::Blank)));
        assert_eq!(
            forms.iter().map(Form::to_string).collect::<Vec<_>>(),
            vec![
                "(form ?head ... ?more)",
                "{:author ?who ... ?others}",
                "(todo ?t ... _)"
            ]
        );
    }

    /// A set is written as edn writes one, `#{1 2}`, and read as a map
    /// with no names: each key is the empty name. It prints back as it
    /// was written.
    #[test]
    fn it_reads_a_set_written_with_a_hash() {
        let forms = read(r#"#{1 2} #{"errand" "home"} #{:open #{}} {}"#).unwrap();
        let Form::Map(entries) = &forms[0] else {
            panic!("a map");
        };
        assert_eq!(
            entries,
            &vec![
                (Form::symbol(""), Form::Number("1".into())),
                (Form::symbol(""), Form::Number("2".into()))
            ]
        );
        assert_eq!(
            forms.iter().map(Form::to_string).collect::<Vec<_>>(),
            vec!["#{1 2}", r#"#{"errand" "home"}"#, "#{:open #{}}", "{}"]
        );
    }

    /// The empty set is `#{}`, a set of one blank member, and is told
    /// apart from the empty map `{}`. A blank is no member of a set
    /// otherwise: `#{_}` and `#{1 _}` are refused at the blank.
    #[test]
    fn it_reads_the_empty_set_apart_from_the_empty_map() {
        let forms = read("#{} {}").unwrap();
        assert_eq!(
            forms,
            vec![
                Form::Map(vec![(Form::symbol(""), Form::Blank)]),
                Form::Map(vec![])
            ]
        );
        assert_eq!(
            forms.iter().map(Form::to_string).collect::<Vec<_>>(),
            vec!["#{}", "{}"]
        );
        for text in ["#{_}", "#{1 _}", "#{_ 1}"] {
            assert!(
                matches!(read(text), Err(Error::Read(why)) if why.contains("#{}")),
                "{text}: {:?}",
                read(text)
            );
        }
    }

    /// The spelling a set had, a map with no names, `{: 1 : 2}` and
    /// `{:}`, is refused, naming the one it has now.
    #[test]
    fn it_refuses_a_set_spelled_as_a_map_with_no_names() {
        for (text, now) in [("{: 1 : 2}", "#{1 2}"), ("{:}", "#{}"), ("{: \"x\"}", "#{")] {
            assert!(
                matches!(read(text), Err(Error::Read(why)) if why.contains(now)),
                "{text}: {:?}",
                read(text)
            );
        }
    }

    #[test]
    fn it_reads_tagged_templates() {
        for (source, call) in [
            (
                r#"#shop/path "/notes/"(entity ?note)"/edit""#,
                r#"(shop/path "/notes/" (entity ?note) "/edit")"#,
            ),
            ("#shop/price 3", "(shop/price 3)"),
            (
                "#shop/item{:of ?x :price 2}",
                "(shop/item {:of ?x :price 2})",
            ),
            ("#shop/tag #shop/tag :a", "(shop/tag (shop/tag :a))"),
            (r#"#shop/path "/a"{:x 1}"#, r#"(shop/path "/a" {:x 1})"#),
            ("#shop/tag#{1 2}", "(shop/tag #{1 2})"),
            ("#shop/tag #{1 2}", "(shop/tag #{1 2})"),
            ("#shop/tag '[x]", "(shop/tag '[x])"),
            ("[#shop/tag (f ?x) [3]]", "[(shop/tag (f ?x)) [3]]"),
            ("#shop/tag (f ?x)[3] ; end", "(shop/tag (f ?x) [3])"),
            ("#shop/tag ; x\n  3", "(shop/tag 3)"),
        ] {
            assert_eq!(read(source).unwrap(), read(call).unwrap(), "{source}");
            let (trees, written) = crate::parse_written(source).unwrap();
            assert_eq!(trees, crate::parse(call).unwrap());
            assert_eq!(crate::print(&trees, &written), source);
        }
    }

    #[test]
    fn it_prints_the_current_arguments_and_operator_of_a_tag() {
        let (_, written) = crate::parse_written(r#"#shop/p "a"(f)"#).unwrap();
        for call in ["(shop/p 3)", "(shop/q 3)", "(shop/p)", "(shop/p 3 4 5)"] {
            let trees = crate::parse(call).unwrap();
            let printed = crate::print(&trees, &written);
            assert_eq!(crate::parse(&printed).unwrap(), trees, "{printed}");
        }
    }

    #[test]
    fn it_recovers_after_an_incomplete_or_invalid_tag() {
        for source in ["#shop/tag", "(f #shop/tag)", "#shop/tag, 1", "#a/b #a/b"] {
            assert!(
                matches!(read(source), Err(Error::Read(_) | Error::StrayComma)),
                "{source}"
            );
        }
        let (forms, _, errors) = read_marked("#shop/tag [#_ x] (next)");
        assert_eq!(errors.len(), 1);
        assert_eq!(forms.len(), 1);
        assert_eq!(forms[0].0.to_string(), "(next)");
        let nested = format!("{}1", "#shop/tag ".repeat(DEPTH + 1));
        assert!(matches!(read(&nested), Err(Error::Read(message)) if message.contains("deep")));
    }

    #[test]
    fn it_refuses_invalid_dispatches() {
        for text in [
            "#_ x",
            "#1 x",
            "#dialog/claim x",
            "#rule x",
            "#text ?y",
            "#route x",
            "#inst \"2026\"",
            "#(a)",
            "#\"x\"",
            "# [1]",
            "# {1}",
            "#",
            "(todo #t)",
        ] {
            assert!(
                matches!(read(text), Err(Error::Read(why)) if why.contains("#{")),
                "{text}: {:?}",
                read(text)
            );
        }
    }

    /// A key a struct ends on has `_` for its value, whatever the key.
    #[test]
    fn it_reads_a_key_a_struct_ends_on_as_a_key_of_a_blank() {
        for (short, long) in [
            ("{:author ?who ...}", "{:author ?who ... _}"),
            ("{:author ?who :pinned}", "{:author ?who :pinned _}"),
            ("{:pinned}", "{:pinned _}"),
        ] {
            assert_eq!(read(short).unwrap(), read(long).unwrap(), "{short}");
            assert_eq!(read(short).unwrap()[0].to_string(), long);
        }
    }

    /// A text spans lines as written, its newlines kept, and holds a
    /// quote as `\"` and a backslash as `\\`. What it prints as reads
    /// back as the same text. Any other escape is refused.
    #[test]
    fn it_reads_a_text_that_spans_lines() {
        let source = "(xyz.el {:of el:1 :source \"render() {\n  return `<p class=\\\"a\\\">${\\\\n}</p>`;\n}\"})";
        let forms = read(source).unwrap();
        let text = "render() {\n  return `<p class=\"a\">${\\n}</p>`;\n}";
        assert_eq!(forms[0].at("source"), Some(&Form::Text(text.into())));
        assert_eq!(read(&forms[0].to_string()).unwrap(), forms);
        assert_eq!(
            read(r#""a\tb\nc""#).unwrap(),
            vec![Form::Text("a\tb\nc".into())]
        );
        assert!(matches!(
            read(r#""\d+""#),
            Err(Error::Read(why)) if why.contains("no escape a text takes")
        ));
    }

    /// `...` and the form after it are one node, the application of
    /// `...` to the form, whatever the form is, with or without a space
    /// between, and with or without a backtick before them; `...` with
    /// nothing after it in its collection applies to `_`. It is printed
    /// `... form`, one way.
    #[dialog_common::test]
    fn it_reads_the_dots_and_what_follows_as_one_node() {
        let held = |text: &str| -> Form {
            let forms = read(text).unwrap();
            let [Form::Application(head, parts)] = forms.as_slice() else {
                panic!("{text} is no one form");
            };
            assert_eq!(**head, Form::symbol("quasiquote"), "{text}");
            let [Part::Bare(form)] = parts.as_slice() else {
                panic!("{text} holds no one form");
            };
            form.clone()
        };
        for (text, taken, printed) in [
            (
                "`(f ?a ... ?rest)",
                Form::Variable("rest".into()),
                "(f ?a ... ?rest)",
            ),
            (
                "`(f ?a ...?rest)",
                Form::Variable("rest".into()),
                "(f ?a ... ?rest)",
            ),
            ("`(f ?a ...)", Form::Blank, "(f ?a ... _)"),
            ("`(f ?a ... _)", Form::Blank, "(f ?a ... _)"),
            (
                "`(f ?a ... {?key ?value})",
                Form::Map(vec![(
                    Form::Variable("key".into()),
                    Form::Variable("value".into()),
                )]),
                "(f ?a ... {?key ?value})",
            ),
            (
                "`(f ?a ... (assert ?fact))",
                Form::application(
                    Form::symbol("assert"),
                    vec![Part::Bare(Form::Variable("fact".into()))],
                ),
                "(f ?a ... (assert ?fact))",
            ),
        ] {
            let form = held(text);
            assert_eq!(
                form.bare().len(),
                2,
                "{text}: `...` and its form are one part"
            );
            assert_eq!(form.bare()[1].as_rest(), Some(&taken), "{text}");
            assert_eq!(form.to_string(), printed, "{text}");
            // What is printed reads back as the same form.
            assert_eq!(held(&format!("`{printed}")), form, "{text}");
            // With no backtick before it, it is the same form.
            assert_eq!(read(&text[1..]).unwrap(), vec![form], "{text}");
        }
        // A list and a set alike: one member, and a part may follow it.
        let Form::Vector(items) = held("`[... ?a ?last]") else {
            panic!("a list");
        };
        assert_eq!(items.len(), 2);
        assert_eq!(items[0], Form::rest(Form::Variable("a".into())));
        let Form::Map(members) = held("`#{(assert ?fact) ... ?others}") else {
            panic!("a set");
        };
        assert_eq!(members.len(), 2);
        assert_eq!(members[1].1, Form::rest(Form::Variable("others".into())));
        // Written out as the list it is sugar for, it is the same node.
        assert_eq!(held("`(f (... ?rest))"), held("`(f ... ?rest)"));
        assert_eq!(
            read("(quasiquote (f ... ?rest))").unwrap(),
            read("`(f ... ?rest)").unwrap()
        );
        // Among a map's entries `...` is a key and what follows its
        // value, one entry as they are.
        let Form::Map(entries) = held("`{:of ?t ... ?rest}") else {
            panic!("a map");
        };
        assert_eq!(
            entries[1],
            (Form::symbol("..."), Form::Variable("rest".into()))
        );
        // A premise, a list a fact's value is matched by and a set
        // hold the same node.
        let bare = read("(f ?a ... ?rest) [?a ... ?rest] #{?a ... ?rest}").unwrap();
        let rest = Form::rest(Form::Variable("rest".into()));
        assert_eq!(bare[0].bare(), vec![&Form::Variable("a".into()), &rest]);
        assert_eq!(
            bare[1],
            Form::Vector(vec![Form::Variable("a".into()), rest.clone()])
        );
        let Form::Map(members) = &bare[2] else {
            panic!("a set");
        };
        assert_eq!(members[1].1, rest);
    }

    /// A backtick before a form is `(quasiquote form)` to the reader, and
    /// is printed as it was written, at any depth.
    #[test]
    fn it_reads_a_backtick_as_the_list_it_is_sugar_for() {
        let held = read("`(app/greet ?who ... ?rest)").unwrap();
        assert_eq!(
            held,
            read("(quasiquote (app/greet ?who ... ?rest))").unwrap()
        );
        assert_eq!(held[0].to_string(), "`(app/greet ?who ... ?rest)");
        let rule = "(rule (deduce (?f :syntax-expansion* `(assert (?who :app/greeting ?text)))) \
                    (?f :syntax-form `(app/greet ?who ?text)))";
        assert_eq!(
            read(rule).unwrap()[0].to_string(),
            "(rule (deduce (?f :syntax-expansion* `(assert (?who :app/greeting ?text)))) \
             (?f :syntax-form `(app/greet ?who ?text)))"
        );
        assert_eq!(read("``?x").unwrap()[0].to_string(), "``?x");
        assert!(read("`").is_err());
    }

    /// `'x` is `(quote x)` to the reader, a list like any other.
    #[test]
    fn it_reads_a_quote_as_the_list_it_is_sugar_for() {
        let quoted = read("'(1 2 3)").unwrap();
        assert_eq!(quoted, read("(quote (1 2 3))").unwrap());
        assert_eq!(quoted[0].to_string(), "'(1 2 3)");
        assert_eq!(read("'?x").unwrap()[0].to_string(), "'?x");
    }

    #[test]
    fn it_skips_comments_and_refuses_what_does_not_close() {
        assert_eq!(read("; nothing\n(a) ; more").unwrap().len(), 1);
        for text in ["(a (b)", "{:a 1", ")"] {
            assert!(
                matches!(read(text), Err(Error::Read(_))),
                "{text}: {:?}",
                read(text)
            );
        }
    }
}
