//! Layout: a form as text of several lines, as a Clojure author would
//! break it.
//!
//! [`laid_out()`] writes what the form's `Display` writes, token for
//! token, and differs in the space between tokens alone, so its text reads
//! back as the same tree. A form that fits its line stays on it. One that
//! doesn't is broken by what it is:
//!
//! - a map has an entry on each line, a tuple and a set a member;
//! - a fact has a part on each line, under its entity. Where it says more
//!   than one thing, a key stays with its value;
//! - a call of a word keeps its first part beside the word, and the others
//!   are two columns in;
//! - a `rule` and a `query` are always broken, with every premise and
//!   conclusion below the word.

use crate::form::Kind;
use crate::pattern::REST;
use crate::primitive::{QUASIQUOTE, VARIANT};
use crate::{Form, Part};

/// The words whose parts all stand below them, however short they are.
const ALWAYS_BROKEN: [&str; 2] = ["rule", "query"];

/// The columns of a line where nobody says how many there are.
pub(crate) const WIDTH: usize = 80;

/// `form` on lines of `width` columns.
pub(crate) fn laid_out(form: &Form, width: usize) -> String {
    let mut page = Page {
        text: String::new(),
        column: 0,
        width,
    };
    page.form(form, 0);
    page.text
}

struct Page {
    text: String,
    /// Where the next character goes.
    column: usize,
    width: usize,
}

impl Page {
    fn write(&mut self, text: &str) {
        self.text.push_str(text);
        self.column = match text.rsplit_once('\n') {
            Some((_, last)) => last.chars().count(),
            None => self.column + text.chars().count(),
        };
    }

    fn line(&mut self, indent: usize) {
        self.text.push('\n');
        self.text.extend(std::iter::repeat_n(' ', indent));
        self.column = indent;
    }

    /// Writes `form`, with room left on its last line for the `closing`
    /// brackets that follow it.
    fn form(&mut self, form: &Form, closing: usize) {
        if !always_broken(form) {
            let flat = form.to_string();
            let fits = self.column + flat.chars().count() + closing <= self.width;
            if fits && !flat.contains('\n') {
                return self.write(&flat);
            }
        }
        match form {
            Form::Vector(items) => {
                // An element keeps its attributes beside its tag.
                let beside = match items.as_slice() {
                    [Form::Label(_), Form::Map(_), ..] => 1,
                    _ => 0,
                };
                self.members("[", items.iter().collect(), beside, closing);
            }
            Form::Map(entries) if entries.iter().all(|(key, _)| key.field_name() == Some("")) => {
                let members = entries.iter().map(|(_, member)| member);
                let empty = matches!(entries.as_slice(), [(_, Form::Blank)]) || entries.is_empty();
                match empty {
                    true => self.write(&form.to_string()),
                    false => self.members("#{", members.collect(), 0, closing),
                }
            }
            Form::Map(entries) => {
                let entries = entries
                    .iter()
                    .map(|entry| (key_of(entry), &entry.1))
                    .collect();
                self.entries(entries, closing);
            }
            Form::Application(head, parts) => self.application(form, head, parts, closing),
            atom => self.write(&atom.to_string()),
        }
    }

    /// Members one below the other, the first `beside` of them followed by
    /// the next on the same line.
    fn members(&mut self, open: &str, members: Vec<&Form>, beside: usize, closing: usize) {
        self.write(open);
        let indent = self.column;
        let last = members.len().saturating_sub(1);
        for (at, member) in members.into_iter().enumerate() {
            match at {
                0 => {}
                at if at <= beside => self.write(" "),
                _ => self.line(indent),
            }
            self.form(member, if at == last { closing + 1 } else { 0 });
        }
        self.write(if open == "#{" { "}" } else { "]" });
    }

    fn entries(&mut self, entries: Vec<(String, &Form)>, closing: usize) {
        self.write("{");
        let indent = self.column;
        let last = entries.len().saturating_sub(1);
        for (at, (key, value)) in entries.into_iter().enumerate() {
            if at > 0 {
                self.line(indent);
            }
            self.write(&key);
            self.write(" ");
            self.form(value, if at == last { closing + 1 } else { 0 });
        }
        self.write("}");
    }

    fn application(&mut self, form: &Form, head: &Form, parts: &[Part], closing: usize) {
        if let (Form::Symbol(name), [Part::Bare(inner)]) = (head, parts) {
            let mark = match name.as_str() {
                "quote" => Some("'"),
                QUASIQUOTE => Some("`"),
                REST => Some("... "),
                _ => None,
            };
            if let Some(mark) = mark {
                self.write(mark);
                return self.form(inner, closing);
            }
        }
        // A choice is short, and its cases read as one.
        if form.is(VARIANT) {
            return self.write(&form.to_string());
        }
        let word = match head {
            Form::Symbol(_) => head.kind() != Some(Kind::Entity),
            _ => false,
        };
        let start = self.column;
        self.write("(");
        self.form(head, 0);
        let indent = start + if word { 2 } else { 1 };
        let lines = lines_of(parts, word);
        let last = lines.len().saturating_sub(1);
        for (at, line) in lines.into_iter().enumerate() {
            match at == 0 && word && !always_broken_word(head) {
                true => self.write(" "),
                false => self.line(indent),
            }
            self.parts(line, if at == last { closing + 1 } else { 0 });
        }
        self.write(")");
    }

    /// The parts of one line: one, a key and its value, or the struct.
    fn parts(&mut self, parts: &[Part], closing: usize) {
        if let [Part::Field(..), ..] = parts {
            let fields = parts.iter().filter_map(|part| match part {
                Part::Field(name, value) => Some((format!(":{name}"), value)),
                _ => None,
            });
            let fields: Vec<_> = fields.collect();
            let flat: Vec<_> = fields
                .iter()
                .map(|(name, value)| format!("{name} {value}"))
                .collect();
            let flat = format!("{{{}}}", flat.join(" "));
            let broken = fields.iter().any(|(_, value)| always_broken(value));
            let fits = self.column + flat.chars().count() + closing <= self.width;
            return match fits && !broken && !flat.contains('\n') {
                true => self.write(&flat),
                false => self.entries(fields, closing),
            };
        }
        let last = parts.len().saturating_sub(1);
        for (at, part) in parts.iter().enumerate() {
            if at > 0 {
                self.write(" ");
            }
            let closing = if at == last { closing } else { 0 };
            match part {
                Part::Bare(form) | Part::Field(_, form) => self.form(form, closing),
                Part::Said(key, values) => {
                    self.write(&format!("@{key}"));
                    let last = values.len().saturating_sub(1);
                    for (at, value) in values.iter().enumerate() {
                        self.write(if at > 0 { ", " } else { " " });
                        self.form(value, if at == last { closing } else { 1 });
                    }
                }
            }
        }
    }
}

/// The key of a map's entry, as [`Form`]'s own text has it.
fn key_of(entry: &(Form, Form)) -> String {
    let whole = Form::Map(vec![(entry.0.clone(), Form::Blank)]).to_string();
    let key = whole.trim_start_matches('{');
    key.strip_suffix(" _}").unwrap_or(key).to_string()
}

/// The parts of an application by the line they stand on. The fields of its
/// struct are one line, and a key that follows the first thing said is on
/// the line of its value.
fn lines_of(parts: &[Part], word: bool) -> Vec<&[Part]> {
    let label = |part: Option<&Part>| matches!(part, Some(Part::Bare(Form::Label(_))));
    // `(alice :name "Alice")` says one thing, `(alice :name "Alice" :age 3)`
    // two.
    let paired = word || parts.len() > 2;
    let mut lines = Vec::new();
    let mut at = 0;
    while let Some(part) = parts.get(at) {
        let fields = parts[at..]
            .iter()
            .take_while(|part| matches!(part, Part::Field(..)))
            .count();
        let value = matches!(parts.get(at + 1), Some(Part::Bare(_)));
        // The first part of a call is what it is of, a key or not.
        let key = label(Some(part)) && value && paired && !(word && at == 0);
        let taken = fields.max(if key { 2 } else { 1 });
        lines.push(&parts[at..at + taken]);
        at += taken;
    }
    lines
}

fn always_broken_word(head: &Form) -> bool {
    matches!(head, Form::Symbol(name) if ALWAYS_BROKEN.contains(&name.as_str()))
}

/// Whether `form` is or holds one that is broken however short it is.
fn always_broken(form: &Form) -> bool {
    match form {
        Form::Vector(items) => items.iter().any(always_broken),
        Form::Map(entries) => entries
            .iter()
            .any(|(key, value)| always_broken(key) || always_broken(value)),
        Form::Application(head, parts) => {
            (always_broken_word(head) && !parts.is_empty())
                || always_broken(head)
                || parts.iter().any(|part| match part {
                    Part::Bare(form) | Part::Field(_, form) => always_broken(form),
                    Part::Said(_, values) => values.iter().any(always_broken),
                })
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use crate::{Error, Syntax, parse};

    fn laid_out(text: &str, width: usize) -> String {
        parse(text).unwrap()[0].laid_out_within(width).unwrap()
    }

    /// Every token stands in `broken` as in `flat`, and nothing else does.
    fn same_tokens(broken: &str, flat: &str) -> bool {
        let squeezed = |text: &str| text.split_whitespace().collect::<Vec<_>>().join(" ");
        squeezed(broken) == squeezed(flat)
    }

    #[test]
    fn it_breaks_a_fact_that_does_not_fit_as_clojure_does() {
        let text = "(db:session :db/session {\
            :branch did:key:z6Mk72kaUnFfR7dh1JnEQeeZVLwk6RCUZwm6sKRmhtokdrW9 \
            :operator did:key:z6MkfYn1SqVpapsNaBmkgCoqhxxvKw5GaP3xkc2goWz1XNi7 \
            :profile did:key:z6MkizEysSUNcqpTUEh2h5nhXbC57hyfQkwR3TvfpCLvqEaY})";
        assert_eq!(
            laid_out(text, 80),
            "(db:session
 :db/session
 {:branch did:key:z6Mk72kaUnFfR7dh1JnEQeeZVLwk6RCUZwm6sKRmhtokdrW9
  :operator did:key:z6MkfYn1SqVpapsNaBmkgCoqhxxvKw5GaP3xkc2goWz1XNi7
  :profile did:key:z6MkizEysSUNcqpTUEh2h5nhXbC57hyfQkwR3TvfpCLvqEaY})"
        );
    }

    #[test]
    fn it_keeps_a_form_that_fits_on_its_line() {
        let text = r#"(recipe:1 :recipe/title "Pancakes")"#;
        assert_eq!(laid_out(text, text.len()), text);
        assert_eq!(
            laid_out(text, text.len() - 1),
            "(recipe:1\n :recipe/title\n \"Pancakes\")"
        );
    }

    #[test]
    fn it_breaks_what_is_inside_only_where_it_does_not_fit() {
        for (text, width, expected) in [
            (
                "(a:1 :b/c {:tags #{:one :two} :list [100 200 300] :deep {:x 1 :y 2}})",
                24,
                "(a:1\n :b/c\n {:tags #{:one :two}\n  :list [100 200 300]\n  :deep {:x 1 :y 2}})",
            ),
            (
                "(a:1 :b/c {:tags #{:one :two} :list [100 200 300]})",
                16,
                "(a:1\n :b/c\n {:tags #{:one\n          :two}\n  :list [100\n         200\n         300]})",
            ),
            (
                "(a:1 :b/c 100000 :d/e 200000 :in :session)",
                20,
                "(a:1\n :b/c 100000\n :d/e 200000\n :in :session)",
            ),
            (
                "(concept :recipe/title :the app.recipe/title :as text)",
                40,
                "(concept :recipe/title\n  :the app.recipe/title\n  :as text)",
            ),
            (
                r#"[:ul {:class "list"} [:li "one"] [:li "two"]]"#,
                24,
                "[:ul {:class \"list\"}\n [:li \"one\"]\n [:li \"two\"]]",
            ),
        ] {
            assert_eq!(laid_out(text, width), expected);
        }
    }

    /// A short rule is broken like a long one, so a premise never looks
    /// like a name of the rule.
    #[test]
    fn it_puts_every_part_of_a_rule_below_the_word() {
        assert_eq!(
            laid_out(
                "(rule (deduce (?o :my/info {:name ?n})) (?o :person/name ?n))",
                80
            ),
            "(rule\n  (deduce (?o :my/info {:name ?n}))\n  (?o :person/name ?n))"
        );
    }

    /// A text is a value: its own lines and spaces are not touched, and a
    /// name longer than the line is not cut.
    #[test]
    fn it_never_breaks_a_text_or_a_name() {
        let text = "(a:1 :b/c \"one  two\n   three\")";
        assert_eq!(laid_out(text, 80), "(a:1\n :b/c\n \"one  two\n   three\")");
        assert_eq!(
            laid_out("(a:1 :b/c xyz:abcdefghijkl)", 5),
            "(a:1\n :b/c\n xyz:abcdefghijkl)"
        );
    }

    /// Whatever the width, the text says what the one line says: the same
    /// tokens, read back as the same tree.
    #[test]
    fn it_reads_back_as_the_same_tree_at_any_width() {
        let mut count = 0;
        for text in [
            include_str!("../tests/fixtures/todo.clj"),
            include_str!("../tests/fixtures/done.clj"),
            include_str!("../tests/fixtures/layered-todo.clj"),
            include_str!("../tests/fixtures/table.clj"),
            include_str!("../tests/fixtures/table-views.clj"),
            "(a:1 :b/c '(f ?x)) `(rule (_ :a/b! _) ... _) (f {:of ?t :state :open} @name :a/b @x/y* 1, 2)
             {text entity} {} #{} [] (x) (rule) #{[1 2] {:a 1}} (concept :a/s :the b.a/s :as #[:open :done])",
        ] {
            for tree in parse(text).unwrap() {
                let flat = tree.printed().unwrap();
                for width in [1, 20, 40, 80] {
                    let broken = tree.laid_out_within(width).unwrap();
                    assert!(same_tokens(&broken, &flat), "{width}:\n{broken}\n{flat}");
                    let back = parse(&broken).unwrap();
                    assert_eq!(back.len(), 1, "{broken}");
                    assert_eq!(back[0].reference().unwrap(), tree.reference().unwrap(), "{broken}");
                }
                count += 1;
            }
        }
        assert!(count > 30, "{count}");
    }

    #[test]
    fn it_refuses_what_has_no_written_form() {
        let bytes = Syntax::Constant(dialog_query::Value::Bytes(vec![1, 2]));
        assert!(matches!(bytes.laid_out(), Err(Error::Unsupported(_))));
    }

    /// What is said of a rule is one part, and so is `...` with what it takes.
    #[test]
    fn it_keeps_a_part_of_several_words_on_its_line() {
        assert_eq!(
            laid_out("`(rule (_ ?command _) @name :app/go ... ?parts)", 80),
            "`(rule
   (_ ?command _)
   ... ?parts
   @name :app/go)"
        );
    }

    /// A rule inside another form breaks the forms around it, and a text that
    /// holds brackets, quotes or `(rule` is left as it is.
    #[test]
    fn it_lays_out_a_rule_in_a_form_and_no_text() {
        assert_eq!(
            laid_out(
                r#"(rule (deduce (?f :note/rule `(rule (deduce (?a :b "(rule \" é) y")) ?p))) (?f :c "\\") (?f :d 1))"#,
                80
            ),
            r#"(rule
  (deduce (?f
           :note/rule
           `(rule
              (deduce (?a :b "(rule \" é) y"))
              ?p)))
  (?f :c "\\")
  (?f :d 1))"#
        );
        for same in ["(select [?a ?b] (?a :b ?b))", "(rules ?a ?b)", "[rule ?a]"] {
            assert_eq!(laid_out(same, 80), same);
        }
    }
}
