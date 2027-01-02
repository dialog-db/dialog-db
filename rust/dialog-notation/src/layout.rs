//! How a printed form is laid out on lines: a rule with each of its
//! premises and conclusions on a line of its own.

/// The words whose parts stand on a line each.
const LINED: [&str; 1] = ["rule"];

/// How far a part stands in from the bracket that opens its form.
const INDENT: usize = 2;

/// `printed`, the one line a form prints as, with every rule in it laid out:
/// `(rule` alone on its line, and each part below it on a line of its own, all
/// indented alike. A relation said of the rule, `@name :app/greet`, is one
/// part. Only blanks between tokens change, so it reads back as the same form.
pub(crate) fn laid_out(printed: &str) -> String {
    let mut text = String::with_capacity(printed.len());
    // For each open bracket, the column its parts stand at, where they stand on
    // a line each.
    let mut open: Vec<Option<usize>> = Vec::new();
    let mut column = 0;
    // Where the last token began, in `text`.
    let mut token = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (at, c) in printed.char_indices() {
        let rest = &printed[at + c.len_utf8()..];
        if quoted {
            quoted = escaped || c != '"';
            escaped = !escaped && c == '\\';
        } else {
            match c {
                '"' => quoted = true,
                '(' => {
                    let lined = LINED.iter().any(|word| {
                        rest.strip_prefix(word)
                            .is_some_and(|rest| rest.starts_with(' '))
                    });
                    open.push(lined.then_some(column + INDENT));
                }
                '[' | '{' => open.push(None),
                ')' | ']' | '}' => {
                    open.pop();
                }
                ' ' => {
                    // `... form` and `@name value, value` are one part.
                    let last = &text[token..];
                    let holds = last == crate::pattern::REST
                        || last.starts_with('@')
                        || last.ends_with(',');
                    if let Some(Some(indent)) = open.last()
                        && !holds
                    {
                        text.push('\n');
                        text.extend(std::iter::repeat_n(' ', *indent));
                        column = *indent;
                    } else {
                        text.push(' ');
                        column += 1;
                    }
                    token = text.len();
                    continue;
                }
                _ => {}
            }
        }
        text.push(c);
        column = if c == '\n' { 0 } else { column + 1 };
    }
    text
}

#[cfg(test)]
mod tests {
    use crate::Syntax;
    use crate::form::read;

    fn laid_out(text: &str) -> String {
        let form = Syntax::try_from(&read(text).unwrap()[0]).unwrap();
        let laid = form.laid_out().unwrap();
        let back = read(&laid).unwrap();
        assert_eq!(back.len(), 1, "{laid}");
        assert_eq!(Syntax::try_from(&back[0]).unwrap(), form, "{laid}");
        laid
    }

    #[test]
    fn it_puts_each_part_of_a_rule_on_a_line_of_its_own() {
        assert_eq!(
            laid_out("(rule (deduce (?o :my/info {:name ?n})) (?o :person/name ?n))"),
            "(rule
  (deduce (?o :my/info {:name ?n}))
  (?o :person/name ?n))"
        );
        assert_eq!(
            laid_out(
                "(rule (_ :app/go! {:item ?i}) (unless (?i :app/done true)) (assert (?i :app/done true)))"
            ),
            "(rule
  (_ :app/go! {:item ?i})
  (unless (?i :app/done true))
  (assert (?i :app/done true)))"
        );
    }

    /// What is said of a rule is one part, and so is `...` with what it takes.
    #[test]
    fn it_keeps_a_part_of_several_words_on_its_line() {
        assert_eq!(
            laid_out("`(rule (_ ?command _) @name :app/go ... ?parts)"),
            "`(rule
   (_ ?command _)
   ... ?parts
   @name :app/go)"
        );
    }

    /// A rule inside another form stands where it stands, and a text that holds
    /// brackets, quotes or `(rule` is left as it is.
    #[test]
    fn it_lays_out_a_rule_in_a_form_and_no_text() {
        assert_eq!(
            laid_out(
                r#"(rule (deduce (?f :note/rule `(rule (deduce (?a :b "(rule \" é) y")) ?p))) (?f :c "\\") (?f :d 1))"#
            ),
            r#"(rule
  (deduce (?f :note/rule `(rule
                            (deduce (?a :b "(rule \" é) y"))
                            ?p)))
  (?f :c "\\")
  (?f :d 1))"#
        );
        for same in ["(select [?a ?b] (?a :b ?b))", "(rules ?a ?b)", "[rule ?a]"] {
            assert_eq!(laid_out(same), same);
        }
    }
}
