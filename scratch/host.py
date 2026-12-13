from pathlib import Path

p = Path("rust/dialog-notation/examples/layered_todo/host.rs")
s = p.read_text()


def swap(old, new):
    global s
    assert old in s, old
    s = s.replace(old, new, 1)


start = s.index("/// The send `command` is, as notation")
end = s.index("impl Host {")
s = s[:start] + s[end:]
swap(
    """    /// The page read off the event something no field can hold: an
    /// object, or a number that is not finite.
    Unreadable {
        /// The command.
        command: String,
        /// The field.
        field: String,
    },
""",
    """    /// The page read off the event something no field can hold: an
    /// object, or a number that is not finite.
    Send(SendError),
""",
)
swap(
    """            HostError::Unreadable { command, field } => write!(
                f,
                "{command}: the page read nothing `{field}` can hold off the event"
            ),
""",
    """            HostError::Send(error) => write!(f, "{error}"),
""",
)
swap(
    "use dialog_html::{Command, Datum, Field, Fired, HtmlMount, Refused};",
    "use dialog_html::{Fired, HtmlMount, Refused, SendError};",
)
swap(
    "use dialog_notation::{Analyzer, Checked, Step, Syntax, check, stage};",
    "use dialog_notation::{Analyzer, Checked, Step, check, stage};",
)
swap(
    "        let mut watched = Live::over(stack.clone()).watch(plan, None)?;",
    "        let given = plan.given.clone();\n        let mut watched = Live::over(stack.clone()).watch(plan, given)?;",
)
swap(
    "        let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());",
    "        let mut analyzer = Analyzer::new()?\n            .with_policies(dialog_html::policies())\n            .with_view_plans();",
)
swap(
    """        let command = self.kept.html.fired(fired).map_err(HostError::Event)?;
        send_of(&command)""",
    """        let command = self.kept.html.fired(fired).map_err(HostError::Event)?;
        command.text().map_err(HostError::Send)""",
)
p.write_text(s)
