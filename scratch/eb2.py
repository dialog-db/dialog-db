from pathlib import Path
p = Path("design/views/event-bindings.md")
s = p.read_text()
def swap(old, new):
    global s
    assert old in s, old
    s = s.replace(old, new, 1)
swap("""- **Typing event data by the field's declared type** is a step in
  `dialog-notation`. The embedder calls it on the `Command` that
  `fired` returns, beside whatever evaluates the command. A value that
  does not convert is refused, naming the field; a non-numeric string
  for a number field is refused, not taken as zero.
""", """- **Typing event data by the field's declared type** is the send's
  own check. As built, the keeper writes the `Command` that `fired`
  returns as a send (`Command::text`: text as text, a whole number as an
  integer, any other as a float, a boolean as a boolean) and checks it
  through the analyzer as a typed send, so the command's claim types
  each field there. A value that does not convert is refused, naming
  the field; a number not finite, or an object, is refused before
  (`SendError::Unreadable`). The layered todo notebook adds a todo at a
  whole and at a fractional `.timeStamp` alike
  (`it_adds_a_todo_at_a_whole_or_a_fractional_time`).
""")
swap("""9. Event options: `prevent-default` and `stop-propagation` reach the
   listener from the declaration.
10. A binding naming an event with no declaration for its display is
    refused. So is one that gives a field both the binding and the
    declaration give, or that leaves a required field without a source.
    An optional field with no source is left out of the command.
""", """9. Built: event options, `:prevent-default` and `:stop-propagation`,
   reach the binding from the handler, and the applier calls each only
   where the binding says
   (`it_stops_an_event_going_further_where_the_binding_says`,
   `it_sends_back_what_a_bound_event_reads_as_datums`).
10. Built: a handler that leaves out a field its command declares, or
    gives one it does not, is refused at definition, and so is a string
    under an `on…` key (`tests/view_plans.rs`).
""")
p.write_text(s)
