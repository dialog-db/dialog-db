# Glossary: counts shown in views

- **Host row:** the view row containing the hole where a count is shown,
  such as one channel row or one notebook page.
- **Counted read:** the relation whose matching rows contribute to the
  aggregate, such as messages of a channel or blocks of a notebook.
- **Count hole:** the ordinary text or attribute hole in the host row
  whose value is the current aggregate.
- **Level:** one grouped row set in a standing nested fold. A level's
  rows may have one nested child level.
- **Chain:** one standing nested fold mapped to repeats along one line
  of a template. Sibling repeats become sibling chains.
- **Sibling count chain:** a standing aggregate fold whose groups match
  host-row keys and whose scalar changes are routed into a hole owned by
  another chain.
- **Parent aggregate:** an aggregate entry on the fold that already owns
  the host row.
- **Derived count relation:** a general query, getter, rule, or concept
  answer that exposes `(host, count)` independently of view rendering.
