(self) => {
  const list = self.__list;
  list.textContent = '';
  const proposals = self.__proposals || [];
  self.__input.setAttribute('aria-expanded', String(!!proposals.length));
  self.__input.removeAttribute('aria-activedescendant');
  if (!self.__typed && !proposals.length) return;
  if (!proposals.length) {
    const note = document.createElement('li');
    note.className = 'note';
    note.textContent = self.__note || 'nothing matches';
    list.append(note);
    return;
  }
  const span = (className, text) => {
    const part = document.createElement('span');
    part.className = className;
    part.textContent = text;
    return part;
  };
  proposals.forEach((proposal, index) => {
    const row = document.createElement('li');
    row.setAttribute('role', 'option');
    row.dataset.index = String(index);
    row.id = 'command-option-' + index;
    if (index === self.__index) self.__input.setAttribute('aria-activedescendant', row.id);
    row.setAttribute('aria-selected', String(index === self.__index));
    for (const segment of proposal.display) {
      const kind = segment.role && proposal.nouns && proposal.nouns[segment.role];
      if (segment.kind === 'argument' && kind) {
        // A thing: boxed, with what kind of thing it is.
        const noun = span('noun', segment.text);
        noun.append(span('kind', kind));
        row.append(noun);
      } else if (segment.kind === 'argument') {
        row.append(span('text', segment.text));
      } else if (segment.kind === 'missing') {
        row.append(span('missing', segment.text));
      } else {
        row.append(span(segment.kind, segment.text));
      }
    }
    list.append(row);
  });
  list.querySelector('[aria-selected="true"]')?.scrollIntoView({ block: 'nearest' });
}
