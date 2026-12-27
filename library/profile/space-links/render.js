(self) => {
  const esc = (text) => self.esc(text);
  const made = self.made();
  const items = (self._rows ?? []).map((row) => {
    const url = made.get(row.target);
    const what = row.kind === 'agent' ? `agent link <span class="hub-bot">bot</span>`
      : row.kind === 'scoped' ? `invitation for ${esc(row.who)}`
      : `passlink <span class="hub-link-role">${esc(self.roleLabel(row.role ?? 'write'))}</span>${row.default ? ' <span class="hub-tag">default</span>' : ''}`;
    const gives = row.kind === 'agent' ? `${esc(row.who)} can reach this space`
      : row.kind === 'scoped' ? `only this account can use it` : 'anyone with it can join';
    const until = row.until ? `until ${new Intl.DateTimeFormat(undefined, { month: 'short', day: 'numeric' }).format(new Date(row.until * 1000))}` : '';
    const used = row.used == null ? '' : row.used.length ? `${row.kind === 'agent' ? 'connected' : 'used by'} ${esc(self.names(row.used))}` : 'not used yet';
    const name = `the ${esc(self.linkName(row))}`;
    const acts = (url ? `<button type="button" class="hub-btn hub-copy" data-link-copy="${esc(row.target)}"><span data-idle>copy<span class="hub-sr"> ${name}</span></span><span data-done aria-hidden="true">copied</span></button>` : '')
      + (row.default
        ? `<button type="button" class="hub-btn" data-link-ask="reset" data-ask="reset" data-target="${esc(row.target)}">reset<span class="hub-sr"> ${name}</span></button>`
        : `<button type="button" class="hub-btn" data-link-ask="remove" data-target="${esc(row.target)}" data-kind="${row.kind}">remove<span class="hub-sr"> ${name}</span></button>`);
    const asking = self._ask?.target === row.target ? self.askHtml(row) : '';
    const address = !url ? '' : self._whole === row.target ? self.whole(url)
      : `<p class="hub-link-url">${esc(self.shown(url))}</p>`;
    return `<li class="hub-link"><div>
        <p class="hub-link-what">${what}</p>
        ${address}
        <p class="hub-link-meta">${[gives, until, used].filter(Boolean).join(', ')}</p></div>
      <div class="hub-link-acts">${acts}</div>${asking}</li>`;
  }).join('');
  const rows = self._rows ?? [];
  const note = self._failed ? 'This space’s links didn’t load. Close and open it to try again.'
    : !self._rows ? ''
    : !rows.length ? ''
    : rows.some(row => row.kind === 'open' && !made.has(row.target)) ? 'Only legacy passlinks made in this tab can be copied.'
    : '';
  self.innerHTML = `${items ? `<ul class="hub-links">${items}</ul>` : ''}`
    + (note ? `<p class="hub-note">${note}</p>` : '')
    + `<p class="hub-err" data-links-err role="alert">${esc(self._error ?? '')}</p>`
    + (self._linkKind ? self.linkForm()
      : '<button type="button" class="hub-btn hub-new-link" data-link-new>Other link options</button>');
  // A question that just opened comes in; one already open stays put.
  const ask = self.querySelector('.hub-ask');
  if (ask && self._entering) ask.classList.add('hub-enter');
  self._entering = false;
  self._focus && self.querySelector(self._focus)?.focus();
  self._focus = null;
}
