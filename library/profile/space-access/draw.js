(self) => {
  const s = self._session;
  const esc = value => s.links.esc(value);
  const name = esc(self.dataset.name || 'this space');
  const button = (key, label, main = false) => `<button type="button" class="hub-btn${main ? ' hub-btn--main' : ''}" data-access="${key}" ${self._busy ? 'disabled' : ''}>${label}</button>`;
  const row = (label, controls) => `<div class="access-row"><span>${label}</span><div>${controls}</div></div>`;
  const ask = (copy, buttons) => `<div class="hub-ask"><p>${copy}</p><div class="hub-ask-acts">${buttons}</div></div>`;
  const cancel = button('close','not now');
  let html = '';
  if (self.dataset.section === 'members' && s.ready) {
    html = self.directory(s, button, ask);
  } else if (s.ready) {
    const access = s.local ? button('local','connect this space') :
      s.admin ? button('public', s.public ? 'stop publishing' : 'publish') : '';
    html = row(s.local ? 'only on this browser' : s.public ? 'anyone can read' : 'private',
      access + (!s.local && s.canInvite ? button('tool','connect a tool') : ''));
    if (s.panel === 'public') html += s.public
      ? ask(`Stop publishing ${name}? People with their own access can still open the space.`, button('close','keep public') + button('unpublish','stop publishing',true))
      : ask(`Publish ${name}? Anyone with the address will be able to read the whole space, including pages you add later.`, button('close','keep private') + button('publish','publish space',true));
    if (s.panel === 'local') html += ask(`Connect ${name} to your account? Tonk will sync this space across your devices.`, cancel + button('enable-sync','connect space',true));
    if (s.panel === 'account') html += ask(`Add an account to share ${name}. Once you confirm your email, you can make a passlink here.`, cancel + button('signup','add an account',true));
    if (s.panel === 'email') html += ask('Open the confirmation link in your email, then come back here.', cancel + button('send','send again') + button('check','check confirmation',true));
    if (s.panel === 'tool') html += ask(`Make a private link for a tool? It will be able to read and change ${name}. You can remove it in agent connections.`, cancel + button('agent-handoff',s.message && !self._busy ? 'try again' : 'make tool link',true));
    if (s.panel === 'ready') html += ask(`Anyone with this link can read and change ${name} until it expires or you revoke it. Keep it private.`, button('close','done') + button('copy','copy link') + button('prompt','copy prompt',true));
  }
  if (s.message) html += row(`<span role="status">${esc(s.message)}</span>`, s.ready ? '' : button('refresh','try again'));
  self.innerHTML = html;
  self.filterMembers();
  self.closest('.hub-row')?.querySelector('personal-link')?.refreshLink?.();
  if (!self._busy && s.panel === 'invite') self.querySelector('[name=email]')?.focus();
}
