(self, s, button, ask) => {
  const esc = value => s.links.esc(value);
  if (!s.members) return s.message ? button('people','Retry') : '<p class="hub-note">Loading members…</p>';
  const back = button('people','Cancel');
  if (s.panel === 'invite') return `<form data-email-invite class="hub-ask">
    <label>Email address<input required type="email" name="email" autocomplete="email" class="hub-search" value="${esc(s.email)}"></label>
    <p>They can read and edit ${esc(self.dataset.name)} after accepting.</p>
    <div class="hub-ask-acts">${back}<button type="submit" class="hub-btn hub-btn--main" ${self._busy ? 'disabled aria-busy="true"' : ''}>${self._busy ? 'Sending…' : 'Send invitation'}</button></div></form>`;
  if (s.panel === 'remove') {
    const selected = s.members.find(m => m.id === s.target);
    const affected = new Set([selected.id]);
    for (const id of affected) for (const m of s.members) if (m.parent === id) affected.add(m.id);
    const names = s.members.filter(m => m !== selected && affected.has(m.id)).map(m => esc(m.name));
    return ask(`Remove ${esc(selected.name)} from ${esc(self.dataset.name)}? ` +
      (names.length ? 'People invited through them may also lose access.' : 'Other people may depend on this access.') +
      ' Other grants or active links may still let them in. Downloaded copies remain.' +
      (names.length ? '<span class="hub-directory">' + names.join(', ') + '</span>' : ''),
      back + button('remove-member','Remove access',true));
  }
  const agents = s.list === 'agents';
  const list = agents ? s.agents : s.members;
  const segment = (key,label) => `<button type="button" class="hub-btn" data-access="${key}" aria-pressed="${s.list === key}">${label}</button>`;
  const placeholder = agents ? 'Find an agent' : 'Find a member';
  return `<div class="hub-segments">${segment('people','People ' + s.members.length)}${segment('agents',s.incomplete ? 'Agents' : 'Agents ' + s.agents.length)}
    ${!agents && s.canInvite && s.account && !self.gate() ? button('invite','Invite',true) : ''}</div>
    <input class="hub-search" data-member-search type="search" aria-label="${placeholder}" placeholder="${placeholder}" value="${esc(s.search)}">
    ${!agents && s.stale ? '<p class="hub-note">Couldn’t sync. This member list may be out of date.</p>' : ''}
    ${!agents && s.admin && s.hasScoped ? '<p class="hub-note">Sharing also lists account invitations. An invitation alone doesn’t confirm membership.</p>' : ''}
    ${agents && s.incomplete ? '<p class="hub-note">Some connections couldn’t be loaded.</p>' : ''}
    <div class="hub-directory">${list.map(m => `<div class="access-row" data-member-row="${esc(m.name)}">
      <span><span class="hub-initial" aria-hidden="true">${esc(Array.from(m.name)[0]?.toUpperCase())}</span>${esc(m.name)}${m.id && m.id === s.account ? ' (you)' : ''}</span>
      <span>${esc(m.role)}</span>
      ${!agents && s.admin && s.account && m.id !== s.account && m.role !== 'Owner' ? `<button class="hub-btn" type="button" data-access="remove" data-member="${esc(m.id)}" aria-label="Remove ${esc(m.name)}">Remove…</button>` : ''}
    </div>`).join('')}
    <p class="hub-note" data-no-members hidden>${list.length ? 'No matches.' : agents ? 'No agents listed for this space.' : 'No members listed.'}</p></div>`;
}
