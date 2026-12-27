(self) => {
  self.closest('[data-settings-view]')?.addEventListener('click', event => {
    if (event.target === event.currentTarget && self.dataset.pane === 'account') self.querySelector('[data-account-close]')?.click();
  });
  self.addEventListener('input', event => {
    if (!event.target.matches('[data-agent-search]')) return;
    const hub = document.querySelector('hub-discover');
    if (hub._agents) hub.agentsRender(hub._agents);
  });
  self.addEventListener('submit', (event) => self.profileNameSubmit(event), true);
  self.addEventListener('click', (event) => {
    const hit = (selector) => event.target.closest(selector);
    const hub = document.querySelector('hub-discover');
    if (hit('[data-account-tab]')) {
      const tab = hit('[data-account-tab]');
      const agents = tab.dataset.accountTab === 'agents';
      for (const item of self.querySelectorAll('[data-account-tab]')) item.setAttribute('aria-pressed',String(item === tab));
      self.querySelector('[data-hosted-agents]').hidden = !agents;
      self.querySelector('.hub-account').hidden = agents;
      if (agents) hub.agents();
    } else if (hit('[data-pick-agent]')) {
      hub._selected = hit('[data-pick-agent]').dataset.pickAgent;
      hub.agentsRender(hub._agents);
      self.querySelector('[data-pick-agent][aria-pressed=true]')?.focus();
    } else if (hit('[data-give-access]')) {
      hub.chooseSpace(hit('[data-give-access]').dataset.giveAccess);
    } else if (hit('[data-agent-revoke]')) {
      hub.agentsRevoke(hit('[data-agent-revoke]'));
    } else if (hit('[data-account-retry]')) {
      const retry = self._retry;
      self._retry = null;
      hit('[data-account-retry]').hidden = true;
      retry?.();
    } else if (hit('[data-connections-refresh]')) {
      self.connectionsRefresh();
    } else if (hit('[data-connection-revoke]')) {
      self.connectionsRevoke(hit('[data-connection-revoke]'));
    } else if (hit('[data-local-link-approve]')) {
      self.localLinkApprove();
    } else if (hit('[data-local-link-decline]')) {
      self.localLinkDecline();
    } else if (hit('[data-signed-out-sign-in]')) {
      self.link('needs-account');
    } else if (hit('[data-via-cancel]')) {
      window.tonk?.navigate?.('/');
    } else if (hit('[data-sign-out-open]')) {
      self.ask('sign-out', true);
    } else if (hit('[data-delete-account-open]')) {
      self.openDelete();
    } else if (hit('[data-connection-ask]')) {
      self.connectionAsk(hit('[data-connection-ask]'), true);
    } else if (hit('[data-ask-keep]')) {
      const ask = hit('[data-ask-keep]').closest('.hub-ask');
      if (ask?.matches('[data-connection-ask-for]')) self.connectionAsk(ask, false);
      else self.ask(ask?.matches('[data-delete-ask]') ? 'delete' : 'sign-out', false);
    } else if (hit('[data-sign-out-submit]')) {
      self.status('Signing out…');
    } else if (hit('[data-delete-account-submit]')) {
      self._said = null;
    } else if (hit('[data-add-passkey]')) {
      self._said = null;
      self._adding = true;
      self.hold(hit('[data-add-passkey]'), 'adding');
    } else if (hit('[data-add-recovery-phrase]')) {
      self._said = null;
      self.status('Write down the words the recovery phrase card shows.');
    } else if (hit('[data-link-approve]')) {
      self.setAttribute('data-passkey-requested', '');
      self.linkError('');
      self.wait(hit('[data-link-approve]'));
    } else if (hit('[data-link-decline]')) {
      self.decline();
    } else if (hit('[data-agent-approve]')) {
      self.agentApprove();
    } else if (hit('[data-agent-deny]')) {
      self.agentDeny();
    } else if (hit('[data-agent-next]')) {
      self.agentNext();
    } else if (hit('[data-agent-back]')) {
      self.agentStep('agent');
    } else if (hit('[data-agent-close]')) {
      window.tonk?.navigate?.('/');
    }
  });
  // The name saves when you leave the field: its own form, sent.
  self.addEventListener('focusin', (event) => {
    if (event.target.matches?.('[data-settings-name]')) event.target.dataset.was ??= event.target.value.trim();
  });
  self.addEventListener('change', (event) => {
    if (event.target.matches?.('[data-agent-key]')) self.agentPick();
    if (event.target.matches?.('[data-agent-spaces] input')) self.agentCount();
    if (event.target.matches?.('[data-settings-name]')) event.target.form?.requestSubmit();
  });
  // The name's error clears as it is typed.
  self.addEventListener('input', (event) => {
    if (!event.target.matches?.('[data-settings-name]')) return;
    event.target.removeAttribute('aria-invalid');
    const error = event.target.form?.querySelector('[data-profile-rename-error]');
    if (error?.textContent) error.textContent = '';
  });
  // Escape answers an open question with its safe answer; in the
  // name it puts the saved name back; anywhere else in the sheet it
  // closes the sheet.
  self.addEventListener('keydown', (event) => {
    if (event.key !== 'Escape' || event.isComposing) return;
    const ask = event.target.closest?.('.hub-ask');
    if (ask && !ask.hidden) {
      event.stopPropagation();
      ask.querySelector('[data-ask-keep]')?.click();
      return;
    }
    const name = event.target.closest?.('[data-settings-name]');
    if (name) {
      event.stopPropagation();
      event.preventDefault();
      const saved = name.dataset.was ?? name.defaultValue;
      if (name.value !== saved) {
        name.value = saved;
        name.removeAttribute('aria-invalid');
        const error = name.form?.querySelector('[data-profile-rename-error]');
        if (error) error.textContent = '';
        return;
      }
    }
    if (!event.target.closest?.('[data-account-sheet]')) return;
    event.stopPropagation();
    self.querySelector('[data-account-close]')?.click();
  });
  // The rows this words and counts arrive after connect and change
  // while the panel is up; one observer covers all three.
  const rows = new MutationObserver(() => { self.describe(); self.scope(); self.arm(); self.profiles(); self.passkeyDates(); });
  rows.observe(self, { childList: true, characterData: true, subtree: true, attributes: true,
    attributeFilter: ['data-of', 'data-ceremony', 'data-ceremony-state', 'data-ceremony-detail', 'data-email'] });
  const opened = () => {
    if (self.hasAttribute('data-passkey-screen')) return;
    self.setAttribute('data-passkey-screen', '');
    self.seat();
  };
  const closed = () => {
    self.removeAttribute('data-passkey-screen');
    self.removeAttribute('data-passkey-requested');
    if (!['refused', 'failed', 'done'].includes(self.getAttribute('data-ceremony-state'))) self.status('');
  };
  const reseat = () => self.seat();
  window.addEventListener('tonk:custody-opened', opened);
  window.addEventListener('tonk:custody-closed', closed);
  window.addEventListener('scroll', reseat, true);
  window.addEventListener('resize', reseat, true);
  const sized = new ResizeObserver(reseat);
  sized.observe(self);
  self._teardown = () => {
    rows.disconnect();
    sized.disconnect();
    window.removeEventListener('tonk:custody-opened', opened);
    window.removeEventListener('tonk:custody-closed', closed);
    window.removeEventListener('scroll', reseat, true);
    window.removeEventListener('resize', reseat, true);
  };
  self.refresh();
  const moved = () => { self.refresh(); self.door(); };
  window.addEventListener('tonk:context', moved);
  self._moved = moved;
  self.door();
  // The link display resolves after this connects and changes while
  // the page is up; the bar is a sibling, so the observer watches
  // the document.
  const resolved = new MutationObserver(() => self.door());
  resolved.observe(document.body, { childList: true, subtree: true, attributes: true, attributeFilter: ['data-state'] });
  self._resolved = resolved;
  // The top page tears the ceremony down, finished or dismissed.
  const torn = () => { if (self.getAttribute('data-linking') === 'true') self.unlink(); };
  window.addEventListener('tonk:registration-closed', torn);
  self._torn = torn;
  // Re-seat the ceremony on anything that can move the bar; the top
  // page ignores the update when no ceremony is open.
  const moveSeat = () => { if (self.getAttribute('data-linking') === 'true') self.place('reseat'); };
  window.addEventListener('resize', moveSeat);
  window.addEventListener('scroll', moveSeat, true);
  self._moveSeat = moveSeat;
  self.describe();
  self.profiles();
  self.passkeyDates();
}
