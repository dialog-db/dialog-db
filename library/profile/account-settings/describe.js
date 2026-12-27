(self) => {
  const row = self.querySelector('[data-ceremony-row]');
  if (!row || row.dataset.of !== self.ceremonyTarget()) return;
  const which = row.dataset.ceremony;
  const state = row.dataset.ceremonyState;
  const detail = row.dataset.ceremonyDetail ?? '';
  const subject = {
    'delete-account': 'Deleting the account',
    'authorize-device': 'Approving the connection',
    'add-passkey': 'Adding the passkey',
    'add-recovery-phrase': 'Setting up the recovery phrase',
    'sign-in-via': 'Signing in',
    'authorize-agent': 'Approving the agent',
  }[which];
  if (!subject) return;
  const done = {
    'delete-account': 'Account deleted.',
    'authorize-device': 'Approved. Completing the connection…',
    'sign-in-via': 'Signed in.',
    'add-recovery-phrase': 'Recovery phrase saved.',
    'authorize-agent': 'Approved. Returning to the app…',
  }[which] ?? 'Done.';
  const text = {
    'pending-ceremony': `${subject}: waiting for passkey…`,
    'working': `${subject}…`,
    'done': done,
    'refused': `${subject} did not finish: ${detail}`,
    'failed': `${subject} did not finish: ${detail}`,
  }[state];
  if (!text) return;
  if (self.getAttribute('data-ceremony') !== which) self.setAttribute('data-ceremony', which);
  if (self.getAttribute('data-ceremony-state') !== state) self.setAttribute('data-ceremony-state', state);
  if (which === 'authorize-device') {
    const asking = state === 'pending-ceremony' || state === 'working';
    if (asking !== self.hasAttribute('data-passkey-requested')) {
      if (asking) self.setAttribute('data-passkey-requested', ''); else self.removeAttribute('data-passkey-requested');
    }
    // The task page says how it went, not the status line.
    const approve = self.querySelector('[data-link-approve]');
    if (asking) self.wait(approve); else self.settle(approve);
    if (state === 'refused') self.linkError('The passkey prompt was cancelled. Try again when you’re ready.');
    else if (state === 'failed' && /expired/i.test(detail)) { if (self._linkStep !== 'expired') self.linkStep('expired'); }
    // A handoff for another account: the detail names both, and is
    // the one thing to act on. The mock has no such state.
    else if (state === 'failed' && /requires account/.test(detail)) self.linkError(`Tonk couldn’t finish, so nothing was connected. Check that the device is still waiting, then try again. (${detail})`);
    else if (state === 'failed') {
      // The mock's words; the worker's detail is for the console.
      if (detail && self._linkWarned !== detail) { self._linkWarned = detail; console.warn('connect a device failed:', detail); }
      self.linkError('Tonk couldn’t reach the device, so nothing was connected. Check that it’s still waiting, then try again.');
    }
    else if (asking) self.linkError('');
    self.status('');
    return;
  }
  // The agent dialog shows its own steps rather than the status line.
  if (which === 'authorize-agent') { self.agentCeremony(state, detail); self.status(''); return; }
  // Adding a passkey answers on its button and in the line; deleting
  // the account answers in its question. Each says so once.
  const said = `${which}:${state}:${detail}:${row.dataset.ceremonyAt ?? ''}`;
  if (which === 'add-passkey') {
    self.status('');
    // Only after a press on this page: the row outlives a reload,
    // and an add the page was left in the middle of is over.
    if (!self._adding) return;
    if (self._said === said) return;
    self._said = said;
    const button = self.querySelector('[data-add-passkey]');
    if (state === 'pending-ceremony' || state === 'working') { self.hold(button, 'adding'); return; }
    self.release(button);
    self._adding = false;
    if (state === 'done') { self.receipt(['added a passkey']); return; }
    self.fail(/cancel/i.test(detail) ? 'The passkey prompt was cancelled, so nothing was added.'
      : 'Couldn’t add the passkey, so nothing was added.', () => button?.click());
    return;
  }
  if (which === 'delete-account' && (state === 'refused' || state === 'failed')) {
    self.status('');
    if (self._said === said) return;
    self._said = said;
    const ask = self.querySelector('[data-delete-ask]');
    const submit = self.querySelector('[data-delete-account-submit]');
    self.release(submit);
    if (ask) {
      const sentence = 'Couldn’t delete your account, so nothing was deleted.';
      ask.querySelector('p').textContent = sentence;
      ask.setAttribute('aria-label', sentence);
      const label = submit?.querySelector('[data-delete-submit-label]');
      if (label) label.textContent = 'try again';
      self.ask('delete', true);
    }
    return;
  }
  self.status(text);
}
