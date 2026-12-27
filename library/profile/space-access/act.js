async (self, action) => {
  const s = self._session;
  if (!s || self._busy) return;
  self._busy = true;
  s.recheck = null;
  s.message = '';
  s.refusal = '';
  self.setAttribute('aria-busy', 'true');
  try {
    if (action === 'refresh') {
      const [remote, published, role] = await Promise.all([s.remote(), s.published(), s.role()]);
      if (s !== self._session) return;
      Object.assign(s, { local: !remote, public: published, admin: role === 'admin', canInvite: role === 'admin' || role === 'write', ready: true });
      action = self._requested || (self.dataset.section === 'members' ? 'people' : 'close');
      self._requested = null;
    }
    if (action === 'share') {
      s.links.querySelector('[data-link-new]')?.click();
      action = 'close';
    }
    if (action === 'send-invite') await self.sendInvite(s);
    else if (action === 'remove-member') await self.removeMember(s);
    else if (action === 'signup') {
      document.querySelector('account-settings').link('needs-account');
    } else if (action === 'send') {
      document.querySelector('resend-activation').request();
    } else if (action === 'check') {
      s.panel = self.gate();
      if (s.panel === 'email') s.message = 'Still waiting for confirmation.';
      if (!s.panel) s.links.load();
    } else if (['publish','unpublish','enable-sync','agent-handoff'].includes(action)) {
      if (action === 'agent-handoff' ? !s.canInvite : action !== 'enable-sync' && !s.admin) return;
      if (s.panel !== ({'enable-sync':'local', 'agent-handoff':'tool', publish:'public', unpublish:'public'})[action]) return;
      s.message = 'Working…';
      self.draw();
      await self.dispatch(s, action);
      if (s !== self._session) return;
      s.message = '';
      if (action === 'enable-sync') s.local = false;
      if (action === 'publish' || action === 'unpublish') s.public = action === 'publish';
      s.panel = s.invite ? 'ready' : '';
      s.links.load();
    } else if (action === 'copy' || action === 'prompt') {
      if (!s.invite) return;
      if (s.invite.receipt && !self._watch?.seen.has(s.invite.receipt)) self._watch?.pending.add(s.invite.receipt);
      await navigator.clipboard.writeText(action === 'copy' ? s.invite.link : s.invite.prompt);
      s.copied = true;
      s.message = 'Copied';
    } else {
      s.invite = null;
      s.copied = false;
      s.panel = action === 'close' ? '' : action;
      if (action === 'people' || action === 'agents') {
        if (s.list !== action) s.search = '';
        s.list = action;
        if (!s.members || action === 'people') await self.roster(s);
      }
      if (action === 'invite') s.panel = self.gate() || 'invite';
      if (['account','local','tool','public'].includes(action)) {
        s.panel = self.gate() || ((action === 'tool' && s.canInvite) || (action === 'public' && s.admin) ? action : '');
      }
    }
  } catch (_) {
    if ((action === 'copy' || action === 'prompt') && !s.copied) self._watch?.pending.delete(s.invite?.receipt);
    s.message = ['copy','prompt'].includes(action) ? 'Couldn’t copy. Check clipboard access.' : s.refusal ||
      'Couldn’t confirm the result. Check your connection and try again.';
    if (action === 'people') s.members = null;
  } finally {
    if (s === self._session) {
      self._busy = false;
      self.removeAttribute('aria-busy');
      if (self._switch && s.ready) {
        self._switch = false;
        self.showSection();
      } else self.draw();
    }
  }
}
