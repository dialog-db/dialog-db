(self) => {
  const linked = self.linked() ? 'true' : self.unlinked() ? 'false' : '';
  const changed = self.getAttribute('data-linked') !== linked;
  if (changed) self.setAttribute('data-linked', linked);
  const trigger = document.querySelector('[data-account-trigger]');
  const destination = linked === 'true' ? '/settings' : '/account';
  if (trigger && trigger.getAttribute('href') !== destination) trigger.setAttribute('href', destination);
  const path = self.context().path;
  // Settings with no account here (after signing out, say) go back to
  // your spaces, where `add an account` is; they never raise the
  // ceremony on their own. A terminal's request page stays, and
  // raises the ceremony itself, because the request rides its
  // location.
  if (path === '/settings' && self.unlinked()) {
    window.tonk?.navigate?.('/');
    return;
  }
  const account = path === '/account' || path.startsWith('/settings/');
  const linking = self.getAttribute('data-linking') === 'true';
  if (linked === 'true' && path === '/account' && !linking) {
    window.tonk?.navigate?.('/settings');
    return;
  }
  if (changed && linked === 'true' && path === '/settings') self.connectionsRefresh();
  if (changed && linked === 'true' && path === '/settings/agent') self.agentShow();
  // Signing in through another deployment needs no passkey here, so
  // its page raises no ceremony of its own. A bare `?via` (Option on
  // "add an account") raises the one that asks which Tonk to go
  // through, in place of the email. One already up for the other
  // gives way: a ceremony suspended on a route change must not come
  // back as the face this visit did not ask for.
  // No account on a settings task page (a terminal's or an app's
  // request rides its location), the page is a wall that says so,
  // and its sign in raises the ceremony (gooey task-page.html
  // #signed-out). The account page and a sign-in through another
  // Tonk still raise theirs at once.
  const signedOut = path.startsWith('/settings/') && self.unlinked()
    && !self.viaRequest() && !self.viaAsk();
  if (self.getAttribute('data-signed-out') !== String(signedOut)) {
    self.setAttribute('data-signed-out', String(signedOut));
  }
  if (account && self.unlinked() && !self.viaRequest() && !signedOut) {
    const via = self.viaAsk();
    if (!linking || (self._linking === 'sign-in-via') !== via) {
      if (via) self.link('sign-in-via');
      else self.link('needs-account');
    }
  }
  // Route changes can suspend and restore the ceremony with its
  // typed address intact.
  const shown = account ? 'show' : 'suspend';
  if (linking && self._shown !== shown) { self._shown = shown; self.place(shown); }
}
