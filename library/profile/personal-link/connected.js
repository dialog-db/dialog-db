(self) => {
  if (!self._wired) {
    self._wired = true;
    self.addEventListener('click', async event => {
      const action = event.target.closest('[data-personal]')?.dataset.personal;
      const state = self._state;
      if (!action || !state || state.busy) return;
      if (action === 'copy') {
        try {
          await navigator.clipboard.writeText(state.data.url);
          self.notice('Copied');
        } catch (_) { self.notice('Couldn’t copy. Allow clipboard access and try again.'); }
      } else if (action === 'read' || action === 'write') {
        self.updateLink({create:action === 'read' ? 'Read' : 'Write'});
      } else if (action === 'confirm') {
        self.updateLink({rotate:state.data.generation});
      } else if (action === 'retry') {
        self.updateLink('inspect');
      } else {
        state.panel = action === 'cancel' ? '' : action;
        self.paint();
        self.querySelector('[data-personal]')?.focus();
      }
    });
  }
  self.refreshLink();
}
