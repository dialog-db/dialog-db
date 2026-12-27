(self, which, open) => {
  const ask = self.querySelector(`[data-${which}-ask]`);
  const opener = self.querySelector(`[data-${which}-open], [data-${which === 'delete' ? 'delete-account' : which}-open]`);
  if (!ask) return;
  ask.hidden = !open;
  if (which === 'delete' && opener) opener.hidden = open;
  if (open) {
    self._asked = which;
    ask.querySelector('[data-ask-keep]')?.focus();
  } else {
    if (self._asked === which) self._asked = null;
    opener?.focus();
  }
}
