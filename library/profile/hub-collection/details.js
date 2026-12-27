(self) => {
  for (const row of self.querySelectorAll('.hub-row[data-space-subject]')) {
    // The template can paint before the collection upgrades. Only expose
    // an enabled Manage button once this row has a disclosure handler.
    row.querySelector('.hub-toggle').disabled = false;
    if (!self._routed) {
      const params = new URLSearchParams(window.tonk?.context?.search);
      const panel = params.get('panel');
      if (params.get('space') === row.dataset.spaceSubject && ['account','local','people','tool','share','public'].includes(panel)) {
        self._routed = true;
        self._open = row.dataset.spaceSubject;
        row.querySelector('space-access')._requested = panel;
      }
    }
    const open = self._open === row.dataset.spaceSubject;
    if (open !== row.hasAttribute('data-open')) self.fold(row, open);
  }
}
