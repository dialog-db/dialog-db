(self, kind, focus) => {
  self._linkKind = kind;
  self._manualView = null;
  self._error = '';
  self._focus = focus;
  self.render();
}
