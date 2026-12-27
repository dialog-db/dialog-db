(self) => {
  if (self._rows || self._loading) return;
  self.load();
}
