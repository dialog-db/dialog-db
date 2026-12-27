(self) => {
  const s = self._session;
  if (!s || self._busy) return;
  self.act(self.dataset.section === 'members' ? 'people' : 'close');
}
