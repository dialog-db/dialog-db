(self) => {
  clearTimeout(self._timer);
  const data = self._state?.data;
  if (data?.url && !data.frozen) self._timer = setTimeout(()=>self.updateLink('sync'),data.pending ? 100 : 10000);
}
