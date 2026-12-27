(self) => {
  self._watch?.reader.cancel().catch(() => {});
  self._watch = null;
}
