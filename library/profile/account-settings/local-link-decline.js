(self) => {
  const described = self.localLink;
  if (!self.localLinkRequest() || !described) return;
  self.localLinkReturn(described.callback, [['deny', 'declined in the browser'], ['correlation', described.correlation]]);
}
