(self) => {
  const params = new URLSearchParams(self.context().search);
  return params.has('via') && !(params.get('via') ?? '').trim();
}
