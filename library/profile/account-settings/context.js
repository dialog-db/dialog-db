(self) => {
  const context = window.tonk?.context ?? {};
  if (context.origin) {
    return { origin: context.origin, path: context.path ?? '', search: context.search ?? '', hash: context.hash ?? '' };
  }
  const at = window.location;
  return { origin: at.origin, path: at.pathname, search: at.search, hash: at.hash };
}
