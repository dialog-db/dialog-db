(self) => {
  const context = window.tonk?.context;
  const href = context?.origin
    ? `${context.origin}${context.path ?? ''}${context.search ?? ''}${context.hash ?? ''}`
    : window.location.href;
  try {
    const url = new URL(href);
    return {
      href: url.href, origin: url.origin, pathname: url.pathname,
      search: url.search, hash: url.hash,
      searchParams: Object.fromEntries(url.searchParams),
    };
  } catch {
    return {};
  }
}
