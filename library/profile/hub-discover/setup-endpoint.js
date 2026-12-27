(self) => {
  const origin = window.tonk?.context?.origin;
  if (!/^https:\/\/tonk-access-service-pr-\d+\.tonk\.workers\.dev$/.test(origin)) return;
  for (const endpoint of self.querySelectorAll('[data-setup-endpoint]')) {
    endpoint.textContent = origin + '/mcp';
  }
}
