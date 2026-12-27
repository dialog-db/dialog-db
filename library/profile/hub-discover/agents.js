async (self) => {
  if (self.__agentsLoading) return;
  self.__agentsLoading = true;
  const status = document.querySelector('[data-contacts-status]');
  try {
    const origin = window.tonk?.context?.origin ?? window.location.origin;
    const response = await fetch(`${origin}/api/agents`);
    if (!response.ok) throw new Error(String(response.status));
    const agents = await response.json();
    if (!self.isConnected || !Array.isArray(agents)) return;
    self.agentsRender(agents);
  } catch (error) {
    if (status) status.textContent = 'Couldn’t load agents. Reopen Connected agents to try again.';
  } finally { self.__agentsLoading = false; }
}
