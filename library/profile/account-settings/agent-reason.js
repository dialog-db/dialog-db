(self, error) => {
  try { return JSON.parse(error.message)?.error?.message ?? error.message; } catch { return error.message; }
}
