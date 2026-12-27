(self, link) => {
  const origin = window.tonk.context.origin;
  if (typeof link !== 'string' || !link.startsWith(origin + '/') ||
      !/^\/(?:@\/[A-Za-z0-9]+|agent\/?\?agent=[A-Za-z0-9]+)#tonk-agent-v2=[A-Za-z0-9]+$/.test(link.slice(origin.length))) return null;
  const url = new URL(link);
  const cli = ['localhost','127.0.0.1','[::1]'].includes(url.hostname) ? 'tonk' : 'npx --yes @tonk/cli';
  const via = origin === 'https://tonk.network' ? '' : ` --via "${origin}"`;
  return `Connect to this Tonk space with the scoped tool link below:\n\n  ${cli} join${via} '${link}'\n\nKeep the link private. Only report connected after the command prints "Agent connection confirmed". If interrupted, resume with ${cli} --space NAME join. Read ${cli} --space NAME space agents get for shared instructions. If no task was supplied, ask what to do next.`;
}
