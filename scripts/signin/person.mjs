// The person: a fresh Chromium profile with a virtual passkey that signs
// up, confirms its email and approves the agent on `/settings/agent`.
//
// The account ceremony follows the Rust browser suite
// (`rust/tonk-ui/src/account_flow.rs`, `sign_up`): the same element ids,
// driven through Playwright instead of WebDriver. The app renders in sealed
// `srcdoc` frames; Playwright reaches into those over CDP, so locators
// chain through `tonk-site > iframe` the way `enter_guest` does.

import { chromium } from 'playwright';

const SETTLE = 150_000;

// Service worker requests reach `context.on('request')` only with this.
process.env.PW_EXPERIMENTAL_SERVICE_WORKER_NETWORK_EVENTS ??= '1';

/**
 * A browser with its own profile and a virtual PRF passkey. Given
 * `passkey` (from `passkeyOf`), the authenticator holds that passkey
 * instead of an empty one: the same person on another browser.
 */
export async function launch({ headed = false, trace, passkey } = {}) {
  // Exercise the passkey ceremony in full Chromium. The headless shell can
  // stall after approval before the browser reaches the OAuth callback.
  const browser = await chromium.launch({ channel: 'chromium', headless: !headed });
  const context = await browser.newContext({ ignoreHTTPSErrors: true });
  if (trace) await context.tracing.start({ screenshots: true, snapshots: true });
  const page = await context.newPage();
  // A virtual authenticator with PRF, as `driver_with_prf` sets up: the
  // profile's key is derived from the passkey's PRF output.
  const cdp = await context.newCDPSession(page);
  await cdp.send('WebAuthn.enable');
  const { authenticatorId } = await cdp.send('WebAuthn.addVirtualAuthenticator', {
    options: {
      protocol: 'ctap2',
      ctap2Version: 'ctap2_1',
      transport: 'internal',
      hasResidentKey: true,
      hasUserVerification: true,
      isUserVerified: true,
      hasPrf: true,
      automaticPresenceSimulation: true,
    },
  });
  if (passkey) {
    for (const credential of passkey.credentials) {
      await cdp.send('WebAuthn.addCredential', { authenticatorId, credential });
    }
    await context.addInitScript(graft, passkey.prf);
  }
  return {
    page,
    context,
    cdp,
    authenticatorId,
    async close({ keepTrace } = {}) {
      if (trace) await context.tracing.stop(keepTrace ? { path: trace } : undefined);
      await browser.close();
    },
  };
}

// The salts custody evaluates the passkey's PRF over
// (`tonk_identity::envelope::CUSTODY_KEY_CONTEXT`, `CUSTODY_KEK_CONTEXT`).
const CUSTODY = ['tonk/custody/key/v1', 'tonk/custody/kek/v1'];

/**
 * The passkey `person` holds, as a platform keychain would sync it to
 * another browser: CDP exports the credential but not its PRF secret, so
 * the custody outputs are read once here and grafted onto the other
 * browser's assertions (as `second_device_with_same_passkey` does).
 */
export async function passkeyOf(person) {
  const { credentials } = await person.cdp.send('WebAuthn.getCredentials', {
    authenticatorId: person.authenticatorId,
  });
  const prf = await person.page.evaluate(async ([key, kek]) => {
    const credential = await navigator.credentials.get({
      publicKey: {
        challenge: crypto.getRandomValues(new Uint8Array(32)),
        userVerification: 'required',
        extensions: {
          prf: {
            eval: { first: new TextEncoder().encode(key), second: new TextEncoder().encode(kek) },
          },
        },
      },
    });
    const { results } = credential.getClientExtensionResults().prf ?? {};
    const b64 = (buffer) => btoa(String.fromCharCode(...new Uint8Array(buffer)));
    return { first: b64(results.first), second: b64(results.second) };
  }, CUSTODY);
  return { credentials, prf };
}

/** Runs in every document of the second browser: answer PRF with `outputs`. */
function graft(outputs) {
  const unb64 = (text) => Uint8Array.from(atob(text), (c) => c.charCodeAt(0)).buffer;
  const real = navigator.credentials?.get?.bind(navigator.credentials);
  if (!real) return;
  navigator.credentials.get = async (options) => {
    const credential = await real(options);
    if (options?.publicKey?.extensions?.prf) {
      const results = credential.getClientExtensionResults.bind(credential);
      Object.defineProperty(credential, 'getClientExtensionResults', {
        value: () => {
          const r = results();
          r.prf = {
            ...r.prf,
            results: { first: unb64(outputs.first), second: unb64(outputs.second) },
          };
          return r;
        },
      });
    }
    return credential;
  };
}

/**
 * Count what the browser uploads to the service until `stop()`: `/ucan/`
 * invocations and object PUTs, the service worker's included. Calls from
 * the page to its own service worker are local and not counted. This is
 * what an approval costs on a person's link, which waits out each one.
 */
export function traffic(context) {
  const started = Date.now();
  let uploads = 0;
  let last = started;
  const seen = (request) => {
    const { pathname } = new URL(request.url());
    if (
      (request.method() === 'POST' && pathname.startsWith('/ucan')) ||
      (request.method() === 'PUT' && pathname.startsWith('/object/'))
    ) {
      uploads += 1;
      last = Date.now();
    }
  };
  context.on('request', seen);
  return {
    /** Wait until nothing has been uploaded for `quiet` ms, at most `timeout`. */
    async settled({ quiet = 3_000, timeout = 60_000 } = {}) {
      const deadline = Date.now() + timeout;
      while (Date.now() - last < quiet && Date.now() < deadline) {
        await new Promise((done) => setTimeout(done, 250));
      }
    },
    stop() {
      context.off('request', seen);
      return { uploads, seconds: (Date.now() - started) / 1000 };
    },
  };
}

/** The guest frame the Hub and settings pages render in. */
const guest = (page) => page.frameLocator('tonk-site > iframe');

/** Wait until the app has booted under its service worker. */
export async function boot(page, origin) {
  // The first preview visit can still be loading assets when Tonk is ready.
  await page.goto(origin, { waitUntil: 'domcontentloaded', timeout: SETTLE });
  await page.waitForFunction(
    () => !!window.tonkIdentity && !!navigator.serviceWorker?.controller,
    null,
    { timeout: SETTLE },
  );
}

/** Create an account for `address` and confirm it, leaving it able to host spaces. */
export async function signUp(page, { origin, address, inbox }) {
  await boot(page, origin);
  await guest(page).locator('.hub-page').waitFor({ timeout: SETTLE });
  const trigger = guest(page).locator('[data-account-trigger]');
  await trigger.filter({ hasText: 'add an account' }).waitFor({ timeout: 60_000 });
  // 0.6 shows the link before it leads anywhere.
  await guest(page).locator('hub-bar:defined [data-account-trigger][href="/account"]').waitFor({ timeout: 60_000 });
  await trigger.click();

  const field = page.locator('#tonk-register-email');
  await field.waitFor({ timeout: 30_000 });
  await field.fill(address);
  const name = page.getByRole('textbox', { name: 'display name', exact: true });
  await name.waitFor({ timeout: 30_000 });
  await name.fill('E2E agent owner');
  const before = await page.evaluate(() => performance.timeOrigin);
  await page.getByRole('button', { name: 'make account', exact: true }).click();

  // Either the ceremony asks for the emailed link, or it promoted a fresh
  // profile and reloaded; both mean enrollment landed.
  await Promise.race([
    page
      .locator('#tonk-register-status')
      .filter({ hasText: 'confirmation link' })
      .waitFor({ timeout: 45_000 }),
    page.waitForFunction((t) => performance.timeOrigin !== t, before, { timeout: 45_000 }),
  ]);

  // Opened on the app's origin: a local access service names its own port
  // in the link, while a deployed one is the app's origin already.
  const link = new URL(await inbox.link(address));
  await page.goto(new URL(link.pathname + link.search, origin).toString());
  await page.locator('#activate-accept').click();
  await page.locator('#activate-done').waitFor({ state: 'visible', timeout: 60_000 });

  // Activation releases the account work queued behind it; wait for the
  // backup to settle before anything navigates away from it.
  await boot(page, origin);
  await page.waitForFunction(
    async () => {
      const read = async (path) => (await fetch(path)).json();
      await read('/api/customer');
      const pending = await read('/api/customer/pending');
      const account = await read('/api/account');
      return (
        !(Array.isArray(pending) && pending.some((work) => work.kind === 'publishCustody')) &&
        account.status === 'registered'
      );
    },
    null,
    { timeout: 90_000, polling: 500 },
  );
}

/**
 * Create a space through the app's own worker, as the Hub's "new space"
 * does (`space/create` on the active profile branch), and wait for the
 * profile to list it. The Hub's dialog is not what this test is about.
 */
export async function createSpace(page, { origin, name }) {
  await boot(page, origin);
  await page.evaluate(async (name) => {
    const { active } = await (await fetch('/api/profiles')).json();
    const response = await fetch(`/api/repository/profile:tonk/branch/${active}/transact`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({
        claims: [
          {
            op: 'assert',
            application: {
              predicate: {
                kind: 'transient',
                concept: {
                  description: 'A request to create a new space.',
                  with: { name: { the: 'xyz.tonk.command.create-space/name', as: 'Text' } },
                },
              },
              parameters: { name },
            },
          },
        ],
      }),
    });
    if (!response.ok) throw new Error(`space/create answered ${response.status}`);
  }, name);
}

/**
 * Wait until the profile lists a space labelled with each of `names` and
 * each has a remote (the approval page offers only synced spaces), and
 * return their subjects by name.
 */
export async function syncedSpaces(page, names, timeout = 120_000) {
  const read = () =>
    page.evaluate(async () => {
      const json = async (path) => (await fetch(path)).json();
      const spaces = [];
      for (const { key, subject } of (await json('/api/profile'))?.space ?? []) {
        const info = await json(`/api/repository/${encodeURIComponent(key)}`).catch(() => null);
        spaces.push({
          subject,
          label: info?.label,
          synced: Object.keys(info?.remote ?? {}).length > 0,
        });
      }
      return spaces;
    });
  const deadline = Date.now() + timeout;
  for (;;) {
    const spaces = await read().catch(() => []);
    const found = names.map((name) => spaces.find((space) => space.label === name && space.synced));
    if (found.every(Boolean)) {
      return Object.fromEntries(names.map((name, index) => [name, found[index].subject]));
    }
    if (Date.now() > deadline) {
      throw new Error(`spaces never synced: wanted ${names}, have ${JSON.stringify(spaces)}`);
    }
    await page.waitForTimeout(1000);
  }
}

/**
 * Approve the agent on the page `/authorize` sent the browser to, granting
 * `grants` (space name to its access label). The page then sends
 * the browser on to the client's callback.
 *
 * Locators are by role and accessible name, agreed with the approval page.
 */
export async function approve(page, { authorizationUrl, agent, grants, signIn, expectEmpty }) {
  const opening = traffic(page.context());
  await page.goto(authorizationUrl.toString());
  const root = await approvalRoot(page, signIn);
  const name = root.getByRole('textbox', { name: /agent name/i });
  if (await name.count()) await name.fill(agent);
  await root.getByRole('button', { name: /^(choose spaces|continue)$/ }).click();
  if (expectEmpty) {
    await root.getByText('You have no spaces to share yet.', { exact: true }).waitFor({ timeout: 5000 });
    await root.getByRole('button', { name: 'connect to its own space' }).waitFor();
  }
  const shown = Date.now();
  try {
    for (const [space, access] of Object.entries(grants)) {
      await root
        .getByRole('radiogroup', { name: space })
        .getByText(access, { exact: true })
        .click({ timeout: 120_000 });
    }
  } catch (error) {
    await snap(page, `spaces missing ${agent}`);
    throw error;
  }
  console.log(`${agent}: spaces offered ${(Date.now() - shown) / 1000}s after continue`);
  await snap(page, `approval ${agent}`);
  // A browser that just signed in keeps pushing its own profile and account
  // state for a while; let that finish so the budget measures approving
  // alone. What it pushed is logged: a sign-in should mostly download.
  await opening.settled();
  console.log(`${agent}: before approve ${JSON.stringify(opening.stop())}`);
  // Counted from the click: what approving costs, apart from the page.
  const cost = traffic(page.context());
  await root.getByRole('button', { name: /^(reconnect agent|connect to (its own space|\d+ spaces?))$/ }).click();
  return cost;
}

/**
 * Withdraw the access the agent named `agent` holds to `space`, as the
 * person does from their agents list: `POST /api/agents/{key}/revoke` on
 * their own page. When no agent has that name, the one agent holding
 * `space` is taken.
 */
export async function revoke(page, { agent, space }) {
  const pendingAgent = await page.evaluate(
    async ({ agent, space }) => {
      const listed = await fetch('/api/agents');
      if (!listed.ok) throw new Error(`agents answered ${listed.status}: ${await listed.text()}`);
      const holding = (await listed.json()).filter((candidate) =>
        candidate.spaces.some((reached) => reached.subject === space),
      );
      const found =
        holding.find((candidate) => candidate.name === agent) ??
        (holding.length === 1 ? holding[0] : undefined);
      if (!found)
        throw new Error(`no agent ${agent} holds ${space}: ${JSON.stringify(holding)}`);
      const response = await fetch(`/api/agents/${found.key}/revoke`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ space }),
      });
      if (!response.ok)
        throw new Error(`revoke answered ${response.status}: ${await response.text()}`);
      return (await response.json()).pending ? found.key : null;
    },
    { agent, space },
  );
  if (pendingAgent) {
    await page.waitForFunction(async ({ key, space }) => {
      const response = await fetch('/api/agents');
      if (!response.ok) throw new Error(`agents answered ${response.status}`);
      const agent = (await response.json()).find(candidate => candidate.key === key);
      if (!agent) throw new Error('the agent disappeared during removal');
      const held = agent.spaces.find(candidate => candidate.subject === space);
      if (held?.removal?.state === 'failed') throw new Error(held.removal.reason);
      return !held;
    }, { key: pendingAgent, space }, { polling: 500, timeout: 180_000 });
  }
}

/** A full-page screenshot into TONK_E2E_SCREENSHOTS, when it is set. */
export async function snap(page, name) {
  const dir = process.env.TONK_E2E_SCREENSHOTS;
  if (!dir) return;
  // The app scrolls inside its frame, so a full-page shot would cut it off.
  const size = page.viewportSize();
  await page.setViewportSize({ width: size.width, height: 1800 });
  await page.screenshot({ path: `${dir}/${name}.png` });
  await page.setViewportSize(size);
}

/** The approval page renders either in the top document or in the guest frame. */
async function approvalRoot(page, signIn) {
  // The approval page's own continue, not the account ceremony's.
  const ready = (root) =>
    root
      .getByRole('button', { name: /^(choose spaces|continue)$/ })
      .and(root.locator(':not(#tonk-register-action):not([disabled])'));
  const register = page.locator('#tonk-register-email');
  // Signed out, a settings page is a wall whose sign in raises the ceremony.
  const wall = guest(page).locator('[data-signed-out-sign-in]');
  const deadline = Date.now() + SETTLE;
  for (;;) {
    if (signIn && (await wall.isVisible())) await wall.click();
    // A browser with no account: the page signs the person in first,
    // then comes back to the request.
    if (await register.isVisible()) {
      if (!signIn) throw new Error('the approval page asked this browser to sign in');
      await register.fill(signIn);
      const action = page.locator('#tonk-register-action:not([hidden]):not([disabled])');
      await action.waitFor({ timeout: 30_000 });
      console.log(`signing in at the approval page: "${await action.textContent()}"`);
      await action.click();
      signIn = undefined;
      await register.waitFor({ state: 'hidden', timeout: 60_000 });
      console.log('signed in');
    }
    if (await ready(page).count()) return page;
    if (await ready(guest(page)).count()) return guest(page);
    if (Date.now() > deadline) throw new Error('the approval page never offered to continue');
    await page.waitForTimeout(500);
  }
}
