// Public IPFS gateways, tried in order for every fetch: Filebase's shared gateway and the public
// trustless gateway (ipfs.io, dweb.link and w3s.link only redirect trustless requests there and
// refuse plain ones). A private gateway comes only from the ATLAS_GATEWAYS secret and is tried
// first. The gateway is untrusted: callers hash every block they keep. Content is "not available"
// only when every gateway fails.
import { sleep as wait, timeoutSignal } from './lib.mjs';

export const DEFAULT_GATEWAYS = ['https://ipfs.filebase.io', 'https://trustless-gateway.link'];

/**
 * A fetch that adds `x-filebase-gateway-token: ATLAS_GATEWAY_TOKEN` to requests for the private
 * gateways listed in ATLAS_GATEWAYS (a restricted Filebase dedicated gateway), and never to the
 * public defaults. Without a token it is `fetch` unchanged.
 */
export function withGatewayToken(fetch = globalThis.fetch, env = process.env) {
  const token = (env.ATLAS_GATEWAY_TOKEN ?? '').trim();
  const custom = privateGateways(env);
  if (!token || !custom.length) return fetch;
  return (url, init = {}) => {
    if (!custom.some((g) => String(url).startsWith(`${g}/`))) return fetch(url, init);
    return fetch(url, { ...init, headers: { ...(init.headers ?? {}), 'x-filebase-gateway-token': token } });
  };
}

/** The origins in ATLAS_GATEWAYS (comma-separated; empty means unset): private, kept in a secret. */
export const privateGateways = (env = process.env) => (env.ATLAS_GATEWAYS ?? '').split(',').map((s) => s.trim().replace(/\/$/, '')).filter(Boolean);

/** Origins from ATLAS_GATEWAYS first, then the defaults. */
export function gatewayList(env = process.env) {
  return [...new Set([...privateGateways(env), ...DEFAULT_GATEWAYS])];
}

/**
 * `text` with every private gateway origin replaced, for anything posted where the public can
 * read it (an issue): GitHub masks the secret in logs only, and a failure reason names every URL
 * that was tried.
 */
export const redactGateways = (text, env = process.env) => privateGateways(env).reduce((out, origin) => out.replaceAll(origin, 'https://<private gateway>'), text);

/**
 * GET `/ipfs/<path>` from each gateway in order; resolve with { res, url } of the first 2xx.
 * A gateway that fails (non-2xx, timeout, network error) moves to the next; when all fail,
 * throw an Error whose message lists every attempt. `signal` aborts the request in flight.
 */
export async function fetchFromAny(path, { gateways = gatewayList(), fetch = globalThis.fetch, headers = {}, requestMs = 30_000, signal } = {}) {
  const failures = [];
  for (const gateway of gateways) {
    const url = `${gateway}/ipfs/${path}`;
    try {
      const res = await fetch(url, { headers, signal: timeoutSignal(requestMs, signal) });
      if (res.ok) return { res, url };
      failures.push(`${url}: HTTP ${res.status}`);
    } catch (e) {
      failures.push(`${url}: ${e.name === 'TimeoutError' ? `timeout after ${requestMs / 1000}s` : e.message}`);
    }
  }
  throw new Error(failures.join('; '));
}

/** Whole-download attempts per CAR: a gateway can drop the body partway ("terminated", ECONNRESET). */
export const DOWNLOAD_ATTEMPTS = 5;

/** The pause before retry `attempt` (1-based) of a dropped download: 5 s, doubling, at most 60 s. */
export const dropBackoffMs = (attempt) => Math.min(5_000 * 2 ** (attempt - 1), 60_000);

/**
 * A gateway client with one deadline for a whole job. `get(path)` tries the gateways in order,
 * the one that answered last first; a 429 puts that gateway on cooldown (Retry-After, else
 * 30 s) and is not counted as an attempt; any other failure moves to the next gateway; the
 * whole list is retried with backoff until the deadline, then an Error lists the last failures.
 */
export function gatewayClient({ gateways = gatewayList(), fetch = globalThis.fetch, deadlineMs = 20 * 60_000, sleep = wait, now = Date.now, log = () => {}, limited = new Map() } = {}) {
  const started = now();
  const cooldown = new Map(); // gateway -> time it may be tried again; `limited` holds the 429s, which clients can share
  const until = (gateway) => Math.max(cooldown.get(gateway) ?? 0, limited.get(gateway) ?? 0);
  let preferred;
  return {
    get preferred() {
      return preferred;
    },
    /** A 2xx whose body turned out unusable: cool the gateway down so the next get() tries the others. */
    reject(url, seconds = 60) {
      const gateway = gateways.find((g) => url.startsWith(`${g}/`));
      if (!gateway) return;
      cooldown.set(gateway, now() + seconds * 1_000);
      if (preferred === gateway) preferred = undefined;
      log(`${url}: unusable response, backing off ${seconds}s`);
    },
    /** A body dropped partway: the next get() starts from the gateway after the one that served `url`. */
    rotate(url) {
      const i = gateways.findIndex((g) => url.startsWith(`${g}/`));
      if (i >= 0) preferred = gateways[(i + 1) % gateways.length];
    },
    async get(path, { headers = {}, requestMs = 30_000 } = {}) {
      let wait = 2_000;
      for (;;) {
        const failures = [];
        const order = preferred ? [preferred, ...gateways.filter((g) => g !== preferred)] : gateways;
        for (const gateway of order) {
          if (until(gateway) > now()) continue;
          const url = `${gateway}/ipfs/${path}`;
          try {
            const res = await fetch(url, { headers, signal: timeoutSignal(requestMs) });
            if (res.ok) {
              preferred = gateway;
              return { res, url };
            }
            if (res.status === 429) {
              const retry = Number(res.headers.get('retry-after')) || 30;
              limited.set(gateway, Math.max(limited.get(gateway) ?? 0, now() + retry * 1_000));
              log(`${url}: HTTP 429, backing off ${retry}s`);
              continue;
            }
            failures.push(`${url}: HTTP ${res.status}`);
          } catch (e) {
            failures.push(`${url}: ${e.name === 'TimeoutError' ? `timeout after ${requestMs / 1000}s` : e.message}`);
          }
        }
        const cooling = gateways.map(until).filter((t) => t > now());
        const pause = cooling.length && !failures.length ? Math.max(1_000, Math.min(...cooling) - now()) : wait;
        const remaining = deadlineMs - (now() - started);
        if (pause >= remaining) throw new Error(`/ipfs/${path} not available from any gateway within ${deadlineMs / 60_000} min: ${failures.join('; ') || 'every gateway is rate limiting'}`);
        if (failures.length) log(`/ipfs/${path}: ${failures.join('; ')}; retrying in ${pause / 1000}s`);
        await sleep(pause);
        wait = Math.min(wait * 2, 60_000);
      }
    },
  };
}
