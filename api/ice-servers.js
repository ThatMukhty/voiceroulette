// Returns STUN + dynamic Metered.ca TURN credentials.
// METERED_API_KEY never reaches the browser; it is only read here on the server.

const FALLBACK_ICE = [
  { urls: 'stun:stun.cloudflare.com:3478' },
  { urls: 'stun:stun.l.google.com:19302' }
];

export default async function handler(req, res) {
  res.setHeader('Cache-Control', 'no-store, max-age=0');

  const domain = (process.env.METERED_DOMAIN || '').trim();
  const apiKey = (process.env.METERED_API_KEY || '').trim();

  if (!domain || !apiKey) {
    return res.status(200).json({ iceServers: FALLBACK_ICE, turn: false, reason: 'metered-not-configured' });
  }

  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), 4000);

  try {
    const url = `https://${domain}/api/v1/turn/credentials?apiKey=${encodeURIComponent(apiKey)}`;
    const r = await fetch(url, { signal: ctrl.signal });
    clearTimeout(timer);
    if (!r.ok) throw new Error('Metered responded ' + r.status);

    const list = await r.json();
    if (!Array.isArray(list) || list.length === 0) throw new Error('Empty TURN list');

    return res.status(200).json({ iceServers: [...FALLBACK_ICE, ...list], turn: true });
  } catch (err) {
    clearTimeout(timer);
    return res.status(200).json({ iceServers: FALLBACK_ICE, turn: false, reason: 'metered-failed' });
  }
}
