// DroneTogs production server for Render/Node.
// Includes caching, NOAA cache-file ingestion, nearest-station ranking, station metadata city/state, and diagnostics.

import express from 'express';
import path from 'path';
import { fileURLToPath } from 'url';
import zlib from 'zlib';
import { promisify } from 'util';

const gunzip = promisify(zlib.gunzip);
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const app = express();
const PORT = process.env.PORT || 3000;

const APP_VERSION = '3.2.0-high-volume-stable-no-examples';
const METAR_CACHE_URL = 'https://aviationweather.gov/data/cache/metars.cache.csv.gz';
const TAF_CACHE_URL = 'https://aviationweather.gov/data/cache/tafs.cache.xml.gz';
const STATIONS_CACHE_URL = 'https://aviationweather.gov/data/cache/stations.cache.xml.gz';

const TTL = {
  metarText: 90_000,
  metarParsed: 90_000,
  tafText: 12 * 60_000,
  tafParsed: 12 * 60_000,
  stationText: 24 * 60 * 60_000,
  stationParsed: 24 * 60 * 60_000,
  stale: 45 * 60_000,
  nearbyResponse: 2 * 60_000
};

const LIMITS = {
  responseCacheMax: Number(process.env.RESPONSE_CACHE_MAX || 1500),
  parsedCacheMax: Number(process.env.PARSED_CACHE_MAX || 20),
  rateWindowMs: Number(process.env.RATE_WINDOW_MS || 60_000),
  rateMax: Number(process.env.RATE_MAX || 240)
};

const textCache = new Map();
const parsedCache = new Map();
const responseCache = new Map();
const inFlight = new Map();
const rateHits = new Map();

function nowIso() { return new Date().toISOString(); }
function toRad(d) { return d * Math.PI / 180; }
function num(v) {
  if (v === undefined || v === null || v === '') return null;
  const n = Number.parseFloat(String(v).trim());
  return Number.isFinite(n) ? n : null;
}
function haversineMi(lat1, lon1, lat2, lon2) {
  const R = 3958.8;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 + Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}
function normalizeIcao(id = '') { return String(id).trim().toUpperCase(); }
function setBounded(map, key, value, max = 1000) {
  if (map.has(key)) map.delete(key);
  map.set(key, value);
  while (map.size > max) map.delete(map.keys().next().value);
}
function pruneExpiredCache(map) {
  const now = Date.now();
  for (const [key, value] of map) if (value && value.expires && value.expires <= now) map.delete(key);
}
function clientIp(req) {
  return String(req.headers['x-forwarded-for'] || req.socket?.remoteAddress || 'unknown').split(',')[0].trim();
}
function csvParse(text) {
  const rows = [];
  let row = [], cell = '', q = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (q) {
      if (c === '"' && text[i + 1] === '"') { cell += '"'; i++; }
      else if (c === '"') q = false;
      else cell += c;
    } else {
      if (c === '"') q = true;
      else if (c === ',') { row.push(cell); cell = ''; }
      else if (c === '\n') { row.push(cell); rows.push(row); row = []; cell = ''; }
      else if (c !== '\r') cell += c;
    }
  }
  if (cell || row.length) { row.push(cell); rows.push(row); }
  return rows.filter(r => r.some(v => String(v).trim() !== ''));
}
function xmlDecode(s = '') {
  return String(s).replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, '&');
}
function tag(block, name) {
  const re = new RegExp(`<${name}[^>]*>([\\s\\S]*?)<\\/${name}>`, 'i');
  const m = block.match(re);
  return m ? xmlDecode(m[1].trim()) : '';
}
async function fetchWithTimeout(url, timeoutMs = 25_000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const r = await fetch(url, {
      signal: controller.signal,
      headers: { Accept: '*/*', 'User-Agent': 'DroneTogs production weather app contact: www.dronetogs.com' }
    });
    if (!r.ok) throw new Error(`NOAA HTTP ${r.status}`);
    const buf = Buffer.from(await r.arrayBuffer());
    return (buf[0] === 0x1f && buf[1] === 0x8b) ? (await gunzip(buf)).toString('utf8') : buf.toString('utf8');
  } finally { clearTimeout(timer); }
}
async function getTextCached(key, url, ttlMs) {
  const hit = textCache.get(key);
  if (hit && hit.expires > Date.now()) return { text: hit.text, cache: 'fresh', fetchedAt: hit.fetchedAt };
  if (inFlight.has(key)) return inFlight.get(key);
  const promise = (async () => {
    try {
      const text = await fetchWithTimeout(url);
      const fetchedAt = nowIso();
      setBounded(textCache, key, { text, fetchedAt, expires: Date.now() + ttlMs, staleUntil: Date.now() + TTL.stale }, 10);
      return { text, cache: 'miss', fetchedAt };
    } catch (err) {
      const stale = textCache.get(key);
      if (stale && stale.staleUntil > Date.now()) return { text: stale.text, cache: 'stale-if-error', fetchedAt: stale.fetchedAt, warning: err.message };
      throw err;
    } finally { inFlight.delete(key); }
  })();
  inFlight.set(key, promise);
  return promise;
}
async function getParsedCached(key, ttlMs, parseFn, textKey, textUrl, textTtl) {
  const hit = parsedCache.get(key);
  if (hit && hit.expires > Date.now()) return { items: hit.items, cache: hit.cache || 'fresh', fetchedAt: hit.fetchedAt, parsedAt: hit.parsedAt };
  const data = await getTextCached(textKey, textUrl, textTtl);
  const items = parseFn(data.text);
  const parsedAt = nowIso();
  setBounded(parsedCache, key, { items, cache: data.cache, fetchedAt: data.fetchedAt, parsedAt, expires: Date.now() + ttlMs }, LIMITS.parsedCacheMax);
  return { items, cache: data.cache, fetchedAt: data.fetchedAt, parsedAt };
}
function parseMetars(text) {
  const rows = csvParse(text);
  if (rows.length < 2) return [];
  const headers = rows[0].map(h => String(h).trim());
  const idx = Object.fromEntries(headers.map((h, i) => [h, i]));
  const val = (r, ...names) => {
    for (const n of names) if (idx[n] !== undefined) return r[idx[n]] || '';
    return '';
  };
  const latestByStation = new Map();
  for (const r of rows.slice(1)) {
    const icaoId = normalizeIcao(val(r, 'station_id', 'icaoId'));
    const rawOb = val(r, 'raw_text', 'rawOb');
    const lat = num(val(r, 'latitude', 'lat'));
    const lon = num(val(r, 'longitude', 'lon'));
    if (!icaoId || !rawOb || !Number.isFinite(lat) || !Number.isFinite(lon)) continue;
    const cover = val(r, 'sky_cover');
    const base = num(val(r, 'cloud_base_ft_agl'));
    const clouds = cover ? [{ cover, base }] : [];
    const item = {
      icaoId, rawOb, reportTime: val(r, 'observation_time', 'reportTime'), lat, lon,
      temp: num(val(r, 'temp_c', 'temp')), dewp: num(val(r, 'dewpoint_c', 'dewp')),
      wdir: val(r, 'wind_dir_degrees', 'wdir'), wspd: num(val(r, 'wind_speed_kt', 'wspd')), wgst: num(val(r, 'wind_gust_kt', 'wgst')),
      visib: val(r, 'visibility_statute_mi', 'visib'), altim: val(r, 'altim_in_hg', 'altim'), clouds,
      fltCat: val(r, 'flight_category', 'fltCat'), name: ''
    };
    const prev = latestByStation.get(icaoId);
    if (!prev || String(item.reportTime) > String(prev.reportTime)) latestByStation.set(icaoId, item);
  }
  return [...latestByStation.values()];
}
function parseTafs(text) {
  const blocks = [...text.matchAll(/<TAF>([\s\S]*?)<\/TAF>/gi)].map(m => m[1]);
  const latestByStation = new Map();
  for (const b of blocks) {
    const icaoId = normalizeIcao(tag(b, 'station_id'));
    const rawTAF = tag(b, 'raw_text');
    const lat = num(tag(b, 'latitude'));
    const lon = num(tag(b, 'longitude'));
    if (!icaoId || !rawTAF || !Number.isFinite(lat) || !Number.isFinite(lon)) continue;
    const item = { icaoId, rawTAF, reportTime: tag(b, 'issue_time'), validTimeFrom: tag(b, 'valid_time_from'), validTimeTo: tag(b, 'valid_time_to'), lat, lon, name: '' };
    const prev = latestByStation.get(icaoId);
    if (!prev || String(item.reportTime) > String(prev.reportTime)) latestByStation.set(icaoId, item);
  }
  return [...latestByStation.values()];
}
function firstNonEmpty(...vals) {
  for (const v of vals) { const s = String(v || '').trim(); if (s) return s; }
  return '';
}
function cleanStationName(s = '') { return String(s).replace(/\s+/g, ' ').replace(/\s*,\s*/g, ', ').trim(); }
function normalizeCityState(city = '', state = '', country = '') {
  const c = cleanStationName(city);
  const st = String(state || '').trim().toUpperCase();
  const co = String(country || '').trim().toUpperCase();
  if (c && st && (co === 'US' || !co)) return `${c}, ${st}`;
  if (c && co && co !== 'US') return `${c}, ${co}`;
  if (c) return c;
  if (st) return st;
  return '';
}
function looksLikeStateCode(s = '') { return /^[A-Z]{2}$/.test(String(s || '').trim().toUpperCase()); }
function cityStateFromStationName(name = '') {
  const clean = cleanStationName(name).replace(/,\s*(USA|US|UNITED STATES)$/i, '');
  const parts = clean.split(',').map(x => x.trim()).filter(Boolean);
  if (parts.length >= 2) {
    const last = parts[parts.length - 1].toUpperCase();
    if (looksLikeStateCode(last)) return `${parts.slice(0, -1).join(', ')}, ${last}`;
  }
  return '';
}
function bestCityState(meta = {}, item = {}) {
  return firstNonEmpty(meta.cityState, item.cityState, item.name, cityStateFromStationName(meta.stationName), cityStateFromStationName(item.stationName));
}
function parseStations(text) {
  const blocks = [...text.matchAll(/<Station>([\s\S]*?)<\/Station>/gi)].map(m => m[1]);
  const byId = new Map();
  for (const b of blocks) {
    const stationId = normalizeIcao(firstNonEmpty(tag(b, 'station_id'), tag(b, 'icao_id'), tag(b, 'icao')));
    const faaId = normalizeIcao(firstNonEmpty(tag(b, 'faa_id'), tag(b, 'iata_id'), tag(b, 'local_id')));
    const stationName = cleanStationName(firstNonEmpty(tag(b, 'site'), tag(b, 'site_name'), tag(b, 'name'), tag(b, 'station_name')));
    const rawCity = firstNonEmpty(tag(b, 'city'), tag(b, 'municipality'));
    const city = cleanStationName(rawCity || cityStateFromStationName(stationName).replace(/,\s*[A-Z]{2}$/, ''));
    const state = String(firstNonEmpty(tag(b, 'state'), tag(b, 'state_code'), tag(b, 'province')) || '').trim().toUpperCase();
    const country = String(firstNonEmpty(tag(b, 'country'), tag(b, 'country_code')) || '').trim().toUpperCase();
    const lat = num(firstNonEmpty(tag(b, 'latitude'), tag(b, 'lat')));
    const lon = num(firstNonEmpty(tag(b, 'longitude'), tag(b, 'lon')));
    if (!stationId && !faaId) continue;
    const cityState = normalizeCityState(city, state, country) || cityStateFromStationName(stationName);
    const meta = { stationId: stationId || faaId, faaId, stationName, cityState, state, country, lat, lon };
    for (const id of [stationId, faaId, stationId && stationId.replace(/^K/, '')].filter(Boolean)) byId.set(id, meta);
  }
  return byId;
}
function attachStationMeta(items, stations) {
  return items.map(item => {
    const ids = [item.icaoId, String(item.icaoId || '').replace(/^K/, ''), item.faaId].map(normalizeIcao).filter(Boolean);
    const meta = ids.map(id => stations.get(id)).find(Boolean);
    if (!meta) return { ...item, cityState: item.cityState || item.name || '', stationName: item.stationName || '' };
    return {
      ...item,
      stationName: firstNonEmpty(meta.stationName, item.stationName, item.name),
      cityState: bestCityState(meta, item),
      state: meta.state || item.state || '',
      country: meta.country || item.country || '',
      faaId: meta.faaId || item.faaId || ''
    };
  });
}
async function getMetars() { return getParsedCached('metars:parsed', TTL.metarParsed, parseMetars, 'metars:text', METAR_CACHE_URL, TTL.metarText); }
async function getTafs() { return getParsedCached('tafs:parsed', TTL.tafParsed, parseTafs, 'tafs:text', TAF_CACHE_URL, TTL.tafText); }
async function getStations() { return getParsedCached('stations:parsed', TTL.stationParsed, parseStations, 'stations:text', STATIONS_CACHE_URL, TTL.stationText); }
function getFlightCategoryScore(cat = '') {
  switch (String(cat).toUpperCase()) { case 'LIFR': return 0; case 'IFR': return 1; case 'MVFR': return 2; case 'VFR': return 3; default: return 4; }
}
function rankedNearest(items, lat, lon, limit, options = {}) {
  const maxMiles = options.maxMiles ?? 900;
  const preferIcaos = options.preferIcaos || new Set();
  const type = options.type || 'metar';
  return items.map(item => {
      const dist = haversineMi(lat, lon, item.lat, item.lon);
      const crossProductBonus = preferIcaos.has(item.icaoId) ? -8 : 0;
      const categoryTie = type === 'metar' ? getFlightCategoryScore(item.fltCat) * 0.01 : 0;
      return { ...item, _dist: dist, _rank: dist + crossProductBonus + categoryTie };
    })
    .filter(item => item._dist <= maxMiles)
    .sort((a, b) => a._rank - b._rank || a._dist - b._dist || a.icaoId.localeCompare(b.icaoId))
    .slice(0, limit);
}
function roundCoord(n) { return Math.round(n * 1000) / 1000; }
function responseCacheKey(lat, lon, metars, tafs) { return `nearby:${roundCoord(lat)},${roundCoord(lon)}:${metars}:${tafs}`; }
function findStationMeta(stations, id = '') {
  const raw = normalizeIcao(id);
  const candidates = [raw, raw.replace(/^K/, ''), raw.length === 3 ? 'K' + raw : ''].filter(Boolean);
  for (const candidate of candidates) {
    const hit = stations.get(candidate);
    if (hit && Number.isFinite(hit.lat) && Number.isFinite(hit.lon)) return { ...hit, lookupId: raw };
  }
  return null;
}
function airportResponseCacheKey(id, metars, tafs) { return `airport:${normalizeIcao(id)}:${metars}:${tafs}`; }
async function buildNearbyBundle(lat, lon, metarLimit, tafLimit) {
  const [mData, tData, sData] = await Promise.all([getMetars(), getTafs(), getStations()]);
  const metarIcaos = new Set(mData.items.map(m => m.icaoId));
  const tafIcaos = new Set(tData.items.map(t => t.icaoId));
  const metars = attachStationMeta(rankedNearest(mData.items, lat, lon, metarLimit, { maxMiles: 750, preferIcaos: tafIcaos, type: 'metar' }), sData.items);
  const tafs = attachStationMeta(rankedNearest(tData.items, lat, lon, tafLimit, { maxMiles: 1000, preferIcaos: metarIcaos, type: 'taf' }), sData.items);
  return { mData, tData, sData, metars, tafs };
}
function reorderTargetFirst(items, targetId) {
  const target = normalizeIcao(targetId);
  const shortTarget = target.replace(/^K/, '');
  const idx = items.findIndex(item => {
    const id = normalizeIcao(item.icaoId || item.stationId || '');
    return id === target || id.replace(/^K/, '') === shortTarget;
  });
  if (idx <= 0) return items;
  const copy = items.slice();
  const [hit] = copy.splice(idx, 1);
  copy.unshift(hit);
  return copy;
}
async function buildAirportNearbyBundle(station, requestedId, metarLimit, tafLimit) {
  const bundle = await buildNearbyBundle(station.lat, station.lon, metarLimit, tafLimit);
  bundle.metars = reorderTargetFirst(bundle.metars, requestedId).slice(0, metarLimit);
  bundle.tafs = reorderTargetFirst(bundle.tafs, requestedId).slice(0, tafLimit);
  return bundle;
}


app.disable('x-powered-by');
app.set('trust proxy', 1);
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  next();
});
app.use('/api', (req, res, next) => {
  const ip = clientIp(req);
  const now = Date.now();
  const bucket = rateHits.get(ip) || { start: now, count: 0 };
  if (now - bucket.start > LIMITS.rateWindowMs) { bucket.start = now; bucket.count = 0; }
  bucket.count++;
  rateHits.set(ip, bucket);
  if (bucket.count > LIMITS.rateMax) {
    res.setHeader('Retry-After', String(Math.ceil((LIMITS.rateWindowMs - (now - bucket.start)) / 1000)));
    return res.status(429).json({ ok: false, version: APP_VERSION, error: 'Too many requests. Please wait a moment and try again.' });
  }
  next();
});

app.get('/health', (_req, res) => { res.setHeader('Cache-Control', 'no-store'); res.json({ ok: true, version: APP_VERSION, time: nowIso(), cacheSizes: { text: textCache.size, parsed: parsedCache.size, responses: responseCache.size } }); });

app.get('/ready', async (_req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  try {
    const [m, t, st] = await Promise.all([getMetars(), getTafs(), getStations()]);
    return res.json({ ok: true, version: APP_VERSION, counts: { metars: m.items.length, tafs: t.items.length, stations: st.items.size || 0 }, cache: { metars: m.cache, tafs: t.cache, stations: st.cache } });
  } catch (err) {
    return res.status(503).json({ ok: false, version: APP_VERSION, error: err?.message || 'Not ready' });
  }
});

app.get('/api/test-weather', async (_req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  try {
    const [m, t, st] = await Promise.all([getMetars(), getTafs(), getStations()]);
    res.json({ ok: true, version: APP_VERSION, counts: { metars: m.items.length, tafs: t.items.length, stations: st.items.size || 0 }, cache: { metars: m.cache, tafs: t.cache, stations: st.cache }, fetchedAt: { metars: m.fetchedAt, tafs: t.fetchedAt, stations: st.fetchedAt }, parsedAt: { metars: m.parsedAt, tafs: t.parsedAt, stations: st.parsedAt } });
  } catch (err) { res.status(502).json({ ok: false, error: err.message || 'Weather test failed' }); }
});

app.get('/api/nearby', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const lat = Number.parseFloat(req.query.lat);
  const lon = Number.parseFloat(req.query.lon);
  const metarLimit = Math.min(Math.max(Number.parseInt(req.query.metars || '5', 10) || 5, 1), 10);
  const tafLimit = Math.min(Math.max(Number.parseInt(req.query.tafs || '5', 10) || 5, 1), 10);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return res.status(400).json({ error: 'Missing or invalid lat/lon' });
  if (lat < -90 || lat > 90 || lon < -180 || lon > 180) return res.status(400).json({ error: 'lat/lon out of range' });
  const key = responseCacheKey(lat, lon, metarLimit, tafLimit);
  const cached = responseCache.get(key);
  if (cached && cached.expires > Date.now()) {
    res.setHeader('Cache-Control', 'public, max-age=30, stale-while-revalidate=60');
    res.setHeader('X-DroneTogs-Cache', 'nearby-hit');
    return res.json(cached.body);
  }
  try {
    const { mData, tData, sData, metars, tafs } = await buildNearbyBundle(lat, lon, metarLimit, tafLimit);
    const body = { ok: true, version: APP_VERSION, query: { lat, lon, metars: metarLimit, tafs: tafLimit }, generatedAt: nowIso(), cache: { metars: mData.cache, tafs: tData.cache, stations: sData.cache }, sourceUpdatedAt: { metars: mData.fetchedAt, tafs: tData.fetchedAt, stations: sData.fetchedAt }, metars, tafs };
    setBounded(responseCache, key, { body, expires: Date.now() + TTL.nearbyResponse }, LIMITS.responseCacheMax);
    res.setHeader('Cache-Control', 'public, max-age=30, stale-while-revalidate=60');
    res.setHeader('X-DroneTogs-Cache', 'nearby-miss');
    return res.json(body);
  } catch (err) { return res.status(502).json({ error: err?.message || 'Unable to fetch NOAA cache files' }); }
});


app.get('/api/airport-nearby/:id', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const id = normalizeIcao(req.params.id);
  const metarLimit = Math.min(Math.max(Number.parseInt(req.query.metars || '5', 10) || 5, 1), 10);
  const tafLimit = Math.min(Math.max(Number.parseInt(req.query.tafs || '5', 10) || 5, 1), 10);
  if (!/^[A-Z0-9]{3,4}$/.test(id)) return res.status(400).json({ ok: false, version: APP_VERSION, error: 'Enter a valid 4-character airport identifier, such as KJFK or KLAX.' });
  const key = airportResponseCacheKey(id, metarLimit, tafLimit);
  const cached = responseCache.get(key);
  if (cached && cached.expires > Date.now()) {
    res.setHeader('Cache-Control', 'public, max-age=30, stale-while-revalidate=60');
    res.setHeader('X-DroneTogs-Cache', 'airport-hit');
    return res.json(cached.body);
  }
  try {
    const sData = await getStations();
    const station = findStationMeta(sData.items, id);
    if (!station) return res.status(404).json({ ok: false, version: APP_VERSION, error: `Airport ${id} not found in station database.` });
    const { mData, tData, metars, tafs } = await buildAirportNearbyBundle(station, id, metarLimit, tafLimit);
    const body = { ok: true, version: APP_VERSION, query: { airport: id, lat: station.lat, lon: station.lon, metars: metarLimit, tafs: tafLimit }, station, generatedAt: nowIso(), cache: { metars: mData.cache, tafs: tData.cache, stations: sData.cache }, sourceUpdatedAt: { metars: mData.fetchedAt, tafs: tData.fetchedAt, stations: sData.fetchedAt }, metars, tafs };
    setBounded(responseCache, key, { body, expires: Date.now() + TTL.nearbyResponse }, LIMITS.responseCacheMax);
    res.setHeader('Cache-Control', 'public, max-age=30, stale-while-revalidate=60');
    res.setHeader('X-DroneTogs-Cache', 'airport-miss');
    return res.json(body);
  } catch (err) {
    return res.status(502).json({ ok: false, version: APP_VERSION, error: err?.message || 'Airport weather lookup failed' });
  }
});

app.get('/api/weather', async (req, res) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  const raw = req.query.url;
  if (!raw) return res.status(400).send('Missing url parameter');
  let target;
  try {
    target = new URL(Array.isArray(raw) ? raw[0] : raw);
    if (target.protocol !== 'https:') throw new Error('Only HTTPS is allowed');
    if (target.hostname !== 'aviationweather.gov') throw new Error('Only aviationweather.gov allowed');
    if (!target.pathname.startsWith('/api/data/')) throw new Error('Only /api/data endpoints are allowed');
  } catch (err) { return res.status(400).send(err.message || 'Invalid url parameter'); }
  try {
    const text = await fetchWithTimeout(target.toString(), 12_000);
    res.setHeader('Content-Type', 'application/json; charset=utf-8');
    res.setHeader('Cache-Control', target.pathname.includes('/taf') ? 'public, max-age=900' : 'public, max-age=180');
    return res.status(200).send(text);
  } catch (err) { return res.status(502).send(err?.message || 'Weather proxy failed'); }
});

app.get('/api/station/:id', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const id = normalizeIcao(req.params.id);
  try {
    const sData = await getStations();
    const station = sData.items.get(id) || sData.items.get(id.replace(/^K/, '')) || null;
    if (!station) return res.status(404).json({ ok: false, version: APP_VERSION, error: 'Station not found', id });
    return res.json({ ok: true, version: APP_VERSION, id, station });
  } catch (err) { return res.status(502).json({ ok: false, version: APP_VERSION, error: err?.message || 'Station lookup failed' }); }
});

app.use(express.static(__dirname, { extensions: ['html'], maxAge: '6h', setHeaders(res, filePath) { if (filePath.endsWith('index.html')) res.setHeader('Cache-Control', 'no-cache'); } }));
app.get('*', (_req, res) => res.sendFile(path.join(__dirname, 'index.html')));

setInterval(() => {
  pruneExpiredCache(responseCache);
  const now = Date.now();
  for (const [ip, bucket] of rateHits) if (now - bucket.start > LIMITS.rateWindowMs * 2) rateHits.delete(ip);
}, 60_000).unref();

const server = app.listen(PORT, () => {
  console.log(`DroneTogs ${APP_VERSION} running on port ${PORT}`);
  console.log('Health: /health');
  console.log('Ready: /ready');
  console.log('Weather test: /api/test-weather');
  console.log('Nearby test: /api/nearby?lat=40.6413&lon=-73.7781');
  Promise.allSettled([getMetars(), getTafs(), getStations()]).then(results => {
    const ok = results.filter(r => r.status === 'fulfilled').length;
    console.log(`Startup cache warm complete: ${ok}/3 sources ready`);
  });
});
server.keepAliveTimeout = 65_000;
server.headersTimeout = 70_000;
for (const sig of ['SIGTERM', 'SIGINT']) process.on(sig, () => server.close(() => process.exit(0)));

