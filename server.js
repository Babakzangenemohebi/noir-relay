// Zero-dependency HLS proxy relay for NOIR TV (to be deployed on Cloady).
// The NOIR TV site runs in browsers in Iran, where many stream hosts are
// filtered. The site fetches playlists/segments through this relay instead,
// so the browser only ever talks to the relay origin.
//
//   GET /            -> 200 "ok" (health check, used by the Cloady keep-alive)
//   GET /hls?url=.. -> proxy an upstream HLS playlist or segment, rewriting
//                       every playlist URI to the same /hls?url= form so the
//                       browser never fetches a filtered host directly.
//   YouTube (added 2026-12-05) — same /yt/* routes as the Cloudflare worker:
//   GET /yt/search?q=..   -> innertube WEB search, simplified JSON
//   GET /yt/player?videoId=.. -> innertube VISIONOS player (HLS manifest URL)
//   GET /yt/video?url=..  -> byte proxy for *.googlevideo.com (Range ok)
//   GET /yt/thumb?url=..  -> thumbnail proxy (i.ytimg.com / yt3.ggpht.com)
//   GET|POST /yt/api?url=.. -> dumb proxy for YouTube Data API v3
//                               (forwards Authorization, stores nothing)
//
// Only Node built-ins are used (http/https + global fetch). No npm dependencies.
'use strict';

const http = require('http');
const https = require('https');
const { Readable } = require('stream');

const PORT = parseInt(process.env.PORT || '3000', 10);
const MAX_REDIRECTS = 5;
const UPSTREAM_TIMEOUT_MS = 30000;
// Hard deadline for one upstream fetch including redirects: the
// per-request timeout alone does not bound a redirect chain, and a
// hung googlevideo edge would otherwise hold the client forever.
const UPSTREAM_DEADLINE_MS = 45000;

// Short-lived cache for playlist responses: a manifest fetch from
// googlevideo can take 10-30s from this server, and the player asks
// for the same playlist twice in a row (relay race probe, then
// hls.js). Caching the playlist for 60s makes the second fetch
// instant. Only small 200 playlist bodies, never Range responses.
const PLAYLIST_CACHE_TTL_MS = 60000;
const PLAYLIST_CACHE_MAX = 100;
const playlistCache = new Map(); // targetUrl -> { statusCode, headers, body, finalUrl, expiresAt }
function playlistCacheGet(targetUrl) {
  const hit = playlistCache.get(targetUrl);
  if (!hit) return null;
  if (Date.now() > hit.expiresAt) { playlistCache.delete(targetUrl); return null; }
  return hit;
}
function playlistCachePut(targetUrl, entry) {
  if (playlistCache.size >= PLAYLIST_CACHE_MAX) {
    const oldest = playlistCache.keys().next().value;
    if (oldest !== undefined) playlistCache.delete(oldest);
  }
  playlistCache.set(targetUrl, { ...entry, expiresAt: Date.now() + PLAYLIST_CACHE_TTL_MS });
}

const USER_AGENT =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 ' +
  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36';

const CORS_HEADERS = {
  'Access-Control-Allow-Origin': '*',
  'Access-Control-Allow-Headers': 'Range, Content-Type, Authorization',
  'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
  'Access-Control-Expose-Headers': 'Content-Range, Content-Length, Accept-Ranges',
};

function proxify(absoluteUrl) {
  return '/hls?url=' + encodeURIComponent(absoluteUrl);
}

function isPlaylist(urlObj, contentType) {
  if (contentType && contentType.toLowerCase().includes('m3u8')) return true;
  return urlObj.pathname.toLowerCase().endsWith('.m3u8');
}

// Rewrite an HLS playlist body so every URI becomes a proxied /hls?url=
// link, resolved against the playlist's own URL:
//  - bare URI lines (segments and nested playlists)
//  - URI="..." attributes inside tags (#EXT-X-KEY, #EXT-X-MAP, #EXT-X-MEDIA)
// Absolute http(s) URIs are routed through the proxy too, so the browser
// never fetches a filtered host directly. Everything else is left untouched.
function rewritePlaylist(body, playlistUrl) {
  const lines = body.split(/\r?\n/);
  return lines
    .map((line) => {
      const trimmed = line.trim();
      if (!trimmed) return line;
      if (trimmed.startsWith('#')) {
        return line.replace(/URI="([^"]+)"/g, (match, uri) => {
          try {
            return 'URI="' + proxify(new URL(uri, playlistUrl).href) + '"';
          } catch {
            return match;
          }
        });
      }
      try {
        return proxify(new URL(trimmed, playlistUrl).href);
      } catch {
        return line;
      }
    })
    .join('\n');
}

/* ------------------------------------------------------------------ */
/* YouTube (innertube) — mirrors the Cloudflare worker's /yt/* routes */
/* ------------------------------------------------------------------ */

// Public WEB innertube key — the same key youtube.com ships in its pages.
const YT_API_KEY = 'AIzaSyAO_FJ2SlqU8Q4STEHLGCilw_Y9_11qcW8';
const YT_INNERTUBE = 'https://www.youtube.com/youtubei/v1';
const YT_WEB_VERSION = '2.20240111.09.00';
const VISIONOS_UA =
  'Mozilla/5.0 (Macintosh; Intel Mac OS X 15_7_3) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.0 Safari/605.1.15';
const YT_VISIONOS = {
  clientName: 'VISIONOS',
  clientVersion: '1.02',
  deviceMake: 'Apple',
  deviceModel: 'RealityDevice17,1',
  osName: 'visionOS',
  osVersion: '26.5.23O471',
};

// visitorData is an anonymous session id, not a credential. Cached in
// memory for a few hours; refreshed on failure.
let visitorCache = { value: null, fetchedAt: 0 };
const VISITOR_TTL_MS = 4 * 60 * 60 * 1000;

async function getVisitorData(videoId, forceRefresh = false) {
  const now = Date.now();
  if (!forceRefresh && visitorCache.value && now - visitorCache.fetchedAt < VISITOR_TTL_MS) {
    return visitorCache.value;
  }
  const urls = [
    `https://www.youtube.com/embed/${encodeURIComponent(videoId || 'aqz-KE-bpKQ')}?html5=1`,
    `https://www.youtube.com/watch?v=${encodeURIComponent(videoId || 'aqz-KE-bpKQ')}`,
  ];
  for (const pageUrl of urls) {
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 20000);
      const page = await fetch(pageUrl, {
        headers: { 'User-Agent': USER_AGENT, Accept: 'text/html' },
        signal: controller.signal,
      });
      clearTimeout(timer);
      const html = await page.text();
      const m = html.match(/"visitorData":"([^"]+)"/);
      if (m) {
        visitorCache = { value: m[1], fetchedAt: now };
        return m[1];
      }
    } catch {
      // try the next source
    }
  }
  return visitorCache.value;
}

function harvestVisitorData(data) {
  const vd = data && data.responseContext && data.responseContext.visitorData;
  if (typeof vd === 'string' && vd) visitorCache = { value: vd, fetchedAt: Date.now() };
}

async function ytInnertube(endpoint, body, opts = {}) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 20000);
  try {
    const headers = {
      'Content-Type': 'application/json',
      'User-Agent': opts.ua || USER_AGENT,
      'X-YouTube-Client-Name': String(opts.clientName || 1),
      'X-YouTube-Client-Version': opts.clientVersion || YT_WEB_VERSION,
      Origin: 'https://www.youtube.com',
    };
    if (opts.visitorData) headers['X-Goog-Visitor-Id'] = opts.visitorData;
    const res = await fetch(`${YT_INNERTUBE}/${endpoint}?key=${YT_API_KEY}&prettyPrint=false`, {
      method: 'POST',
      headers,
      body: JSON.stringify(body),
      signal: controller.signal,
    });
    if (!res.ok) {
      const text = await res.text().catch(() => '');
      throw new Error(`innertube ${endpoint} HTTP ${res.status}: ${text.slice(0, 200)}`);
    }
    return res.json();
  } finally {
    clearTimeout(timer);
  }
}

function ytTextRuns(obj) {
  return ((obj && obj.runs) || []).map((r) => r.text || '').join('') || (obj && obj.simpleText) || '';
}

function parseSearchResults(data) {
  const videos = [];
  try {
    const sections =
      (data &&
        data.contents &&
        data.contents.twoColumnSearchResultsRenderer &&
        data.contents.twoColumnSearchResultsRenderer.primaryContents &&
        data.contents.twoColumnSearchResultsRenderer.primaryContents.sectionListRenderer &&
        data.contents.twoColumnSearchResultsRenderer.primaryContents.sectionListRenderer.contents) ||
      [];
    for (const sec of sections) {
      const items = (sec && sec.itemSectionRenderer && sec.itemSectionRenderer.contents) || [];
      for (const it of items) {
        const v = it && it.videoRenderer;
        if (!v || !v.videoId) continue;
        const thumbs = (v.thumbnail && v.thumbnail.thumbnails) || [];
        videos.push({
          videoId: v.videoId,
          title: ytTextRuns(v.title),
          channel: ytTextRuns(v.ownerText),
          channelId:
            (v.ownerText &&
              v.ownerText.runs &&
              v.ownerText.runs[0] &&
              v.ownerText.runs[0].navigationEndpoint &&
              v.ownerText.runs[0].navigationEndpoint.browseEndpoint &&
              v.ownerText.runs[0].navigationEndpoint.browseEndpoint.browseId) ||
            '',
          thumbnail: thumbs.length ? thumbs[thumbs.length - 1].url : '',
          duration: (v.lengthText && v.lengthText.simpleText) || '',
          views: (v.viewCountText && v.viewCountText.simpleText) || '',
          published: (v.publishedTimeText && v.publishedTimeText.simpleText) || '',
          isLive: (v.badges || []).some(
            (b) => b.metadataBadgeRenderer && b.metadataBadgeRenderer.label === 'LIVE',
          ),
        });
      }
    }
  } catch {
    // malformed payload -> empty list
  }
  return videos;
}

function parsePlayer(data) {
  const vd = (data && data.videoDetails) || {};
  const sd = (data && data.streamingData) || {};
  const thumbs = (vd.thumbnail && vd.thumbnail.thumbnails) || [];
  return {
    videoId: vd.videoId || '',
    title: vd.title || '',
    author: vd.author || '',
    channelId: vd.channelId || '',
    lengthSeconds: Number(vd.lengthSeconds || 0),
    viewCount: vd.viewCount || '',
    isLive: !!vd.isLiveContent,
    thumbnail: thumbs.length ? thumbs[thumbs.length - 1].url : '',
    playability: (data && data.playabilityStatus && data.playabilityStatus.status) || 'UNKNOWN',
    playabilityReason: (data && data.playabilityStatus && data.playabilityStatus.reason) || '',
    hlsManifestUrl: sd.hlsManifestUrl || '',
    formats: (sd.adaptiveFormats || [])
      .filter((f) => f && f.url)
      .map((f) => ({
        itag: f.itag,
        quality: f.qualityLabel || f.quality || '',
        mimeType: f.mimeType || '',
        width: f.width || 0,
        height: f.height || 0,
        fps: f.fps || 0,
        bitrate: f.bitrate || 0,
        url: f.url,
        isAudio: !f.qualityLabel && String(f.mimeType || '').startsWith('audio/'),
      })),
  };
}

function ytJson(res, data, status = 200) {
  const body = JSON.stringify(data);
  res.writeHead(status, {
    ...CORS_HEADERS,
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
    'Content-Length': Buffer.byteLength(body),
  });
  res.end(body);
}

async function handleYtSearch(reqUrl, req, res) {
  let q = reqUrl.searchParams.get('q') || '';
  if (req.method === 'POST') {
    try {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
      if (body && typeof body.q === 'string') q = body.q;
    } catch {
      // ignore malformed body, fall back to ?q=
    }
  }
  q = q.trim();
  if (!q || q.length > 200) {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Missing or invalid q parameter');
  }
  let data;
  try {
    data = await ytInnertube('search', {
      context: {
        client: { clientName: 'WEB', clientVersion: YT_WEB_VERSION, hl: 'en', gl: 'US' },
        user: { lockedSafetyMode: false },
        request: { useSsl: true },
      },
      query: q,
    });
  } catch (e) {
    return ytJson(res, { error: String((e && e.message) || e) }, 502);
  }
  harvestVisitorData(data);
  return ytJson(res, { videos: parseSearchResults(data) });
}

async function handleYtPlayer(reqUrl, res) {
  const videoId = (reqUrl.searchParams.get('videoId') || '').trim();
  if (!/^[A-Za-z0-9_-]{6,20}$/.test(videoId)) {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Missing or invalid videoId parameter');
  }
  const doPlayer = async (visitorData) => {
    const client = { ...YT_VISIONOS, hl: 'en', gl: 'US' };
    if (visitorData) client.visitorData = visitorData;
    return ytInnertube(
      'player',
      {
        context: {
          client,
          user: { lockedSafetyMode: false },
          request: { useSsl: true },
        },
        contentCheckOk: true,
        racyCheckOk: true,
        videoId,
      },
      { ua: VISIONOS_UA, clientName: 101, clientVersion: '1.02', visitorData },
    );
  };
  let visitorData = await getVisitorData(videoId);
  let data;
  try {
    data = await doPlayer(visitorData);
  } catch (e) {
    return ytJson(res, { error: String((e && e.message) || e) }, 502);
  }
  let parsed = parsePlayer(data);
  if (parsed.playability !== 'OK' || !parsed.hlsManifestUrl) {
    const fresh = await getVisitorData(videoId, true);
    if (fresh && fresh !== visitorData) {
      try {
        data = await doPlayer(fresh);
        parsed = parsePlayer(data);
      } catch {
        // keep the first result
      }
    }
  }
  if (parsed.playability !== 'OK' || !parsed.hlsManifestUrl) {
    return ytJson(
      res,
      { error: 'video not playable', reason: parsed.playabilityReason || parsed.playability, ...parsed },
      502,
    );
  }
  return ytJson(res, parsed);
}

// Stream a byte proxy (video / thumbnail). Streams — never buffers a whole
// video in memory. Host allow-list per route.
async function handleYtStream(reqUrl, req, res, allowedHosts) {
  const target = reqUrl.searchParams.get('url');
  if (!target) {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Missing url parameter');
  }
  let targetUrl;
  try {
    targetUrl = new URL(target);
  } catch {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Bad url');
  }
  if (targetUrl.protocol !== 'https:') {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Only https urls');
  }
  const hostOk = allowedHosts.some(
    (h) => targetUrl.hostname === h || targetUrl.hostname.endsWith('.' + h),
  );
  if (!hostOk) {
    res.writeHead(403, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Host not allowed');
  }
  let upstream;
  try {
    const headers = { 'User-Agent': USER_AGENT, Accept: '*/*' };
    if (req.headers.range) headers.Range = req.headers.range;
    upstream = await fetch(targetUrl.toString(), { headers, redirect: 'follow' });
  } catch {
    res.writeHead(502, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Upstream fetch failed');
  }
  const outHeaders = { ...CORS_HEADERS };
  for (const [k, v] of upstream.headers) {
    const lk = k.toLowerCase();
    if (
      lk === 'content-type' ||
      lk === 'content-length' ||
      lk === 'content-range' ||
      lk === 'accept-ranges' ||
      lk === 'cache-control' ||
      lk === 'expires' ||
      lk === 'last-modified' ||
      lk === 'etag'
    ) {
      outHeaders[k] = v;
    }
  }
  res.writeHead(upstream.status, outHeaders);
  if (upstream.body) {
    Readable.fromWeb(upstream.body).pipe(res);
  } else {
    res.end();
  }
}

// Dumb proxy for YouTube Data API v3 (phase 2: personal feed). Forwards the
// caller's Authorization header and nothing else; stores nothing.
async function handleYtApi(reqUrl, req, res) {
  const target = reqUrl.searchParams.get('url');
  if (!target) {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Missing url parameter');
  }
  let targetUrl;
  try {
    targetUrl = new URL(target);
  } catch {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Bad url');
  }
  if (targetUrl.protocol !== 'https:') {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Only https urls');
  }
  const hostOk =
    targetUrl.hostname === 'www.googleapis.com' || targetUrl.hostname.endsWith('.googleapis.com');
  if (!hostOk) {
    res.writeHead(403, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Host not allowed');
  }
  let upstream;
  try {
    const headers = { 'User-Agent': USER_AGENT };
    if (req.headers.authorization) headers.Authorization = req.headers.authorization;
    if (req.headers['content-type']) headers['Content-Type'] = req.headers['content-type'];
    let body;
    if (req.method === 'POST') {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      body = Buffer.concat(chunks);
    }
    upstream = await fetch(targetUrl.toString(), {
      method: req.method === 'POST' ? 'POST' : 'GET',
      headers,
      body,
      redirect: 'follow',
    });
  } catch {
    res.writeHead(502, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Upstream fetch failed');
  }
  const outHeaders = { ...CORS_HEADERS };
  for (const [k, v] of upstream.headers) {
    const lk = k.toLowerCase();
    if (lk === 'content-type' || lk === 'content-length' || lk === 'cache-control') {
      outHeaders[k] = v;
    }
  }
  res.writeHead(upstream.status, outHeaders);
  if (upstream.body) {
    Readable.fromWeb(upstream.body).pipe(res);
  } else {
    res.end();
  }
}

// Fetch an upstream URL, following redirects (max 5). Resolves with the
// final status, headers, buffered body and final URL after redirects.
// The deadline bounds the WHOLE fetch including redirects: each hop
// gets at most the remaining time, so a hung edge fails fast instead
// of holding the client past every per-hop timeout.
function fetchUpstream(targetUrl, clientRange, redirectsLeft, deadline = Date.now() + UPSTREAM_DEADLINE_MS) {
  return new Promise((resolve, reject) => {
    let urlObj;
    try {
      urlObj = new URL(targetUrl);
    } catch {
      return reject(new Error('bad url'));
    }
    if (urlObj.protocol !== 'http:' && urlObj.protocol !== 'https:') {
      return reject(new Error('only http(s) urls are allowed'));
    }
    const remaining = deadline - Date.now();
    if (remaining <= 0) return reject(new Error('upstream timeout'));
    const lib = urlObj.protocol === 'https:' ? https : http;
    const headers = { 'User-Agent': USER_AGENT, Accept: '*/*' };
    if (clientRange) headers.Range = clientRange;

    // An explicit timer: req.setTimeout() only fires once the socket
    // is assigned AND connected, so a blackholed TCP connect (SYN,
    // no reply — what a bad googlevideo edge does) would hang
    // forever. This timer bounds the whole request including connect
    // and redirect hops, and is cleared on every settle path.
    let settled = false;
    const fail = (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(err);
    };
    const succeed = (value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(value);
    };
    const timer = setTimeout(() => {
      try { req.destroy(new Error('upstream timeout')); } catch { /* already gone */ }
      fail(new Error('upstream timeout'));
    }, remaining);

    const req = lib.request(urlObj, { method: 'GET', headers }, (res) => {
      if (
        [301, 302, 303, 307, 308].includes(res.statusCode) &&
        res.headers.location &&
        redirectsLeft > 0
      ) {
        res.resume(); // drain, then follow
        const next = new URL(res.headers.location, urlObj).href;
        return fetchUpstream(next, clientRange, redirectsLeft - 1, deadline).then(
          succeed,
          fail
        );
      }
      const chunks = [];
      res.on('data', (chunk) => chunks.push(chunk));
      res.on('end', () =>
        succeed({
          statusCode: res.statusCode,
          headers: res.headers,
          body: Buffer.concat(chunks),
          finalUrl: targetUrl,
        })
      );
      res.on('error', fail);
    });
    req.on('error', fail);
    req.end();
  });
}

const server = http.createServer(async (req, res) => {
  try {
    const reqUrl = new URL(req.url, 'http://localhost');

    // CORS preflight (hls.js fetches are simple GETs, but be permissive).
    if (req.method === 'OPTIONS') {
      res.writeHead(204, {
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
        'Access-Control-Allow-Headers': 'Range, Content-Type, Authorization',
        'Access-Control-Max-Age': '86400',
      });
      return res.end();
    }

    if (reqUrl.pathname === '/' && req.method === 'GET') {
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      return res.end('ok');
    }

    // ---- YouTube routes (same contract as the Cloudflare worker) ----
    if (reqUrl.pathname === '/yt/search' && (req.method === 'GET' || req.method === 'POST')) {
      return handleYtSearch(reqUrl, req, res);
    }
    if (reqUrl.pathname === '/yt/player' && req.method === 'GET') {
      return handleYtPlayer(reqUrl, res);
    }
    if (reqUrl.pathname === '/yt/video' && req.method === 'GET') {
      return handleYtStream(reqUrl, req, res, ['googlevideo.com']);
    }
    if (reqUrl.pathname === '/yt/thumb' && req.method === 'GET') {
      return handleYtStream(reqUrl, req, res, ['i.ytimg.com', 'yt3.ggpht.com', 'lh3.googleusercontent.com']);
    }
    if (reqUrl.pathname === '/yt/api' && (req.method === 'GET' || req.method === 'POST')) {
      return handleYtApi(reqUrl, req, res);
    }
    if (reqUrl.pathname.startsWith('/yt/')) {
      res.writeHead(404, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
      return res.end('Unknown yt route');
    }

    if (reqUrl.pathname === '/hls' && req.method === 'GET') {
      const target = reqUrl.searchParams.get('url');
      if (!target) {
        res.writeHead(400, { 'Content-Type': 'text/plain' });
        return res.end('missing url parameter');
      }

      // Serve a cached playlist when we have one (no Range: playlists
      // are always fetched whole). The player asks for the same
      // playlist twice in a row (race probe, then hls.js).
      const useCache = !req.headers.range;
      let upstream = useCache ? playlistCacheGet(target) : null;
      const fromCache = !!upstream;
      const cacheStatus = fromCache ? 'hit' : (useCache ? 'miss' : 'skip');
      if (!upstream) {
        try {
          upstream = await fetchUpstream(target, req.headers.range, MAX_REDIRECTS);
        } catch (err) {
          res.writeHead(502, { 'Content-Type': 'text/plain' });
          return res.end(
            'bad gateway: ' + (err && err.message ? err.message : 'upstream fetch failed')
          );
        }
      }

      const contentType =
        upstream.headers['content-type'] || 'application/octet-stream';
      const outHeaders = {
        'Access-Control-Allow-Origin': '*',
        'Access-Control-Allow-Headers': 'Range, Content-Type',
        'Content-Type': contentType,
        'X-Relay-Cache': cacheStatus,
      };
      // Pass through the headers a player needs for seeking / partial content.
      if (upstream.headers['accept-ranges']) {
        outHeaders['Accept-Ranges'] = upstream.headers['accept-ranges'];
      }
      if (upstream.headers['content-range']) {
        outHeaders['Content-Range'] = upstream.headers['content-range'];
      }
      if (upstream.headers['cache-control']) {
        outHeaders['Cache-Control'] = upstream.headers['cache-control'];
      }

      let body = upstream.body;
      // Rewrite playlists (only on a complete 200 response).
      if (
        upstream.statusCode === 200 &&
        isPlaylist(new URL(upstream.finalUrl), contentType)
      ) {
        body = Buffer.from(
          rewritePlaylist(body.toString('utf8'), upstream.finalUrl),
          'utf8'
        );
        // Cache the raw playlist so the player's second fetch of the
        // same URL is instant (only small bodies).
        if (useCache && !fromCache && upstream.body.length <= 512 * 1024) {
          playlistCachePut(target, upstream);
        }
      }
      outHeaders['Content-Length'] = body.length;

      res.writeHead(upstream.statusCode, outHeaders);
      return res.end(body);
    }

    res.writeHead(404, { 'Content-Type': 'text/plain' });
    return res.end('not found');
  } catch {
    res.writeHead(500, { 'Content-Type': 'text/plain' });
    return res.end('internal error');
  }
});

server.listen(PORT, () => {
  console.log('hls relay listening on port ' + PORT);
});
