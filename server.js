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
//   GET /yt/search?q=..   -> innertube WEB search, simplified JSON (videos + channels)
//   GET /yt/player?videoId=.. -> innertube VISIONOS player (HLS manifest URL)
//   GET /yt/channel?id=UC.. -> channel header + videos + playlists (browse)
//   GET /yt/playlist?id=PL.. -> playlist header + videos (browse VL..)
//   GET /yt/video?url=..  -> byte proxy for *.googlevideo.com (Range ok)
//   GET /yt/thumb?url=..  -> thumbnail proxy (i.ytimg.com / yt3.ggpht.com)
//   GET|POST /yt/api?url=.. -> dumb proxy for YouTube Data API v3
//                               (forwards Authorization, stores nothing)
//   GET|POST /fetch?url=.. -> generic JSON/API proxy for the NOIR TV
//       «دانلود مستقیم» catalogues (Filmju / Donya-ye Serial / Next Movie /
//       9movie only — strict host allow-list; http allowed, Filmju is
//       http-only). Forwards method, body, Content-Type / Authorization /
//       Platform / User-Agent / Accept; passes upstream status + body +
//       Content-Type through, CORS *, no-store. No rewriting, no caching,
//       no stored secrets/tokens. 45s upstream deadline.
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
//
// It must NEVER block /yt/player: on the hosted relays the page fetches
// below can hang or fail per video, and a blocked player call used to
// surface as a bare Cloudflare 502 with no JSON at all. So a player call
// uses whatever is cached (or nothing — VISIONOS tolerates a missing
// visitorData) and a refresh runs in the background.
let visitorCache = { value: null, fetchedAt: 0 };
const VISITOR_TTL_MS = 4 * 60 * 60 * 1000;
let visitorRefreshPromise = null;

async function fetchVisitorDataFromPages(videoId) {
  const now = Date.now();
  const urls = [
    `https://www.youtube.com/embed/${encodeURIComponent(videoId || 'aqz-KE-bpKQ')}?html5=1`,
    `https://www.youtube.com/watch?v=${encodeURIComponent(videoId || 'aqz-KE-bpKQ')}`,
  ];
  for (const pageUrl of urls) {
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 5000);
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

function refreshVisitorDataBackground(videoId) {
  if (visitorRefreshPromise) return;
  visitorRefreshPromise = (async () => {
    try {
      await fetchVisitorDataFromPages(videoId);
    } catch {
      // background only — never throws
    } finally {
      visitorRefreshPromise = null;
    }
  })();
}

function getVisitorData(videoId) {
  const now = Date.now();
  if (visitorCache.value && now - visitorCache.fetchedAt < VISITOR_TTL_MS) {
    return visitorCache.value;
  }
  // Stale or missing: refresh in the background, proceed with what we
  // have (possibly null). Never await the page fetches here.
  refreshVisitorDataBackground(videoId);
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

function mapVideoRenderer(v) {
  if (!v || !v.videoId) return null;
  const thumbs = (v.thumbnail && v.thumbnail.thumbnails) || [];
  return {
    videoId: v.videoId,
    title: ytTextRuns(v.title),
    channel: ytTextRuns(v.ownerText || v.shortBylineText),
    channelId:
      ((v.ownerText || v.shortBylineText) &&
        (v.ownerText || v.shortBylineText).runs &&
        (v.ownerText || v.shortBylineText).runs[0] &&
        (v.ownerText || v.shortBylineText).runs[0].navigationEndpoint &&
        (v.ownerText || v.shortBylineText).runs[0].navigationEndpoint.browseEndpoint &&
        (v.ownerText || v.shortBylineText).runs[0].navigationEndpoint.browseEndpoint.browseId) ||
      v.channelId ||
      '',
    thumbnail: thumbs.length ? thumbs[thumbs.length - 1].url : '',
    duration: (v.lengthText && v.lengthText.simpleText) || '',
    views: (v.viewCountText && v.viewCountText.simpleText) || '',
    published: (v.publishedTimeText && v.publishedTimeText.simpleText) || '',
    isLive: (v.badges || []).some(
      (b) => b.metadataBadgeRenderer && b.metadataBadgeRenderer.label === 'LIVE',
    ),
  };
}

function mapChannelRenderer(c) {
  if (!c || !c.channelId) return null;
  const thumbs = (c.thumbnail && c.thumbnail.thumbnails) || [];
  // NOTE (verified live 2026-12-08): YouTube's current WEB search puts
  // the @handle in subscriberCountText and the subscriber count in
  // videoCountText — the field names no longer match their contents.
  return {
    channelId: c.channelId,
    title: ytTextRuns(c.title),
    handle: ytTextRuns(c.subscriberCountText),
    avatar: thumbs.length ? thumbs[thumbs.length - 1].url : '',
    subscribers: ytTextRuns(c.videoCountText),
    description: ytTextRuns(c.descriptionSnippet),
    verified: (c.badges || []).some(
      (b) =>
        b.metadataBadgeRenderer &&
        (b.metadataBadgeRenderer.style === 'BADGE_STYLE_TYPE_VERIFIED' ||
          b.metadataBadgeRenderer.tooltip === 'Verified'),
    ),
  };
}

function mapPlaylistRenderer(p) {
  if (!p || !p.playlistId) return null;
  const thumbs =
    (p.thumbnails && p.thumbnails[0] && p.thumbnails[0].thumbnails) ||
    (p.thumbnail && p.thumbnail.thumbnails) ||
    [];
  return {
    playlistId: p.playlistId,
    title: ytTextRuns(p.title),
    channel: ytTextRuns(p.shortBylineText),
    channelId:
      (p.shortBylineText &&
        p.shortBylineText.runs &&
        p.shortBylineText.runs[0] &&
        p.shortBylineText.runs[0].navigationEndpoint &&
        p.shortBylineText.runs[0].navigationEndpoint.browseEndpoint &&
        p.shortBylineText.runs[0].navigationEndpoint.browseEndpoint.browseId) ||
      '',
    thumbnail: thumbs.length ? thumbs[thumbs.length - 1].url : '',
    videoCount: ytTextRuns(p.videoCountText),
  };
}

// YouTube's current channel-tab shape: items are lockupViewModel
// (not videoRenderer). contentType tells videos from playlists.
// Verified live 2026-12-08 against BBC Earth.
function lockupSources(img) {
  const tvm = img && img.thumbnailViewModel;
  if (tvm && tvm.image && Array.isArray(tvm.image.sources) && tvm.image.sources.length) {
    return tvm.image.sources;
  }
  const ctv = img && img.collectionThumbnailViewModel;
  const pt =
    ctv &&
    ctv.primaryThumbnail &&
    ctv.primaryThumbnail.thumbnailViewModel &&
    ctv.primaryThumbnail.thumbnailViewModel.image;
  if (pt && Array.isArray(pt.sources) && pt.sources.length) return pt.sources;
  return [];
}

function mapLockupViewModel(lv, channelTitle) {
  if (!lv || !lv.contentId) return null;
  const sources = lockupSources(lv.contentImage);
  const thumb = sources.length ? sources[sources.length - 1].url : '';
  const md = (lv.metadata && lv.metadata.lockupMetadataViewModel) || {};
  const title = (md.title && md.title.content) || '';
  const rows =
    (md.metadata &&
      md.metadata.contentMetadataViewModel &&
      md.metadata.contentMetadataViewModel.metadataRows) ||
    [];
  const texts = (((rows[0] || {}).metadataParts) || [])
    .map((p) => (p.text && p.text.content) || '')
    .filter(Boolean);
  // Video duration lives in the thumbnail's bottom overlay badge.
  let duration = '';
  const tvm = (lv.contentImage && lv.contentImage.thumbnailViewModel) || {};
  for (const o of tvm.overlays || []) {
    const badges = (o.thumbnailBottomOverlayViewModel && o.thumbnailBottomOverlayViewModel.badges) || [];
    for (const b of badges) {
      const t = b.thumbnailBadgeViewModel && b.thumbnailBadgeViewModel.text;
      if (typeof t === 'string' && /^\d+:\d+/.test(t)) duration = t;
    }
  }
  // Playlist size lives in the collection thumbnail's overlay badge.
  let videoCount = '';
  const ctv = (lv.contentImage && lv.contentImage.collectionThumbnailViewModel) || {};
  const pt = (ctv.primaryThumbnail && ctv.primaryThumbnail.thumbnailViewModel) || {};
  for (const o of pt.overlays || []) {
    const badges =
      (o.thumbnailOverlayBadgeViewModel && o.thumbnailOverlayBadgeViewModel.thumbnailBadges) || [];
    for (const b of badges) {
      const t = b.thumbnailBadgeViewModel && b.thumbnailBadgeViewModel.text;
      if (typeof t === 'string' && /video/i.test(t)) videoCount = t;
    }
  }
  if (lv.contentType === 'LOCKUP_CONTENT_TYPE_PLAYLIST' || videoCount) {
    return {
      kind: 'playlist',
      playlistId: lv.contentId,
      title,
      channel: channelTitle || '',
      thumbnail: thumb,
      videoCount: videoCount || texts.join(' • '),
    };
  }
  return {
    kind: 'video',
    videoId: lv.contentId,
    title,
    channel: channelTitle || '',
    thumbnail: thumb,
    duration,
    views: texts[0] || '',
    published: texts[1] || '',
  };
}

// Collect videoRenderer / playlistRenderer / lockupViewModel items
// anywhere under `node` (channel tabs nest them in grid / richGrid /
// shelf renderers in varying shapes). Depth-bounded; the caller dedups
// and caps the result.
function collectBrowseItems(node, out, depth = 0) {
  if (!node || depth > 20) return;
  if (Array.isArray(node)) {
    for (const el of node) collectBrowseItems(el, out, depth + 1);
    return;
  }
  if (typeof node !== 'object') return;
  const v = node.videoRenderer || node.gridVideoRenderer;
  if (v && v.videoId) {
    const m = mapVideoRenderer(v);
    if (m) out.videos.push(m);
  }
  const pv = node.playlistVideoRenderer;
  if (pv && pv.videoId) {
    const m = mapVideoRenderer(pv);
    if (m) out.videos.push(m);
  }
  const p = node.playlistRenderer || node.gridPlaylistRenderer;
  if (p && p.playlistId) {
    const m = mapPlaylistRenderer(p);
    if (m) out.playlists.push(m);
  }
  const lv = node.lockupViewModel;
  if (lv && lv.contentId) {
    const m = mapLockupViewModel(lv, out.channelTitle || '');
    if (m) {
      if (m.kind === 'playlist') out.playlists.push(m);
      else out.videos.push(m);
    }
  }
  for (const k of Object.keys(node)) {
    if (
      k === 'videoRenderer' ||
      k === 'gridVideoRenderer' ||
      k === 'playlistVideoRenderer' ||
      k === 'playlistRenderer' ||
      k === 'gridPlaylistRenderer' ||
      k === 'lockupViewModel'
    ) {
      continue;
    }
    collectBrowseItems(node[k], out, depth + 1);
  }
}

function dedupBy(list, key) {
  const seen = new Set();
  return list.filter((it) => {
    const k = it && it[key];
    if (!k || seen.has(k)) return false;
    seen.add(k);
    return true;
  });
}

function pickThumb(thumbsObj) {
  const thumbs = (thumbsObj && thumbsObj.thumbnails) || [];
  return thumbs.length ? thumbs[thumbs.length - 1].url : '';
}

function parseSearchResults(data) {
  const videos = [];
  const channels = [];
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
        const vm = mapVideoRenderer(it && it.videoRenderer);
        if (vm) videos.push(vm);
        const cm = mapChannelRenderer(it && it.channelRenderer);
        if (cm) channels.push(cm);
      }
    }
  } catch {
    // malformed payload -> empty list
  }
  return { videos, channels };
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
  const parsed = parseSearchResults(data);
  return ytJson(res, { videos: parsed.videos, channels: parsed.channels });
}

function ytBrowseContext() {
  return {
    context: {
      client: { clientName: 'WEB', clientVersion: YT_WEB_VERSION, hl: 'en', gl: 'US' },
      user: { lockedSafetyMode: false },
      request: { useSsl: true },
    },
  };
}

// Channel page: header + the channel's videos and playlists.
// The header now ships as pageHeaderRenderer (not c4TabbedHeaderRenderer),
// and the Videos / Playlists tab params are read from the channel's own
// tab endpoints — hardcoding them broke when YouTube changed them
// (the old params now answer 400). One failing tab must not break the
// others.
function tabParams(headData, title, fallback) {
  const tabs =
    (headData &&
      headData.contents &&
      headData.contents.twoColumnBrowseResultsRenderer &&
      headData.contents.twoColumnBrowseResultsRenderer.tabs) ||
    [];
  for (const t of tabs) {
    const tr = t && t.tabRenderer;
    if (tr && tr.title === title) {
      const p =
        tr.endpoint && tr.endpoint.browseEndpoint && tr.endpoint.browseEndpoint.params;
      if (typeof p === 'string' && p) return p;
    }
  }
  return fallback;
}

function parseChannelHeader(headData) {
  const meta = (headData.metadata && headData.metadata.channelMetadataRenderer) || {};
  const oldHeader = (headData.header && headData.header.c4TabbedHeaderRenderer) || {};
  const vm =
    (headData.header &&
      headData.header.pageHeaderRenderer &&
      headData.header.pageHeaderRenderer.content &&
      headData.header.pageHeaderRenderer.content.pageHeaderViewModel) ||
    {};
  const sources =
    (vm.image &&
      vm.image.decoratedAvatarViewModel &&
      vm.image.decoratedAvatarViewModel.avatar &&
      vm.image.decoratedAvatarViewModel.avatar.avatarViewModel &&
      vm.image.decoratedAvatarViewModel.avatar.avatarViewModel.image &&
      vm.image.decoratedAvatarViewModel.avatar.avatarViewModel.image.sources) ||
    [];
  const rows =
    (vm.metadata &&
      vm.metadata.contentMetadataViewModel &&
      vm.metadata.contentMetadataViewModel.metadataRows) ||
    [];
  const rowText = (i, j) => {
    const row = rows[i] || {};
    const p = (row.metadataParts || [])[j] || {};
    return (
      (p.text && p.text.content) ||
      (p.avatarStack &&
        p.avatarStack.avatarStackViewModel &&
        p.avatarStack.avatarStackViewModel.text &&
        p.avatarStack.avatarStackViewModel.text.content) ||
      ''
    );
  };
  const desc =
    (vm.description &&
      vm.description.descriptionPreviewViewModel &&
      vm.description.descriptionPreviewViewModel.description &&
      vm.description.descriptionPreviewViewModel.description.content) ||
    '';
  return {
    title:
      (vm.title && vm.title.dynamicTextViewModel && vm.title.dynamicTextViewModel.text && vm.title.dynamicTextViewModel.text.content) ||
      ytTextRuns(meta.title) ||
      ytTextRuns(oldHeader.title),
    handle:
      rowText(0, 0) ||
      String(meta.vanityChannelUrl || '').replace(/^https?:\/\/(www\.)?youtube\.com\//, ''),
    avatar:
      (sources.length ? sources[sources.length - 1].url : '') ||
      pickThumb(meta.avatar) ||
      pickThumb(oldHeader.avatar),
    subscribers: rowText(1, 0) || ytTextRuns(oldHeader.subscriberCountText),
    videoCount: rowText(1, 1),
    description: desc || ytTextRuns(meta.description),
  };
}

async function handleYtChannel(reqUrl, res) {
  const id = (reqUrl.searchParams.get('id') || '').trim();
  if (!/^UC[A-Za-z0-9_-]{22}$/.test(id)) {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Missing or invalid channel id');
  }
  const base = ytBrowseContext();
  let headData;
  try {
    headData = await ytInnertube('browse', { ...base, browseId: id });
  } catch (e) {
    return ytJson(res, { error: String((e && e.message) || e) }, 502);
  }
  harvestVisitorData(headData);
  const videosParams = tabParams(headData, 'Videos', 'EgZ2aWRlb3PyBgQKAjoA');
  const playlistsParams = tabParams(headData, 'Playlists', 'EglwbGF5bGlzdHPyBgoKCEIGCgIQaCIA');
  const [vids, pls] = await Promise.allSettled([
    ytInnertube('browse', { ...base, browseId: id, params: videosParams }),
    ytInnertube('browse', { ...base, browseId: id, params: playlistsParams }),
  ]);
  const out = { videos: [], playlists: [] };
  const headerInfo = parseChannelHeader(headData);
  out.channelTitle = headerInfo.title;
  if (vids.status === 'fulfilled') collectBrowseItems(vids.value, out);
  if (pls.status === 'fulfilled') collectBrowseItems(pls.value, out);
  return ytJson(res, {
    channelId: id,
    ...headerInfo,
    videos: dedupBy(out.videos, 'videoId').slice(0, 60),
    playlists: dedupBy(out.playlists, 'playlistId').slice(0, 60),
  });
}

// Find an innertube continuation token anywhere in a browse response
// (the playlist list paginates: first page + continuation pages).
function findContinuationToken(node, depth = 0) {
  if (!node || depth > 12) return null;
  if (Array.isArray(node)) {
    for (const el of node) {
      const t = findContinuationToken(el, depth + 1);
      if (t) return t;
    }
    return null;
  }
  if (typeof node !== 'object') return null;
  if (node.continuationCommand && typeof node.continuationCommand.token === 'string') {
    return node.continuationCommand.token;
  }
  for (const k of Object.keys(node)) {
    const t = findContinuationToken(node[k], depth + 1);
    if (t) return t;
  }
  return null;
}

function parsePlaylistHeader(data) {
  const meta = (data.metadata && data.metadata.playlistMetadataRenderer) || {};
  const pageHeader = (data.header && data.header.pageHeaderRenderer) || {};
  const vm = (pageHeader.content && pageHeader.content.pageHeaderViewModel) || {};
  const old = (data.header && data.header.playlistHeaderRenderer) || {};
  const rows =
    (vm.metadata &&
      vm.metadata.contentMetadataViewModel &&
      vm.metadata.contentMetadataViewModel.metadataRows) ||
    [];
  // A metadata part's text can sit at part.text.content — or, when the
  // part carries an avatar, at part.avatarStack.avatarStackViewModel.text.
  const partText = (p) =>
    (p && p.text && p.text.content) ||
    (p && p.avatarStack && p.avatarStack.avatarStackViewModel && p.avatarStack.avatarStackViewModel.text && p.avatarStack.avatarStackViewModel.text.content) ||
    '';
  const rowText = (i, j) => {
    const row = rows[i] || {};
    return partText((row.metadataParts || [])[j] || {});
  };
  let videoCount = '';
  for (const r of rows) {
    for (const p of r.metadataParts || []) {
      const t = partText(p);
      if (/video/i.test(t)) videoCount = t;
    }
  }
  const ownerRaw = rowText(0, 0) || ytTextRuns(old.ownerText);
  return {
    title:
      (vm.title &&
        vm.title.dynamicTextViewModel &&
        vm.title.dynamicTextViewModel.text &&
        vm.title.dynamicTextViewModel.text.content) ||
      pageHeader.pageTitle ||
      ytTextRuns(meta.title) ||
      ytTextRuns(old.title),
    owner: ownerRaw.replace(/^by\s+/i, ''),
    videoCount: videoCount || ytTextRuns(old.numVideosText),
    description: ytTextRuns(meta.description),
  };
}

// Playlist page: the playlist's videos (browseId VL<playlistId>).
// The first page holds only the first video; the rest come from
// continuation pages (up to 3 extra pages, ~100 videos).
async function handleYtPlaylist(reqUrl, res) {
  const id = (reqUrl.searchParams.get('id') || '').trim();
  if (!/^[A-Za-z0-9_-]{10,50}$/.test(id)) {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Missing or invalid playlist id');
  }
  let data;
  try {
    data = await ytInnertube('browse', { ...ytBrowseContext(), browseId: 'VL' + id });
  } catch (e) {
    return ytJson(res, { error: String((e && e.message) || e) }, 502);
  }
  harvestVisitorData(data);
  const headerInfo = parsePlaylistHeader(data);
  const out = { videos: [], playlists: [] };
  out.channelTitle = headerInfo.owner;
  collectBrowseItems(data, out);
  let token = findContinuationToken(data);
  let pages = 0;
  while (token && pages < 3) {
    pages++;
    let cont;
    try {
      cont = await ytInnertube('browse', { ...ytBrowseContext(), continuation: token });
    } catch {
      break;
    }
    collectBrowseItems(cont, out);
    token = findContinuationToken(cont);
  }
  return ytJson(res, {
    playlistId: id,
    ...headerInfo,
    videos: dedupBy(out.videos, 'videoId').slice(0, 100),
  });
}

async function handleYtPlayer(reqUrl, res) {
  const videoId = (reqUrl.searchParams.get('videoId') || '').trim();
  if (!/^[A-Za-z0-9_-]{6,20}$/.test(videoId)) {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Missing or invalid videoId parameter');
  }
  // The handler must ALWAYS answer with JSON: a dropped connection
  // surfaces to the TV as a bare Cloudflare 502 and the site cannot
  // retry it. So the whole body runs under a ~20s deadline that answers
  // {"error":"player timeout"} if anything hangs, and every send goes
  // through safeJson (single response, never throws).
  //
  // NOTE (verified 2026-12-09): the Cloudflare-fronted Node relays
  // (Altare, Enzonic) NEVER deliver a 5xx body to the client — any 5xx
  // status from the origin is replaced by Cloudflare's generic HTML
  // 502 page (a 404 passes through, a 502 does not). So player
  // failures ride on HTTP 200 + {"error":...} instead of 502: the
  // site reads the JSON reason and retries, instead of seeing a bare
  // dropped connection it cannot retry.
  let responded = false;
  const safeJson = (data, status = 200) => {
    if (responded) return;
    responded = true;
    try {
      ytJson(res, data, status);
    } catch {
      try {
        res.end();
      } catch {}
    }
  };
  const deadline = setTimeout(() => safeJson({ error: 'player timeout' }, 200), 20000);
  try {
    await runYtPlayer(videoId, safeJson);
  } catch (e) {
    safeJson({ error: String((e && e.message) || e) }, 200);
  } finally {
    clearTimeout(deadline);
  }
}

// Innertube player clients, tried in order. VISIONOS is the one that
// returns a plain HLS manifest; WEB and iOS are fallbacks — a datacenter
// IP can get a refusal from one client while another still answers.
const YT_IOS_UA =
  'Mozilla/5.0 (iPhone; CPU iPhone OS 17_7 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1';
const YT_PLAYER_CLIENTS = [
  { client: YT_VISIONOS, ua: VISIONOS_UA, clientName: 101, clientVersion: '1.02' },
  {
    client: { clientName: 'WEB', clientVersion: YT_WEB_VERSION },
    ua: USER_AGENT,
    clientName: 1,
    clientVersion: YT_WEB_VERSION,
  },
  {
    client: {
      clientName: 'IOS',
      clientVersion: '19.09.3',
      deviceMake: 'Apple',
      deviceModel: 'iPhone16,2',
      osName: 'iOS',
      osVersion: '17.7.1',
    },
    ua: YT_IOS_UA,
    clientName: 5,
    clientVersion: '19.09.3',
  },
];

async function runYtPlayer(videoId, safeJson) {
  const doPlayer = async (visitorData, spec) => {
    const client = { ...spec.client, hl: 'en', gl: 'US' };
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
      { ua: spec.ua, clientName: spec.clientName, clientVersion: spec.clientVersion, visitorData },
    );
  };
  let visitorData = getVisitorData(videoId);
  if (!visitorData) {
    // Cold start: most videos need a visitorData — without one YouTube
    // 400s the player call on every client (verified locally: the first
    // call after a restart failed, the second — cache warm — worked).
    // Wait briefly for the background refresh; bounded, so the 20s
    // handler deadline still holds. If it never lands, proceed with
    // null and let the site retry the next round.
    const started = Date.now();
    while (!visitorCache.value && Date.now() - started < 6000) {
      await new Promise((r) => setTimeout(r, 200));
    }
    visitorData = visitorCache.value;
  }
  let lastParsed = null;
  let lastError = '';
  for (const spec of YT_PLAYER_CLIENTS) {
    let data;
    try {
      data = await doPlayer(visitorData, spec);
      harvestVisitorData(data);
    } catch (e) {
      lastError = String((e && e.message) || e);
      continue;
    }
    const parsed = parsePlayer(data);
    lastParsed = parsed;
    if (parsed.playability === 'OK' && parsed.hlsManifestUrl) {
      return safeJson(parsed);
    }
    lastError = parsed.playabilityReason || parsed.playability || 'no hls manifest';
  }
  // Player failures ride on HTTP 200 + {"error":...} (see the note in
  // handleYtPlayer): a 5xx from the origin is replaced by Cloudflare's
  // generic HTML 502 page on the Node relays, so the site would never
  // see the JSON reason.
  return safeJson(
    { error: 'video not playable', reason: lastError, ...(lastParsed || {}) },
    200,
  );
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

/* ------------------------------------------------------------------ */
/* Generic catalogue proxy — /fetch (added 2026-12-09)                */
/*                                                                    */
/* Same contract as the Cloudflare worker's handleFetch: a generic    */
/* JSON/API proxy for the NOIR TV «دانلود مستقیم» section's four      */
/* catalogue sources. Allowlist is STRICT (exact host or subdomain).  */
/* Filmju is http-only, so http: is allowed here (unlike /yt/*).     */
/* ------------------------------------------------------------------ */

const FETCH_HOSTS = [
  'downloadfilesdirectlinktest.ir',
  'donya-api.top',
  'mihan-cdn.com',
  '9movie.info',
];

function fetchHostOk(hostname) {
  return FETCH_HOSTS.some((h) => hostname === h || hostname.endsWith('.' + h));
}

async function handleFetch(reqUrl, req, res) {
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
  if (targetUrl.protocol !== 'http:' && targetUrl.protocol !== 'https:') {
    res.writeHead(400, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Only http(s) urls');
  }
  if (!fetchHostOk(targetUrl.hostname)) {
    res.writeHead(403, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Host not allowed');
  }
  let upstream;
  try {
    const headers = {};
    for (const name of ['content-type', 'authorization', 'platform', 'user-agent', 'accept']) {
      const v = req.headers[name];
      if (v) headers[name] = v;
    }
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
      signal: AbortSignal.timeout(45000),
    });
  } catch {
    res.writeHead(502, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
    return res.end('Upstream fetch failed');
  }
  const outHeaders = { ...CORS_HEADERS, 'Cache-Control': 'no-store' };
  const ct = upstream.headers.get('content-type');
  if (ct) outHeaders['Content-Type'] = ct;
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
      return await handleYtSearch(reqUrl, req, res);
    }
    if (reqUrl.pathname === '/yt/player' && req.method === 'GET') {
      return await handleYtPlayer(reqUrl, res);
    }
    if (reqUrl.pathname === '/yt/channel' && req.method === 'GET') {
      return await handleYtChannel(reqUrl, res);
    }
    if (reqUrl.pathname === '/yt/playlist' && req.method === 'GET') {
      return await handleYtPlaylist(reqUrl, res);
    }
    if (reqUrl.pathname === '/yt/video' && req.method === 'GET') {
      return await handleYtStream(reqUrl, req, res, ['googlevideo.com']);
    }
    if (reqUrl.pathname === '/yt/thumb' && req.method === 'GET') {
      return await handleYtStream(reqUrl, req, res, ['i.ytimg.com', 'yt3.ggpht.com', 'lh3.googleusercontent.com']);
    }
    if (reqUrl.pathname === '/yt/api' && (req.method === 'GET' || req.method === 'POST')) {
      return await handleYtApi(reqUrl, req, res);
    }
    if (reqUrl.pathname.startsWith('/yt/')) {
      res.writeHead(404, { 'Content-Type': 'text/plain', ...CORS_HEADERS });
      return res.end('Unknown yt route');
    }

    // ---- Generic catalogue proxy (download sources) ----
    if (reqUrl.pathname === '/fetch' && (req.method === 'GET' || req.method === 'POST')) {
      return await handleFetch(reqUrl, req, res);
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
    // A handler rejection used to escape (plain `return handler(...)`
    // does not await), killing the response with no body — the bare
    // Cloudflare 502 the TV saw. Now every rejection lands here and
    // still answers JSON.
    try {
      if (!res.headersSent) {
        res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8', ...CORS_HEADERS });
        res.end(JSON.stringify({ error: 'internal error' }));
      } else {
        res.end();
      }
    } catch {}
  }
});

server.listen(PORT, () => {
  console.log('hls relay listening on port ' + PORT);
});
