# noir-relay

Zero-dependency Node.js relay for the NOIR TV website. It lets the site play
TV channels and YouTube whose hosts are filtered in Iran: the browser fetches
everything through this relay and never contacts the filtered host directly.

## Endpoints

- `GET /` — health check, returns `200 ok`.
- `GET /hls?url=<urlencoded stream URL>` — proxies an upstream HLS playlist
  or media segment, rewriting every URI in a playlist to the same
  `/hls?url=` form. Range passthrough, CORS `*`.
- `GET /yt/search?q=<query>` — YouTube search via the WEB innertube client.
- `GET /yt/player?videoId=<id>` — YouTube player via the VISIONOS innertube
  client (returns `hlsManifestUrl` + adaptive formats).
- `GET /yt/video?url=<googlevideo URL>` — byte proxy for `*.googlevideo.com`
  (Range passthrough).
- `GET /yt/thumb?url=<thumbnail URL>` — thumbnail proxy.
- `GET|POST /yt/api?url=<googleapis URL>` — dumb proxy for YouTube Data API
  v3 (forwards `Authorization`, stores nothing).
- `GET|POST /fetch?url=<target URL>` — generic JSON/API proxy for the NOIR TV
  «دانلود مستقیم» catalogues (Filmju / Donya-ye Serial / Next Movie /
  9movie only — strict host allow-list; `http` allowed, Filmju is
  http-only). Forwards method, body, `Content-Type` / `Authorization` /
  `Platform` / `User-Agent` / `Accept`; passes upstream status + body +
  `Content-Type` through, CORS `*`, `no-store`. No rewriting, no caching,
  no stored secrets/tokens. 45s upstream deadline.

No secrets, cookies or tokens are stored in this server. The YouTube
innertube key in `server.js` is the public WEB client key that youtube.com
itself ships in its pages.

## Run locally

```sh
PORT=3100 node server.js
curl http://localhost:3100/
curl "http://localhost:3100/hls?url=https%3A%2F%2Ftest-streams.mux.dev%2Fx36xhzz%2Fx36xhzz.m3u8"
```

## Deploy on Altare

Docker app, image `node:20-alpine`, port `3000`, env `PORT=3000`, start
command fetches this file and runs it (no build step, no dependencies):

```sh
altr docker create noir-relay node:20-alpine --location nl-ams \
  --memory 256 --cpu 10 --disk 1024 --port 3000 -e PORT=3000 \
  --command "sh -c 'mkdir -p /app && wget -qO /app/server.js https://raw.githubusercontent.com/Babakzangenemohebi/noir-relay/main/server.js && exec node /app/server.js'"
```

Live at `https://noir-relay.go.altare.global`. The NOIR TV site lists it in
`config.js` (`NAVAR_HLS_RELAYS`) after the Cloudflare relay.
