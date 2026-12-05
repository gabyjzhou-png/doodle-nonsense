# Doodle Nonsense — standalone edition with online rooms

The pass-and-play drawing party game, packaged as a small Node.js app you can
host anywhere. One phone in the room still works exactly like the original —
and now friends can also join a private online room from their own phones.

## The game

3–10 players. Each round, one player is the guesser; everyone else gets a
secret 5-word sentence (describing word / who / did what / which way / where)
and takes turns drawing it — two laps — onto one shared picture. Words are
paired between drawers, so no word belongs to more than two people. Then the
picture is revealed with a replay, the guesser rebuilds the sentence on five
reels, and points flow: 1 point per correct word to the guesser and to each
drawer who owned that word, plus a +2 battle bonus (shared on ties).

## Two modes

- **Play in the room** — the original local pass-and-play game on one device.
  Fully self-contained: no server interaction beyond loading the page, no
  auto-save (only sound/music preferences persist).
- **Play online** — create a room, share the 5-letter code, friends join from
  their own phones. The server is authoritative:
  - Each drawer's prompt is sent **only to that player's device**.
  - Drawing streams live to the other drawers — the **guesser sees a waiting
    screen only** (no canvas, no prompts) until the reveal.
  - While waiting, players scribble on a **side doodle pad** (visible live to
    other waiting players, never touching the main picture), tap **doodle
    stamps** (star, heart, squiggle, smiley, spiral, bolt), and **tap "Send my
    doodle"** to ship their doodle to the room, where it pops in as a little
    floating sticker on the other players' screens.
  - Duplicate names in a room are rejected; a player who disconnects mid-game
    is skipped; if the host drops, the next player becomes host; idle rooms
    are cleaned up after ~30 minutes.

## Run it locally

```bash
npm install
npm start            # PORT env var respected, default 3000
```

Open http://localhost:3000 — try online mode with the same page in three
browser tabs (or your phone on the same Wi-Fi via your computer's LAN IP).

## Tests

```bash
npm test
```

Spawns the server on a test port and runs scripted WebSocket clients through
a full round: prompt privacy, guesser stroke-blindness, side-doodle sending,
and scoring.

## Deploy (needs WebSockets + a persistent process — NOT static hosting)

### Render (free tier available)

1. Push this folder to a GitHub repo.
2. On render.com: **New → Web Service**, connect the repo.
3. Build command: `npm install` — Start command: `npm start`.
4. Render sets `PORT` automatically; the server already respects it.
5. Pick the free instance type to start. (Free instances spin down when idle;
   the first visit after a nap takes ~30 s to wake.)

### Railway

1. Push to GitHub, then on railway.app: **New Project → Deploy from GitHub**.
2. Railway detects Node, runs `npm install`, and starts `npm start`.
3. Add a public domain under the service's **Settings → Networking**.

### Fly.io

```bash
fly launch        # accept the Node defaults; creates fly.toml + Dockerfile flow
fly deploy
```

Make sure the app is configured as a single always-on machine (WebSockets
need the connection to stay pinned to the one process; this server keeps
rooms in memory).

## Files

- `server.js` — HTTP static server + authoritative WebSocket room/game logic
  (only runtime dependency: `ws`).
- `public/index.html` — the full game client (local mode + online mode).
- `test/room-test.js` — scripted end-to-end room test.
