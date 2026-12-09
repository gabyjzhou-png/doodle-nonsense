'use strict';
/*
 * Doodle Nonsense — standalone server.
 * Serves the static client from ./public over HTTP and hosts authoritative
 * online game rooms over WebSocket (the `ws` package is the only dependency).
 *
 * Room protocol (JSON messages):
 *   client -> server:
 *     {type:'create', name, rounds, difficulty}  create a room, become host
 *     {type:'join', code, name}            join an existing room
 *     {type:'start'}                       host starts the game (3-10 players)
 *     {type:'stroke', op}                  active drawer streams a canvas op
 *     {type:'undo'} / {type:'clearMine'}   bounded to the current turn
 *     {type:'done'}                        active drawer ends their turn early
 *     {type:'sideStroke', op}              free scribble on a waiting player's side pad
 *     {type:'sideStamp', stamp}            one-tap doodle stamp on the side pad
 *     {type:'sendDoodle', ops}             tap-to-send: ship your side-pad doodle to the room
 *     {type:'guess', picks:[4 words]}      guesser submits a rebuilt sentence
 *     {type:'extend'} / {type:'endNow'}    escape hatches on the results screen (host)
 *     {type:'nextRound'}                   host advances from results
 *     {type:'leave'}
 *   server -> client:
 *     {type:'room', code, youId, hostId, players:[{id,name,connected}], phase}
 *     {type:'prompt', words:[...]}         PRIVATE: sent only to that drawer's socket
 *     {type:'turn', ...}                   whose turn, deadlines, phase info
 *     {type:'stroke', op, by}              relayed to drawers/spectators, NEVER the guesser
 *     {type:'canvasSync', turns}           full op history (late join / reveal)
 *     {type:'reveal', turns, guessOptions} everyone gets the finished picture + replay data
 *     {type:'sideStroke'|'sideStamp', ...} relayed between waiting players
 *     {type:'doodleSticker', from, name, ops}  a tapped/sent doodle pops in as a sticker
 *     {type:'score', ...}                  scoring update after a guess
 *     {type:'gameOver', scores, winners}
 *     {type:'error', message}
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');
const IDLE_MS = 30 * 60 * 1000; // rooms cleaned up after ~30 min inactivity

/* ---------------- word pools (mirrored from the local game) ----------------
 * Five components are generated per prompt, then 'prep' + 'where' are
 * merged into one phrase, so a prompt has 4 guessable parts. Difficulty
 * tiers: 'easy' is a simple subset of each pool, 'normal' is the pool,
 * 'tricky' is the pool plus the weirder 'extra' words. */
const SLOTS = [
  { k: 'adj', label: 'Describing word', pool: ['Skinny','Hangry','Sweaty','Jet-lagged','Overdressed','Sunburnt','Over-caffeinated','Tipsy','Shirtless','Grumpy','Dramatic','Salty','Fancy-pants','Sleepy','Unbothered','Sneaky','Buff','Clingy','Tiny','Hairy','Dizzy','Sparkly','Nervous','Confused','Sleep-deprived','Spicy','Lost','Wobbly','Soggy','Bouncy','Feral','Extra','Itchy','Hyper','Suspicious'],
    easy: ['Sleepy','Grumpy','Tiny','Dizzy','Bouncy','Sweaty','Sneaky','Sparkly','Nervous','Itchy','Hairy','Skinny'],
    extra: ['Mildly haunted','Suspiciously damp','Freshly ghosted','Chronically online','Aggressively average','Running on 2% battery','Newly single','Dressed as a decoy'] },
  { k: 'who', label: 'Who', pool: ['Santa','Shrek','Barbie','Ken','Elmo','Pikachu','Mario','Luigi','Darth Vader','Spider-Man','SpongeBob','Gandalf','Grogu','Hello Kitty','Grinch','Elsa','Batman','Wednesday Addams','Kool-Aid Man','Tooth Fairy','Easter Bunny','Grandma','raccoon','Canada goose','mall Santa','substitute teacher','wedding DJ','Uber driver','a capybara','Shakespeare','a moose','a garden gnome','a pirate','a vampire','a penguin','a yeti','a mime','a wizard'],
    easy: ['Santa','Barbie','Elmo','Pikachu','Mario','Spider-Man','SpongeBob','Batman','Elsa','Grandma','Tooth Fairy','a pirate','a penguin'],
    extra: ['a sentient Roomba','the neighbourhood cryptid','a retired supervillain','a haunted ventriloquist dummy','a time-travelling accountant','a competitive eater','an off-duty mall cop','a sentient houseplant'] },
  { k: 'did', label: 'Did what', pool: ['swam','did karaoke','took a selfie','parallel parked','ugly-cried','napped','meal-prepped','doomscrolled','did yoga','moonwalked','proposed','got stuck','speed-walked','played pickleball','gossiped','faceplanted','did the Macarena','ate poutine','took a bubble bath','line-danced','breakdanced','sneezed','rode a Segway','went live on TikTok','ordered a triple-triple','sunbathed','flossed','started a podcast','built a snowman','juggled','tap-danced','did a cannonball','blew bubbles','hula-hooped','did a handstand','told a dad joke','played the kazoo'],
    easy: ['swam','napped','sneezed','juggled','sunbathed','did yoga','did karaoke','ate poutine','built a snowman','blew bubbles','moonwalked','breakdanced'],
    extra: ['got ordained online','speed-built an IKEA shelf','live-streamed their nap','duelled a Canada goose','started a neighbourhood feud','auditioned for a boy band','filed a noise complaint','became a mall-walking champion'] },
  { k: 'prep', label: 'Which way', pool: ['across','under','inside','on top of','behind','through','around','beside','over','in the middle of','outside','next to','in front of','beneath','way above'],
    easy: ['across','under','inside','behind','over','beside','next to','outside','on top of','around'],
    extra: ['suspiciously close to','directly underneath','somewhere inside','hovering over','tangled up in','pressed against'] },
  { k: 'where', label: 'Where', pool: ['the ocean','a Costco','a Tim Hortons drive-thru','an IKEA','a Canadian Tire','a Walmart parking lot','Hogwarts','the Barbie Dreamhouse','Bikini Bottom','the Death Star','Mordor','Jurassic Park','the Titanic','a Love Island villa','the Hunger Games','a Zoom meeting','a gender reveal party','a baby shower','a hockey rink','a minivan','a hot tub','the CN Tower','Niagara Falls','a bouncy castle',"a dentist's office",'a bubble tea shop','the subway','a wedding','a pickleball court','a pumpkin patch','a haunted house','a pirate ship','a treehouse','a laundromat','a corn maze','a food court','a ferris wheel'],
    easy: ['the ocean','a Costco','Hogwarts','a wedding','a hot tub','the subway','a treehouse','a ferris wheel','a bouncy castle','the Barbie Dreamhouse','a baby shower','a haunted house'],
    extra: ['an escape room','a silent retreat','a Costco sample line',"a wedding they weren't invited to",'a haunted Airbnb','a competitive dog show','an underwater hotel','a zero-gravity chamber'] },
];
const poolFor = (slot, diff) => diff === 'easy' ? slot.easy : diff === 'tricky' ? slot.pool.concat(slot.extra) : slot.pool;
const secsFor = n => { const d = Math.max(1, n - 1); return Math.max(10, Math.min(25, Math.round(120 / (2 * d)))); };

/* ---------------- helpers ---------------- */
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // unambiguous: no I, L, O, 0, 1
const rand = a => a[Math.floor(Math.random() * a.length)];
function shuffle(a) { a = a.slice(); for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; }
function newCode() { let c = ''; for (let i = 0; i < 5; i++) c += rand(CODE_ALPHABET.split('')); return c; }

/* Prompt generation: paired per word component (no word held by >2
 * drawers), no identical full prompts within a round, cross-round repeats
 * avoided. Components are [adj, who, did, prep, where]; the delivered
 * prompt merges prep + where into one phrase, giving 4 parts. */
const mergePrompt = c => [c[0], c[1], c[2], c[3] + ' ' + c[4]];
function genPrompts(drawers, used, diff) {
  const assignFor = slot => {
    const words = shuffle(poolFor(slot, diff));
    const assign = new Map();
    const pairs = shuffle(drawers);
    for (let i = 0; i < pairs.length; i += 2) {
      const w = words[Math.floor(i / 2) % words.length];
      assign.set(pairs[i], w);
      if (pairs[i + 1]) assign.set(pairs[i + 1], w);
    }
    return assign;
  };
  for (let attempt = 0; attempt < 60; attempt++) {
    const perSlot = SLOTS.map(assignFor);
    const prompts = {};
    let ok = true;
    const seen = new Set();
    for (const d of drawers) {
      const words = mergePrompt(perSlot.map(m => m.get(d)));
      const key = words.join('|');
      if (seen.has(key) || used.has(key)) { ok = false; break; }
      seen.add(key);
      prompts[d] = words;
    }
    if (ok) { for (const d of drawers) used.add(prompts[d].join('|')); return prompts; }
  }
  // Extremely unlikely fallback: ignore the cross-round guard.
  const perSlot = SLOTS.map(assignFor);
  const prompts = {}; for (const d of drawers) prompts[d] = mergePrompt(perSlot.map(m => m.get(d)));
  return prompts;
}

function guessOptions(correctWords, diff) {
  const out = [0, 1, 2].map(i => {
    const decoys = shuffle(poolFor(SLOTS[i], diff).filter(w => w !== correctWords[i])).slice(0, 5);
    return shuffle([correctWords[i], ...decoys]);
  });
  // the 4th reel picks a whole "which way + where" phrase
  const preps = poolFor(SLOTS[3], diff), wheres = poolFor(SLOTS[4], diff);
  const phrases = new Set([correctWords[3]]);
  let guard = 0;
  while (phrases.size < 6 && guard++ < 80) phrases.add(rand(preps) + ' ' + rand(wheres));
  out.push(shuffle([...phrases]));
  return out;
}

/* ---------------- HTTP static server ---------------- */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.json': 'application/json' };
const httpServer = http.createServer((req, res) => {
  let urlPath = decodeURIComponent((req.url || '/').split('?')[0]);
  if (urlPath === '/') urlPath = '/index.html';
  const file = path.normalize(path.join(PUBLIC, urlPath));
  if (!file.startsWith(PUBLIC)) { res.writeHead(403); return res.end('forbidden'); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream' });
    res.end(data);
  });
});

/* ---------------- rooms ---------------- */
const rooms = new Map();
let nextPlayerId = 1;

function send(player, obj) { if (player && player.ws && player.ws.readyState === 1) player.ws.send(JSON.stringify(obj)); }
function broadcast(room, obj, exceptId) { for (const p of room.players.values()) if (p.id !== exceptId) send(p, obj); }
function touch(room) { room.lastActivity = Date.now(); }
function publicPlayers(room) { return [...room.players.values()].map(p => ({ id: p.id, name: p.name, connected: p.connected })); }
function roomState(room, player) {
  return { type: 'room', code: room.code, youId: player.id, hostId: room.hostId, phase: room.phase, round: room.round, totalRounds: room.totalRounds, difficulty: room.difficulty, players: publicPlayers(room), scores: room.scores };
}
function broadcastRoom(room) { for (const p of room.players.values()) send(p, roomState(room, p)); }

function makeRoom(hostPlayer, rounds, difficulty) {
  let code = newCode(); while (rooms.has(code)) code = newCode();
  const room = {
    code, hostId: hostPlayer.id, players: new Map(), phase: 'lobby',
    difficulty: ['easy', 'normal', 'tricky'].includes(difficulty) ? difficulty : 'normal',
    totalRounds: [3, 5, 7, 10].includes(rounds) ? rounds : 5,
    round: 0, scores: {}, usedPrompts: new Set(), lastActivity: Date.now(),
    guesserId: null, drawers: [], turns: [], turnIdx: 0, turnTimer: null,
    turnEndsAt: 0, prompts: {}, canvasTurns: [], targetPrompt: null,
  };
  rooms.set(code, room);
  return room;
}

function addPlayer(room, player) {
  room.players.set(player.id, player);
  room.scores[player.id] = room.scores[player.id] || 0;
  player.roomCode = room.code;
}

function startRound(room) {
  const ids = [...room.players.values()].filter(p => p.connected).map(p => p.id);
  room.round += 1;
  // rotating guesser
  const allIds = [...room.players.keys()];
  if (room.guesserId == null) room.guesserId = rand(allIds);
  else room.guesserId = allIds[(allIds.indexOf(room.guesserId) + 1) % allIds.length];
  if (!room.players.get(room.guesserId)?.connected) room.guesserId = ids[0];
  room.drawers = ids.filter(id => id !== room.guesserId);
  room.prompts = genPrompts(room.drawers, room.usedPrompts, room.difficulty);
  // the sentence the guesser must rebuild belongs to the first drawer
  room.targetPrompt = room.prompts[room.drawers[0]];
  const lap1 = shuffle(room.drawers), lap2 = shuffle(room.drawers);
  room.turns = [...lap1, ...lap2];
  room.turnIdx = 0;
  room.canvasTurns = room.turns.map(() => []);
  room.phase = 'drawing';
  // prompts are PRIVATE: each goes only to its owner's socket
  for (const d of room.drawers) send(room.players.get(d), { type: 'prompt', words: room.prompts[d] });
  broadcastRoom(room);
  startTurn(room);
}

function startTurn(room) {
  clearTimeout(room.turnTimer);
  // skip disconnected drawers
  while (room.turnIdx < room.turns.length && !room.players.get(room.turns[room.turnIdx])?.connected) room.turnIdx++;
  if (room.turnIdx >= room.turns.length) return revealPhase(room);
  const drawerId = room.turns[room.turnIdx];
  const secs = secsFor(room.players.size);
  room.turnEndsAt = Date.now() + secs * 1000;
  broadcast(room, {
    type: 'turn', phase: 'drawing', round: room.round, totalRounds: room.totalRounds,
    drawerId, drawerName: room.players.get(drawerId)?.name, guesserId: room.guesserId,
    turnIdx: room.turnIdx, totalTurns: room.turns.length, endsAt: room.turnEndsAt, secs,
    serverNow: Date.now(),
  });
  room.turnTimer = setTimeout(() => endTurn(room), secs * 1000 + 250);
}

function endTurn(room) {
  if (room.phase !== 'drawing') return;
  clearTimeout(room.turnTimer);
  room.turnIdx += 1;
  touch(room);
  startTurn(room);
}

function revealPhase(room) {
  room.phase = 'reveal';
  clearTimeout(room.turnTimer);
  broadcast(room, {
    type: 'reveal', round: room.round, turns: room.canvasTurns,
    turnDrawers: room.turns, guesserId: room.guesserId,
    guessOptions: guessOptions(room.targetPrompt, room.difficulty),
  });
  broadcastRoom(room);
  room.phase = 'guessing';
}

function submitGuess(room, player, picks) {
  if (room.phase !== 'guessing' || player.id !== room.guesserId) return;
  const correct = room.targetPrompt;
  const got = correct.map((w, i) => picks[i] === w);
  const right = got.filter(Boolean).length;
  // 1 pt per correct word to each drawer who owned that word, plus the guesser
  const delta = {};
  const add = (id, n) => { delta[id] = (delta[id] || 0) + n; room.scores[id] = (room.scores[id] || 0) + n; };
  correct.forEach((w, i) => {
    if (!got[i]) return;
    add(room.guesserId, 1);
    for (const d of room.drawers) if (room.prompts[d][i] === w) add(d, 1);
  });
  // battle bonus: +2 to the drawer(s) owning the most correctly guessed words (shared on ties)
  const owned = {};
  correct.forEach((w, i) => { if (got[i]) for (const d of room.drawers) if (room.prompts[d][i] === w) owned[d] = (owned[d] || 0) + 1; });
  const maxOwned = Math.max(0, ...Object.values(owned));
  if (maxOwned > 0) for (const d of Object.keys(owned)) if (owned[d] === maxOwned) add(Number(d), 2);
  room.phase = 'results';
  broadcast(room, { type: 'score', round: room.round, correct, picks, got, right, delta, scores: room.scores, players: publicPlayers(room) });
  broadcastRoom(room);
  touch(room);
}

function gameOver(room) {
  room.phase = 'gameover';
  const max = Math.max(...Object.values(room.scores));
  const winners = Object.keys(room.scores).filter(id => room.scores[id] === max).map(Number);
  broadcast(room, { type: 'gameOver', scores: room.scores, winners, players: publicPlayers(room) });
  broadcastRoom(room);
}

function removePlayer(room, player) {
  player.connected = false;
  touch(room);
  if (room.phase === 'drawing' && room.turns[room.turnIdx] === player.id) endTurn(room);
  if (room.phase === 'guessing' && room.guesserId === player.id) { room.phase = 'results'; broadcast(room, { type: 'score', round: room.round, skipped: true, scores: room.scores, players: publicPlayers(room) }); }
  if (room.hostId === player.id) {
    const next = [...room.players.values()].find(p => p.connected && p.id !== player.id);
    if (next) room.hostId = next.id;
  }
  broadcastRoom(room);
  const anyConnected = [...room.players.values()].some(p => p.connected);
  if (!anyConnected) rooms.delete(room.code);
}

/* ---------------- WebSocket handling ---------------- */
const wss = new WebSocketServer({ server: httpServer });

wss.on('connection', ws => {
  const player = { id: nextPlayerId++, name: null, ws, connected: true, roomCode: null };
  ws.on('message', raw => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    const room = player.roomCode ? rooms.get(player.roomCode) : null;
    try {
      switch (msg.type) {
        case 'create': {
          player.name = String(msg.name || 'Player').slice(0, 24).trim() || 'Player';
          const r = makeRoom(player, msg.rounds, msg.difficulty);
          addPlayer(r, player);
          send(player, roomState(r, player));
          break;
        }
        case 'join': {
          const r = rooms.get(String(msg.code || '').toUpperCase().trim());
          if (!r) return send(player, { type: 'error', message: 'Room not found. Check the code.' });
          if (r.phase !== 'lobby') return send(player, { type: 'error', message: 'That game has already started.' });
          if (r.players.size >= 10) return send(player, { type: 'error', message: 'That room is full (10 players).' });
          const name = String(msg.name || 'Player').slice(0, 24).trim() || 'Player';
          if ([...r.players.values()].some(p => p.name.toLowerCase() === name.toLowerCase()))
            return send(player, { type: 'error', message: 'That name is already taken in this room.' });
          player.name = name;
          addPlayer(r, player);
          broadcastRoom(r);
          break;
        }
        case 'start': {
          if (!room || room.hostId !== player.id || room.phase !== 'lobby') return;
          const n = [...room.players.values()].filter(p => p.connected).length;
          if (n < 3) return send(player, { type: 'error', message: 'You need at least 3 players to start.' });
          room.round = 0; room.scores = {}; for (const p of room.players.values()) room.scores[p.id] = 0;
          room.usedPrompts.clear(); room.guesserId = null;
          startRound(room);
          break;
        }
        case 'stroke': {
          if (!room || room.phase !== 'drawing') return;
          if (room.turns[room.turnIdx] !== player.id) return; // only the active drawer
          const op = msg.op;
          room.canvasTurns[room.turnIdx].push(op);
          // relay live to everyone EXCEPT the guesser (and the sender)
          for (const p of room.players.values())
            if (p.id !== player.id && p.id !== room.guesserId) send(p, { type: 'stroke', op, by: player.id });
          touch(room);
          break;
        }
        case 'undo': {
          if (!room || room.phase !== 'drawing' || room.turns[room.turnIdx] !== player.id) return;
          const ops = room.canvasTurns[room.turnIdx];
          for (let i = ops.length - 1; i >= 0; i--) if (ops[i].by === player.id) { ops.splice(i, 1); break; }
          for (const p of room.players.values()) if (p.id !== room.guesserId) send(p, { type: 'canvasSync', turns: room.canvasTurns });
          break;
        }
        case 'clearMine': {
          if (!room || room.phase !== 'drawing' || room.turns[room.turnIdx] !== player.id) return;
          room.canvasTurns[room.turnIdx] = room.canvasTurns[room.turnIdx].filter(o => o.by !== player.id);
          for (const p of room.players.values()) if (p.id !== room.guesserId) send(p, { type: 'canvasSync', turns: room.canvasTurns });
          break;
        }
        case 'done': {
          if (room && room.phase === 'drawing' && room.turns[room.turnIdx] === player.id) endTurn(room);
          break;
        }
        case 'sideStroke': case 'sideStamp': case 'sendDoodle': {
          if (!room) return;
          // waiting interaction: relay between everyone who is not the active drawer.
          const activeId = room.phase === 'drawing' ? room.turns[room.turnIdx] : null;
          for (const p of room.players.values()) {
            if (p.id === player.id || p.id === activeId) continue;
            if (msg.type === 'sendDoodle') send(p, { type: 'doodleSticker', from: player.id, name: player.name, ops: msg.ops || [] });
            else send(p, { type: msg.type, op: msg.op || msg.stamp, by: player.id, name: player.name });
          }
          touch(room);
          break;
        }
        case 'guess': {
          if (room && Array.isArray(msg.picks) && msg.picks.length === 4) submitGuess(room, player, msg.picks);
          break;
        }
        case 'rematch': {
          if (!room || room.hostId !== player.id || room.phase !== 'gameover') return;
          room.round = 0; room.scores = {}; for (const p of room.players.values()) room.scores[p.id] = 0;
          room.usedPrompts.clear(); room.guesserId = null; room.phase = 'lobby';
          broadcastRoom(room);
          break;
        }
        case 'extend': {
          if (room && room.hostId === player.id && room.phase === 'results') { room.totalRounds += 2; broadcastRoom(room); }
          break;
        }
        case 'endNow': {
          if (room && room.hostId === player.id && room.phase === 'results') gameOver(room);
          break;
        }
        case 'nextRound': {
          if (!room || room.hostId !== player.id || room.phase !== 'results') return;
          if (room.round >= room.totalRounds) gameOver(room); else startRound(room);
          break;
        }
        case 'leave': {
          if (room) removePlayer(room, player);
          player.roomCode = null;
          break;
        }
      }
    } catch (e) { send(player, { type: 'error', message: 'Something went wrong: ' + e.message }); }
  });
  ws.on('close', () => { const room = player.roomCode ? rooms.get(player.roomCode) : null; if (room) removePlayer(room, player); });
});

/* idle room cleanup */
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) if (now - room.lastActivity > IDLE_MS) rooms.delete(code);
}, 60 * 1000).unref();

httpServer.listen(PORT, () => console.log(`Doodle Nonsense listening on http://localhost:${PORT}`));
