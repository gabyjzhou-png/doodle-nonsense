'use strict';
/*
 * Doodle Nonsense — standalone server (online rooms only).
 * Serves the static client from ./public over HTTP and hosts authoritative
 * online game rooms over WebSocket (the `ws` package is the only dependency).
 *
 * Room protocol (JSON messages):
 *   client -> server:
 *     {type:'create', name, roundsMode, difficulty} create a room, become host
 *     {type:'settings', roundsMode, difficulty} host updates lobby settings
 *     {type:'join', code, name}            join an existing room
 *     {type:'start'}                       host starts the game (3-10 players)
 *     {type:'stroke', op}                  active drawer streams a canvas op
 *     {type:'undo'} / {type:'clearMine'}   bounded to the current turn
 *     {type:'done'}                        active drawer ends their turn early
 *     {type:'sideStroke', op}              free scribble on a waiting player's side pad
 *     {type:'sideStamp', stamp}            one-tap doodle stamp on the side pad
 *     {type:'sendDoodle', ops}             tap-to-send: ship your side-pad doodle to the room
 *     {type:'guess', picks:[3-5 words]}   guesser submits a rebuilt sentence
 *     {type:'endNow'}                      host ends the game from results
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

/* ---------------- word pools (mirrored from the Space game) ----------------
 * Difficulty sets the sentence length:
 *   Easy   = 3 parts (who + did what + where)
 *   Normal = 4 parts (describing word + who + did what + where)
 *   Tricky = 4 parts, same structure as Normal, from oddball pools.
 * Each slot has Easy / Normal / Tricky pools of concrete, easy-to-draw
 * words; Normal keeps the classic mix. */
const DIFFS = {
  easy: { minOpts: 4, minDecoys: 1 },
  normal: { minOpts: 6, minDecoys: 2 },
  tricky: { minOpts: 8, minDecoys: 3 },
};
const SLOTS = [
 {k:"adj",label:"Describing word",pools:{
  easy:["Tiny","Giant","Sleepy","Hungry","Happy","Sad","Angry","Silly","Scared","Wet","Muddy","Sparkly","Hairy","Dizzy","Fast","Slow","Round","Bouncy","Grumpy","Sunny","Snowy","Rainy","Wiggly","Fluffy","Spiky","Striped","Spotted","Golden","Tall","Curly-haired","Smiling"],
  normal:["Skinny","Hangry","Sweaty","Overdressed","Sunburnt","Shirtless","Grumpy","Dramatic","Fancy-pants","Sleepy","Sneaky","Buff","Tiny","Hairy","Dizzy","Sparkly","Nervous","Confused","Spicy","Lost","Wobbly","Soggy","Bouncy","Itchy","Hyper","Muddy","Wet","Fluffy","Spiky","Striped","Spotted","Golden","Round","Giant","Scared","Silly"],
  tricky:["Over-caffeinated","Tipsy","Feral","Suspicious","Overdressed","Hangry","Glitter-covered","Upside-down","Inside-out","One-eyed","Three-eyed","Long-necked","Big-footed","Tiny-hatted","Cape-wearing","Crown-wearing","Moustached","Bearded","Bald","Red-faced","Frozen","Melting","Inflated","Tangled","Paint-covered","Bubble-covered","Snow-covered","Leaf-covered","Polka-dotted","Rainbow-coloured","Checkered","Feathered","Scaly","Furry"]}},
 {k:"who",label:"Who",pools:{
  easy:["Santa","cat","dog","penguin","pirate","robot","dinosaur","ghost","clown","Grandma","baby","frog","bear","shark","monkey","superhero","princess","cowboy","snowman","witch","bunny","owl","turtle","octopus","unicorn","dragon","mermaid","astronaut","firefighter","chef"],
  normal:["Santa","Shrek","Barbie","Ken","Elmo","Pikachu","Mario","Luigi","Darth Vader","Spider-Man","SpongeBob","Gandalf","Grogu","Hello Kitty","Grinch","Elsa","Batman","Tooth Fairy","Easter Bunny","Grandma","raccoon","Canada goose","capybara","moose","garden gnome","pirate","vampire","penguin","yeti","mime","wizard","chef","astronaut","clown","robot","dinosaur","octopus","dragon"],
  tricky:["Wednesday Addams","Kool-Aid Man","Shakespeare","mime","garden gnome","Canada goose","capybara","yeti","Darth Vader","Gandalf","Grogu","Tooth Fairy","Mario","Pikachu","SpongeBob","Shrek","Grinch","Batman","Spider-Man","Elsa","Hello Kitty","Elmo","Barbie","pirate","vampire","wizard","mermaid","unicorn","snowman","witch","cowboy","princess","superhero","firefighter","astronaut","chef","clown","robot","dinosaur","dragon","octopus","ghost"]}},
 {k:"did",label:"Did what",pools:{
  easy:["danced","napped","swam","ate pizza","sang","jumped","ran","cried","laughed","cooked","fished","skated","played soccer","rode a bike","brushed teeth","took a bath","flew a kite","built a snowman","juggled","sneezed","played guitar","read a book","baked a cake","climbed a tree","blew bubbles","did a handstand","hula-hooped","skipped rope","painted a picture","ate ice cream"],
  normal:["swam","did karaoke","took a selfie","ugly-cried","napped","did yoga","moonwalked","proposed","got stuck","speed-walked","played pickleball","faceplanted","did the Macarena","ate poutine","took a bubble bath","line-danced","breakdanced","sneezed","rode a Segway","sunbathed","flossed","built a snowman","juggled","tap-danced","did a cannonball","blew bubbles","hula-hooped","did a handstand","played the kazoo","danced","ate pizza","rode a bike","baked a cake","played guitar","climbed a tree","flew a kite","ate ice cream"],
  tricky:["played the kazoo","did the Macarena","ugly-cried","faceplanted","speed-walked","moonwalked","proposed","got stuck","flossed","sunbathed","assembled IKEA furniture","lost a staring contest","apologized to a chair","rode a unicycle","ate a whole cake","chased a butterfly","built a sandcastle","rode a horse","played the drums","painted a fence","stacked chairs","wore a traffic cone","juggled eggs","balanced a spoon","dug a hole","planted a tree","fed a duck","walked a dog","milked a cow","caught a fish","threw a snowball","kicked a soccer ball","spun in circles","jumped in puddles","hid in a box"]}},
 {k:"way",label:"Which way",pools:{
  tricky:["upside down","backwards","sideways","on one foot","on tiptoes","spinning around","hopping","crawling","floating","with eyes closed","in a circle","under a blanket","holding an umbrella","wearing sunglasses","in pajamas","with a balloon","on roller skates","on a pogo stick","standing on their head","sitting cross-legged","lying down","kneeling","marching","waddling","with arms up","in slow motion","on a chair","inside a box"]}},
 {k:"where",label:"Where",pools:{
  easy:["in a park","at the beach","in a kitchen","on a boat","in a castle","at school","in a treehouse","on the moon","in a bathtub","at a farm","in a tent","on a bus","at the zoo","in a cave","on a mountain","in a garden","at a birthday party","in a swimming pool","on a pirate ship","in a forest","at a bakery","in a classroom","on a train","in a library","at a picnic","in a snow globe","on a rainbow","in a pumpkin patch"],
  normal:["inside a Costco","at Tim Hortons","inside an IKEA","in a parking lot","inside Hogwarts","in the Barbie Dreamhouse","in Bikini Bottom","on the Death Star","in Jurassic Park","on the Titanic","at a hockey rink","in a minivan","in a hot tub","on top of the CN Tower","under Niagara Falls","inside a bouncy castle","in a dentist's office","in a bubble tea shop","on the subway","at a wedding","on a pickleball court","in a pumpkin patch","inside a haunted house","on a pirate ship","in a treehouse","in a laundromat","in a corn maze","in a food court","on a ferris wheel","in the ocean","in a park","at the beach","in a kitchen","on a boat","in a castle","at the zoo","in a tent","on the moon"],
  tricky:["inside a giant pumpkin","on a pirate ship","in a bouncy castle","on the moon","in a treehouse","inside a snow globe","on a ferris wheel","in a hot tub","at a hockey rink","inside Hogwarts","on the Death Star","in the Barbie Dreamhouse","under Niagara Falls","on top of the CN Tower","inside a Costco","inside an IKEA","at Tim Hortons","in a corn maze","inside a haunted house","in a pumpkin patch","on a rainbow","in a bathtub","in a swimming pool","at a birthday party","in a cave","on a mountain","in a forest","at a farm","in a garden","on a train","in a library","at a bakery","in a classroom","on a bus","at a picnic","in a kitchen"]}}
];
const poolFor = (sl, diff) => sl.pools[diff] || sl.pools.normal || sl.pools.tricky;
const slotsFor = diff => diff === 'easy'
  ? SLOTS.filter(sl => sl.k === 'who' || sl.k === 'did' || sl.k === 'where')
  : SLOTS.filter(sl => sl.k !== 'way'); // Normal and Tricky are both 4 words
const MY_PLACES = ["minivan","bathtub","basement","kitchen","backyard","Costco cart","hot tub","birthday party","walk-in closet","treehouse","trampoline","pantry","attic","igloo","garden","tent","swimming pool","snow fort","pillow fort"];
const TURN_SECS = 30; /* flat 30 seconds per drawing turn, every player, both turns */

/* ---------------- helpers ---------------- */
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // unambiguous: no I, L, O, 0, 1
const rand = a => a[Math.floor(Math.random() * a.length)];
function shuffle(a) { a = a.slice(); for (let i = a.length - 1; i > 0; i--) { const j = Math.floor(Math.random() * (i + 1)); [a[i], a[j]] = [a[j], a[i]]; } return a; }
function newCode() { let c = ''; for (let i = 0; i < 5; i++) c += rand(CODE_ALPHABET.split('')); return c; }

/* Prompt generation (mirrors the Space game): prompts overlap in twos
 * and threes — for each word slot the drawers are shuffled and chunked
 * into groups of two or three (occasionally a single, when the count
 * leaves one over), and each group shares exactly one word for that
 * slot, so a word can be held by up to three drawers, never more. A
 * final pass guarantees no two full prompts in a round are identical,
 * and the `used` set avoids repeats across rounds. Occasionally the
 * who/where slot is a "special": a player's name, or a place of theirs. */
function genPrompts(drawers, used, diff, playerNames) {
  const slots = slotsFor(diff);
  for (let attempt = 0; attempt < 50; attempt++) {
    const prompts = {}; drawers.forEach(d => prompts[d] = []);
    slots.forEach((sl, si) => {
      const usedW = new Set(), order = shuffle(drawers);
      let special = null;
      if (sl.k === 'who' && Math.random() < .35) special = rand(playerNames);
      else if (sl.k === 'where' && Math.random() < .3) special = 'in ' + rand(playerNames) + "'s " + rand(MY_PLACES);
      for (let j = 0; j < order.length;) {
        const left = order.length - j;
        let size;
        if (left <= 2) size = left;
        else if (left === 3) size = Math.random() < .65 ? 3 : 2;
        else if (left === 4) size = Math.random() < .5 ? 3 : 2;
        else size = Math.random() < .65 ? 3 : 2;
        let w;
        if (j === 0 && special !== null) w = special;
        else { const free = poolFor(sl, diff).filter(x => !usedW.has(x)); w = free.length ? rand(free) : rand(poolFor(sl, diff)); }
        usedW.add(w);
        order.slice(j, j + size).forEach(k => prompts[k][si] = w);
        j += size;
      }
    });
    for (let t = 0; t < 30; t++) {
      const seen = {}; let dup = -1;
      for (const k of drawers) { const key = prompts[k].join('|'); if (seen[key]) { dup = k; break; } seen[key] = 1; }
      if (dup < 0) break;
      const si = Math.floor(Math.random() * slots.length);
      const free = poolFor(slots[si], diff).filter(x => !drawers.some(k => prompts[k][si] === x));
      if (free.length) prompts[dup][si] = rand(free);
    }
    const fresh = !drawers.some(k => used.has(prompts[k].join('|')));
    if (fresh || attempt === 49) { drawers.forEach(k => used.add(prompts[k].join('|'))); return prompts; }
  }
}

/* Guess options per slot: every word actually dealt for that slot, plus
 * decoys from the pool (counts per difficulty, mirroring the Space). */
function guessOptions(prompts, drawers, diff) {
  const slots = slotsFor(diff);
  const d = DIFFS[diff] || DIFFS.normal;
  const options = slots.map((sl, i) => {
    const taken = new Set(drawers.map(k => prompts[k][i]));
    const real = [...taken];
    const need = Math.max(d.minDecoys, d.minOpts - real.length);
    const decoys = shuffle(poolFor(sl, diff).filter(x => !taken.has(x))).slice(0, need);
    return shuffle([...real, ...decoys]);
  });
  return { options, labels: slots.map(sl => sl.label) };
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
const quickRoundsFor = n => n >= 6 ? 1 : 2;
function effectiveRounds(room) {
  if (room.roundsMode === 'classic') return 5;
  const n = room.phase === 'lobby' ? room.players.size
    : [...room.players.values()].filter(p => p.connected).length;
  return quickRoundsFor(Math.max(3, n));
}
function roomState(room, player) {
  const totalRounds = room.phase === 'lobby' ? effectiveRounds(room) : room.totalRounds;
  return { type: 'room', code: room.code, youId: player.id, hostId: room.hostId, phase: room.phase, round: room.round, totalRounds, roundsMode: room.roundsMode, quickRounds: quickRoundsFor(Math.max(3, room.players.size)), difficulty: room.difficulty, players: publicPlayers(room), scores: room.scores };
}
function broadcastRoom(room) { for (const p of room.players.values()) send(p, roomState(room, p)); }

function makeRoom(hostPlayer, roundsMode, difficulty) {
  let code = newCode(); while (rooms.has(code)) code = newCode();
  const mode = roundsMode === 'quick' || roundsMode === 'classic' ? roundsMode
    : roundsMode === 3 ? 'quick' : 'classic'; // tolerate the old numeric Quick value
  const room = {
    code, hostId: hostPlayer.id, players: new Map(), phase: 'lobby',
    difficulty: ['easy', 'normal', 'tricky'].includes(difficulty) ? difficulty : 'normal',
    roundsMode: mode,
    totalRounds: mode === 'classic' ? 5 : 2,
    round: 0, scores: {}, usedPrompts: new Set(), lastActivity: Date.now(),
    guesserId: null, drawers: [], turns: [], turnIdx: 0, turnTimer: null, frameIdx: -1, lastBonusIds: [],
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
  room.prompts = genPrompts(room.drawers, room.usedPrompts, room.difficulty, [...room.players.values()].map(p => p.name));
  // the sentence the guesser must rebuild belongs to the first drawer
  room.targetPrompt = room.prompts[room.drawers[0]];
  const firstTurns = shuffle(room.drawers), secondTurns = shuffle(room.drawers);
  room.turns = [...firstTurns, ...secondTurns];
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
  const secs = TURN_SECS;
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
  const go = guessOptions(room.prompts, room.drawers, room.difficulty);
  let frameIdx = Math.floor(Math.random() * 6);
  if (frameIdx === room.frameIdx) frameIdx = (frameIdx + 1) % 6; // never the same frame twice in a row
  room.frameIdx = frameIdx;
  broadcast(room, {
    type: 'reveal', round: room.round, turns: room.canvasTurns,
    turnDrawers: room.turns, guesserId: room.guesserId, frameIdx,
    guessOptions: go.options, labels: go.labels,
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
  const bonusIds = maxOwned > 0 ? Object.keys(owned).filter(d => owned[d] === maxOwned).map(Number) : [];
  bonusIds.forEach(id => add(id, 2));
  room.lastBonusIds = bonusIds;
  const breakdown = picks.map((word, i) => ({
    word,
    owners: room.drawers.filter(d => room.prompts[d][i] === word),
    correct: !!got[i],
  }));
  room.phase = 'results';
  broadcast(room, { type: 'score', round: room.round, correct, picks, got, right, delta, breakdown, bonusIds, frameIdx: room.frameIdx, scores: room.scores, players: publicPlayers(room) });
  broadcastRoom(room);
  touch(room);
}

function gameOver(room) {
  room.phase = 'gameover';
  const max = Math.max(...Object.values(room.scores));
  const winners = Object.keys(room.scores).filter(id => room.scores[id] === max).map(Number);
  broadcast(room, { type: 'gameOver', scores: room.scores, winners, bonusIds: room.lastBonusIds, frameIdx: room.frameIdx, players: publicPlayers(room) });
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
          const r = makeRoom(player, msg.roundsMode ?? msg.rounds, msg.difficulty);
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
        case 'settings': {
          if (!room || room.hostId !== player.id || room.phase !== 'lobby') return;
          if (['easy', 'normal', 'tricky'].includes(msg.difficulty)) room.difficulty = msg.difficulty;
          if (['quick', 'classic'].includes(msg.roundsMode)) room.roundsMode = msg.roundsMode;
          room.totalRounds = effectiveRounds(room);
          broadcastRoom(room);
          break;
        }
        case 'start': {
          if (!room || room.hostId !== player.id || room.phase !== 'lobby') return;
          const n = [...room.players.values()].filter(p => p.connected).length;
          if (n < 3) return send(player, { type: 'error', message: 'You need at least 3 players to start.' });
          room.round = 0; room.scores = {}; for (const p of room.players.values()) room.scores[p.id] = 0;
          room.totalRounds = room.roundsMode === 'classic' ? 5 : quickRoundsFor(n);
          room.usedPrompts.clear(); room.guesserId = null; room.lastBonusIds = [];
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
          if (room && Array.isArray(msg.picks) && room.targetPrompt && msg.picks.length === room.targetPrompt.length) submitGuess(room, player, msg.picks);
          break;
        }
        case 'rematch': {
          if (!room || room.hostId !== player.id || room.phase !== 'gameover') return;
          room.round = 0; room.scores = {}; for (const p of room.players.values()) room.scores[p.id] = 0;
          room.usedPrompts.clear(); room.guesserId = null; room.lastBonusIds = []; room.phase = 'lobby';
          broadcastRoom(room);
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
