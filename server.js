// scary-hospital — 권위 서버 (방, 퀘스트, 정답, 채팅, 관리자)
// 클라이언트는 자기 캐릭터만 소유. 서버가 방/단계/퀘스트/정답/타이머를 소유한다.
import express from 'express';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const app = express();
const server = http.createServer(app);
const PORT = process.env.PORT || 10000;

app.use(express.static(path.join(__dirname, 'public')));
app.get('/healthz', (_req, res) => res.json({ ok: true, rooms: rooms.size, time: Date.now() }));

const wss = new WebSocketServer({ server, path: '/ws' });
const rooms = new Map(); // code -> room
const ADMIN_KEY = process.env.ADMIN_KEY || 'hospital-admin'; // 방장(관리자)이 정답을 볼 때 쓰는 키

function genCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let c = '';
  for (let i = 0; i < 5; i++) c += chars[Math.floor(Math.random() * chars.length)];
  return c;
}
function uid() { return Math.random().toString(36).slice(2, 10); }
function clamp(v, a, b) { return Math.max(a, Math.min(b, v)); }

const QUESTIONS = [
  { q: '병원에서 밤마다 들리는 발소리의 주인은 누구인가?', a: '간호사' },
  { q: '엘리베이터가 멈추는 층은 몇 층인가? (숫자만)', a: '13' },
  { q: '수술실 문 뒤에 숨은 것은 무엇인가?', a: '거울' },
  { q: '침대 아래에서 발견된 물건은?', a: '인형' },
  { q: '밤 3시에 울리는 전화의 발신자는?', a: '원장' },
  { q: '분실물 보관함에 마지막으로 남은 물건은?', a: '청진기' },
];

// 퀘스트 정의 (서버가 소유) — id, 이름, 설명, 필요 단계
const QUEST_DEFS = [
  { id: 'enter',    name: '병원으로 끌려가기', desc: '대기실에서 엘리베이터로 이동하세요', need: 1 },
  { id: 'fuse',     name: '전원 복구', desc: '지하 발전기실에서 퓨즈 3개를 모으세요', need: 3 },
  { id: 'power',    name: '엘리베이터 전원 켜기', desc: '발전기실 메인 스위치를 올리세요', need: 3 },
  { id: 'keycard',  name: '출입증 확보', desc: '수술실에서 출입증을 찾으세요', need: 4 },
  { id: 'exit',     name: '탈출', desc: '옥상 헬기장으로 가세요', need: 5 },
  { id: 'answer',   name: '진실의 질문', desc: '관리자(방장)에게 정답을 물어보세요', need: 2 },
];

class Room {
  constructor(code, hostId, maxPlayers) {
    this.code = code;
    this.hostId = hostId;
    this.maxPlayers = clamp(maxPlayers || 10, 2, 30);
    this.phase = 'lobby'; // lobby | elevator | hospital | done
    this.step = 0;
    this.players = new Map(); // id -> player
    this.quests = {}; // playerId -> {questId: done}
    this.fuses = 0; // shared objective
    this.powerOn = false;
    this.keycard = false;
    this.startedAt = null;
    this.createdAt = Date.now();
  }
  publicState(forPlayerId) {
    const me = this.players.get(forPlayerId);
    const isAdmin = me && me.isAdmin;
    return {
      code: this.code, phase: this.phase, step: this.step,
      maxPlayers: this.maxPlayers, hostId: this.hostId,
      fuses: this.fuses, powerOn: this.powerOn, keycard: this.keycard,
      players: [...this.players.values()].map(p => ({
        id: p.id, name: p.name, color: p.color, isAdmin: p.isAdmin, ready: p.ready,
        x: p.x, z: p.z, ry: p.ry, dance: p.dance, speaking: p.speaking,
      })),
      myQuests: this.quests[forPlayerId] || {},
      questDefs: QUEST_DEFS,
      // 관리자(방장)만 정답을 볼 수 있다
      answers: isAdmin ? QUESTIONS.map(q => q.a) : undefined,
      question: QUESTIONS[this.step % QUESTIONS.length].q,
    };
  }
}

function send(ws, obj) { if (ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function broadcast(room, obj, exceptId) {
  for (const p of room.players.values()) {
    if (exceptId && p.id === exceptId) continue;
    send(p.ws, obj);
  }
}
function broadcastState(room) {
  for (const p of room.players.values()) send(p.ws, { t: 'state', room: room.publicState(p.id) });
}

wss.on('connection', (ws) => {
  let myId = null, myRoom = null;
  let lastMsg = 0;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', (raw) => {
    const now = Date.now();
    if (now - lastMsg < 5) return; // rate limit (move는 33ms 간격이라 통과)
    lastMsg = now;
    let m;
    try { m = JSON.parse(raw.toString()); } catch { return; }
    if (!m || typeof m.t !== 'string' || raw.length > 8192) return;

    switch (m.t) {
      case 'create': {
        const name = String(m.name || '익명').slice(0, 16) || '익명';
        const maxPlayers = clamp(parseInt(m.maxPlayers, 10) || 10, 2, 30);
        let code = genCode(); let guard = 0;
        while (rooms.has(code) && guard++ < 20) code = genCode();
        const room = new Room(code, uid(), maxPlayers);
        myId = room.hostId; myRoom = room;
        room.players.set(myId, {
          id: myId, name, color: m.color || '#7dd3fc', isAdmin: true, ready: true,
          x: 0, z: 0, ry: 0, dance: 0, speaking: false, ws, lastSeen: now,
        });
        room.quests[myId] = {};
        rooms.set(code, room);
        send(ws, { t: 'joined', id: myId, room: room.publicState(myId), isAdmin: true });
        break;
      }
      case 'join': {
        const code = String(m.code || '').toUpperCase().trim();
        const room = rooms.get(code);
        if (!room) return send(ws, { t: 'error', msg: '방을 찾을 수 없어. 코드를 확인해줘!' });
        if (room.players.size >= room.maxPlayers) return send(ws, { t: 'error', msg: '방이 꽉 찼어! (최대 ' + room.maxPlayers + '명)' });
        const name = String(m.name || '익명').slice(0, 16) || '익명';
        myId = uid(); myRoom = room;
        room.players.set(myId, {
          id: myId, name, color: m.color || '#fca5a5', isAdmin: false, ready: false,
          x: 0, z: 0, ry: 0, dance: 0, speaking: false, ws, lastSeen: now,
        });
        room.quests[myId] = {};
        send(ws, { t: 'joined', id: myId, room: room.publicState(myId), isAdmin: false });
        broadcast(room, { t: 'system', msg: `🩸 ${name}님이 병원에 끌려왔다...` });
        broadcastState(room);
        break;
      }
      case 'move': {
        if (!myRoom || !myId) return;
        const p = myRoom.players.get(myId); if (!p) return;
        p.x = clamp(+m.x || 0, -60, 60); p.z = clamp(+m.z || 0, -60, 60);
        p.ry = +m.ry || 0; p.lastSeen = now;
        broadcast(myRoom, { t: 'pose', id: myId, x: p.x, z: p.z, ry: p.ry }, myId);
        break;
      }
      case 'dance': {
        if (!myRoom || !myId) return;
        const p = myRoom.players.get(myId); if (!p) return;
        p.dance = clamp(parseInt(m.d) || 0, 0, 9);
        broadcast(myRoom, { t: 'dance', id: myId, d: p.dance });
        break;
      }
      case 'speak': {
        if (!myRoom || !myId) return;
        const p = myRoom.players.get(myId); if (!p) return;
        p.speaking = !!m.on;
        broadcast(myRoom, { t: 'speak', id: myId, on: p.speaking });
        break;
      }
      case 'chat': {
        if (!myRoom || !myId) return;
        const p = myRoom.players.get(myId); if (!p) return;
        const text = String(m.text || '').slice(0, 200).trim();
        if (!text) return;
        broadcast(myRoom, { t: 'chat', id: myId, name: p.name, color: p.color, text });
        break;
      }
      case 'ready': {
        if (!myRoom || !myId) return;
        const p = myRoom.players.get(myId); if (!p) return;
        p.ready = !!m.on;
        broadcastState(myRoom);
        break;
      }
      case 'start': {
        if (!myRoom || !myId || myId !== myRoom.hostId) return;
        myRoom.phase = 'elevator'; myRoom.step = 1; myRoom.startedAt = Date.now();
        broadcast(myRoom, { t: 'event', ev: 'elevator' });
        broadcastState(myRoom);
        break;
      }
      case 'quest': {
        if (!myRoom || !myId) return;
        const qid = String(m.id || '');
        const def = QUEST_DEFS.find(q => q.id === qid);
        if (!def) return;
        myRoom.quests[myId] = myRoom.quests[myId] || {};
        // shared objectives need server state
        if (qid === 'fuse') {
          if (myRoom.fuses >= 3) return send(ws, { t: 'error', msg: '퓨즈는 이미 다 모았어!' });
          myRoom.fuses++;
          myRoom.quests[myId][qid] = true;
          broadcast(myRoom, { t: 'system', msg: `⚡ 퓨즈 수집! (${myRoom.fuses}/3)` });
        } else if (qid === 'power') {
          if (myRoom.quests[myId][qid]) return;
          if (myRoom.fuses < 3) return send(ws, { t: 'error', msg: '퓨즈를 먼저 3개 모아야 해! (' + myRoom.fuses + '/3)' });
          myRoom.powerOn = true; myRoom.quests[myId][qid] = true;
          broadcast(myRoom, { t: 'system', msg: '🔌 엘리베이터 전원이 켜졌다!!' });
        } else if (qid === 'keycard') {
          if (myRoom.quests[myId][qid]) return;
          myRoom.keycard = true; myRoom.quests[myId][qid] = true;
          broadcast(myRoom, { t: 'system', msg: '🔑 출입증 확보!' });
        } else if (qid === 'exit') {
          if (myRoom.quests[myId][qid]) return;
          if (!myRoom.keycard) return send(ws, { t: 'error', msg: '출입증이 먼저 필요해!' });
          myRoom.quests[myId][qid] = true;
          myRoom.phase = 'done';
          broadcast(myRoom, { t: 'event', ev: 'escaped', by: myRoom.players.get(myId)?.name });
        } else {
          if (myRoom.quests[myId][qid]) return;
          myRoom.quests[myId][qid] = true;
        }
        broadcastState(myRoom);
        break;
      }
      case 'answer': {
        if (!myRoom || !myId) return;
        const p = myRoom.players.get(myId);
        // 관리자(방장)만 정답을 볼 수 있다
        if (p && p.isAdmin) {
          send(ws, { t: 'answers', answers: QUESTIONS.map(q => q.a), question: QUESTIONS[myRoom.step % QUESTIONS.length].q });
        } else {
          send(ws, { t: 'system', msg: '정답은 방장(관리자)만 볼 수 있어. 방장한테 물어봐!' });
        }
        break;
      }
      case 'adminReveal': {
        if (!myRoom || !myId) return;
        const p = myRoom.players.get(myId); if (!p || !p.isAdmin) return;
        const q = QUESTIONS[myRoom.step % QUESTIONS.length];
        broadcast(myRoom, { t: 'system', msg: `👁️ [관리자] 정답: "${q.a}"` });
        break;
      }
      case 'signal': {
        // WebRTC 시그널링 릴레이 (음성채팅)
        if (!myRoom || !myId) return;
        const target = myRoom.players.get(m.to); if (!target) return;
        send(target.ws, { t: 'signal', from: myId, data: m.data });
        break;
      }
      case 'ping': send(ws, { t: 'pong' }); break;
    }
  });

  ws.on('close', () => {
    if (myRoom && myId) {
      const p = myRoom.players.get(myId);
      myRoom.players.delete(myId);
      delete myRoom.quests[myId];
      if (p) broadcast(myRoom, { t: 'system', msg: `👻 ${p.name}님이 사라졌다...` });
      if (myRoom.players.size === 0) rooms.delete(myRoom.code);
      else if (myRoom.hostId === myId) {
        const next = [...myRoom.players.values()][0];
        if (next) { next.isAdmin = true; myRoom.hostId = next.id; }
        broadcastState(myRoom);
      } else broadcastState(myRoom);
    }
  });
});

// 오래된 방 정리
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    if (room.players.size === 0 && now - room.createdAt > 60000) rooms.delete(code);
  }
}, 60000);

// Render 무료 플랜 프록시 유휴 연결 절단 방지 (핑-퐁 킵얼라이브)
const keepAlive = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);
wss.on('close', () => clearInterval(keepAlive));

server.listen(PORT, () => console.log(`scary-hospital listening on ${PORT}`));
