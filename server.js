// 꼰대력 테스트 서버 (무료, Node 기본 모듈만 사용)
// - kkondae.html 제공
// - /api : 방(room) 단위로 플레이어·채팅·결과를 저장하고, 변경 알림은 SSE(/api/events)로 보냅니다.
// - /api/random/* : 랜덤 채팅 대기열. 두 사람이 모이면 새 방 코드를 만들어 짝지어 줍니다.
// 내 PC에서는 127.0.0.1로만 열립니다. Render 같은 호스팅은 PORT를 지정하므로 자동으로 0.0.0.0(외부 접속 허용)이 됩니다.
const http = require("http"), fs = require("fs"), path = require("path"), crypto = require("crypto");
const PORT = Number(process.env.PORT) || 2500, HOST = process.env.HOST || (process.env.PORT ? "0.0.0.0" : "127.0.0.1"); // 배포 환경(PORT 지정)에서는 외부 접속 허용
const FILE = path.join(__dirname, "kkondae.html");
const LOGO = path.join(__dirname, "logo.png");
const IMAGES = path.join(__dirname, "images");
const SOUNDS = path.join(__dirname, "sounds");
const DATA = path.join(__dirname, "data.json"); // 방 데이터 저장 파일 (서버를 껐다 켜도 남아 있음)

// 컬렉션은 rooms/방코드/(players|msgs|meta) 형식만, 문서 id는 안전한 문자만 허용
const COL_RE = /^rooms\/[A-Z0-9]{3,6}\/(players|msgs|meta)$/;
const ID_RE = /^(?!__proto__$)[A-Za-z0-9_.-]{1,80}$/;
const hasOwn = (o, k) => Object.prototype.hasOwnProperty.call(o, k);
const isObj = v => v && typeof v === "object" && !Array.isArray(v);
const merge = (a, b) => { const o = { ...a }; for (const k in b) o[k] = isObj(b[k]) && isObj(o[k]) ? merge(o[k], b[k]) : b[k]; return o; };
const DOC_MAX = 2048; // 문서 1개 JSON 길이(문자)
const MSG_MAX = 200;  // 방당 메시지 보관 수
const PLAYER_MAX = 20; // 방당 플레이어 문서(gone 포함)
const ROOM_MAX = 150;  // 서버 전체 방 수
const SSE_MAX = 300, SSE_ROOM_MAX = 8, QUEUE_MAX = 100;
const roomExists = code => ["players", "msgs", "meta"].some(t => db["rooms/" + code + "/" + t]); // db는 아래에서 선언되지만 호출 시점에는 이미 있음
const roomCount = () => { const s = new Set(); for (const k in db) s.add(k.split("/")[1]); return s.size; };
let sseCount = 0;

let db = {};
try { db = JSON.parse(fs.readFileSync(DATA, "utf8")) || {}; } catch (e) { db = {}; }
let saveTimer = null;
function saveSoon() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => fs.writeFile(DATA, JSON.stringify(db), () => {}), 300);
}

const streams = new Map(); // 방 코드 -> 그 방을 보고 있는 SSE 연결들
function notify(room) {
  const set = streams.get(room);
  if (set) for (const r of set) r.write("data: 1\n\n");
}

// ----- 랜덤 채팅 대기열 (메모리에만 보관) -----
const SEEN_MS = 15000; // 대기 중인 사람은 1.5초마다 상태를 확인하므로, 15초 넘게 조용하면 떠난 것으로 본다
const WAIT_MS = 120000, MATCH_MS = 300000, PACKS = ["work", "school", "family"];
const queue = [];           // { uid, pack, t } 기다리는 사람
const matched = new Map();  // uid -> { room, t } 짝이 정해졌지만 아직 알려주지 않은 사람
function newRoomCode() {
  for (;;) {
    const code = String(crypto.randomInt(10000)).padStart(4, "0"); // 숫자 4자리
    if (!db["rooms/" + code + "/meta"]) return code;
  }
}
// 나 말고 지금 접속해 있는 사람 수: 방 안에서 실시간 연결 중인 사람 + 다른 대기자
const onlineOthers = uid => sseCount + queue.filter(x => x.uid !== uid).length;
function pruneLobby() {
  const now = Date.now();
  // 대기 시간이 지났거나, 창을 닫아 상태 확인이 끊긴 사람(유령)은 대기열에서 뺀다
  for (let i = queue.length - 1; i >= 0; i--) if (now - queue[i].t > WAIT_MS || now - queue[i].seen > SEEN_MS) queue.splice(i, 1);
  for (const [k, v] of matched) if (now - v.t > MATCH_MS) matched.delete(k);
}

// ----- 비속어 감지 (관리자 확인용) -----
// 사용자 화면은 비속어를 ***로 가려서 보내고(kkondae.html의 maskBad), 가리기 전 원문은 서버에만 따로 보관합니다.
// 단어 목록과 규칙은 kkondae.html의 BAD_WORDS / maskBad 와 같습니다. 한쪽을 고치면 다른 쪽도 같이 고쳐 주세요.
// 원문은 rooms/방코드/raw 에 저장되며, /api 는 players·msgs·meta 만 열어 주므로 다른 사용자는 읽을 수 없습니다.
const BAD_WORDS = [
  "시발","씨발","씨바","씨팔","시팔","ㅅㅂ","ㅆㅂ","병신","븅신","ㅂㅅ","지랄","ㅈㄹ","좆","존나","개새끼","개색기","쌔끼","씹새","씹년","씹놈","씹할","씹창","썅","쌍년","쌍놈","미친놈","미친년",
  "느금마","느금","니애미","느그엄마","느그애비","니애비","애미뒤","엠창","앰창","니어미",
  "섹스","섹드립","야동","자위행위","강간","따먹","창녀","창년",
  "틀딱","한남충","김치녀","된장녀","맘충","급식충","정박아",
  "전라디언","홍어족","홍어새끼","광주폭동","518폭동",
  "노알라","운지천","슨상님","문재앙",
  "삼일한","보슬아치",
  "짱깨","짱께","쪽바리","쪽발이","조센징","똥남아","깜둥이","개슬람","개독",
  "앙기모띠","일베충",
  "너임마청년",
  "fuck","shit","bitch","asshole","bastard","slut","whore","cunt","nigger","porn"
];
const BAD_EXCEPT = { "시발": /^[점역]/, "개독": /^감/, "삼일한": /^번/ };
const BAD_STRICT_L = new Set(["시발", "시팔"]);
function findBad(text) {
  const low = String(text == null ? "" : text).replace(/[A-Z]/g, c => c.toLowerCase());
  const idx = []; let norm = "";
  for (let i = 0; i < low.length; i++) if (/[\p{L}\p{N}]/u.test(low[i])) { idx.push(i); norm += low[i]; }
  for (const w of BAD_WORDS) {
    for (let p = norm.indexOf(w); p >= 0; p = norm.indexOf(w, p + 1)) {
      if (BAD_EXCEPT[w] && BAD_EXCEPT[w].test(norm.slice(p + w.length))) continue;
      const a = idx[p], b = idx[p + w.length - 1];
      if (BAD_STRICT_L.has(w) && a > 0 && /[가-힣]/.test(low[a - 1])) continue;
      if (/\s/.test(low.slice(a, b + 1))) {
        const okL = a === 0 || /\s/.test(low[a - 1]), okR = w.length >= 3 || b === low.length - 1 || !/[\p{L}\p{N}]/u.test(low[b + 1]);
        if (!(okL && okR)) continue;
      }
      return true;
    }
  }
  return false;
}
function dropRaw(room, id) { // 채팅 한 줄이 사라질 때 보관해 둔 원문도 같이 지움
  const col = "rooms/" + room + "/raw", c = db[col];
  if (!c || !hasOwn(c, id)) return;
  delete c[id];
  if (!Object.keys(c).length) delete db[col];
}

// ----- 욕설 반복 제한 / 내보내기 -----
// 같은 방에서 욕설을 10분 안에 3번 하면 그 사람의 채팅이 2분간 제한됩니다. 관리자가 내보낸 사람은 그 방에 다시 들어올 수 없습니다.
// 로그인이 없는 서비스라 '사람'은 브라우저가 가진 접속 표시(uid)로만 구분합니다. 새 방이나 다른 브라우저로는 우회될 수 있어요.
const STRIKE_MAX = 3, STRIKE_WINDOW = 10 * 60 * 1000, MUTE_MS = 2 * 60 * 1000;
const strikes = new Map(); // "방코드|uid" -> { times: [욕설 시각들], until: 제한이 풀리는 시각 }
const isBanned = (room, uid) => { const b = db["rooms/" + room + "/bans"]; return !!(b && hasOwn(b, uid)); };
const muteLeft = (room, uid) => { const e = strikes.get(room + "|" + uid); return e && e.until > Date.now() ? e.until - Date.now() : 0; };
const nameOf = (room, uid) => { const p = (db["rooms/" + room + "/players"] || {})[uid]; return (p && p.name) || "참가자"; };
function addSysMsg(room, text) { // 서버가 직접 채팅창에 안내 한 줄을 남김
  const col = "rooms/" + room + "/msgs", c = (db[col] = db[col] || {});
  c["sys_" + Date.now().toString(36) + crypto.randomBytes(3).toString("hex")] = { type: "sys", text, t: Date.now() };
  while (Object.keys(c).length > MSG_MAX) {
    let min = null; const t = k => Number(c[k] && c[k].t) || 0;
    for (const k of Object.keys(c)) if (min === null || t(k) < t(min)) min = k;
    delete c[min]; dropRaw(room, min);
  }
}
function addStrike(room, uid) {
  if (!uid) return 0;
  const key = room + "|" + uid, now = Date.now(), e = strikes.get(key) || { times: [], until: 0 };
  e.times = e.times.filter(t => now - t < STRIKE_WINDOW); e.times.push(now);
  const n = e.times.length; // 지금까지 쌓인 횟수(알림에 "1/3"처럼 보여 주려고 돌려줌)
  if (n >= STRIKE_MAX) {
    e.until = now + MUTE_MS; e.times = [];
    addSysMsg(room, nameOf(room, uid) + "님의 채팅이 " + MUTE_MS / 60000 + "분간 제한되었습니다.");
  }
  strikes.set(key, e);
  return n;
}
function forgetRoom(room) { // 방이 사라지면 그 방의 원문·제한 기록도 함께 지움
  delete db["rooms/" + room + "/raw"]; delete db["rooms/" + room + "/bans"];
  for (const k of [...strikes.keys()]) if (k.startsWith(room + "|")) strikes.delete(k);
}

function json(r, code, obj) {
  r.writeHead(code, { "Content-Type": "application/json;charset=utf-8", "Cache-Control": "no-store" });
  r.end(JSON.stringify(obj));
}
function readJson(req, cb) {
  req.setEncoding("utf8");
  let s = "", over = false;
  req.on("data", c => { if (over) return; s += c; if (s.length > 64*1024) { over = true; cb(new Error("too big")); } });
  req.on("end", () => { if (over) return; let v; try { v = JSON.parse(s || "{}"); } catch (e) { return cb(e); } cb(null, v); });
}

function api(req, r, url) {
  const p = url.pathname, q = url.searchParams;

  // 변경 알림 (방 단위)
  if (p === "/api/events" && req.method === "GET") {
    const room = q.get("room") || "";
    if (!/^[A-Z0-9]{3,6}$/.test(room)) return json(r, 400, { error: "bad-room" });
    if (sseCount >= SSE_MAX || (streams.get(room) && streams.get(room).size >= SSE_ROOM_MAX)) return json(r, 503, { error: "busy" });
    sseCount++;
    r.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-store", "Connection": "keep-alive" });
    r.write(": connected\n\n");
    if (!streams.has(room)) streams.set(room, new Set());
    streams.get(room).add(r);
    const ka = setInterval(() => r.write(": ping\n\n"), 25000);
    req.on("close", () => {
      sseCount--;
      clearInterval(ka);
      const set = streams.get(room);
      if (set) { set.delete(r); if (!set.size) streams.delete(room); }
    });
    return;
  }

  // 문서 1개 읽기
  if (p === "/api/get" && req.method === "GET") {
    const col = q.get("col") || "", id = q.get("id") || "";
    if (!COL_RE.test(col) || !ID_RE.test(id)) return json(r, 400, { error: "bad-path" });
    const c = db[col] || {};
    const has = hasOwn(c, id);
    return json(r, 200, { exists: has, data: has ? c[id] : null });
  }

  // 컬렉션 전체 읽기 (정렬·개수 제한은 브라우저에서 처리)
  if (p === "/api/list" && req.method === "GET") {
    const col = q.get("col") || "";
    if (!COL_RE.test(col)) return json(r, 400, { error: "bad-path" });
    const c = db[col] || {};
    return json(r, 200, { docs: Object.keys(c).map(id => ({ id, data: c[id] })) });
  }

  // 쓰기: set / update(병합) / delete
  if (p === "/api/write" && req.method === "POST") {
    return readJson(req, (err, b) => {
      if (err || !b || typeof b !== "object") return json(r, 400, { error: "bad-json" });
      const { op, col, id } = b;
      let data = b.data;
      if (!COL_RE.test(col) || !ID_RE.test(id)) return json(r, 400, { error: "bad-path" });
      if (op !== "delete" && !isObj(data)) return json(r, 400, { error: "bad-data" });
      if (op !== "set" && op !== "update" && op !== "delete") return json(r, 400, { error: "bad-op" });
      const room = col.split("/")[1], kind = col.split("/")[2];
      if (kind === "meta" && id !== "info") return json(r, 400, { error: "bad-path" });
      // 채팅의 가리기 전 원문(raw)은 문서에서 떼어 서버에만 보관. 비속어가 들어 있는데 가리지 않고 보낸 글도 같이 잡아 둠
      let badRaw = null;
      if (kind === "msgs" && op !== "delete" && isObj(data)) {
        data = Object.assign({}, data);
        const hasRaw = typeof data.raw === "string";
        const rawText = hasRaw ? data.raw.slice(0, 300) : String(data.text == null ? "" : data.text);
        delete data.raw;
        if (op === "set" && data.type === "chat" && (hasRaw || findBad(rawText))) badRaw = { raw: rawText, t: Number(data.t) || Date.now() };
      }
      // 내보내진 사람은 입장·쓰기 불가, 욕설 제한 중인 사람은 채팅 불가
      const actor = kind === "players" ? id : (kind === "msgs" && op === "set" && isObj(data) && data.type === "chat" ? String(data.uid || "") : "");
      if (actor && op !== "delete" && isBanned(room, actor)) return json(r, 403, { error: "banned" });
      if (kind === "msgs" && actor && op === "set") { const left = muteLeft(room, actor); if (left > 0) return json(r, 429, { error: "muted", retryAfter: Math.ceil(left / 1000) }); }
      const cur = db[col] || {};
      let next;
      if (op !== "delete") {
        if (op === "update" && !hasOwn(cur, id)) return json(r, 404, { error: "not-found" });
        next = op === "set" ? data : merge(cur[id], data);
        if (JSON.stringify(next).length > DOC_MAX) return json(r, 413, { error: "too-big" });
        if (op === "set" && !roomExists(room) && roomCount() >= ROOM_MAX) return json(r, 503, { error: "server-full" });
        if (op === "set" && kind === "players" && !hasOwn(cur, id) && Object.keys(cur).length >= PLAYER_MAX) return json(r, 403, { error: "room-full" });
      }
      const c = (db[col] = db[col] || {});
      let strike = 0;
      if (op === "set" || op === "update") {
        c[id] = next;
        if (badRaw) { const rc = (db["rooms/" + room + "/raw"] = db["rooms/" + room + "/raw"] || {}); rc[id] = badRaw; strike = addStrike(room, actor); }
        if (op === "set" && kind === "msgs") {
          const t = k => Number(c[k] && c[k].t) || 0;
          while (Object.keys(c).length > MSG_MAX) {
            let min = null;
            for (const k of Object.keys(c)) if (min === null || t(k) < t(min)) min = k;
            delete c[min];
            dropRaw(room, min);
          }
        }
      } else {
        if (hasOwn(c, id)) delete c[id];
        if (kind === "msgs") dropRaw(room, id);
        if (!Object.keys(c).length) delete db[col];
        if (!roomExists(room)) forgetRoom(room); // 방이 비면 기록 정리
      }
      saveSoon();
      notify(room);
      return json(r, 200, strike ? { ok: true, strike, max: STRIKE_MAX } : { ok: true });
    });
  }

  // 랜덤 채팅: 대기열에 들어가기. 기다리는 사람이 있으면 바로 짝지어 방을 만든다
  if (p === "/api/random/join" && req.method === "POST") {
    return readJson(req, (err, b) => {
      if (err || !b) return json(r, 400, { error: "bad-json" });
      const uid = String(b.uid || "");
      const pack = PACKS.includes(b.pack) ? b.pack : "work";
      if (!ID_RE.test(uid)) return json(r, 400, { error: "bad-uid" });
      pruneLobby();
      if (queue.length >= QUEUE_MAX && !queue.some(x => x.uid === uid)) return json(r, 503, { error: "busy" });
      const idx = queue.findIndex(x => x.uid !== uid);
      if (idx >= 0) {
        if (roomCount() >= ROOM_MAX) return json(r, 503, { error: "server-full" });
        const other = queue.splice(idx, 1)[0];
        const room = newRoomCode();
        db["rooms/" + room + "/meta"] = { info: { round: 1, pack: other.pack, rand: true, seed: Math.floor(Math.random() * 1e9) + 1 } };
        saveSoon();
        matched.set(other.uid, { room, t: Date.now() });
        return json(r, 200, { room });
      }
      const mine = queue.findIndex(x => x.uid === uid);
      if (mine >= 0) queue.splice(mine, 1);
      queue.push({ uid, pack, t: Date.now(), seen: Date.now() });
      return json(r, 200, { waiting: true, online: onlineOthers(uid) });
    });
  }

  // 랜덤 채팅: 짝이 정해졌는지 확인 (기다리는 중 / 방 코드 / 대기 만료)
  if (p === "/api/random/status" && req.method === "GET") {
    const uid = q.get("uid") || "";
    if (!ID_RE.test(uid)) return json(r, 400, { error: "bad-uid" });
    pruneLobby();
    const m = matched.get(uid);
    if (m) { matched.delete(uid); return json(r, 200, { room: m.room }); }
    const mineQ = queue.find(x => x.uid === uid);
    if (mineQ) mineQ.seen = Date.now();
    if (mineQ) return json(r, 200, { waiting: true, online: onlineOthers(uid) });
    return json(r, 200, { gone: true });
  }

  // 랜덤 채팅: 대기 취소
  if (p === "/api/random/cancel" && req.method === "POST") {
    return readJson(req, (err, b) => {
      const uid = b && String(b.uid || "");
      const i = queue.findIndex(x => x.uid === uid);
      if (i >= 0) queue.splice(i, 1);
      return json(r, 200, { ok: true });
    });
  }

  return json(r, 404, { error: "not-found" });
}

// ----- 관리자 (/admin) -----
// ADMIN_TOKEN 환경 변수가 있을 때만 켜집니다. 없으면 /admin 은 존재하지 않는 주소(404)처럼 동작해요.
// 사용자 화면(kkondae.html)에는 관리자 링크가 없고, 관리 기능은 /api 와 별개인 /admin/api 로만 제공돼요.
const ADMIN_TOKEN = process.env.ADMIN_TOKEN || "";
const ADMIN_FILE = path.join(__dirname, "admin.html");
const SESSION_MS = 12 * 3600 * 1000, FAIL_MAX = 5, BLOCK_MS = 10 * 60 * 1000;
const sessions = new Map(); // 로그인 세션 id -> 만료 시각 (메모리에만 보관)
const fails = new Map();    // IP -> { n, until } 로그인 실패 기록
const sha = s => crypto.createHash("sha256").update(String(s)).digest();
const clientIp = req => { const x = String(req.headers["x-forwarded-for"] || "").split(",").map(s => s.trim()).filter(Boolean); return x.length ? x[x.length - 1] : req.socket.remoteAddress || "?"; }; // 프록시(Render)가 붙인 마지막 값
const parseCookies = req => Object.fromEntries(String(req.headers.cookie || "").split(";").map(s => s.trim().split("=")).filter(a => a[0]).map(a => [a[0], a.slice(1).join("=")]));
const isHttps = req => !!req.socket.encrypted || String(req.headers["x-forwarded-proto"] || "").split(",")[0].trim() === "https";
const ROOM_RE = /^[A-Z0-9]{3,6}$/;
function adminJson(r, code, obj, extra) { // 관리자 응답은 검색 노출·캐시를 막음
  r.writeHead(code, Object.assign({ "Content-Type": "application/json;charset=utf-8", "Cache-Control": "no-store", "X-Robots-Tag": "noindex" }, extra || {}));
  r.end(JSON.stringify(obj));
}
function adminAuthed(req) {
  const sid = parseCookies(req).adm, exp = sid && sessions.get(sid);
  if (!exp) return false;
  if (exp < Date.now()) { sessions.delete(sid); return false; }
  return true;
}
function roomSummary(code) {
  const pl = db["rooms/" + code + "/players"] || {}, ms = db["rooms/" + code + "/msgs"] || {}, mt = (db["rooms/" + code + "/meta"] || {}).info || {};
  let last = 0;
  const players = Object.keys(pl).map(id => {
    const p = pl[id] || {};
    last = Math.max(last, Number(p.joinedAt) || 0, Number(p.doneAt) || 0);
    return { id, name: String(p.name || ""), gone: !!p.gone, kicked: !!p.kicked, done: !!p.done, pct: p.pct == null ? null : p.pct, round: p.round || null };
  });
  const msgCount = Object.keys(ms).length;
  for (const k in ms) last = Math.max(last, Number(ms[k] && ms[k].t) || 0);
  const rw = db["rooms/" + code + "/raw"] || {};
  let bad = 0, lastBad = 0;
  for (const k in rw) { if (!hasOwn(ms, k)) continue; bad++; lastBad = Math.max(lastBad, Number(rw[k] && rw[k].t) || 0); }
  const bans = db["rooms/" + code + "/bans"] || {};
  const banned = Object.keys(bans).map(id => ({ id, name: String((bans[id] && bans[id].name) || "참가자") }));
  const muted = [];
  for (const [k, e] of strikes) if (k.startsWith(code + "|") && e.until > Date.now()) { const uid = k.slice(code.length + 1); muted.push({ id: uid, name: nameOf(code, uid), left: Math.ceil((e.until - Date.now()) / 1000) }); }
  return { code, players, msgCount, round: mt.round || null, pack: mt.pack || null, rand: !!mt.rand, last, bad, lastBad, banned, muted };
}
function allRoomCodes() { const s = new Set(); for (const k in db) { const c = k.split("/")[1]; if (ROOM_RE.test(c)) s.add(c); } return [...s]; }
function dropRoom(code) {
  for (const t of ["players", "msgs", "meta"]) delete db["rooms/" + code + "/" + t];
  forgetRoom(code);
  saveSoon();
  notify(code);
}
function admin(req, r, url) {
  if (!ADMIN_TOKEN) { r.writeHead(404); return r.end("404"); }
  const p = url.pathname.replace(/\/+$/, "") || "/";
  if (req.method === "GET" && p === "/admin") { // 로그인 화면과 관리 화면이 들어 있는 페이지 (비밀 정보 없음)
    r.writeHead(200, { "Content-Type": "text/html;charset=utf-8", "Cache-Control": "no-store", "X-Robots-Tag": "noindex", "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer" });
    return fs.createReadStream(ADMIN_FILE).on("error", () => r.destroy()).pipe(r);
  }
  if (req.method === "HEAD") { r.writeHead(404); return r.end(); }
  const post = req.method === "POST";
  if (post && req.headers["x-admin"] !== "1") return adminJson(r, 403, { error: "forbidden" }); // 다른 사이트에서 몰래 보낸 요청 막기
  if (post && p === "/admin/login") {
    const ip = clientIp(req), f = fails.get(ip) || { n: 0, until: 0 };
    if (f.until > Date.now()) return adminJson(r, 429, { error: "blocked", retryAfter: Math.ceil((f.until - Date.now()) / 1000) });
    return readJson(req, (err, b) => {
      if (err || !b) return adminJson(r, 400, { error: "bad-json" });
      if (!crypto.timingSafeEqual(sha(b.token || ""), sha(ADMIN_TOKEN))) {
        f.n++; if (f.n >= FAIL_MAX) { f.until = Date.now() + BLOCK_MS; f.n = 0; }
        fails.set(ip, f);
        console.log("admin login failed from", ip);
        return adminJson(r, 401, { error: "wrong" });
      }
      fails.delete(ip);
      const sid = crypto.randomBytes(24).toString("hex");
      sessions.set(sid, Date.now() + SESSION_MS);
      for (const [k, v] of sessions) if (v < Date.now()) sessions.delete(k);
      return adminJson(r, 200, { ok: true }, { "Set-Cookie": "adm=" + sid + "; HttpOnly; SameSite=Strict; Path=/admin; Max-Age=" + SESSION_MS / 1000 + (isHttps(req) ? "; Secure" : "") });
    });
  }
  if (!adminAuthed(req)) return adminJson(r, 401, { error: "login" });
  if (post && p === "/admin/logout") {
    sessions.delete(parseCookies(req).adm);
    return adminJson(r, 200, { ok: true }, { "Set-Cookie": "adm=; HttpOnly; SameSite=Strict; Path=/admin; Max-Age=0" });
  }
  if (req.method === "GET" && p === "/admin/api/overview") {
    const rooms = allRoomCodes().map(roomSummary).sort((a, b) => (b.bad > 0) - (a.bad > 0) || (b.bad > 0 ? b.lastBad - a.lastBad : b.last - a.last)); // 욕설이 있는 방을 위로
    const badRooms = rooms.filter(x => x.bad > 0).length, badMsgs = rooms.reduce((n, x) => n + x.bad, 0);
    return adminJson(r, 200, { rooms, stats: { rooms: rooms.length, roomMax: ROOM_MAX, online: sseCount, queue: queue.length, badRooms, badMsgs }, now: Date.now() });
  }
  if (req.method === "GET" && p === "/admin/api/room") {
    const code = url.searchParams.get("code") || "";
    if (!ROOM_RE.test(code) || !roomExists(code)) return adminJson(r, 404, { error: "no-room" });
    const ms = db["rooms/" + code + "/msgs"] || {}, rw = db["rooms/" + code + "/raw"] || {};
    const msgs = Object.keys(ms).map(id => {
      const m = { id, type: ms[id].type || "", name: String(ms[id].name || ""), text: String(ms[id].text || ""), t: Number(ms[id].t) || 0 };
      if (hasOwn(rw, id)) { m.bad = true; m.raw = String(rw[id].raw || ""); } // 비속어가 들어 있던 글: 가리기 전 원문
      return m;
    }).sort((a, b) => a.t - b.t);
    return adminJson(r, 200, { room: roomSummary(code), msgs });
  }
  if (post && p === "/admin/api/delete-room") {
    return readJson(req, (err, b) => {
      const code = b && String(b.code || "");
      if (err || !ROOM_RE.test(code)) return adminJson(r, 400, { error: "bad-code" });
      dropRoom(code);
      console.log("admin deleted room", code);
      return adminJson(r, 200, { ok: true });
    });
  }
  if (post && p === "/admin/api/delete-msg") { // 채팅 한 줄 삭제 (보관해 둔 원문도 함께)
    return readJson(req, (err, b) => {
      const code = b && String(b.code || ""), id = b && String(b.id || "");
      if (err || !ROOM_RE.test(code) || !ID_RE.test(id)) return adminJson(r, 400, { error: "bad-input" });
      const col = "rooms/" + code + "/msgs", c = db[col];
      if (!c || !hasOwn(c, id)) return adminJson(r, 404, { error: "no-msg" });
      delete c[id]; dropRaw(code, id);
      if (!Object.keys(c).length) delete db[col];
      saveSoon(); notify(code);
      console.log("admin deleted message", code, id);
      return adminJson(r, 200, { ok: true });
    });
  }
  if (post && p === "/admin/api/kick") { // 참가자 내보내기: 이 방에 다시 못 들어오게 막음
    return readJson(req, (err, b) => {
      const code = b && String(b.code || ""), id = b && String(b.id || "");
      if (err || !ROOM_RE.test(code) || !ID_RE.test(id)) return adminJson(r, 400, { error: "bad-input" });
      const pc = db["rooms/" + code + "/players"], pl = pc && pc[id];
      if (!pl) return adminJson(r, 404, { error: "no-player" });
      const name = String(pl.name || "참가자");
      pc[id] = Object.assign({}, pl, { gone: true, kicked: true }); // 본인 화면이 이 표시를 보고 방에서 나감
      const bc = (db["rooms/" + code + "/bans"] = db["rooms/" + code + "/bans"] || {});
      bc[id] = { name, t: Date.now() };
      addSysMsg(code, name + "님이 관리자에 의해 내보내졌습니다.");
      saveSoon(); notify(code);
      console.log("admin kicked", code, id);
      return adminJson(r, 200, { ok: true });
    });
  }
  if (post && p === "/admin/api/unban") { // 내보내기 해제
    return readJson(req, (err, b) => {
      const code = b && String(b.code || ""), id = b && String(b.id || "");
      if (err || !ROOM_RE.test(code) || !ID_RE.test(id)) return adminJson(r, 400, { error: "bad-input" });
      const bc = db["rooms/" + code + "/bans"];
      if (!bc || !hasOwn(bc, id)) return adminJson(r, 404, { error: "no-ban" });
      delete bc[id]; if (!Object.keys(bc).length) delete db["rooms/" + code + "/bans"];
      saveSoon();
      return adminJson(r, 200, { ok: true });
    });
  }
  if (post && p === "/admin/api/delete-all") {
    return readJson(req, (err, b) => {
      if (err || !b || b.confirm !== "DELETE") return adminJson(r, 400, { error: "confirm" });
      const codes = allRoomCodes(); codes.forEach(dropRoom);
      console.log("admin deleted all rooms:", codes.length);
      return adminJson(r, 200, { ok: true, deleted: codes.length });
    });
  }
  return adminJson(r, 404, { error: "not-found" });
}

http.createServer((q, r) => {
  let url; try { url = new URL(q.url || "/", "http://localhost"); } catch (e) { r.writeHead(400); return r.end(); }
  if (url.pathname === "/admin" || url.pathname.startsWith("/admin/")) return admin(q, r, url);
  if (url.pathname.startsWith("/api/")) return api(q, r, url);
  if (q.method !== "GET" && q.method !== "HEAD") { r.writeHead(405); return r.end(); }
  if (url.pathname === "/logo.png") { // 로고 이미지 (배경 투명)
    r.writeHead(200, { "Content-Type": "image/png", "Cache-Control": "public, max-age=3600", "X-Content-Type-Options": "nosniff" });
    if (q.method === "HEAD") return r.end();
    return fs.createReadStream(LOGO).on("error", () => r.destroy()).pipe(r);
  }
  const im = /^\/images\/([a-z_]{1,24})\.webp$/.exec(url.pathname); // 삼국지 인물 이미지 (영문 소문자·밑줄 파일명만 허용)
  if (im) {
    const file = path.join(IMAGES, im[1] + ".webp");
    return fs.stat(file, (e, st) => {
      if (e || !st.isFile()) { r.writeHead(404); return r.end("404"); } // 없는 이미지(예: 아직 없는 배경)는 깔끔하게 404
      r.writeHead(200, { "Content-Type": "image/webp", "Content-Length": st.size, "Cache-Control": "public, max-age=86400", "X-Content-Type-Options": "nosniff" });
      if (q.method === "HEAD") return r.end();
      fs.createReadStream(file).on("error", () => r.destroy()).pipe(r);
    });
  }
  const sn = /^\/sounds\/([a-z]{1,20})\.mp3$/.exec(url.pathname); // 효과음 (영문 소문자 파일명만 허용)
  if (sn) {
    const file = path.join(SOUNDS, sn[1] + ".mp3");
    return fs.stat(file, (e, st) => {
      if (e || !st.isFile()) { r.writeHead(404); return r.end("404"); }
      r.writeHead(200, { "Content-Type": "audio/mpeg", "Content-Length": st.size, "Cache-Control": "public, max-age=86400", "X-Content-Type-Options": "nosniff" });
      if (q.method === "HEAD") return r.end();
      fs.createReadStream(file).on("error", () => r.destroy()).pipe(r);
    });
  }
  if (url.pathname !== "/" && url.pathname !== "/kkondae.html") { r.writeHead(404); return r.end("404"); }
  r.writeHead(200, { "Content-Type": "text/html;charset=utf-8", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", "X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer", "Content-Security-Policy": "frame-ancestors 'none'; object-src 'none'; base-uri 'none'; form-action 'self'" });
  if (q.method === "HEAD") return r.end();
  fs.createReadStream(FILE).on("error", () => r.destroy()).pipe(r);
}).listen(PORT, HOST, () => console.log("http://localhost:" + PORT));
process.on("uncaughtException", e => console.error("uncaught:", e));
