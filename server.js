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
      const { op, col, id, data } = b;
      if (!COL_RE.test(col) || !ID_RE.test(id)) return json(r, 400, { error: "bad-path" });
      if (op !== "delete" && !isObj(data)) return json(r, 400, { error: "bad-data" });
      if (op !== "set" && op !== "update" && op !== "delete") return json(r, 400, { error: "bad-op" });
      const room = col.split("/")[1], kind = col.split("/")[2];
      if (kind === "meta" && id !== "info") return json(r, 400, { error: "bad-path" });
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
      if (op === "set" || op === "update") {
        c[id] = next;
        if (op === "set" && kind === "msgs") {
          const t = k => Number(c[k] && c[k].t) || 0;
          while (Object.keys(c).length > MSG_MAX) {
            let min = null;
            for (const k of Object.keys(c)) if (min === null || t(k) < t(min)) min = k;
            delete c[min];
          }
        }
      } else {
        if (hasOwn(c, id)) delete c[id];
        if (!Object.keys(c).length) delete db[col];
      }
      saveSoon();
      notify(room);
      return json(r, 200, { ok: true });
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
    return { id, name: String(p.name || ""), gone: !!p.gone, done: !!p.done, pct: p.pct == null ? null : p.pct, round: p.round || null };
  });
  const msgCount = Object.keys(ms).length;
  for (const k in ms) last = Math.max(last, Number(ms[k] && ms[k].t) || 0);
  return { code, players, msgCount, round: mt.round || null, pack: mt.pack || null, rand: !!mt.rand, last };
}
function allRoomCodes() { const s = new Set(); for (const k in db) { const c = k.split("/")[1]; if (ROOM_RE.test(c)) s.add(c); } return [...s]; }
function dropRoom(code) {
  for (const t of ["players", "msgs", "meta"]) delete db["rooms/" + code + "/" + t];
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
    const rooms = allRoomCodes().map(roomSummary).sort((a, b) => b.last - a.last);
    return adminJson(r, 200, { rooms, stats: { rooms: rooms.length, roomMax: ROOM_MAX, online: sseCount, queue: queue.length }, now: Date.now() });
  }
  if (req.method === "GET" && p === "/admin/api/room") {
    const code = url.searchParams.get("code") || "";
    if (!ROOM_RE.test(code) || !roomExists(code)) return adminJson(r, 404, { error: "no-room" });
    const ms = db["rooms/" + code + "/msgs"] || {};
    const msgs = Object.keys(ms).map(id => ({ id, type: ms[id].type || "", name: String(ms[id].name || ""), text: String(ms[id].text || ""), t: Number(ms[id].t) || 0 })).sort((a, b) => a.t - b.t);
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
