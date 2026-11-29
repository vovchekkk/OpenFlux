
var UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36";
var BASE_ROOM_URL = "https:

var NUM_ROOMS = 4;
var WS_HANDSHAKE_MS = 15000;
var WS_READ_TIMEOUT_MS = 90000;
var KEEPALIVE_MS = 20000;
var RECONNECT_MIN_MS = 100;
var RECONNECT_MAX_MS = 10000;
var RECONNECT_MULTIPLIER = 1.3;
var ROOM_GONE_RETRY_MIN_MS = 60000;
var ROOM_GONE_RETRY_MAX_MS = 30 * 60000;
var ROOM_DEAD_AFTER_FAILS = 5;

var BATCH_MAX_PACKETS = 256;
var BATCH_MAX_BYTES = 11000;
var MAX_MESSAGE_DATA = 4096;
var BATCH_TIMEOUT_MS = 2;
var SEND_INTERVAL_MS = 18;
var MAX_PAYLOAD_BYTES = 65535;
var BYTES_PER_NUMBER = 6;

var ROOM_RE = /data-room="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;/;
var USER_RE = /data-user="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;/;
var CONN_TOKEN_RE = /<meta[^>]+name="centrifuge-connection-token"[^>]+content="([^"]+)"/;
var CONN_URL_RE = /<meta[^>]+name="centrifuge-connection-url"[^>]+content="([^"]+)"/;
var SUB_URL_RE = /<meta[^>]+name="centrifuge-subscription-token-url"[^>]+content="([^"]+)"/;

var ROOM_CREATE_PAUSE_MS = 500;
var ROOM_CREATE_ATTEMPTS = 6;

var running = false;
var isClient = true;
var rooms = [];
var rrIndex = 0;


function b64urlDecode(s) {
  var b64 = s.replace(/-/g, "+").replace(/_/g, "/");
  var pad = (4 - (b64.length % 4)) % 4;
  for (var i = 0; i < pad; i++) b64 += "=";
  return base64.decode(b64);
}

function b64urlEncode(bytes) {
  return base64.encode(bytes).replace(/\+/g, "-").replace(/\
}

function packRooms(ids) {
  return b64urlEncode(text.encode(JSON.stringify(ids)));
}

function parseRoomList(rawURL) {
  rawURL = (rawURL || "").trim();
  if (!rawURL) return [];
  try {
    var p = url.parse(rawURL);
    var qs = parseQuery(p.search);
    if (qs.rooms) {
      var ids = JSON.parse(text.decode(b64urlDecode(qs.rooms)));
      if (Array.isArray(ids)) return ids;
    } else if (qs.room) {
      return [qs.room];
    }
  } catch (e) {  }
  try {
    var direct = JSON.parse(text.decode(b64urlDecode(rawURL)));
    if (Array.isArray(direct)) return direct;
  } catch (e) {}
  return [];
}

function parseQuery(qs) {
  var out = {};
  if (!qs) return out;
  var parts = qs.split("&");
  for (var i = 0; i < parts.length; i++) {
    if (!parts[i]) continue;
    var kv = parts[i].split("=");
    out[decodeURIComponent(kv[0])] = decodeURIComponent((kv[1] || "").replace(/\+/g, "%20"));
  }
  return out;
}

function originOf(u) {
  var p = url.parse(u);
  return p.protocol + "
}


function Room(idx, id) {
  this.idx = idx;
  this.id = id;
  this.session = http.newSession();
  this.auth = null; 
  this.sock = null;
  this.connected = false;
  this.dead = false;
  this.goneDelay = ROOM_GONE_RETRY_MIN_MS;
  this.reconnectDelay = RECONNECT_MIN_MS;
  this.fails = 0;
  this.rpcId = 2;
  this.pendingWaiters = [];
  this.sendQueue = [];
  this.batch = [];
  this.batchBytes = 0;
  this.batchTimer = null;
  this.sendChain = Promise.resolve();
  this.lastSend = 0;
  this.recvBufs = {}; 
  this.needJoin = true;
}

Room.prototype.nextID = function () { return ++this.rpcId; };

Room.prototype.joinURL = function () {
  return BASE_ROOM_URL + "?room=" + this.id;
};

Room.prototype.authorize = function () {
  return this.authorizeAt(this.joinURL(), this.id);
};

Room.prototype.authorizeAt = async function (roomURL, expectId) {
  var res = await this.session.fetch({
    url: roomURL,
    headers: {
      "User-Agent": UA,
      Accept: "text/html,application/xhtml+xml,application/xml;q=0.9,* });
};

Room.prototype.queuePacket = function (bytes) {
  var pkt = new Uint8Array(bytes);
  if (this.batch.length > 0 && this.batchBytes + 2 + pkt.length > BATCH_MAX_BYTES) {
    this.flushBatch();
  }
  this.batch.push(pkt);
  this.batchBytes += 2 + pkt.length;
  if (this.batch.length >= BATCH_MAX_PACKETS || this.batchBytes >= BATCH_MAX_BYTES) {
    this.flushBatch();
  } else if (this.batch.length === 1) {
    var room = this;
    this.batchTimer = setTimeout(function () { room.flushBatch(); }, BATCH_TIMEOUT_MS);
  }
};

Room.prototype.markDead = function () {
  if (this.dead) return;
  this.dead = true;
};

Room.prototype.markAlive = function () {
  this.goneDelay = ROOM_GONE_RETRY_MIN_MS;
  this.dead = false;
};


Room.prototype.retryDelay = function () {
  if (!this.dead) return this.reconnectDelay;
  var d = this.goneDelay;
  this.goneDelay = Math.min(2 * d, ROOM_GONE_RETRY_MAX_MS);
  return d;
};

Room.prototype.backoff = function () {
  this.reconnectDelay = Math.min(this.reconnectDelay * RECONNECT_MULTIPLIER, RECONNECT_MAX_MS);
};

Room.prototype.run = async function () {
  while (running) {
    if (this.needJoin || this.dead) {
      try {
        await this.authorize();
        this.needJoin = false;
      } catch (e) {
        if (e && e.isRoomGone) this.markDead();
        await sleep(this.retryDelay());
        this.backoff();
        continue;
      }
    }

    var wasReady = false;
    var refused = false;
    try {
      await this.connectAndServe();
      wasReady = true; 
    } catch (e) {
      wasReady = this.connected;
      refused = !!(e && e.isRefused);
    }
    this.connected = false;
    if (!running) return;

    if (wasReady) {
      this.reconnectDelay = RECONNECT_MIN_MS;
      this.fails = 0;
      this.needJoin = false;
    } else {
      this.fails++;
      if (this.fails >= ROOM_DEAD_AFTER_FAILS) this.markDead();
      this.needJoin = refused || this.fails % 2 === 0;
    }
    await sleep(this.retryDelay());
    this.backoff();
  }
};

function sleep(ms) {
  return new Promise(function (resolve) { setTimeout(resolve, ms); });
}


function pickRoom() {
  var n = rooms.length;
  if (n === 0) return null;
  for (var i = 0; i < n; i++) {
    var r = rooms[(rrIndex + i) % n];
    if (r.connected) { rrIndex = (rrIndex + i + 1) % n; return r; }
  }
  return null;
}

async function createRooms(n) {
  var out = [];
  var delay = ROOM_CREATE_PAUSE_MS;
  var lastErr = null;
  for (var i = 0; i < n; i++) {
    var room = null;
    for (var attempt = 0; attempt < ROOM_CREATE_ATTEMPTS; attempt++) {
      if (!running) return out;
      var candidate = new Room(out.length, "");
      try {
        await candidate.authorizeAt(BASE_ROOM_URL, "");
        room = candidate;
        break;
      } catch (e) {
        lastErr = e;
        var msg = String((e && e.message) || e);
        var wait = msg.indexOf("403") !== -1 || msg.indexOf("429") !== -1
          ? Math.min(delay * Math.pow(2, attempt), 30000)
          : delay * (attempt + 1);
        await sleep(wait);
      }
    }
    if (!room) continue;
    room.id = room.auth.roomUUID;
    room.needJoin = false;
    out.push(room);
    if (i < n - 1) await sleep(delay);
  }
  if (out.length === 0) throw new Error("could not create any room: " + ((lastErr && lastErr.message) || lastErr));
  return out;
}

function reportRooms(ids) {
  raise("roomList", { rooms: packRooms(ids) });
}

function beginRooms() {
  setState("connected");
  for (var j = 0; j < rooms.length; j++) rooms[j].run();
}

async function startRooms(ids) {
  try {
    if (ids.length > 0) {
      rooms = [];
      for (var i = 0; i < ids.length; i++) rooms.push(new Room(i, ids[i]));
      var results = await Promise.all(rooms.map(function (r) {
        return r.authorize().then(
          function () { r.needJoin = false; return { ok: true }; },
          function (e) { if (e && e.isRoomGone) r.markDead(); return { ok: false, gone: !!(e && e.isRoomGone) }; }
        );
      }));
      if (!running) return;
      var joined = results.filter(function (x) { return x.ok; }).length;
      var allGone = results.every(function (x) { return x.ok || x.gone; });
      if (joined > 0) {
        reportRooms(ids);
        beginRooms();
        return;
      }
      if (isClient) {
        setState("dead", allGone ? "cupsonline: all rooms are gone" : "cupsonline: no rooms joined");
        return;
      }
      if (!allGone) {
        setState("dead", "cupsonline: saved rooms unreachable");
        return;
      }
    } else if (isClient) {
      setState("dead", "cupsonline: no room ids in url");
      return;
    }

    var created = await createRooms(NUM_ROOMS);
    if (!running) return;
    rooms = created;
    reportRooms(created.map(function (r) { return r.id; }));
    beginRooms();
  } catch (e) {
    setState("dead", String(e));
  }
}

var Transport = {
  info: function () {
    return {
      name: "cupsonline",
      version: "1.1.0",
      mtu: 0,
      reliable: false,
      ordered: false,
      params: [
        { key: "url", label: "Packed room list (?rooms=... or ?room=...); empty on an exit creates new rooms", type: "text", required: false },
      ],
    };
  },

  open: function (cfg) {
    var p = cfg.params || {};
    var raw = p.url || cfg.url || "";
    var ids = parseRoomList(raw);
    isClient = !(p.exit === true || p.exit === "true");
    running = true;
    setState("connecting");
    startRooms(ids);
  },

  write: function (bytes) {
    if (bytes.byteLength > MAX_PAYLOAD_BYTES) {
      throw new Error("cupsonline: packet " + bytes.byteLength + " bytes over the " + MAX_PAYLOAD_BYTES + " limit");
    }
    var room = pickRoom();
    if (!room) throw new Error("cupsonline: no room connected");
    room.queuePacket(bytes);
  },

  close: function () {
    running = false;
    for (var i = 0; i < rooms.length; i++) {
      var r = rooms[i];
      if (r.batchTimer) clearTimeout(r.batchTimer);
      if (r.sock) { try { r.sock.close(); } catch (e) {} }
    }
    rooms = [];
  },
};