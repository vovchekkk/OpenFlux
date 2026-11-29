package cupsonline

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/p1neappleXpress/OpenFlux/netbind"
	"github.com/p1neappleXpress/OpenFlux/transport"
	"github.com/p1neappleXpress/OpenFlux/utils"
)

var baseRoomURL = "https://interview.cups.online/live-coding/"

func SetBaseRoomURL(u string) (restore func()) {
	old := baseRoomURL
	baseRoomURL = u
	return func() { baseRoomURL = old }
}

const cupsUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/137.0.0.0 Safari/537.36"

type CupsonlineConfig struct {
	WSHandshakeTimeout  time.Duration
	WSReadTimeout       time.Duration
	WSWriteTimeout      time.Duration
	KeepAliveInterval   time.Duration
	ReconnectMinDelay   time.Duration
	ReconnectMaxDelay   time.Duration
	ReconnectMultiplier float64
	HTTPTimeout         time.Duration

	RoomGoneRetryMin time.Duration
	RoomGoneRetryMax time.Duration

	BatchMaxPackets int
	BatchMaxBytes   int
	MaxMessageData  int
	MaxCursors      int
	BatchTimeout    time.Duration

	SendInterval time.Duration
	StreamResyncAfter time.Duration

	SendWindow int

	SendQueueSize int

	ReadBufferSize  int
	WriteBufferSize int
	MaxMessageBytes int

	MaxPayloadBytes int

	NumRooms        int
	RoomCreatePause time.Duration

	StatsInterval time.Duration
	Network string
}

func DefaultCupsonlineConfig() CupsonlineConfig {
	return CupsonlineConfig{
		WSHandshakeTimeout: 15 * time.Second,
		WSReadTimeout:       90 * time.Second,
		WSWriteTimeout:      15 * time.Second,
		KeepAliveInterval:   20 * time.Second,
		ReconnectMinDelay:   100 * time.Millisecond,
		ReconnectMaxDelay:   10 * time.Second,
		ReconnectMultiplier: 1.3,
		HTTPTimeout:         30 * time.Second,

		RoomGoneRetryMin: time.Minute,
		RoomGoneRetryMax: 30 * time.Minute,

		BatchMaxPackets: 256,
		BatchMaxBytes:   22000,
		MaxMessageData: 4096,
		MaxCursors:   1100,
		BatchTimeout: 2 * time.Millisecond,
		SendInterval: 30 * time.Millisecond,
		SendWindow:   3,
		StreamResyncAfter: 2 * time.Second,

		SendQueueSize: 1024,

		ReadBufferSize:  64 << 10,
		WriteBufferSize: 64 << 10,
		MaxMessageBytes: 8 << 20,

		MaxPayloadBytes: 65535,

		NumRooms:        8,
		RoomCreatePause: 500 * time.Millisecond,

		StatsInterval: 5 * time.Second,
	}
}

var (
	reMetaConnToken = regexp.MustCompile(`<meta[^>]+name="centrifuge-connection-token"[^>]+content="([^"]+)"`)
	reMetaConnURL   = regexp.MustCompile(`<meta[^>]+name="centrifuge-connection-url"[^>]+content="([^"]+)"`)
	reMetaSubURL    = regexp.MustCompile(`<meta[^>]+name="centrifuge-subscription-token-url"[^>]+content="([^"]+)"`)
	reDataRoomUUID  = regexp.MustCompile(`data-room="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;`)
	reDataUserUUID  = regexp.MustCompile(`data-user="\{&quot;uuid&quot;:\s*&quot;([0-9a-f-]{36})&quot;`)
)

type cupsAuth struct {
	roomUUID   string
	userUUID   string
	connToken  string
	connURL    string
	subURL     string
	subToken   string
	channel    string
	httpClient *http.Client
	csrfToken  string
}

func authorize(ctx context.Context, roomURL string, session *http.Client) (*cupsAuth, error) {
	client := session
	if client == nil {
		jar, _ := cookiejar.New(nil)
		client = &http.Client{
			Jar:     jar,
			Timeout: 30 * time.Second,
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if len(via) >= 5 {
					return fmt.Errorf("too many redirects")
				}
				return nil
			},
		}
	}

	req, _ := http.NewRequestWithContext(ctx, "GET", roomURL, nil)
	req.Header.Set("User-Agent", cupsUA)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
	req.Header.Set("Accept-Language", "ru-RU,ru;q=0.9")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("GET room: %w", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
		return nil, fmt.Errorf("%w: GET room status %d", errRoomGone, resp.StatusCode)
	}
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("GET room status %d", resp.StatusCode)
	}

	html := string(body)
	a := &cupsAuth{
		roomUUID:   firstMatch(reDataRoomUUID, html),
		userUUID:   firstMatch(reDataUserUUID, html),
		connToken:  firstMatch(reMetaConnToken, html),
		connURL:    firstMatch(reMetaConnURL, html),
		subURL:     firstMatch(reMetaSubURL, html),
		httpClient: client,
	}
	for _, c := range client.Jar.Cookies(mustParseURL(roomURL)) {
		if c.Name == "csrftoken" {
			a.csrfToken = c.Value
			break
		}
	}
	if a.roomUUID == "" || a.userUUID == "" {
		return nil, fmt.Errorf("%w: room/user uuid missing", errRoomGone)
	}
	if a.connToken == "" || a.connURL == "" || a.subURL == "" {
		return nil, fmt.Errorf("centrifuge meta missing")
	}
	if a.csrfToken == "" {
		return nil, fmt.Errorf("csrftoken missing")
	}
	a.channel = fmt.Sprintf("$shared_editor:room-%s", a.roomUUID)

	subBody, _ := json.Marshal(map[string]string{"channel": a.channel})
	req2, _ := http.NewRequestWithContext(ctx, "POST", a.subURL, bytes.NewReader(subBody))
	req2.Header.Set("User-Agent", cupsUA)
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("X-CSRFToken", a.csrfToken)
	req2.Header.Set("Origin", originOf(roomURL))
	req2.Header.Set("Referer", roomURL)

	resp2, err := client.Do(req2)
	if err != nil {
		return nil, fmt.Errorf("POST sub token: %w", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != 200 {
		return nil, fmt.Errorf("sub token status %d", resp2.StatusCode)
	}
	var subResp struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(body2, &subResp); err != nil {
		return nil, err
	}
	a.subToken = subResp.Token
	if a.subToken == "" {
		return nil, fmt.Errorf("empty sub token")
	}
	utils.Debugf("[CUPS] auth OK: room=%s user=%s", a.roomUUID, a.userUUID)
	return a, nil
}

var (
	errRoomGone = errors.New("комната не существует")
	errRefused = errors.New("refused")
	errNoRoom  = errors.New("cups: нет подключённой комнаты")
	errStopped = errors.New("cups: транспорт остановлен")
)

func joinURL(roomUUID string) string { return baseRoomURL + "?room=" + roomUUID }

func joinRoom(ctx context.Context, roomUUID string, session *http.Client) (*cupsAuth, error) {
	a, err := authorize(ctx, joinURL(roomUUID), session)
	if err != nil {
		return nil, err
	}
	if a.roomUUID != roomUUID {
		return nil, fmt.Errorf("%w: вместо неё выдана новая %s", errRoomGone, shortRoom(a.roomUUID))
	}
	return a, nil
}

func readReply(conn *websocket.Conn, timeout time.Duration, id int, what string, other func([]byte)) error {
	deadline := time.Now().Add(timeout)
	for {
		conn.SetReadDeadline(deadline)
		_, raw, err := conn.ReadMessage()
		if err != nil {
			var closeErr *websocket.CloseError
			if errors.As(err, &closeErr) {
				return fmt.Errorf("%w: %s: %v", errRefused, what, err)
			}
			return err
		}
		found := false
		var refusal error
		for _, line := range splitFrame(raw) {
			if !found {
				if ok, err := matchReply(line, id); ok {
					found, refusal = true, err
					continue
				}
			}
			if other != nil {
				other(line)
			}
		}
		if refusal != nil {
			return fmt.Errorf("%w: %s: %v", errRefused, what, refusal)
		}
		if found {
			return nil
		}
	}
}

func matchReply(line []byte, id int) (bool, error) {
	if isPing(line) {
		return false, nil
	}
	var reply struct {
		ID    int `json:"id"`
		Error *struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(line, &reply) != nil || reply.ID != id {
		return false, nil
	}
	if reply.Error != nil {
		return true, fmt.Errorf("%d %s", reply.Error.Code, reply.Error.Message)
	}
	return true, nil
}

func splitFrame(raw []byte) [][]byte {
	var out [][]byte
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		if line = bytes.TrimSpace(line); len(line) > 0 {
			out = append(out, line)
		}
	}
	return out
}

func isPing(line []byte) bool { return string(line) == "{}" }

func shortRoom(roomUUID string) string {
	if len(roomUUID) > 8 {
		return roomUUID[:8]
	}
	return roomUUID
}

func fmtUptime(d time.Duration) string {
	d = d.Round(time.Second)
	h, m, s := int(d.Hours()), int(d.Minutes())%60, int(d.Seconds())%60
	if h > 0 {
		return fmt.Sprintf("%dч%02dм", h, m)
	}
	return fmt.Sprintf("%dм%02dс", m, s)
}

func parseRoomList(rawURL string) []string {
	ids, _ := parseRooms(rawURL)
	return ids
}

func parseRooms(rawURL string) ([]string, bool) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, false
	}
	if u, err := url.Parse(rawURL); err == nil {
		q := u.Query()
		if packed := q.Get("rooms"); packed != "" {
			if ids, striped, err := transport.UnpackRooms(packed); err == nil {
				return ids, striped
			}
		} else if single := q.Get("room"); single != "" {
			return []string{single}, false
		}
	}
	if ids, striped, err := transport.UnpackRooms(rawURL); err == nil {
		return ids, striped
	}
	return nil, false
}

func createRooms(ctx context.Context, baseURL string, n int, pause time.Duration) ([]*cupsAuth, error) {
	if baseURL == "" {
		baseURL = baseRoomURL
	}
	out := make([]*cupsAuth, 0, n)
	delay := pause
	if delay <= 0 {
		delay = 150 * time.Millisecond
	}
	var lastErr error
	for i := 0; i < n; i++ {
		var a *cupsAuth
		for attempt := 0; attempt < 6; attempt++ {
			a, lastErr = authorize(ctx, baseURL, nil)
			if lastErr == nil {
				break
			}
			msg := lastErr.Error()
			var wait time.Duration
			if strings.Contains(msg, "403") || strings.Contains(msg, "429") {
				wait = delay * time.Duration(1<<uint(attempt))
				if wait > 30*time.Second {
					wait = 30 * time.Second
				}
			} else {
				wait = delay * time.Duration(attempt+1)
			}
			utils.Debugf("[CUPS] room %d attempt %d failed: %v (wait %v)", i+1, attempt+1, lastErr, wait)
			if !sleepCtx(ctx, wait) {
				return nil, fmt.Errorf("%w (%v)", errStopped, lastErr)
			}
		}
		if a == nil {
			utils.Debugf("[CUPS] room %d skipped: %v", i+1, lastErr)
			continue
		}
		out = append(out, a)
		utils.Debugf("[CUPS] created room %d/%d: %s", i+1, n, a.roomUUID)
		if i < n-1 && !sleepCtx(ctx, delay) {
			return nil, errStopped
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("could not create any room: %v", lastErr)
	}
	return out, nil
}

func CreateRoomList(ctx context.Context) (string, error) {
	cfg := DefaultCupsonlineConfig()
	auths, err := createRooms(ctx, baseRoomURL, cfg.NumRooms, cfg.RoomCreatePause)
	if err != nil {
		if strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "429") {
			return "", errors.New("cups.online отказывает этому адресу в новых комнатах (похоже на ограничение по частоте), попробуйте позже или выберите другой транспорт")
		}
		return "", err
	}
	ids := make([]string, len(auths))
	for i, a := range auths {
		ids[i] = a.roomUUID
	}
	return transport.PackRooms(ids, stripeNewRooms()), nil
}

func CreateRoom(ctx context.Context) (string, error) {
	cfg := DefaultCupsonlineConfig()
	auths, err := createRooms(ctx, baseRoomURL, 1, cfg.RoomCreatePause)
	if err != nil {
		if strings.Contains(err.Error(), "403") || strings.Contains(err.Error(), "429") {
			return "", errors.New("cups.online отказывает этому адресу в новых комнатах (похоже на ограничение по частоте), попробуйте позже или выберите другой транспорт")
		}
		return "", err
	}
	if len(auths) == 0 {
		return "", errors.New("cups.online не создал комнату")
	}
	return auths[0].roomUUID, nil
}

func packRooms(ids []string) string { return transport.PackRooms(ids, false) }

func unpackRooms(s string) ([]string, error) {
	ids, _, err := transport.UnpackRooms(s)
	return ids, err
}

func envInt(name string) int {
	n, _ := strconv.Atoi(os.Getenv(name))
	return n
}

func stripeNewRooms() bool { return os.Getenv("CUPS_STRIPE") != "0" }

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}


type channelStats struct {
	idx         int
	roomUUID    string
	packetsSent atomic.Uint64
	packetsRecv atomic.Uint64
	bytesSent   atomic.Uint64
	bytesRecv   atomic.Uint64
	batchesSent atomic.Uint64
	batchesRecv atomic.Uint64
	reconnects  atomic.Uint64
	dropped     atomic.Uint64
	rpcErrors   atomic.Uint64 
}


type cupsWS struct {
	idx      int
	roomUUID string
	joinedAt time.Time

	authPtr atomic.Pointer[cupsAuth]
	session *http.Client

	dead        atomic.Bool
	goneDelay   time.Duration 
	lastSend    time.Time     
	onRoomState func()

	config CupsonlineConfig
	conn   *websocket.Conn

	writeMu sync.Mutex
	rpcID   atomic.Int64
	onData  func([]byte)

	ctx       context.Context
	connected atomic.Bool

	recvBufs map[string][]byte
	recvSince map[string]time.Time

	sendQueue chan []byte
	rateLimitedUntil atomic.Int64

	pull atomic.Pointer[func(max int) [][]byte]
	wake chan struct{}
	window   int
	inflight atomic.Int64
	dataIDs  sync.Map
	framed bool

	stats *channelStats
}

func (w *cupsWS) nextID() int64 { return w.rpcID.Add(1) }

func (w *cupsWS) auth() *cupsAuth { return w.authPtr.Load() }

func (w *cupsWS) writeRaw(data []byte) error {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	if w.conn == nil {
		return fmt.Errorf("ws not connected")
	}
	w.conn.SetWriteDeadline(time.Now().Add(w.config.WSWriteTimeout))
	if err := w.conn.WriteMessage(websocket.TextMessage, data); err != nil {
		w.conn.Close()
		return err
	}
	return nil
}

func (w *cupsWS) writeJSON(v interface{}) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return w.writeRaw(data)
}

func (w *cupsWS) currentConn() *websocket.Conn {
	w.writeMu.Lock()
	defer w.writeMu.Unlock()
	return w.conn
}

const roomDeadAfterFails = 5

func (w *cupsWS) run() {
	delay := w.config.ReconnectMinDelay
	fails := 0
	needJoin := w.auth() == nil
	for w.ctx.Err() == nil {
		if needJoin || w.dead.Load() {
			if err := w.join(); err != nil {
				if !sleepCtx(w.ctx, w.retryDelay(delay)) {
					return
				}
				delay = w.backoff(delay)
				continue
			}
			needJoin = false
		}

		err := w.connectAndServe()
		wasReady := w.connected.Swap(false)
		if w.ctx.Err() != nil {
			return
		}
		utils.Debugf("[CUPS] ws error (%s): %v", w.roomUUID, err)
		if wasReady {
			delay = w.config.ReconnectMinDelay
			fails = 0
		} else if fails++; fails == roomDeadAfterFails {
			w.markDead(fmt.Errorf("канал не поднимается %d раз подряд: %v", fails, err))
		}
		w.stats.reconnects.Add(1)
		needJoin = errors.Is(err, errRefused) || (!wasReady && fails%2 == 0)
		if !sleepCtx(w.ctx, w.retryDelay(delay)) {
			return
		}
		delay = w.backoff(delay)
	}
}

func (w *cupsWS) retryDelay(delay time.Duration) time.Duration {
	if !w.dead.Load() {
		return delay
	}
	d := w.goneDelay
	w.goneDelay = min(2*d, w.config.RoomGoneRetryMax)
	return d
}

func (w *cupsWS) backoff(delay time.Duration) time.Duration {
	return min(time.Duration(float64(delay)*w.config.ReconnectMultiplier), w.config.ReconnectMaxDelay)
}

func (w *cupsWS) join() error {
	a, err := joinRoom(w.ctx, w.roomUUID, w.session)
	if err != nil {
		w.session = nil
		if errors.Is(err, errRoomGone) {
			w.markDead(err)
		} else if w.ctx.Err() == nil {
			utils.Debugf("[CUPS] join %s failed: %v", w.roomUUID, err)
		}
		return err
	}
	w.session = a.httpClient
	w.authPtr.Store(a)
	return nil
}

func (w *cupsWS) markDead(err error) {
	if w.dead.Swap(true) {
		return
	}
	utils.Infof("[ERROR] Cups: комната %s закрылась (в работе %s): %v",
		shortRoom(w.roomUUID), fmtUptime(time.Since(w.joinedAt)), err)
	if w.onRoomState != nil {
		w.onRoomState()
	}
}

func (w *cupsWS) markAlive() {
	w.goneDelay = w.config.RoomGoneRetryMin
	if !w.dead.Swap(false) {
		return
	}
	utils.Infof("[CUPS] Cups: комната %s снова доступна", shortRoom(w.roomUUID))
	if w.onRoomState != nil {
		w.onRoomState()
	}
}

func (w *cupsWS) connectAndServe() error {
	a := w.auth()
	wsURL := strings.Replace(a.connURL, "https://", "wss://", 1)
	wsURL = strings.Replace(wsURL, "http://", "ws://", 1)
	wsURL = strings.TrimRight(wsURL, "/") + "/websocket"

	header := http.Header{}
	header.Set("Origin", originOf(a.connURL))
	header.Set("User-Agent", cupsUA)
	for _, c := range a.httpClient.Jar.Cookies(mustParseURL(a.connURL)) {
		header.Add("Cookie", c.Name+"="+c.Value)
	}

	dial := netbind.DialContextFor(w.config.Network)
	if w.framed {
		dial = dialLane(dial)
	}
	dialer := websocket.Dialer{
		NetDialContext:   dial,
		HandshakeTimeout: w.config.WSHandshakeTimeout,
		ReadBufferSize:   w.config.ReadBufferSize,
		WriteBufferSize:  w.config.WriteBufferSize,
	}
	conn, _, err := dialer.DialContext(w.ctx, wsURL, header)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	unhook := context.AfterFunc(w.ctx, func() { conn.Close() })
	defer unhook()
	w.writeMu.Lock()
	w.conn = conn
	w.writeMu.Unlock()
	defer func() {
		w.writeMu.Lock()
		w.conn = nil
		w.writeMu.Unlock()
		conn.Close()
	}()

	conn.SetReadLimit(int64(w.config.MaxMessageBytes))
	w.recvBufs = nil
	w.recvSince = nil
	w.inflight.Store(0)
	w.dataIDs.Range(func(k, _ any) bool { w.dataIDs.Delete(k); return true })

	if err := w.writeJSON(map[string]interface{}{
		"id": 1, "connect": map[string]interface{}{"token": a.connToken, "name": "js"},
	}); err != nil {
		return err
	}
	if err := readReply(conn, w.config.WSHandshakeTimeout, 1, "connect", w.handleReply); err != nil {
		return err
	}
	if err := w.writeJSON(map[string]interface{}{
		"id": 2, "subscribe": map[string]interface{}{"channel": a.channel, "token": a.subToken},
	}); err != nil {
		return err
	}
	if err := readReply(conn, w.config.WSHandshakeTimeout, 2, "subscribe", w.handleReply); err != nil {
		return err
	}
	w.connected.Store(true)
	w.markAlive()
	select {
	case w.wake <- struct{}{}:
	default:
	}
	utils.Debugf("[CUPS] WS ready: %s", a.roomUUID)

	kaStop := make(chan struct{})
	go w.keepAliveLoop(kaStop)
	defer close(kaStop)

	for {
		conn.SetReadDeadline(time.Now().Add(w.config.WSReadTimeout))
		_, raw, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		w.handleMessage(raw)
	}
}

func (w *cupsWS) keepAliveLoop(stop chan struct{}) {
	t := time.NewTicker(w.config.KeepAliveInterval)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-w.ctx.Done():
			return
		case <-t.C:
			_ = w.writeJSON(map[string]interface{}{
				"rpc": map[string]interface{}{
					"method": "shared_editor_ping",
					"data":   map[string]interface{}{"room": w.auth().roomUUID, "user": w.auth().userUUID},
				},
				"id": w.nextID(),
			})
		}
	}
}

func (w *cupsWS) sendLoop() {
	if src := w.pull.Load(); src != nil {
		w.pullLoop(*src)
		return
	}
	batch := make([][]byte, 0, w.config.BatchMaxPackets)
	totalBytes := 0
	timer := time.NewTimer(w.config.BatchTimeout)
	timer.Stop()
	defer timer.Stop()

	flush := func() {
		timer.Stop()
		if len(batch) == 0 {
			return
		}
		if !w.connected.Load() {
			w.stats.dropped.Add(uint64(len(batch)))
		} else if err := w.sendBatch(batch); err != nil {
			w.stats.dropped.Add(uint64(len(batch)))
			utils.Debugf("[CUPS] batch send (%s): %v", w.roomUUID, err)
		}
		clear(batch)
		batch = batch[:0]
		totalBytes = 0
	}

	for {
		select {
		case <-w.ctx.Done():
			return
		case pkt := <-w.sendQueue:
			if len(batch) > 0 && totalBytes+2+len(pkt) > w.config.BatchMaxBytes {
				flush()
			}
			batch = append(batch, pkt)
			totalBytes += 2 + len(pkt)
			if len(batch) >= w.config.BatchMaxPackets || totalBytes >= w.config.BatchMaxBytes {
				flush()
			} else if len(batch) == 1 {
				timer.Reset(w.config.BatchTimeout)
			}
		case <-timer.C:
			flush()
		}
	}
}

func (w *cupsWS) sendBatch(batch [][]byte) error {
	var buf bytes.Buffer
	var hdr [2]byte
	totalRaw := 0
	for _, p := range batch {
		binary.BigEndian.PutUint16(hdr[:], uint16(len(p)))
		buf.Write(hdr[:])
		buf.Write(p)
		totalRaw += len(p)
	}
	blob := buf.Bytes()

	for off := 0; off < len(blob); off += w.config.MaxMessageData {
		end := min(off+w.config.MaxMessageData, len(blob))
		if err := w.pace(); err != nil {
			return err
		}
		if err := w.sendChunk(blob[off:end]); err != nil {
			return err
		}
	}
	w.stats.packetsSent.Add(uint64(len(batch)))
	w.stats.bytesSent.Add(uint64(totalRaw))
	w.stats.batchesSent.Add(1)
	return nil
}

var cupsNow = time.Now

func (w *cupsWS) pullLoop(src func(max int) [][]byte) {
	var hdr [2]byte
	var next []byte 
	buf := make([]byte, 0, w.config.MaxMessageData)
	idle := time.NewTimer(time.Hour)
	defer idle.Stop()
	add := func(p []byte) bool {
		if len(buf)+2+len(p) > w.config.MaxMessageData {
			return false
		}
		binary.BigEndian.PutUint16(hdr[:], uint16(len(p)))
		buf = append(buf, hdr[:]...)
		buf = append(buf, p...)
		w.stats.packetsSent.Add(1)
		w.stats.bytesSent.Add(uint64(len(p)))
		return true
	}
	for w.ctx.Err() == nil {
		if !w.connected.Load() {
			if !sleepCtx(w.ctx, 50*time.Millisecond) {
				return
			}
			continue
		}
		for w.window > 0 && w.inflight.Load() >= int64(w.window) && w.connected.Load() {
			idle.Reset(lanePollIdle)
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			case <-idle.C:
			}
			idle.Stop()
		}
		if !w.connected.Load() {
			continue
		}
		if err := w.pace(); err != nil {
			return
		}
		buf = buf[:0]
		if next != nil && add(next) {
			next = nil
		}
		for next == nil {
			pieces := src(1)
			if len(pieces) == 0 {
				break
			}
			for _, p := range pieces {
				if next != nil || !add(p) {
					next = p
				}
			}
		}
		if len(buf) == 0 {
			if next != nil {
				w.stats.dropped.Add(1)
				next = nil
				continue
			}
			idle.Reset(lanePollIdle)
			select {
			case <-w.ctx.Done():
				return
			case <-w.wake:
			case <-idle.C:
			}
			idle.Stop()
			continue
		}
		w.lastSend = time.Now()
		id := w.nextID()
		w.dataIDs.Store(id, struct{}{})
		w.inflight.Add(1)
		if err := w.sendChunkID(buf, id); err != nil {
			w.dataIDs.Delete(id)
			w.inflight.Add(-1)
			w.stats.dropped.Add(1)
			utils.Debugf("[CUPS] lane send (%s): %v", w.roomUUID, err)
			continue
		}
		w.stats.batchesSent.Add(1)
	}
}

const laneSendBuffer = 64 << 10

func dialLane(dial func(ctx context.Context, network, addr string) (net.Conn, error)) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if tc, ok := c.(*net.TCPConn); ok {
			_ = tc.SetWriteBuffer(laneSendBuffer)
		}
		return c, nil
	}
}

const lanePollIdle = 50 * time.Millisecond

func (w *cupsWS) pace() error {
	if until := w.rateLimitedUntil.Load(); until > 0 {
		now := time.Now().UnixNano()
		if until > now {
			d := time.Duration(until - now)
			if !sleepCtx(w.ctx, d) {
				return errStopped
			}
		}
	}
	if w.config.SendInterval <= 0 {
		return nil
	}
	if d := w.config.SendInterval - time.Since(w.lastSend); d > 0 {
		if !sleepCtx(w.ctx, d) {
			return errStopped
		}
	}
	w.lastSend = time.Now()
	return nil
}

func (w *cupsWS) sendChunk(chunk []byte) error {
	return w.sendChunkID(chunk, w.nextID())
}

func (w *cupsWS) sendChunkID(chunk []byte, id int64) error {
	payload := make([]byte, 2+len(chunk))
	binary.BigEndian.PutUint16(payload[:2], uint16(len(chunk)))
	copy(payload[2:], chunk)

	msg := map[string]interface{}{
		"rpc": map[string]interface{}{
			"method": "shared_editor_change_cursors",
			"data": map[string]interface{}{
				"cursors": cursorsFromBytes(payload),
				"ranges":  rangesFromBytes(payload),
				"room":    w.auth().roomUUID,
				"user":    w.auth().userUUID,
			},
		},
		"id": id,
	}
	return w.writeJSON(msg)
}

const bytesPerNumber = 6

func rangesFromBytes(blob []byte) []map[string]interface{} {
	nums := packNumbers(blob)
	for len(nums)%4 != 0 {
		nums = append(nums, 0)
	}
	ranges := make([]map[string]interface{}, 0, len(nums)/4)
	for i := 0; i < len(nums); i += 4 {
		ranges = append(ranges, map[string]interface{}{
			"startRow": nums[i],
			"startCol": nums[i+1],
			"endRow":   nums[i+2],
			"endCol":   nums[i+3],
		})
	}
	return ranges
}

func bytesFromRanges(ranges []interface{}) []byte {
	nums := make([]uint64, 0, len(ranges)*4)
	for _, r := range ranges {
		m, _ := r.(map[string]interface{})
		if m == nil {
			return nil
		}
		sRow, ok1 := asCursorInt(m["startRow"])
		sCol, ok2 := asCursorInt(m["startCol"])
		eRow, ok3 := asCursorInt(m["endRow"])
		eCol, ok4 := asCursorInt(m["endCol"])
		if !ok1 || !ok2 || !ok3 || !ok4 {
			return nil
		}
		nums = append(nums, sRow, sCol, eRow, eCol)
	}
	return bytesFromNumbers(nums)
}

func cursorsFromBytes(blob []byte) []map[string]interface{} {
	nums := packNumbers(blob)
	cursors := make([]map[string]interface{}, 0, (len(nums)+1)/2)
	for i := 0; i < len(nums); i += 2 {
		c := map[string]interface{}{"row": nums[i], "column": uint64(0)}
		if i+1 < len(nums) {
			c["column"] = nums[i+1]
		}
		cursors = append(cursors, c)
	}
	return cursors
}

func packNumbers(blob []byte) []uint64 {
	n := (len(blob) + bytesPerNumber - 1) / bytesPerNumber
	out := make([]uint64, n)
	for i := range out {
		var v uint64
		for j := 0; j < bytesPerNumber; j++ {
			v <<= 8
			if idx := i*bytesPerNumber + j; idx < len(blob) {
				v |= uint64(blob[idx])
			}
		}
		out[i] = v
	}
	return out
}

func bytesFromNumbers(nums []uint64) []byte {
	out := make([]byte, 0, len(nums)*bytesPerNumber)
	for _, v := range nums {
		var b [bytesPerNumber]byte
		for j := bytesPerNumber - 1; j >= 0; j-- {
			b[j] = byte(v)
			v >>= 8
		}
		out = append(out, b[:]...)
	}
	return out
}

func asCursorInt(v interface{}) (uint64, bool) {
	switch n := v.(type) {
	case float64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case uint64:
		return n, true
	case int64:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	case int:
		if n < 0 {
			return 0, false
		}
		return uint64(n), true
	default:
		return 0, false
	}
}

func (w *cupsWS) handleMessage(raw []byte) {
	for _, line := range splitFrame(raw) {
		w.handleReply(line)
	}
}

func (w *cupsWS) handleReply(raw []byte) {
	if isPing(raw) {
		_ = w.writeRaw([]byte("{}"))
		return
	}
	var obj map[string]interface{}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return
	}
	if idf, ok := obj["id"].(float64); ok {
		if _, had := w.dataIDs.LoadAndDelete(int64(idf)); had {
			if w.inflight.Add(-1) < 0 {
				w.inflight.Store(0)
			}
			select {
			case w.wake <- struct{}{}:
			default:
			}
		}
	}
	if e, ok := obj["error"]; ok {
		if errMap, ok := e.(map[string]interface{}); ok {
			if code, _ := errMap["code"].(float64); int(code) == 429 {
				w.rateLimitedUntil.Store(time.Now().Add(500 * time.Millisecond).UnixNano())
			}
		}
		if n := w.stats.rpcErrors.Add(1); n == 1 || n%100 == 0 {
			utils.Debugf("[CUPS] room %s turned down a message (%d so far): %v", shortRoom(w.roomUUID), n, e)
		}
		return
	}
	push, ok := obj["push"].(map[string]interface{})
	if !ok {
		return
	}
	pub, _ := push["pub"].(map[string]interface{})
	data, _ := pub["data"].(map[string]interface{})
	if data == nil {
		return
	}
	if t, _ := data["type"].(string); t != "cursors_update" {
		return
	}
	payload, _ := data["payload"].(map[string]interface{})
	if payload == nil {
		return
	}
	sender, _ := payload["user_uuid"].(string)
	if sender == w.auth().userUUID {
		return
	}
	var decoded []byte
	if ranges, _ := payload["ranges"].([]interface{}); len(ranges) > 0 {
		decoded = bytesFromRanges(ranges)
	}
	if len(decoded) == 0 {
		cursors, _ := payload["cursors"].([]interface{})
		if len(cursors) == 0 {
			return
		}
		nums := make([]uint64, 0, len(cursors)*2)
		for _, c := range cursors {
			m, _ := c.(map[string]interface{})
			if m == nil {
				return
			}
			row, ok := asCursorInt(m["row"])
			if !ok {
				return
			}
			col, _ := asCursorInt(m["column"])
			nums = append(nums, row, col)
		}
		decoded = bytesFromNumbers(nums)
	}
	if len(decoded) < 2 {
		return
	}
	dataLen := int(binary.BigEndian.Uint16(decoded[:2]))
	if 2+dataLen > len(decoded) {
		return
	}
	chunk := decoded[2 : 2+dataLen]
	if w.framed {
		w.readWhole(chunk)
		return
	}

	if w.recvBufs == nil {
		w.recvBufs = make(map[string][]byte)
		w.recvSince = make(map[string]time.Time)
	}
	now := cupsNow()
	pending := len(w.recvBufs[sender]) > 0
	if pending && w.config.StreamResyncAfter > 0 && now.Sub(w.recvSince[sender]) > w.config.StreamResyncAfter {
		utils.Debugf("[CUPS] recv %s: %d bytes of a packet never completed, starting the stream afresh", w.roomUUID, len(w.recvBufs[sender]))
		delete(w.recvBufs, sender)
		pending = false
	}
	buf := append(w.recvBufs[sender], chunk...)
	adv, count, total := 0, 0, 0
	for len(buf)-adv >= 2 {
		ln := int(binary.BigEndian.Uint16(buf[adv : adv+2]))
		if ln == 0 {
			adv = len(buf)
			break
		}
		if len(buf)-adv < 2+ln {
			break 
		}
		pkt := buf[adv+2 : adv+2+ln]
		if w.onData != nil {
			w.onData(pkt)
		}
		adv += 2 + ln
		count++
		total += ln
	}
	rest := append(buf[:0], buf[adv:]...)
	switch {
	case len(rest) == 0:
		delete(w.recvBufs, sender)
		delete(w.recvSince, sender)
	case len(rest) > w.config.MaxPayloadBytes+w.config.MaxMessageData:
		utils.Debugf("[CUPS] recv stream out of sync (%s), resetting", w.roomUUID)
		delete(w.recvBufs, sender)
		delete(w.recvSince, sender)
	default:
		w.recvBufs[sender] = rest
		if !pending || count > 0 {
			w.recvSince[sender] = now
		}
	}
	if count > 0 {
		w.stats.packetsRecv.Add(uint64(count))
		w.stats.bytesRecv.Add(uint64(total))
		w.stats.batchesRecv.Add(1)
	}
}

func (w *cupsWS) readWhole(chunk []byte) {
	count, total := 0, 0
	for len(chunk) >= 2 {
		ln := int(binary.BigEndian.Uint16(chunk))
		if ln == 0 || 2+ln > len(chunk) {
			break
		}
		if w.onData != nil {
			w.onData(chunk[2 : 2+ln])
		}
		chunk = chunk[2+ln:]
		count++
		total += ln
	}
	if count > 0 {
		w.stats.packetsRecv.Add(uint64(count))
		w.stats.bytesRecv.Add(uint64(total))
		w.stats.batchesRecv.Add(1)
	}
}

func (w *cupsWS) Send(data []byte) error {
	select {
	case w.sendQueue <- data:
		return nil
	case <-w.ctx.Done():
		return errStopped
	}
}


type CupsonlineTransport struct {
	*transport.BaseTransport

	baseURL string
	roomIDs   []string
	config    CupsonlineConfig
	isClient  bool
	clientErr error
	striped bool
	stripe  atomic.Pointer[transport.StripedTransport]

	roomsMu    sync.Mutex
	roomList   string
	onRoomList func(packed string)

	ctx    context.Context
	cancel context.CancelFunc

	wss []*cupsWS
	rr atomic.Uint32

	statsStart time.Time
}

func (t *CupsonlineTransport) IsClient() bool { return t.isClient }

func NewCupsonlineTransport(rawURL string, cfg transport.TransportConfig, isClient bool) *CupsonlineTransport {
	ctx, cancel := context.WithCancel(context.Background())
	t := &CupsonlineTransport{
		BaseTransport: transport.NewBaseTransport(cfg),
		config:        DefaultCupsonlineConfig(),
		isClient:      isClient,
		ctx:           ctx,
		cancel:        cancel,
		statsStart:    time.Now(),
	}

	t.config.Network = cfg.Network
	t.baseURL = baseRoomURL
	if ms := envInt("CUPS_SEND_MS"); ms > 0 {
		t.config.SendInterval = time.Duration(ms) * time.Millisecond
	}
	if n := envInt("CUPS_MSG_BYTES"); n >= 1024 && n <= 6144 {
		t.config.MaxMessageData = n
	}
	if s := os.Getenv("CUPS_WINDOW"); s != "" {
		if n, err := strconv.Atoi(s); err == nil && n >= 0 {
			t.config.SendWindow = n
		}
	}
	if n := envInt("CUPS_ROOMS"); n > 0 && n <= transport.MaxLanes() {
		t.config.NumRooms = n
	}
	t.roomIDs, t.striped = parseRooms(rawURL)
	if len(t.roomIDs) == 0 && !isClient {
		t.striped = stripeNewRooms()
	}
	if isClient && len(t.roomIDs) == 0 {
		t.clientErr = fmt.Errorf("client mode: --url must contain base64 room list")
	}
	return t
}

type roomSlot struct {
	id   string
	auth *cupsAuth 
	err  error     
}

func (t *CupsonlineTransport) Start() error {
	if t.clientErr != nil {
		return t.clientErr
	}
	if err := t.BaseTransport.Start(); err != nil {
		return err
	}

	slots, err := t.enterRooms()
	if err != nil {
		return err
	}
	if t.ctx.Err() != nil {
		return errStopped
	}

	joinedAt := time.Now()
	wss := make([]*cupsWS, len(slots))
	for i, s := range slots {
		ws := &cupsWS{
			idx:         i,
			roomUUID:    s.id,
			joinedAt:    joinedAt,
			goneDelay:   t.config.RoomGoneRetryMin,
			onRoomState: t.reportRooms,
			config:      t.config,
			ctx:         t.ctx,
			sendQueue:   make(chan []byte, t.config.SendQueueSize),
			wake:        make(chan struct{}, 1),
			window:      t.config.SendWindow,
			framed:      t.striped,
			stats:       &channelStats{idx: i, roomUUID: s.id},
		}
		ws.rpcID.Store(2)
		if s.auth != nil {
			ws.authPtr.Store(s.auth)
			ws.session = s.auth.httpClient
		}
		ws.dead.Store(errors.Is(s.err, errRoomGone))
		ws.onData = t.CallReceive
		wss[i] = ws
	}
	t.wss = wss
	if t.striped {
		if err := t.startStripe(); err != nil {
			return err
		}
	}
	for _, ws := range wss {
		go ws.run()
		go ws.sendLoop()
	}

	utils.Debugf("[CUPS] transport started: %d channels, striped=%v", len(t.wss), t.striped)
	t.SetConnected(true)

	go t.statsLoop()
	return nil
}

func (t *CupsonlineTransport) enterRooms() ([]roomSlot, error) {
	if len(t.roomIDs) > 0 {
		slots := t.joinListed()
		joined, allGone := 0, true
		for _, s := range slots {
			if s.auth != nil {
				joined++
			} else if !errors.Is(s.err, errRoomGone) {
				allGone = false
			}
		}
		if t.ctx.Err() != nil {
			return nil, errStopped
		}
		utils.Infof("[CUPS] Cups: зашли в %d из %d комнат", joined, len(slots))
		if joined > 0 {
			t.setRoomList(t.roomIDs)
			return slots, nil
		}
		switch {
		case t.isClient && allGone:
			utils.Infof("[ERROR] Cups: все комнаты закрыты - пересоздайте комнаты на ноде (запуск без --url) и обновите строку в профиле")
			return nil, fmt.Errorf("no rooms joined: all rooms are gone")
		case t.isClient:
			utils.Infof("[ERROR] Cups: ни одна комната не отвечает - проверьте сеть")
			return nil, fmt.Errorf("no rooms joined")
		case !allGone:
			utils.Infof("[ERROR] Cups: сохранённые комнаты не отвечают - новые не создаю, чтобы строка на телефоне осталась прежней")
			return nil, fmt.Errorf("saved rooms unreachable")
		}
		utils.Infof("[ERROR] Cups: сохранённые комнаты закрыты, создаю новые - строку на телефоне нужно будет заменить")
	}

	auths, err := createRooms(t.ctx, t.baseURL, t.config.NumRooms, t.config.RoomCreatePause)
	if err != nil {
		return nil, fmt.Errorf("create rooms: %w", err)
	}
	slots := make([]roomSlot, len(auths))
	ids := make([]string, len(auths))
	for i, a := range auths {
		slots[i] = roomSlot{id: a.roomUUID, auth: a}
		ids[i] = a.roomUUID
	}
	fmt.Printf("\n=== COPY THIS TO CLIENT ===\n")
	fmt.Printf("%s\n", transport.PackRooms(ids, t.striped))
	fmt.Printf("===========================\n")
	fmt.Printf("Save it and pass it back as --url to reuse these rooms after a restart.\n\n")
	t.setRoomList(ids)
	return slots, nil
}

func (t *CupsonlineTransport) RoomList() string {
	t.roomsMu.Lock()
	defer t.roomsMu.Unlock()
	return t.roomList
}

func (t *CupsonlineTransport) OnRoomList(f func(packed string)) {
	t.roomsMu.Lock()
	t.onRoomList = f
	t.roomsMu.Unlock()
}

func (t *CupsonlineTransport) setRoomList(ids []string) {
	packed := transport.PackRooms(ids, t.striped)
	t.roomsMu.Lock()
	changed := packed != t.roomList
	t.roomList = packed
	f := t.onRoomList
	t.roomsMu.Unlock()
	if changed && f != nil {
		f(packed)
	}
}

func (t *CupsonlineTransport) joinListed() []roomSlot {
	slots := make([]roomSlot, len(t.roomIDs))
	var wg sync.WaitGroup
	for i, id := range t.roomIDs {
		slots[i].id = id
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots[i].auth, slots[i].err = joinRoom(t.ctx, id, nil)
		}()
	}
	wg.Wait()
	for _, s := range slots {
		if s.err != nil && t.ctx.Err() == nil {
			utils.Infof("[ERROR] Cups: не удалось зайти в комнату %s: %v", shortRoom(s.id), s.err)
		}
	}
	return slots
}

func (t *CupsonlineTransport) Stop() error {
	t.cancel()
	t.SetConnected(false)
	if st := t.stripe.Load(); st != nil {
		_ = st.Stop()
	}
	return t.BaseTransport.Stop()
}

func (t *CupsonlineTransport) Send(data []byte) error {
	if st := t.stripe.Load(); st != nil {
		return st.Send(data)
	}
	if len(data) > t.config.MaxPayloadBytes {
		return fmt.Errorf("cups: посылка %d байт больше предела %d: %w", len(data), t.config.MaxPayloadBytes, transport.ErrRecordTooLarge)
	}
	ws := t.pickRoom()
	if ws == nil {
		return errNoRoom
	}
	return ws.Send(data)
}

func (t *CupsonlineTransport) pickRoom() *cupsWS {
	n := len(t.wss)
	if n == 0 {
		return nil
	}
	start := int(t.rr.Add(1))
	for i := 0; i < n; i++ {
		ws := t.wss[(start+i)%n]
		if ws.connected.Load() {
			return ws
		}
	}
	return nil
}

func (t *CupsonlineTransport) Receive(callback func([]byte)) {
	t.BaseTransport.Receive(callback)
}

func (t *CupsonlineTransport) IsConnected() bool {
	if !t.BaseTransport.IsConnected() {
		return false
	}
	for _, ws := range t.wss {
		if ws.connected.Load() {
			return true
		}
	}
	return false
}

func (t *CupsonlineTransport) reportRooms() {
	alive := 0
	for _, ws := range t.wss {
		if !ws.dead.Load() {
			alive++
		}
	}
	utils.Infof("[CUPS] Cups: живых комнат %d/%d", alive, len(t.wss))
	if alive == 0 {
		utils.Infof("[ERROR] Cups: все комнаты недоступны - пересоздайте комнаты на ноде (запуск без --url) и обновите строку в профиле")
	}
}

func (t *CupsonlineTransport) Stats() transport.TransportStats {
	var sent, recv, bytesSent, bytesRecv, reconnects uint64
	for _, ws := range t.wss {
		sent += ws.stats.packetsSent.Load()
		recv += ws.stats.packetsRecv.Load()
		bytesSent += ws.stats.bytesSent.Load()
		bytesRecv += ws.stats.bytesRecv.Load()
		reconnects += ws.stats.reconnects.Load()
	}
	base := t.BaseTransport.Stats()
	return transport.TransportStats{
		BytesSent:     bytesSent,
		BytesReceived: bytesRecv,
		PacketsSent:   sent,
		PacketsRecv:   recv,
		Reconnects:    reconnects,
		Connected:     t.IsConnected(),
		Uptime:        base.Uptime,
	}
}

func (t *CupsonlineTransport) statsLoop() {
	tick := time.NewTicker(t.config.StatsInterval)
	defer tick.Stop()

	lastSent := make([]uint64, len(t.wss))

	lastMsgs := make([]uint64, len(t.wss))
	lastRecv := make([]uint64, len(t.wss))
	lastBytesSent := make([]uint64, len(t.wss))
	lastBytesRecv := make([]uint64, len(t.wss))
	var lastTotalSent, lastTotalRecv, lastTotalBytesSent, lastTotalBytesRecv uint64

	for {
		select {
		case <-t.ctx.Done():
			return
		case <-tick.C:
			var totalSent, totalRecv, totalBytesSent, totalBytesRecv uint64
			for i, ws := range t.wss {
				s := ws.stats.packetsSent.Load()
				r := ws.stats.packetsRecv.Load()
				bs := ws.stats.bytesSent.Load()
				br := ws.stats.bytesRecv.Load()

				dS := s - lastSent[i]
				dR := r - lastRecv[i]
				dBS := bs - lastBytesSent[i]
				dBR := br - lastBytesRecv[i]

				lastSent[i] = s
				lastRecv[i] = r
				lastBytesSent[i] = bs
				lastBytesRecv[i] = br

				totalSent += s
				totalRecv += r
				totalBytesSent += bs
				totalBytesRecv += br

				msgs := ws.stats.batchesSent.Load()
				dM := msgs - lastMsgs[i]
				lastMsgs[i] = msgs
				avgMsg := 0.0
				if dM > 0 {
					avgMsg = float64(dBS) / float64(dM)
				}
				utils.Debugf("[CH-%02d %s] msgs=%.1f/s avg=%.0fB inflight=%d  tx=%d pkt/s (%.1f KB/s)  rx=%d pkt/s (%.1f KB/s)  drop=%d  reconn=%d  conn=%v",
					i, shortRoom(ws.roomUUID),
					float64(dM)/t.config.StatsInterval.Seconds(), avgMsg, ws.inflight.Load(),
					dS/uint64(t.config.StatsInterval.Seconds()),
					float64(dBS)/t.config.StatsInterval.Seconds()/1024,
					dR/uint64(t.config.StatsInterval.Seconds()),
					float64(dBR)/t.config.StatsInterval.Seconds()/1024,
					ws.stats.dropped.Load(),
					ws.stats.reconnects.Load(),
					ws.connected.Load(),
				)
			}
			dtS := totalSent - lastTotalSent
			dtR := totalRecv - lastTotalRecv
			dtBS := totalBytesSent - lastTotalBytesSent
			dtBR := totalBytesRecv - lastTotalBytesRecv
			lastTotalSent = totalSent
			lastTotalRecv = totalRecv
			lastTotalBytesSent = totalBytesSent
			lastTotalBytesRecv = totalBytesRecv

			utils.Debugf("[CUPS-TOTAL] tx=%d pkt/s (%.1f KB/s)  rx=%d pkt/s (%.1f KB/s)  uptime=%v",
				dtS/uint64(t.config.StatsInterval.Seconds()),
				float64(dtBS)/t.config.StatsInterval.Seconds()/1024,
				dtR/uint64(t.config.StatsInterval.Seconds()),
				float64(dtBR)/t.config.StatsInterval.Seconds()/1024,
				time.Since(t.statsStart).Round(time.Second),
			)
		}
	}
}

func (t *CupsonlineTransport) RoomUUIDs() []string {
	out := make([]string, 0, len(t.wss))
	for _, ws := range t.wss {
		out = append(out, ws.roomUUID)
	}
	return out
}


func firstMatch(re *regexp.Regexp, s string) string {
	m := re.FindStringSubmatch(s)
	if len(m) < 2 {
		return ""
	}
	return m[1]
}

func originOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}

func mustParseURL(rawURL string) *url.URL {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	return u
}


func (t *CupsonlineTransport) FetchCookies() (map[string]string, error) {
	u, err := url.Parse(baseRoomURL)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	for _, ws := range t.wss {
		if a := ws.auth(); a != nil {
			for _, c := range a.httpClient.Jar.Cookies(u) {
				out[c.Name] = c.Value
			}
			break
		}
	}
	return out, nil
}

func (t *CupsonlineTransport) ApplyCookies(values map[string]string) error {
	if len(values) == 0 {
		return nil
	}
	u, _ := url.Parse(baseRoomURL)
	cookies := make([]*http.Cookie, 0, len(values))
	for k, v := range values {
		cookies = append(cookies, &http.Cookie{Name: k, Value: v, Path: "/"})
	}
	utils.Debugf("[CUPS] applied %d cookies, forcing reconnects", len(cookies))
	for _, ws := range t.wss {
		if a := ws.auth(); a != nil {
			a.httpClient.Jar.SetCookies(u, cookies)
		}
		if conn := ws.currentConn(); conn != nil {
			_ = conn.Close()
		}
	}
	return nil
}

func (t *CupsonlineTransport) SetNumRooms(n int) {
	if n > 0 {
		t.config.NumRooms = n
	}
}

func StripeOptions() transport.StripeOptions { return stripeOptions }
