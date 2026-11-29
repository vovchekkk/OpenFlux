package cupsonline

import (
	"time"

	"github.com/p1neappleXpress/OpenFlux/transport"
)

const stripePieceBytes = 8192/4 - 2 - 10

var stripeOptions = transport.StripeOptions{
	PieceBytes:    stripePieceBytes,
	DeadAfter:     3 * time.Second,
	NoDups:        true,
	InitRTO:       2 * time.Second,
	MinRTO:        1500 * time.Millisecond,
	MaxRTO:        8 * time.Second,
	NoPacing:      true,
	CodelTarget:   1500 * time.Millisecond,
	CodelInterval: 6 * time.Second,
	AckInterval:   100 * time.Millisecond,
	HoleDeadline:  10 * time.Second,
	LaneWindow:    true,
}

func (t *CupsonlineTransport) startStripe() error {
	lanes := make([]transport.Transport, len(t.wss))
	for i, ws := range t.wss {
		l := &cupsLane{ws: ws}
		ws.onData = l.deliver
		lanes[i] = l
	}
	st := transport.NewStripedTransport(lanes)
	st.SetOptions(stripeOptions)
	st.Receive(t.CallReceive)
	if err := st.Start(); err != nil {
		return err
	}
	t.stripe.Store(st)
	return nil
}

type cupsLane struct {
	ws *cupsWS
	cb func([]byte)
}

func (l *cupsLane) Start() error { return nil }
func (l *cupsLane) Stop() error  { return nil }

func (l *cupsLane) Send(b []byte) error { return l.ws.Send(b) }

func (l *cupsLane) Receive(cb func([]byte)) { l.cb = cb }

func (l *cupsLane) deliver(b []byte) {
	if l.cb != nil {
		l.cb(append([]byte(nil), b...))
	}
}

func (l *cupsLane) IsConnected() bool { return l.ws.connected.Load() }

func (l *cupsLane) Stats() transport.TransportStats {
	st := l.ws.stats
	return transport.TransportStats{
		BytesSent:     st.bytesSent.Load(),
		BytesReceived: st.bytesRecv.Load(),
		PacketsSent:   st.packetsSent.Load(),
		PacketsRecv:   st.packetsRecv.Load(),
		Reconnects:    st.reconnects.Load(),
		Connected:     l.ws.connected.Load(),
	}
}

func (l *cupsLane) SetFrameSource(src func(max int) [][]byte) { l.ws.pull.Store(&src) }

func (l *cupsLane) Wake() {
	select {
	case l.ws.wake <- struct{}{}:
	default:
	}
}
