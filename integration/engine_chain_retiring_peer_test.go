package integration

import (
	"bytes"
	"io"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

var retirementPing = [8]byte{'r', 'e', 't', 'i', 'r', 'i', 'n', 'g'}

type retiringPeer struct {
	t       *testing.T
	target  string
	address string

	mu          sync.Mutex
	opened      int
	connections []*peerConnection
	arrived     []*peerStream
	lostAnswers []*lostAnswer
}

type lostAnswer struct {
	method  string
	matches func(message []byte) bool
	lost    chan struct{}
}

type peerStream struct {
	connection *peerConnection
	id         uint32
	method     string
	request    []byte
	messages   int
	ended      bool
	severed    bool
}

type peerConnection struct {
	peer         *retiringPeer
	order        int
	toClient     *frameWriter
	toServer     *frameWriter
	streams      map[uint32]*peerStream
	last         uint32
	acknowledged chan struct{}
}

type frameWriter struct {
	mu      sync.Mutex
	framer  *http2.Framer
	encoded bytes.Buffer
	encoder *hpack.Encoder
}

func newFrameWriter(to io.Writer) *frameWriter {
	w := &frameWriter{framer: http2.NewFramer(to, nil)}
	w.encoder = hpack.NewEncoder(&w.encoded)
	w.encoder.SetMaxDynamicTableSize(0)
	return w
}

func (w *frameWriter) write(send func(*http2.Framer) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return send(w.framer)
}

func (w *frameWriter) forward(frame http2.Frame) error {
	return w.write(func(to *http2.Framer) error {
		switch frame := frame.(type) {
		case *http2.MetaHeadersFrame:
			w.encoded.Reset()
			for _, field := range frame.Fields {
				if err := w.encoder.WriteField(field); err != nil {
					return err
				}
			}
			return to.WriteHeaders(http2.HeadersFrameParam{StreamID: frame.StreamID, BlockFragment: w.encoded.Bytes(), EndStream: frame.StreamEnded(), EndHeaders: true})
		case *http2.DataFrame:
			return to.WriteData(frame.StreamID, frame.StreamEnded(), frame.Data())
		case *http2.SettingsFrame:
			if frame.IsAck() {
				return to.WriteSettingsAck()
			}
			var settings []http2.Setting
			_ = frame.ForeachSetting(func(setting http2.Setting) error { settings = append(settings, setting); return nil })
			return to.WriteSettings(settings...)
		case *http2.PingFrame:
			return to.WritePing(frame.IsAck(), frame.Data)
		case *http2.WindowUpdateFrame:
			return to.WriteWindowUpdate(frame.StreamID, frame.Increment)
		case *http2.RSTStreamFrame:
			return to.WriteRSTStream(frame.StreamID, frame.ErrCode)
		case *http2.GoAwayFrame:
			return to.WriteGoAway(frame.LastStreamID, frame.ErrCode, frame.DebugData())
		}
		return nil
	})
}

func newRetiringPeer(t *testing.T, target string) *retiringPeer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &retiringPeer{t: t, target: target, address: listener.Addr().String()}
	var open sync.WaitGroup
	var mu sync.Mutex
	var sockets []net.Conn
	closed := false
	open.Go(func() {
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				_ = client.Close()
				continue
			}
			mu.Lock()
			sockets = append(sockets, client, server)
			if closed {
				_, _ = client.Close(), server.Close()
			}
			mu.Unlock()
			open.Go(func() { p.relays(client, server) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close()
		mu.Lock()
		closed = true
		for _, socket := range sockets {
			_ = socket.Close()
		}
		mu.Unlock()
		open.Wait()
	})
	return p
}

func (p *retiringPeer) relays(client, server net.Conn) {
	defer func() { _, _ = client.Close(), server.Close() }()
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(client, preface); err != nil {
		return
	}
	if _, err := server.Write(preface); err != nil {
		return
	}
	connection := &peerConnection{peer: p, toClient: newFrameWriter(client), toServer: newFrameWriter(server), streams: map[uint32]*peerStream{}, acknowledged: make(chan struct{}, 1)}
	p.mu.Lock()
	p.opened++
	connection.order = p.opened
	p.connections = append(p.connections, connection)
	p.mu.Unlock()
	var answers sync.WaitGroup
	answers.Go(func() {
		defer func() { _, _ = client.Close(), server.Close() }()
		passes(server, connection.toClient, connection.passesAnswer)
	})
	passes(client, connection.toServer, connection.passesRequest)
	_, _ = client.Close(), server.Close()
	answers.Wait()
	p.mu.Lock()
	p.connections = slices.DeleteFunc(p.connections, func(each *peerConnection) bool { return each == connection })
	p.mu.Unlock()
}

func passes(from io.Reader, to *frameWriter, admits func(http2.Frame) bool) {
	reader := http2.NewFramer(nil, from)
	reader.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	reader.ReadMetaHeaders.SetAllowedMaxDynamicTableSize(1 << 20)
	for {
		frame, err := reader.ReadFrame()
		if err != nil {
			return
		}
		if admits(frame) {
			if err := to.forward(frame); err != nil {
				return
			}
		}
	}
}

func (c *peerConnection) passesRequest(frame http2.Frame) bool {
	c.peer.mu.Lock()
	defer c.peer.mu.Unlock()
	if ping, ok := frame.(*http2.PingFrame); ok && ping.IsAck() && ping.Data == retirementPing {
		c.acknowledged <- struct{}{}
		return false
	}
	stream := c.streams[frame.Header().StreamID]
	switch frame := frame.(type) {
	case *http2.MetaHeadersFrame:
		if stream == nil {
			path := frame.PseudoValue("path")
			stream = &peerStream{connection: c, id: frame.StreamID, method: path[strings.LastIndex(path, "/")+1:]}
			c.streams[frame.StreamID], c.last = stream, frame.StreamID
			c.peer.arrived = append(c.peer.arrived, stream)
		}
	case *http2.DataFrame:
		if stream != nil {
			stream.request = append(stream.request, frame.Data()...)
		}
	case *http2.RSTStreamFrame:
		if stream != nil {
			stream.ended = true
		}
	}
	return stream == nil || !stream.severed
}

func (c *peerConnection) passesAnswer(frame http2.Frame) bool {
	c.peer.mu.Lock()
	defer c.peer.mu.Unlock()
	stream := c.streams[frame.Header().StreamID]
	if stream == nil {
		return true
	}
	if stream.severed {
		return false
	}
	switch frame := frame.(type) {
	case *http2.MetaHeadersFrame:
		for index, loss := range c.peer.lostAnswers {
			if loss.method == stream.method && loss.matches(stream.request) {
				c.peer.lostAnswers = slices.Delete(c.peer.lostAnswers, index, index+1)
				stream.sever()
				close(loss.lost)
				return false
			}
		}
		stream.ended = stream.ended || frame.StreamEnded()
	case *http2.DataFrame:
		stream.messages++
	case *http2.RSTStreamFrame:
		stream.ended = true
	}
	return true
}

func (s *peerStream) sever() {
	s.severed, s.ended = true, true
	_ = s.connection.toClient.write(func(to *http2.Framer) error { return to.WriteRSTStream(s.id, http2.ErrCodeCancel) })
	_ = s.connection.toServer.write(func(to *http2.Framer) error { return to.WriteRSTStream(s.id, http2.ErrCodeCancel) })
}

func (p *retiringPeer) retires() {
	p.t.Helper()
	p.mu.Lock()
	connections := slices.Clone(p.connections)
	p.mu.Unlock()
	if len(connections) == 0 {
		p.t.Fatal("no connection of the Runtime is open to retire")
	}
	for _, connection := range connections {
		_ = connection.toClient.write(func(to *http2.Framer) error {
			if err := to.WriteGoAway(math.MaxInt32, http2.ErrCodeNo, nil); err != nil {
				return err
			}
			return to.WritePing(false, retirementPing)
		})
		select {
		case <-connection.acknowledged:
		case <-time.After(10 * time.Second):
			p.t.Fatalf("the Runtime did not acknowledge the retirement of connection %d", connection.order)
		}
		p.mu.Lock()
		last := connection.last
		p.mu.Unlock()
		_ = connection.toClient.write(func(to *http2.Framer) error { return to.WriteGoAway(last, http2.ErrCodeNo, nil) })
	}
}

func (p *retiringPeer) losesTheAnswerOf(method string, matches func(message []byte) bool) <-chan struct{} {
	loss := &lostAnswer{method: method, matches: func(request []byte) bool { return len(request) > 5 && matches(request[5:]) }, lost: make(chan struct{})}
	p.mu.Lock()
	p.lostAnswers = append(p.lostAnswers, loss)
	p.mu.Unlock()
	return loss.lost
}

func (p *retiringPeer) cancelsTheOpen(method string, messages int) {
	p.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		p.mu.Lock()
		for _, stream := range p.arrived {
			if stream.method == method && !stream.ended && stream.messages >= messages {
				stream.sever()
				p.mu.Unlock()
				return
			}
		}
		p.mu.Unlock()
		if time.Now().After(deadline) {
			p.t.Fatalf("no open call of %s has %d messages of its answer", method, messages)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (p *retiringPeer) connectionsOf(method string, matches func(message []byte) bool) []int {
	p.mu.Lock()
	defer p.mu.Unlock()
	var connections []int
	for _, stream := range p.arrived {
		if stream.method == method && (matches == nil || len(stream.request) > 5 && matches(stream.request[5:])) {
			connections = append(connections, stream.connection.order)
		}
	}
	return connections
}
