package raw_udp

import (
	"github.com/pkg/errors"
	"golang.org/x/net/ipv4"
	"golang.org/x/net/ipv6"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	packetMaxSize = 1<<16 - 8 - 20 // maximum packet size
	acceptBacklog = 128            // accept backlog
	mtuLimit      = 1500
)

var (
	errInvalidOperation = errors.New("raw udp invalid operation")
	errTimeout          = errors.New("raw udp timeout")
	exceedPackageLimit  = errors.New("raw udp timeout")
)

type (
	RawUDPListener struct {
		conn                net.PacketConn            // the underlying packet connection
		sessions            map[string]*RawUDPSession // all sessions accepted by this Listener
		chAccepts           chan *RawUDPSession       // Listen() backlog
		sessionLock         sync.Mutex
		die                 chan struct{} // notify the listener has closed
		dieOnce             sync.Once     // socket error handling
		socketReadError     atomic.Value
		chSocketReadError   chan struct{}
		socketReadErrorOnce sync.Once
		rd                  atomic.Value // read deadline for Accept()
	}

	RawUDPSession struct {
		conn     net.PacketConn // the underlying packet connection
		remote   net.Addr       // remote peer address
		l        *RawUDPListener
		recvChan chan []byte //packet receive channel
		sendChan chan []byte //packet send channel
		rd       time.Time   // read deadline
		wd       time.Time   // write deadline
		// notifications
		die     chan struct{} // notify current session has Closed
		dieOnce sync.Once
		// socket error handling
		socketReadError      atomic.Value
		socketWriteError     atomic.Value
		chSocketReadError    chan struct{}
		chSocketWriteError   chan struct{}
		socketReadErrorOnce  sync.Once
		socketWriteErrorOnce sync.Once
		xconn                batchConn // for x/net
		xconnWriteError      error
		mu                   sync.Mutex
	}

	setReadBuffer interface {
		SetReadBuffer(bytes int) error
	}

	setWriteBuffer interface {
		SetWriteBuffer(bytes int) error
	}
)

func (s *RawUDPSession) Connected() bool { return s.remote == nil } //initiative

func (s *RawUDPSession) notifyReadError(err error) {
	s.socketReadErrorOnce.Do(func() {
		s.socketReadError.Store(err)
		close(s.chSocketReadError)
	})
}

func (s *RawUDPSession) notifyWriteError(err error) {
	s.socketWriteErrorOnce.Do(func() {
		s.socketWriteError.Store(err)
		close(s.chSocketWriteError)
	})
}

// Read implements net.Conn
func (s *RawUDPSession) Read(b []byte) (n int, err error) {
	for {
		var timeout *time.Timer
		var c <-chan time.Time
		if !s.rd.IsZero() {
			if time.Now().After(s.rd) {
				return 0, errors.WithStack(errTimeout)
			}
			delay := s.rd.Sub(time.Now())
			timeout = time.NewTimer(delay)
			c = timeout.C
		}
		select {
		case data, ok := <-s.recvChan:
			if timeout != nil {
				timeout.Stop()
			}
			if !ok {
				return 0, errors.WithStack(io.EOF)
			}
			if len(b) < len(data) {
				//buffer not enough
				return 0, errors.WithStack(io.ErrShortBuffer)
			}
			copy(b, data)
			return len(data), nil
		case <-c:
			return 0, errors.WithStack(errTimeout)
		case <-s.chSocketReadError:
			return 0, s.socketReadError.Load().(error)
		case <-s.die:
			return 0, errors.WithStack(io.ErrClosedPipe)
		}
	}
}

// Write implements net.Conn
func (s *RawUDPSession) Write(b []byte) (n int, err error) {
	for {
		if len(b) > packetMaxSize {
			return 0, errors.WithStack(exceedPackageLimit)
		}
		//handle write time deadline
		var timeout *time.Timer
		var c <-chan time.Time
		if !s.wd.IsZero() {
			if time.Now().After(s.wd) {
				return 0, errors.WithStack(errTimeout)
			}
			delay := s.wd.Sub(time.Now())
			timeout = time.NewTimer(delay)
			c = timeout.C
		}
		select {
		case s.sendChan <- b:
			if timeout != nil {
				timeout.Stop()
			}
			return len(b), nil
		case <-c:
			return 0, errors.WithStack(errTimeout)
		case <-s.chSocketWriteError:
			return 0, s.socketWriteError.Load().(error)
		case <-s.die:
			return 0, errors.WithStack(io.ErrClosedPipe)
		}
	}
}

func (s *RawUDPSession) send() {
	for {
		select {
		case data := <-s.sendChan:
			msg := ipv4.Message{}
			msg.Buffers = [][]byte{data}
			msg.Addr = s.remote
			s.tx([]ipv4.Message{msg})
		case <-s.die:
			return
		}
	}
}

func (s *RawUDPSession) Close() error {
	var once bool
	s.dieOnce.Do(func() {
		close(s.die)
		once = true
	})
	if once {
		// try best to send all queued messages
		if s.l != nil {
			s.l.closeSession(s.remote)
			return nil
		} else {
			return s.conn.Close()
		}
	} else {
		return errors.WithStack(io.ErrClosedPipe)
	}
}

func (s *RawUDPSession) LocalAddr() net.Addr {
	return s.conn.LocalAddr()
}

// RemoteAddr returns the remote network address. The Addr returned is shared by all invocations of RemoteAddr, so do not modify it.
func (s *RawUDPSession) RemoteAddr() net.Addr { return s.remote }

// SetDeadline sets the deadline associated with the listener. A zero time value disables the deadline.
func (s *RawUDPSession) SetDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rd = t
	s.wd = t
	return nil
}

// SetReadDeadline implements the Conn SetReadDeadline method.
func (s *RawUDPSession) SetReadDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rd = t
	return nil
}

// SetWriteDeadline implements the Conn SetWriteDeadline method.
func (s *RawUDPSession) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wd = t
	return nil
}

// packet input stage
func (s *RawUDPSession) packetInput(data []byte) {
	s.recvChan <- data
}

// SetReadBuffer sets the socket read buffer, no effect if it's accepted from Listener
func (s *RawUDPSession) SetReadBuffer(bytes int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.l == nil {
		if nc, ok := s.conn.(setReadBuffer); ok {
			return nc.SetReadBuffer(bytes)
		}
	}
	return errInvalidOperation
}

// SetWriteBuffer sets the socket write buffer, no effect if it's accepted from Listener
func (s *RawUDPSession) SetWriteBuffer(bytes int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.l == nil {
		if nc, ok := s.conn.(setWriteBuffer); ok {
			return nc.SetWriteBuffer(bytes)
		}
	}
	return errInvalidOperation
}

func newUDPSession(l *RawUDPListener, conn net.PacketConn, remote net.Addr) *RawUDPSession {
	sess := new(RawUDPSession)
	sess.die = make(chan struct{})
	sess.recvChan = make(chan []byte, 1<<8)
	sess.sendChan = make(chan []byte, 1<<8)
	sess.chSocketReadError = make(chan struct{})
	sess.chSocketWriteError = make(chan struct{})
	sess.remote = remote
	sess.conn = conn
	sess.l = l
	// cast to write batch conn
	if _, ok := conn.(*net.UDPConn); ok {
		addr, err := net.ResolveUDPAddr("udp", conn.LocalAddr().String())
		if err == nil {
			if addr.IP.To4() != nil {
				sess.xconn = ipv4.NewPacketConn(conn)
			} else {
				sess.xconn = ipv6.NewPacketConn(conn)
			}
		}
	}
	//run send goroutine
	go sess.send()
	return sess
}

func (l *RawUDPListener) AcceptRawUDP() (*RawUDPSession, error) {
	var timeout <-chan time.Time
	if deadline, ok := l.rd.Load().(time.Time); ok && !deadline.IsZero() {
		timeout = time.After(deadline.Sub(time.Now()))
	}
	select {
	case <-timeout:
		return nil, errors.WithStack(errTimeout)
	case c := <-l.chAccepts:
		return c, nil
	case <-l.chSocketReadError:
		return nil, l.socketReadError.Load().(error)
	case <-l.die:
		return nil, errors.WithStack(io.ErrClosedPipe)
	}
	return nil, nil
}

func (l *RawUDPListener) notifyReadError(err error) {
	l.socketReadErrorOnce.Do(func() {
		l.socketReadError.Store(err)
		close(l.chSocketReadError)
		l.sessionLock.Lock()
		for _, s := range l.sessions {
			s.notifyReadError(err)
		}
		l.sessionLock.Unlock()
	})
}

func (l *RawUDPListener) packetInput(data []byte, addr net.Addr) {
	l.sessionLock.Lock()
	s, ok := l.sessions[addr.String()]
	l.sessionLock.Unlock()
	if ok {
		//udp session is exist
		s.packetInput(data)
	}
	if s == nil {
		//new udp session, simulate tcp accept
		if len(l.chAccepts) < cap(l.chAccepts) { // do not let the new sessions overwhelm accept queue
			s := newUDPSession(l, l.conn, addr)
			s.packetInput(data)
			l.sessionLock.Lock()
			l.sessions[addr.String()] = s
			l.sessionLock.Unlock()
			l.chAccepts <- s
		}
	}
}

func (l *RawUDPListener) Addr() net.Addr { return l.conn.LocalAddr() }

func (l *RawUDPListener) Close() error {
	var once bool
	l.dieOnce.Do(func() {
		close(l.die)
		once = true
	})
	if once {
		return l.conn.Close()
	} else {
		return errors.WithStack(io.ErrClosedPipe)
	}
}

// closeSession notify the listener that a session has closed
func (l *RawUDPListener) closeSession(remote net.Addr) (ret bool) {
	l.sessionLock.Lock()
	defer l.sessionLock.Unlock()
	if _, ok := l.sessions[remote.String()]; ok {
		delete(l.sessions, remote.String())
		return true
	}
	return false
}

// SetReadBuffer sets the socket read buffer for the Listener
func (l *RawUDPListener) SetReadBuffer(bytes int) error {
	if nc, ok := l.conn.(setReadBuffer); ok {
		return nc.SetReadBuffer(bytes)
	}
	return errInvalidOperation
}

// SetWriteBuffer sets the socket write buffer for the Listener
func (l *RawUDPListener) SetWriteBuffer(bytes int) error {
	if nc, ok := l.conn.(setWriteBuffer); ok {
		return nc.SetWriteBuffer(bytes)
	}
	return errInvalidOperation
}

func ServeConn(conn net.PacketConn) (*RawUDPListener, error) {
	l := new(RawUDPListener)
	l.conn = conn
	l.sessions = make(map[string]*RawUDPSession)
	l.chAccepts = make(chan *RawUDPSession, acceptBacklog)
	l.die = make(chan struct{})
	l.chSocketReadError = make(chan struct{})
	go l.monitor()
	return l, nil
}

func ListenWithOptions(laddr string) (*RawUDPListener, error) {
	udpaddr, err := net.ResolveUDPAddr("udp", laddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	conn, err := net.ListenUDP("udp", udpaddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return ServeConn(conn)
}

// DialWithOptions connects to the remote address "raddr" on the network "udp" with packet encryption
//
// 'block' is the block encryption algorithm to encrypt packets.
//
// 'dataShards', 'parityShards' specifiy how many parity packets will be generated following the data packets.
//
// Check https://github.com/klauspost/reedsolomon for details
func Dial(raddr string) (*RawUDPSession, error) {
	// network type detection
	udpaddr, err := net.ResolveUDPAddr("udp", raddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	network := "udp4"
	if udpaddr.IP.To4() == nil {
		network = "udp"
	}

	conn, err := net.ListenUDP(network, nil)
	if err != nil {
		return nil, errors.WithStack(err)
	}

	return NewConn(raddr, conn)
}

// NewConn establishes a session and talks KCP protocol over a packet connection.
func NewConn(raddr string, conn net.PacketConn) (*RawUDPSession, error) {
	udpaddr, err := net.ResolveUDPAddr("udp", raddr)
	if err != nil {
		return nil, errors.WithStack(err)
	}
	return newUDPSession(nil, conn, udpaddr), nil
}
