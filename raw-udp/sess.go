package raw_udp

import (
	"github.com/pkg/errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	mtuLimit      = 1500 // maximum packet size
	acceptBacklog = 128  // accept backlog
)

var (
	errInvalidOperation = errors.New("raw udp invalid operation")
	errTimeout          = errors.New("raw udp timeout")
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
		conn                 net.PacketConn // the underlying packet connection
		remote               net.Addr       // remote peer address
		socketReadError      atomic.Value   // socket error handling
		socketWriteError     atomic.Value
		chSocketReadError    chan struct{}
		chSocketWriteError   chan struct{}
		socketReadErrorOnce  sync.Once
		socketWriteErrorOnce sync.Once
		die                  chan struct{} // notify current session has Closed
	}
)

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
		s.dataInput(data)
	}
	if s == nil {
		//new udp session
		s := new(RawUDPSession)
		s.dataInput(data)
		l.sessionLock.Lock()
		l.sessions[addr.String()] = s
		l.sessionLock.Unlock()
		l.chAccepts <- s
	}
}

func (l *RawUDPListener) Addr() net.Addr { return l.conn.LocalAddr() }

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

func (s *RawUDPSession) dataInput(data []byte) {

}

func (s *RawUDPSession) Read(b []byte) (n int, err error) {
	return 0, nil
}

func (s *RawUDPSession) Write(b []byte) (n int, err error) {
	return 0, nil
}

func (s *RawUDPSession) Close() error {
	return nil
}

func (s *RawUDPSession) LocalAddr() net.Addr {
	return s.conn.LocalAddr()
}

// RemoteAddr returns the remote network address. The Addr returned is shared by all invocations of RemoteAddr, so do not modify it.
func (s *RawUDPSession) RemoteAddr() net.Addr { return s.remote }

// SetDeadline sets the deadline associated with the listener. A zero time value disables the deadline.
func (s *RawUDPSession) SetDeadline(t time.Time) error {
	return nil
}

// SetReadDeadline implements the Conn SetReadDeadline method.
func (s *RawUDPSession) SetReadDeadline(t time.Time) error {
	return nil
}

// SetWriteDeadline implements the Conn SetWriteDeadline method.
func (s *RawUDPSession) SetWriteDeadline(t time.Time) error {
	return nil
}

func newUDPSession(l *RawUDPListener, conn net.PacketConn, remote net.Addr) *RawUDPSession {
	return nil
}

func ServeConn(conn net.PacketConn) (*RawUDPListener, error) {
	l := new(RawUDPListener)
	l.conn = conn
	l.sessions = make(map[string]*RawUDPSession)
	l.chAccepts = make(chan *RawUDPSession, acceptBacklog)
	l.die = make(chan struct{})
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
