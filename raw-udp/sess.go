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
		conn   net.PacketConn // the underlying packet connection
		remote net.Addr       // remote peer address
		die    chan struct{}  // notify current session has Closed
	}
)

func (l *RawUDPListener) AcceptKCP() (*RawUDPSession, error) {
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
