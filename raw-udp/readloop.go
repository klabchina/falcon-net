package raw_udp

import (
	"github.com/pkg/errors"
)

func (s *RawUDPSession) defaultReadLoop() {

}

func (l *RawUDPListener) defaultMonitor() {
	buf := make([]byte, mtuLimit)
	for {
		if n, from, err := l.conn.ReadFrom(buf); err == nil {
			l.packetInput(buf[:n], from)
		} else {
			l.notifyReadError(errors.WithStack(err))
			return
		}
	}
}
