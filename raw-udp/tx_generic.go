// +build !linux

package raw_udp

import (
	"golang.org/x/net/ipv4"
)

func (s *RawUDPSession) tx(txqueue []ipv4.Message) {
	s.defaultTx(txqueue)
}
