//+build !linux

package raw_udp

func (s *RawUDPSession) readLoop() {
	s.defaultReadLoop()
}

func (l *RawUDPListener) monitor() {
	l.defaultMonitor()
}
