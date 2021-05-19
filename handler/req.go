package handler

import (
	"net"
)

type Req struct {
	Payload []byte
	Conn    net.Conn
	C       *Config
}
