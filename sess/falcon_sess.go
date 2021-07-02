package sess

import (
	"github.com/golang/protobuf/proto"
	"net"
)

type NetChannel int

const (
	TCPChannel NetChannel = iota
	KCPChannel
	UDPChannel
)

type Req struct {
	Payload []byte
	Conn    net.Conn
	C       *Config
}

type ISession interface {
	Run()
	SetAttribute(key string, value interface{})
	GetAttribute(key string) interface{}
	WriteMsg(msgId uint8, content proto.Message, channel NetChannel) error
	WriteMsgByReqConn(msgId uint8, content proto.Message, conn net.Conn) error
	SetConn(channel NetChannel, conn net.Conn) error
	Close() error
	OnReq(req *Req) error
	IsAnonymous() bool
	PlayerID() uint64
	SetOnClose(onClose func(session ISession) error)
}
