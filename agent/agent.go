package agent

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

type Agent interface {
	PlayerID() uint64
	SetPlayerID(id uint64)
	WriteMsg(msgId uint8, msg proto.Message, channel NetChannel) error
	WriteMsgByReqConn(msgId uint8, msg proto.Message, conn net.Conn) error
	Close() error
}
