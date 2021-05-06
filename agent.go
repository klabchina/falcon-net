package main

import (
	"github.com/golang/protobuf/proto"
	"net"
	"sync"
)

type NetChannel int

const (
	TCPChannel NetChannel = iota
	KCPChannel
	UDPChannel
	QUICChannel
)

type agentManage struct {
	agents map[string]*playerAgent
	conns  map[string]uint64
	lock   sync.Mutex
}

var agentMan *agentManage

type playerAgent struct {
	playerId uint64
	die      chan struct{}
	in       chan []byte
	tcpConn  net.Conn
	kcpConn  net.Conn
	udpConn  net.Conn
}

func (a *playerAgent) run() {
	for {
		select {
		case msgPayload, ok := <-a.in:
			print(msgPayload, ok)
		case <-a.die:
			return
		}
	}
}

func (a *playerAgent) writeMsg(msg proto.Message, channel NetChannel) error {
	conn := a.tcpConn
	switch channel {
	case TCPChannel:
		conn = a.tcpConn
	case KCPChannel:
		conn = a.kcpConn
	case UDPChannel:
		conn = a.udpConn
	default:
		conn = a.tcpConn
	}
	//TODO need fix
	conn.Write([]byte{0})
	return nil
}

func initAgentMan() {
	agentMan = new(agentManage)
	agentMan.agents = make(map[string]*playerAgent)
	agentMan.conns = make(map[string]uint64)
}

func getAgentByRemote(remoteAddr string) *playerAgent {
	return nil
}

func getAgentByPlayer(playerId uint64) *playerAgent {
	return nil
}
