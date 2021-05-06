package main

import (
	"github.com/golang/protobuf/proto"
	"sync"
)

type handlerFunc func(uint8, proto.Message, *req, *playerAgent) error

var handlerMap map[uint8]handlerFunc
var lock sync.Mutex

func registerHandler(msgId uint8, handler handlerFunc) {
	lock.Lock()
	defer lock.Unlock()
	if handlerMap == nil {
		handlerMap = make(map[uint8]handlerFunc)
	}
	handlerMap[msgId] = handler
}

func unRegisterHandler(msgId uint8) {
	lock.Lock()
	defer lock.Unlock()
	delete(handlerMap, msgId)
}

func getHandler(msgId uint8) handlerFunc {
	lock.Lock()
	defer lock.Unlock()
	return handlerMap[msgId]
}
