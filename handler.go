package main

import (
	"github.com/golang/protobuf/proto"
	"sync"
)

type handlerFunc func(uint8, proto.Message) error

var handlerMap map[uint8]handlerFunc
var lock sync.Mutex

func registerHandler(msgId uint8, handler handlerFunc) {
	lock.Lock()
	if handlerMap == nil {
		handlerMap = make(map[uint8]handlerFunc)
	}
	handlerMap[msgId] = handler
	lock.Unlock()
}

func unRegisterHandler(msgId uint8) {
	lock.Lock()
	delete(handlerMap, msgId)
	lock.Unlock()
}

func getHandler(msgId uint8) handlerFunc {
	lock.Lock()
	defer lock.Unlock()
	return handlerMap[msgId]
}
