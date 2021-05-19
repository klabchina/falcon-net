package room

import (
	"falcon-net/agent"
	"fmt"
	"sync"
)

// RoomManager 房间管理器
type RoomManager struct {
	room     map[uint64]*Room
	nameDict map[string]uint64
	wg       sync.WaitGroup
	rw       sync.RWMutex
}

var RoomMan *RoomManager

// InitRoomManager 构造
func InitRoomManager() {
	RoomMan = &RoomManager{
		room:     make(map[uint64]*Room),
		nameDict: make(map[string]uint64),
	}
}

// CreateRoom 创建房间
func (m *RoomManager) CreateRoom(name string, playerAgent *agent.PlayerAgent, randomSeed int32) (*Room, error) {
	m.rw.Lock()
	defer m.rw.Unlock()
	id, ok := m.nameDict[name]
	if ok {
		return nil, fmt.Errorf("room name[%s] exists", name)
	}
	r, ok := m.room[id]
	if ok {
		return nil, fmt.Errorf("room id[%d] exists", id)
	}
	r = NewRoom(name, playerAgent, randomSeed)
	m.room[r.ID()] = r
	m.nameDict[r.Name()] = r.ID()
	go func() {
		defer func() {
			m.rw.Lock()
			delete(m.room, r.ID())
			delete(m.nameDict, r.Name())
			m.rw.Unlock()
		}()
		r.Run()
	}()
	return r, nil
}

// GetRoom 获得房间
func (m *RoomManager) GetRoom(id uint64) *Room {
	m.rw.RLock()
	defer m.rw.RUnlock()
	r, _ := m.room[id]
	return r
}

func (m *RoomManager) GetRoomByName(name string) *Room {
	m.rw.RLock()
	defer m.rw.RUnlock()
	id, ok := m.nameDict[name]
	if ok {
		return m.room[id]
	}
	return nil
}

// RoomNum 获得房间数量
func (m *RoomManager) RoomNum() int {
	m.rw.RLock()
	defer m.rw.RUnlock()
	return len(m.room)
}

// Stop 停止
func (m *RoomManager) Stop() {
	m.rw.Lock()
	for _, v := range m.room {
		v.Stop()
	}
	m.room = make(map[uint64]*Room)
	m.rw.Unlock()
	m.wg.Wait()
}
