package model

import (
	"falcon-net/msg"
	proto2 "falcon-net/proto"
	"falcon-net/sess"
	"fmt"
	"sync"

	"github.com/golang/protobuf/proto"
	log "github.com/sirupsen/logrus"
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
func (m *RoomManager) CreateRoom(name string, mapType int32, mapSetting string, roomType int32, playerAgent sess.ISession, randomSeed int32) (*Room, error) {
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
	r = NewRoom(name, mapType, mapSetting, roomType, playerAgent, randomSeed)
	m.room[r.RoomID] = r
	m.nameDict[r.Name] = r.RoomID
	r.playerJoin(playerAgent)
	go func() {
		defer func() {
			m.rw.Lock()
			delete(m.room, r.RoomID)
			delete(m.nameDict, r.Name)
			m.rw.Unlock()
		}()
		r.Run()
	}()
	return r, nil
}

func (m *RoomManager) RouteRoomMsg(name string, roomId uint64, msgId uint8, pbMsg proto.Message,
	playerAgent sess.ISession) error {
	m.rw.RLock()
	defer m.rw.RUnlock()
	var room *Room
	if name != "" {
		room = m.GetRoomByName(name)
	}
	if room == nil && roomId != 0 {
		room = m.GetRoom(roomId)
	}
	if room == nil {
		log.Errorf("room is not exist, room id:%d room name:%s", roomId, name)
		return fmt.Errorf("room is not exist, room id:%d room name:%s", roomId, name)
	}
	gameMsg := GameMsg{
		Msg:           &msg.Message{MsgId: msgId, PbMsg: pbMsg},
		PlayerSession: playerAgent,
	}
	return room.OnMessage(&gameMsg)
}

func (m *RoomManager) GetRoomList(mapType int32, playerAgent sess.ISession) {
	m.rw.RLock()
	defer m.rw.RUnlock()
	roomList := m.GetRoomByType(mapType)
	playerAgent.WriteMsg(uint8(proto2.ProtoSeq_GetRoomList_S2C),
		&proto2.GetRoomListMsg_S2C{Rooms: roomList},
		sess.TCPChannel)
}

func (m *RoomManager) GetRoomByType(t int32) []*proto2.RoomDTO {
	m.rw.RLock()
	defer m.rw.RUnlock()
	var roomList []*proto2.RoomDTO
	for _, r := range m.room {
		isOpen := r.Game.state != Stop && r.Game.state != Over
		if isOpen && (r.MapType == t || t == 0) {
			roomList = append(roomList, CreateRoomDTO(r))
		}
	}
	return roomList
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
