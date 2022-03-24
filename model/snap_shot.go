package model

import (
	proto2 "falcon-net/proto"

	log "github.com/sirupsen/logrus"
)

// 快照
type GameSnapShot struct {
	LastSnapFrame    uint32
	CurrentSnapFrame uint32
	CurrentSnapShot  string
	SnapMap          map[uint32]map[uint64]string
}

func NewGameSnapShot() *GameSnapShot {
	s := &GameSnapShot{
		CurrentSnapFrame: 0,
		LastSnapFrame:    0,
		CurrentSnapShot:  "",
		SnapMap:          make(map[uint32]map[uint64]string),
	}

	return s
}

func (ss *GameSnapShot) hasSnapShot() bool {
	return ss.CurrentSnapFrame > 0 && ss.CurrentSnapShot != ""
}

func (ss *GameSnapShot) saveSnapShot(playerId uint64, frameId uint32, snap string) {
	if frameId > ss.CurrentSnapFrame {
		ss.LastSnapFrame = ss.CurrentSnapFrame
		ss.CurrentSnapFrame = frameId
		ss.CurrentSnapShot = snap
		ss.updateHistory(playerId, frameId, snap)
	} else if frameId < ss.CurrentSnapFrame {
		//丢弃
	} else {
		//当前帧快照 做验证
		if ss.checkSnapInfo(frameId, snap) {
			log.Errorf("SnapShop is not same %s frame %s", playerId, frameId)
		}
		ss.updateHistory(playerId, frameId, snap)
	}
}

func (ss *GameSnapShot) checkSnapInfo(frameId uint32, snap string) bool {
	if _, ok := ss.SnapMap[frameId]; ok {
		for _, otherKey := range ss.SnapMap[frameId] {
			if otherKey != snap {
				return false
			}
		}
	}

	return true
}

func (ss *GameSnapShot) updateHistory(playerId uint64, frameId uint32, snap string) {
	if _, ok := ss.SnapMap[frameId]; !ok {
		ss.SnapMap[frameId] = make(map[uint64]string)
	}

	ss.SnapMap[frameId][playerId] = snap
}

func (ss *GameSnapShot) GetSnapDto() *proto2.SnapShotDTO {
	snapShotDto := &proto2.SnapShotDTO{}
	snapShotDto.FrameId = ss.CurrentSnapFrame
	snapShotDto.SnapInfo = ss.CurrentSnapShot

	return snapShotDto
}
