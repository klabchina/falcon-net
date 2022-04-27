package model

import (
	"falcon-net/msg"
	proto2 "falcon-net/proto"
	"falcon-net/sess"

	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"

	"sync"
	"time"
)

// GameState 游戏状态
type GameState int

const (
	Ready  GameState = iota //准备阶段
	Start                   //第0帧
	Gaming                  //战斗中阶段
	Over                    //结束阶段
	Stop                    //停止
)

const (
	MaxGameFrame         uint32 = 30*60*3 + 100 //每局最大帧数
	kBadNetworkThreshold        = 2             //这个时间段没有收到心跳包认为他网络很差，不再持续给发包(网络层的读写时间设置的比较长，客户端要求的方案)
)

type GameMsg struct {
	Msg           *msg.Message
	PlayerSession sess.ISession
}

type InputCMD struct {
	playerId      uint64
	cmd           []int64
	lastTime      int64
	clientFrameId uint32
}

type FrameData struct {
	snapIndex  uint32 //当前快照帧索引
	frameCount uint32
	data       [][]*InputCMD
}

func (f *FrameData) CreateFrameDataDTO(frameIndex uint32, players map[uint64]*Player) (*proto2.FrameData, error) {
	if frameIndex < 1 || frameIndex > f.frameCount {
		return nil, errors.Errorf("frame index %d out of index", frameIndex)
	}
	index := int(frameIndex) - 1 - int(f.snapIndex)
	pbInputs := make([]*proto2.InputData, 0)
	for _, cmd := range f.data[index] {
		player := players[cmd.playerId]
		pbInputs = append(pbInputs, &proto2.InputData{SeatIndex: int32(player.Idx), CmdList: cmd.cmd, ClientFrameId: cmd.clientFrameId})
	}
	return &proto2.FrameData{FrameID: frameIndex, Input: pbInputs}, nil
}

// Game 一局游戏
type Game struct {
	lock       sync.RWMutex //游戏同步锁
	id         uint64
	startTime  int64
	randomSeed int32
	state      GameState
	frameData  *FrameData
	room       *Room
	snapShot   *GameSnapShot
}

// NewGame 构造游戏
func NewGame(id uint64, playerAgent sess.ISession, randomSeed int32, room *Room) *Game {
	g := &Game{
		id:         id,
		startTime:  time.Now().Unix(),
		state:      Ready,
		randomSeed: randomSeed,
		frameData:  &FrameData{snapIndex: 0, frameCount: 0, data: make([][]*InputCMD, 0)},
		room:       room,
	}
	g.snapShot = NewGameSnapShot()
	return g
}

// Tick 主逻辑
func (g *Game) Tick(now int64) bool {

	if g.room.getOnlinePlayerCount() <= 0 {
		g.state = Over
		log.Infof("[room(%d)] all players have been lost!!", g.room.RoomID)
		return false
	}

	switch g.state {
	case Ready:
		delta := now - g.startTime
		if delta < MaxReadyTime {
			if g.room.checkAllReady() {
				g.doStart()
				g.state = Start
			}
		} else {
			if g.room.getOnlinePlayerCount() > 0 {
				g.doStart()
				g.state = Start
				log.Warnf("[game(%d)] force start game because ready state is timeout ", g.id)
			} else {
				g.state = Over
				log.Warnf("[game(%d)] game over!! nobody ready", g.id)
			}
		}
		return true
	case Start:
		ok := g.doFirstFrame()
		if ok {
			g.state = Gaming
		}
		return true
	case Gaming:
		if g.checkOver() {
			g.state = Over
			log.Infof("[game(%d)] game over successfully!!", g.id)
			return true
		}
		if g.isTimeout() {
			g.state = Over
			log.Warnf("[game(%d)] game over successfully!!", g.id)
			return true
		}
		if !g.room.NeedFrameTick() {
			return true
		}

		g.doGaming()
		return true
	case Over:
		g.doGameOver()
		g.state = Stop
		log.Infof("[game(%d)] do game over", g.id)
		return true
	case Stop:
		return false
	}
	return false
}

func (g *Game) GetRandSeed() int32 {
	return g.randomSeed
}

// Result 战斗结果
func (g *Game) Result() map[uint64]uint64 {
	return nil
}

// Close 关闭游戏，发送关闭游戏的消息
func (g *Game) Close() {
}

// Cleanup 清理游戏
func (g *Game) Cleanup() {
	g.startTime = 0
	g.state = Ready
	g.randomSeed = 0
	g.frameData = nil
	for _, p := range g.room.players {
		p.LoadingProgress = 0
		p.IsReady = false
		p.SendFrameCount = 0
		p.LastHeartbeatTime = 0
		p.LastInput = nil
		p.Result = nil
	}
}

func (g *Game) doStart() {
	g.room.broadcast(
		uint8(proto2.ProtoSeq_Start_S2C),
		&proto2.StartMsg_S2C{TimeStamp: g.startTime},
		sess.KCPChannel,
		0,
	)
}

func (g *Game) doFirstFrame() bool {
	canDoFirstFrame := g.room.canDoFirstFrame()
	if canDoFirstFrame {
		log.Debugf("send game start s2c msg id [%d]", proto2.ProtoSeq_GameStart_S2C)
		g.room.broadcast(
			uint8(proto2.ProtoSeq_GameStart_S2C),
			&proto2.GameStartMsg_S2C{TimeStamp: g.startTime, FrameID: 0},
			sess.TCPChannel,
			0,
		)
	}
	return canDoFirstFrame
}

func (g *Game) doGaming() {
	//帧数计数
	g.frameData.frameCount++
	inputs := make([]*InputCMD, 0)
	//将所有用户的最后操作，计入当前帧
	for _, id := range g.room.seats {
		playerId := id
		player := g.room.players[playerId]
		if player != nil && player.LastInput != nil {
			inputs = append(inputs, player.LastInput...)
			player.LastInput = nil
		}
	}
	//追加到所有帧的列表
	g.frameData.data = append(g.frameData.data, inputs)
	//广播数据帧
	frameMsgS2C := &proto2.FrameMsg_S2C{}
	for i := 0; i < kMaxFrameDataPerMsg; i++ {
		frameIndex := int(g.frameData.frameCount) - i
		if frameIndex < 1 {
			break
		}
		frameData, err := g.frameData.CreateFrameDataDTO(uint32(frameIndex), g.room.players)
		if err == nil {
			frameMsgS2C.Frames = append(frameMsgS2C.Frames, frameData)
		}
	}
	g.room.broadcast(uint8(proto2.ProtoSeq_Frame_S2C), frameMsgS2C, sess.UDPChannel, 0)
}

func (g *Game) getFrameData(frameCounts []uint32) ([]*proto2.FrameData, error) {
	frameData := make([]*proto2.FrameData, 0)
	for _, v := range frameCounts {
		if v < 1 || v > g.frameData.frameCount {
			return nil, errors.Errorf("frame count %d out of index", v)
		}
		data, err := g.frameData.CreateFrameDataDTO(v, g.room.players)
		if err == nil {
			frameData = append(frameData, data)
		}
	}
	return frameData, nil
}

func (g *Game) getFrameDataBySe(start uint32, end uint32) ([]*proto2.FrameData, error) {
	frameData := make([]*proto2.FrameData, 0)
	for i := start; i <= end; i++ {
		if i < 1 || i > g.frameData.frameCount {
			return nil, errors.Errorf("frame count %d out of index", i)
		}
		data, err := g.frameData.CreateFrameDataDTO(i, g.room.players)
		if err == nil {
			frameData = append(frameData, data)
		} else {
			return nil, err
		}
	}
	return frameData, nil
}

func (g *Game) clearFrame(frameId uint32) {
	var delFrameIdx uint32
	if frameId < kSnapShotLogicDelayFrame {
		delFrameIdx = 0
	} else {
		delFrameIdx = frameId - uint32(kSnapShotLogicDelayFrame)
	}
	if g.frameData.snapIndex < delFrameIdx {
		g.lock.RLock()
		defer g.lock.RUnlock()
		delCount := delFrameIdx - g.frameData.snapIndex
		g.frameData.snapIndex = delFrameIdx
		g.frameData.data = g.frameData.data[delCount:]
	}
}

func (g *Game) doGameOver() {

}

func (g *Game) doReconnect(p *Player) {

}

func (g *Game) checkOver() bool {
	for _, p := range g.room.players {
		if !p.IsReady {
			return false
		}
		if p.Result == nil {
			return false
		}
	}
	return true
}

func (g *Game) isTimeout() bool {
	return false
}
