package room

import (
	"falcon-net/agent"
	"falcon-net/room/game"
	l4g "github.com/sirupsen/logrus"
	"math/rand"
	"sync"
	"time"
)

const (
	FrameRate   = 15                      //房间帧率
	TickTimer   = time.Second / FrameRate //心跳Timer
	TimeoutTime = time.Minute * 5         //超时时间
	InQueueSize = 256                     //房间消息最大值
)

// Room 战斗房间
type Room struct {
	wg        sync.WaitGroup
	name      string
	roomID    uint64
	timeStamp int64
	secretKey string
	die       chan struct{}
	msgQ      chan *game.GameMsg
	game      *game.Game
}

// NewRoom 构造
func NewRoom(name string, playerAgent *agent.PlayerAgent, randomSeed int32) *Room {
	rand.Seed(time.Now().UnixNano())
	r := &Room{
		name:      name,
		roomID:    rand.Uint64(),
		die:       make(chan struct{}),
		msgQ:      make(chan *game.GameMsg, InQueueSize),
		timeStamp: time.Now().Unix(),
		secretKey: "test_room",
	}
	r.game = game.NewGame(r.roomID, playerAgent, randomSeed, r)
	return r
}

// ID room ID
func (r *Room) ID() uint64 {
	return r.roomID
}

func (r *Room) Name() string {
	return r.name
}

// SecretKey secret key
func (r *Room) SecretKey() string {
	return r.secretKey
}

// TimeStamp time stamp
func (r *Room) TimeStamp() int64 {
	return r.timeStamp
}

// HasPlayer 是否有这个player
func (r *Room) HasPlayer(id uint64) bool {
	return r.game.HashPlayer(id)
}

func (r *Room) OnJoinGame(id, pid uint64) {
	l4g.Warn("[room(%d)] onJoinGame %d", id, pid)
}
func (r *Room) OnGameStart(id uint64) {
	l4g.Warn("[room(%d)] onGameStart", id)
}

func (r *Room) OnLeaveGame(id, pid uint64) {
	l4g.Warn("[room(%d)] onLeaveGame %d", id, pid)
}

func (r *Room) OnGameOver(id uint64) {
	l4g.Warn("[room(%d)] onGameOver", id)
	r.wg.Add(1)
}

func (r *Room) OnMessage(msg *game.GameMsg) {
	r.msgQ <- msg
}

// Run 主循环
func (r *Room) Run() {
	r.wg.Add(1)
	defer r.wg.Done()
	defer func() {
		r.game.Cleanup()
		l4g.Warn("[room(%d)] quit! total time=[%d]", r.roomID, time.Now().Unix()-r.timeStamp)
	}()
	//心跳
	tickerTick := time.NewTicker(TickTimer)
	defer tickerTick.Stop()
	//超时timer
	timeoutTimer := time.NewTimer(TimeoutTime)
	l4g.Info("[room(%d)] running...", r.roomID)
LOOP:
	for {
		select {
		case msg4Game := <-r.msgQ:
			r.game.ProcessMsg(msg4Game)
		case <-tickerTick.C:
			if !r.game.Tick(time.Now().Unix()) {
				l4g.Info("[room(%d)] tick over", r.roomID)
				//用来标起退出for循环，不标记的话，则退出case
				break LOOP
			}
		case <-r.die:
			l4g.Error("[room(%d)] force exit", r.roomID)
			return
		case <-timeoutTimer.C:
			l4g.Error("[room(%d)] time out", r.roomID)
			return
		}
	}
	r.game.Close()
	l4g.Info("[room(%d)] quiting...", r.roomID)
	waitMoment := time.NewTimer(time.Second * 3)
	<-waitMoment.C
}

// Stop 强制关闭
func (r *Room) Stop() {
	close(r.die)
	r.wg.Wait()
}
