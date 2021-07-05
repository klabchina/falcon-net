package model

import (
	"falcon-net/sess"
	"github.com/pkg/errors"
	l4g "github.com/sirupsen/logrus"
	"math/rand"
	"sync"
	"time"
)

const (
	FrameRate   = 15                      //房间帧率
	TickTimer   = time.Second / FrameRate //心跳Timer
	TimeoutTime = time.Minute * 10        //房间超时时间
	InQueueSize = 256                     //房间队列消息最大值
)

// Room 战斗房间
type Room struct {
	wg        sync.WaitGroup
	Name      string
	RoomID    uint64
	TimeStamp int64
	SecretKey string
	die       chan struct{}
	msgQ      chan *GameMsg
	seats     map[int]uint64
	players   map[uint64]*Player
	lock      sync.Mutex //房间同步锁
	Game      *Game
}

// NewRoom 构造
func NewRoom(name string, playerAgent sess.ISession, randomSeed int32) *Room {
	rand.Seed(time.Now().UnixNano())
	r := &Room{
		Name:      name,
		RoomID:    rand.Uint64(),
		die:       make(chan struct{}),
		msgQ:      make(chan *GameMsg, InQueueSize),
		seats:     make(map[int]uint64),
		players:   make(map[uint64]*Player),
		TimeStamp: time.Now().Unix(),
		SecretKey: "test_room",
	}
	//构建Game
	r.Game = NewGame(r.RoomID, playerAgent, randomSeed, r)
	return r
}

// HasPlayer 是否有这个player
func (r *Room) HasPlayer(id uint64) bool {
	r.lock.Lock()
	defer r.lock.Unlock()
	player, ok := r.players[id]
	return player != nil && ok
}

func (r *Room) OnJoinGame(id, pid uint64) {
	l4g.Warnf("[room(%d)] onJoinGame %d", id, pid)
}
func (r *Room) OnGameStart(id uint64) {
	l4g.Warnf("[room(%d)] onGameStart", id)
}

func (r *Room) OnLeaveGame(id, pid uint64) {
	l4g.Warnf("[room(%d)] onLeaveGame %d", id, pid)
}

func (r *Room) OnGameOver(id uint64) {
	l4g.Warnf("[room(%d)] onGameOver", id)
	r.wg.Add(1)
}

func (r *Room) OnMessage(msg *GameMsg) error {
	select {
	case <-r.die:
		return errors.New("room is closed")
	case r.msgQ <- msg:
		return nil
	}
}

// Run 主循环
func (r *Room) Run() {
	r.wg.Add(1)
	defer r.wg.Done()
	defer func() {
		r.Game.Cleanup()
		l4g.Warnf("[room(%d)] quit! total time=[%d]", r.RoomID, time.Now().Unix()-r.TimeStamp)
	}()
	//心跳
	tickerTick := time.NewTicker(TickTimer)
	defer tickerTick.Stop()
	//超时timer
	timeoutTimer := time.NewTimer(TimeoutTime)
	defer timeoutTimer.Stop()
	l4g.Infof("[room(%d)] running...", r.RoomID)
LOOP:
	for {
		select {
		case msg4Game := <-r.msgQ:
			r.Game.ProcessMsg(msg4Game)
		case <-tickerTick.C:
			if !r.Game.Tick(time.Now().Unix()) {
				l4g.Infof("[room(%d)] tick over", r.RoomID)
				//用来标起退出for循环，不标记的话，则退出case
				break LOOP
			}
		case <-r.die:
			l4g.Errorf("[room(%d)] force exit", r.RoomID)
			return
		case <-timeoutTimer.C:
			l4g.Errorf("[room(%d)] time out", r.RoomID)
			return
		}
	}
	r.Game.Close()
	l4g.Infof("[room(%d)] quiting...", r.RoomID)
	waitMoment := time.NewTimer(time.Second * 3)
	<-waitMoment.C
}

// Stop 强制关闭
func (r *Room) Stop() {
	close(r.die)
	r.wg.Wait()
}
