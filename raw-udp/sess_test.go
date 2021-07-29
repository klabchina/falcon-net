package raw_udp

import (
	"github.com/pkg/errors"
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestAcceptRawUDP(t *testing.T) {
	l, err := ListenWithOptions(":31506")
	assert.Nil(t, err)
	l2, err := ListenWithOptions(":31506")
	assert.Nil(t, l2)
	assert.NotNil(t, err)
	log.Info("RAW-UDP listening on:", l.Addr())
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		for {
			conn, err := l.AcceptRawUDP()
			if err != nil {
				log.Warning("accept failed:", err)
				continue
			}
			packet := make([]byte, 1024)
			n, err := conn.Read(packet)
			assert.Nil(t, err)
			assert.Equal(t, "hello world", string(packet[:n]))
			log.Println(string(packet[:n]))
			assert.NotNil(t, conn.l)
			wg.Done()
		}
	}()
	s, err := Dial("127.0.0.1:31506")
	assert.Nil(t, err)
	assert.Nil(t, s.l)
	assert.Equal(t, "127.0.0.1:31506", s.RemoteAddr().String())
	s.Write([]byte("hello world"))
	wg.Wait()
}

func TestReadDeadline(t *testing.T) {
	l, err := ListenWithOptions(":31507")
	assert.Nil(t, err)
	wg := sync.WaitGroup{}
	wg.Add(1)
	go func() {
		conn, err := l.AcceptRawUDP()
		assert.Nil(t, err)
		for {
			conn.SetReadDeadline(time.Now().Add(time.Second * 2))
			packet := make([]byte, 1024)
			n, err := conn.Read(packet)
			if err != nil {
				assert.Equal(t, 0, n)
				assert.Equal(t, errors.WithStack(errTimeout).Error(), err.Error())
				wg.Done()
			}
		}
	}()
	s, err := Dial("127.0.0.1:31507")
	s.Write([]byte(""))
	wg.Wait()
}

func TestLosePacket(t *testing.T) {
	l, err := ListenWithOptions(":31508")
	l.SetReadBuffer(4194304)
	assert.Nil(t, err)
	log.Info("RAW-UDP listening on:", l.Addr())
	var receiveAll []int
	go func() {
		for {
			conn, err := l.AcceptRawUDP()
			if err != nil {
				log.Warning("accept failed:", err)
				continue
			}
			go func(conn net.Conn) {
				for {
					packet := make([]byte, 1024)
					n, err := conn.Read(packet)
					assert.Nil(t, err)
					curRecNo, err := strconv.Atoi(string(packet[:n]))
					assert.Nil(t, err)
					receiveAll = append(receiveAll, curRecNo)
				}
			}(conn)
		}
	}()
	time.Sleep(5 * time.Second)
	die := make(chan struct{})
	go func() {
		s, err := Dial("127.0.0.1:31508")
		s.SetWriteBuffer(4194304)
		assert.Nil(t, err)
		i := 0
		for {
			s.Write([]byte(strconv.Itoa(i)))
			i++
			if i == 60000 {
				close(die)
				return
			}
		}
	}()
	<-die
	time.Sleep(10 * time.Second)
	log.Infof("Send packet 60000 but receive packets:%d", len(receiveAll))
}
