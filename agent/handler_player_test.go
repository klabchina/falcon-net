package agent

import (
	proto2 "falcon-net/proto"
	"github.com/stretchr/testify/assert"
	"testing"
)

func TestRegisterHandler(t *testing.T) {
	InitHandlers()
	handler := getHandler(uint8(proto2.ProtoSeq_Connect_C2S))
	assert.NotNil(t, handler)
	handler = getHandler(uint8(proto2.ProtoSeq_BEGIN))
	assert.Nil(t, handler)
}

func TestUnRegisterHandler(t *testing.T) {

}

func TestGetHandler(t *testing.T) {
	InitHandlers()
	handler := getHandler(uint8(proto2.ProtoSeq_Connect_C2S))
	assert.NotNil(t, handler)
}
