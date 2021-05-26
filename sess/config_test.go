package sess

import (
	"encoding/json"
	"github.com/stretchr/testify/assert"
	"testing"
	"time"
)

func TestEncode(t *testing.T) {
	c := &Config{ReadDeadline: 100 * time.Second}
	b, err := json.Marshal(c)
	assert.Nil(t, err)
	dc := &Config{}
	json.Unmarshal(b, dc)
	assert.Equal(t, c.ReadDeadline, dc.ReadDeadline)
}
