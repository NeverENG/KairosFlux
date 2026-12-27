package transport

import (
	"testing"
	"time"

	"github.com/ChronoBrew/KairosFlux/config"
)

func TestLimitsSnapshot(t *testing.T) {
	cfg := config.New()
	cfg.MaxMsgChanLen, cfg.MaxPackageSize = 3, 512
	cfg.ConnReadTimeoutMs, cfg.ConnWriteTimeoutMs = 0, 200
	limits := LimitsFromConfig(cfg)
	cfg.MaxMsgChanLen, cfg.MaxPackageSize = 30, 5120
	cfg.ConnReadTimeoutMs, cfg.ConnWriteTimeoutMs = 120, 0
	c := limits.NewConnection(nil, 0, NewConnManager(), nil, nil, nil, nil, nil)
	if cap(c.msgBuffChan) != 3 || c.limits.maxPackageSize != 512 || c.limits.readTimeout != 0 || c.limits.writeTimeout != 200*time.Millisecond {
		t.Fatal(c.limits)
	}
	if other := LimitsFromConfig(cfg); other.writeTimeout != 120*time.Millisecond || other.readTimeout != other.writeTimeout {
		t.Fatal(other)
	}
}
