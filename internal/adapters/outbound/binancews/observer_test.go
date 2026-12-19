package binancews

import (
	"testing"
	"time"
)

func TestObserverReceivesHandlerDurationPongAndPingOutstanding(t *testing.T) {
	var handlerDurations []time.Duration
	var pongRTTs []time.Duration
	var processingDelays []time.Duration
	var outstanding []bool
	c := NewConnection(0, "ws://127.0.0.1:1", WithObserver(Observer{
		HandlerDuration:     func(d time.Duration) { handlerDurations = append(handlerDurations, d) },
		PongRTT:             func(d time.Duration) { pongRTTs = append(pongRTTs, d) },
		PongProcessingDelay: func(d time.Duration) { processingDelays = append(processingDelays, d) },
		PingOutstanding:     func(active bool) { outstanding = append(outstanding, active) },
	}))
	c.handlers["btcusdt@aggTrade"] = func([]byte) { time.Sleep(2 * time.Millisecond) }
	c.dispatchTo("btcusdt@aggTrade", []byte("frame"))
	if len(handlerDurations) != 1 || handlerDurations[0] < time.Millisecond {
		t.Fatalf("handler duration observer = %v, want one measured sample", handlerDurations)
	}

	c.armPongTimer(time.Second)
	if len(outstanding) != 1 || !outstanding[0] {
		t.Fatalf("ping outstanding after arm = %v, want [true]", outstanding)
	}
	c.recordPongBusy(7 * time.Millisecond)
	c.handlePong()
	if len(outstanding) != 2 || outstanding[1] {
		t.Fatalf("ping outstanding after pong = %v, want [true false]", outstanding)
	}
	if len(pongRTTs) != 1 || pongRTTs[0] <= 0 {
		t.Fatalf("pong RTT observer = %v, want one positive sample", pongRTTs)
	}
	if len(processingDelays) != 1 || processingDelays[0] != 7*time.Millisecond {
		t.Fatalf("pong processing delay observer = %v, want 7ms", processingDelays)
	}
}

func TestPongOverlapMeasuresOnlyHandlerSliceDuringOutstandingPing(t *testing.T) {
	c := NewConnection(0, "ws://127.0.0.1:1")
	start := time.Now().Add(-20 * time.Millisecond)
	if got := c.pongOverlap(start); got != 0 {
		t.Fatalf("overlap with no ping outstanding = %v, want 0", got)
	}
	c.pongMu.Lock()
	c.awaitingPong.Store(true)
	c.pingSentAt = time.Now().Add(-5 * time.Millisecond)
	c.pongMu.Unlock()
	got := c.pongOverlap(start)
	if got < 4000*time.Millisecond/1000 || got > 100*time.Millisecond {
		t.Fatalf("overlap = %v, want the ping-outstanding slice (~5ms)", got)
	}
	c.stopPongTimer()
}
