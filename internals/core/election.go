package core

import (
	"math/rand"
	"time"
)

type ElectionTimer struct {
	timer *time.Timer
}

func NewElectionTimer() *ElectionTimer {
	return &ElectionTimer{
		timer: time.NewTimer(randomElectionTimeout()),
	}
}

func (e *ElectionTimer) Reset() {
	if !e.timer.Stop() {
		<-e.timer.C
	}
	e.timer.Reset(randomElectionTimeout())
}

func (e *ElectionTimer) C() <-chan time.Time {
	return e.timer.C
}

func randomElectionTimeout() time.Duration {
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}
