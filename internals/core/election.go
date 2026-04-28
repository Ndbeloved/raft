package core

import (
	"math/rand"
	"time"
)

type ElectionTimer struct {
	timer *time.Timer
}

func NewElectionTimer() *ElectionTimer {
	t := time.NewTimer(0)
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	return &ElectionTimer{
		timer: t,
	}
}

func (e *ElectionTimer) Reset() {
	if !e.timer.Stop() {
		select {
		case <-e.timer.C:
		default:
		}
	}
	e.timer.Reset(randomElectionTimeout())
}

func (e *ElectionTimer) C() <-chan time.Time {
	return e.timer.C
}

func (e *ElectionTimer) Stop() {
	e.timer.Stop()
	select {
	case <-e.timer.C:
	default:
	}
}

func randomElectionTimeout() time.Duration {
	return time.Duration(150+rand.Intn(150)) * time.Millisecond
}
