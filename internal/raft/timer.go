package raft

import (
	"math/rand"
	"time"
)

func RandomElectionTimeout() time.Duration {
	return time.Duration(3000+rand.Intn(2000)) * time.Millisecond
}
