//go:build raftbugs

package raft

import (
	"fmt"
	"sync"
)

// recoverAssertions: see AssertionError.
const recoverAssertions = true

var (
	bugMu sync.RWMutex
	bugs  = map[Bug]bool{}
)

// InjectBug turns b on for every node in this process.
func InjectBug(b Bug) error {
	for _, k := range Bugs {
		if k == b {
			bugMu.Lock()
			bugs[b] = true
			bugMu.Unlock()
			return nil
		}
	}
	return fmt.Errorf("raft: unknown bug %q", b)
}

// ClearBugs turns every bug off.
func ClearBugs() {
	bugMu.Lock()
	clear(bugs)
	bugMu.Unlock()
}

func bugOn(b Bug) bool {
	bugMu.RLock()
	defer bugMu.RUnlock()
	return bugs[b]
}
