package raft

import (
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

type stubTransport struct{ Transport }
type stubStorage struct{ Storage }

func validConfig() Config {
	emin, emax, hb := DefaultTimeouts()
	return Config{
		ID:                 "a",
		Peers:              []NodeID{"a", "b", "c"},
		ElectionTimeoutMin: emin,
		ElectionTimeoutMax: emax,
		HeartbeatInterval:  hb,
		Clock:              NewFakeClock(time.Unix(0, 0)),
		Rand:               rand.New(rand.NewPCG(1, 2)),
		Transport:          stubTransport{},
		Storage:            stubStorage{},
	}
}

func TestConfigValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(*Config)
		wantErr string // substring; "" means valid
	}{
		{"valid", func(*Config) {}, ""},
		{"missing ID", func(c *Config) { c.ID = None }, "ID must be set"},
		{"ID not in peers", func(c *Config) { c.ID = "z" }, `"z" is not in Peers`},
		{"duplicate peer", func(c *Config) { c.Peers = append(c.Peers, "b") }, `duplicate ID "b"`},
		{"empty peer", func(c *Config) { c.Peers = append(c.Peers, None) }, "empty ID"},
		{"zero election min", func(c *Config) { c.ElectionTimeoutMin = 0 }, "ElectionTimeoutMin must be > 0"},
		{"min == max", func(c *Config) { c.ElectionTimeoutMax = c.ElectionTimeoutMin }, "must be > ElectionTimeoutMin"},
		{"zero heartbeat", func(c *Config) { c.HeartbeatInterval = 0 }, "HeartbeatInterval must be > 0"},
		{"heartbeat >= election min", func(c *Config) { c.HeartbeatInterval = c.ElectionTimeoutMin }, "must be < ElectionTimeoutMin"},
		{"negative rpc timeout", func(c *Config) { c.RPCTimeout = -1 }, "RPCTimeout"},
		{"negative max entries", func(c *Config) { c.MaxEntriesPerAppend = -1 }, "MaxEntriesPerAppend"},
		{"negative apply buffer", func(c *Config) { c.ApplyBuffer = -1 }, "ApplyBuffer"},
		{"nil clock", func(c *Config) { c.Clock = nil }, "Clock must be set"},
		{"nil rand", func(c *Config) { c.Rand = nil }, "Rand must be set"},
		{"nil transport", func(c *Config) { c.Transport = nil }, "Transport must be set"},
		{"nil storage", func(c *Config) { c.Storage = nil }, "Storage must be set"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig()
			tt.mutate(&c)
			err := c.Validate()
			switch {
			case tt.wantErr == "" && err != nil:
				t.Fatalf("Validate() = %v, want nil", err)
			case tt.wantErr != "" && err == nil:
				t.Fatalf("Validate() = nil, want error containing %q", tt.wantErr)
			case tt.wantErr != "" && !strings.Contains(err.Error(), tt.wantErr):
				t.Fatalf("Validate() = %v, want error containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestConfigValidateReportsAllErrors(t *testing.T) {
	t.Parallel()
	err := (&Config{}).Validate()
	if err == nil {
		t.Fatal("zero Config validated")
	}
	for _, want := range []string{"ID must be set", "ElectionTimeoutMin", "Clock", "Rand", "Transport", "Storage"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

func TestConfigDefaults(t *testing.T) {
	t.Parallel()
	c := validConfig().withDefaults()
	if c.RPCTimeout != 2*c.HeartbeatInterval {
		t.Errorf("RPCTimeout = %v, want %v", c.RPCTimeout, 2*c.HeartbeatInterval)
	}
	if c.MaxEntriesPerAppend != 64 || c.ApplyBuffer != 128 {
		t.Errorf("defaults = (%d, %d), want (64, 128)", c.MaxEntriesPerAppend, c.ApplyBuffer)
	}
	custom := validConfig()
	custom.RPCTimeout, custom.MaxEntriesPerAppend, custom.ApplyBuffer = time.Second, 7, 9
	if got := custom.withDefaults(); got.RPCTimeout != time.Second || got.MaxEntriesPerAppend != 7 || got.ApplyBuffer != 9 {
		t.Errorf("withDefaults overwrote explicit values: %+v", got)
	}
}

// §5.2: timeouts must be randomized within [min, max) and actually vary.
func TestRandomElectionTimeoutRange(t *testing.T) {
	t.Parallel()
	c := validConfig()
	seen := make(map[time.Duration]bool)
	for range 10_000 {
		d := c.randomElectionTimeout()
		if d < c.ElectionTimeoutMin || d >= c.ElectionTimeoutMax {
			t.Fatalf("timeout %v outside [%v, %v)", d, c.ElectionTimeoutMin, c.ElectionTimeoutMax)
		}
		seen[d] = true
	}
	if len(seen) < 1000 {
		t.Fatalf("only %d distinct timeouts in 10000 draws; randomization looks broken", len(seen))
	}
}

// Same seed => same sequence: the basis for reproducible election tests.
func TestRandomElectionTimeoutDeterministic(t *testing.T) {
	t.Parallel()
	a, b := validConfig(), validConfig()
	for i := range 100 {
		if x, y := a.randomElectionTimeout(), b.randomElectionTimeout(); x != y {
			t.Fatalf("draw %d differs with equal seeds: %v vs %v", i, x, y)
		}
	}
}
