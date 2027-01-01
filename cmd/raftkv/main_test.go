package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/daemon"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestConfigPrecedenceFileThenEnvThenFlags(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "raftkv.json")
	file := `{
		"id": "n1",
		"peers": {"n1": "a:7000", "n2": "b:7000", "n3": "c:7000"},
		"data_dir": "/from/file",
		"heartbeat_interval": "40ms",
		"election_timeout_min": "200ms",
		"election_timeout_max": "400ms",
		"lease_reads": true,
		"peer_queue": 10
	}`
	if err := os.WriteFile(path, []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := loadConfig(
		[]string{"--config", path, "--heartbeat=30ms", "-peer-queue", "12"},
		env(map[string]string{"RAFTKV_DATA_DIR": "/from/env", "RAFTKV_HEARTBEAT": "35ms", "RAFTKV_PREVOTE": "false"}),
		&bytes.Buffer{},
	)
	if err != nil {
		t.Fatal(err)
	}
	checks := []struct {
		name      string
		got, want any
	}{
		{"id (file)", cfg.ID, "n1"},
		{"peers (file)", cfg.Peers.String(), "n1=a:7000,n2=b:7000,n3=c:7000"},
		{"data dir (env over file)", cfg.DataDir, "/from/env"},
		{"heartbeat (flag over env over file)", time.Duration(cfg.HeartbeatInterval), 30 * time.Millisecond},
		{"election min (file)", time.Duration(cfg.ElectionTimeoutMin), 200 * time.Millisecond},
		{"lease reads (file)", cfg.LeaseReads, true},
		{"prevote (env over default)", cfg.PreVote, false},
		{"peer queue (flag over file)", cfg.PeerQueue, 12},
		{"listen (default)", cfg.Listen, ":7000"},
		{"peer conns (default)", cfg.PeerConns, daemon.Defaults().PeerConns},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("resulting config invalid: %v", err)
	}
}

func TestConfigFileFromEnvAndPeersFlag(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "c.json")
	if err := os.WriteFile(path, []byte(`{"id":"n2","peers":{"n1":"x:1"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := loadConfig([]string{"-peers", "n1=a:1,n2=b:2"}, env(map[string]string{"RAFTKV_CONFIG": path}), &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	// The flag replaces the file's peer map rather than merging into it.
	if cfg.ID != "n2" || cfg.Peers.String() != "n1=a:1,n2=b:2" {
		t.Fatalf("id=%q peers=%v", cfg.ID, cfg.Peers)
	}
}

func TestConfigErrors(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	typo := filepath.Join(dir, "typo.json")
	if err := os.WriteFile(typo, []byte(`{"data-dir": "/x"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		args []string
		env  map[string]string
		want string
	}{
		{"unknown key in file", []string{"--config", typo}, nil, "unknown field"},
		{"missing file", []string{"--config", filepath.Join(dir, "nope.json")}, nil, "nope.json"},
		{"bad env value", nil, map[string]string{"RAFTKV_HEARTBEAT": "soon"}, "RAFTKV_HEARTBEAT"},
		{"bad peers flag", []string{"--peers", "n1"}, nil, "id=host:port"},
		{"stray argument", []string{"extra"}, nil, "unexpected arguments"},
	}
	for _, c := range cases {
		_, _, err := loadConfig(c.args, env(c.env), &bytes.Buffer{})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want it to mention %q", c.name, err, c.want)
		}
	}
}

func TestRunRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	if code := run([]string{"--id", "n9", "--peers", "n1=a:1", "--http", ""}, env(nil), &out); code == 0 {
		t.Fatalf("started with an id outside peers; output:\n%s", out.String())
	}
	if !strings.Contains(out.String(), `"n9" is not in peers`) {
		t.Errorf("output does not explain the problem:\n%s", out.String())
	}
	out.Reset()
	if code := run([]string{"--help"}, env(nil), &out); code != 0 || !strings.Contains(out.String(), "RAFTKV_") {
		t.Errorf("--help: code %d, output:\n%s", code, out.String())
	}
}
