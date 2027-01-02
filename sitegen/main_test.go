package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSlugMatchesGitHub(t *testing.T) {
	for in, want := range map[string]string{
		"AppendEntries, receiver":    "appendentries-receiver",
		"Metrics, health and pprof":  "metrics-health-and-pprof",
		"The bug found after thesis": "the-bug-found-after-thesis",
		"Bugs I found and how":       "bugs-i-found-and-how",
	} {
		if got := slug(in); got != want {
			t.Errorf("slug(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCheckFailsOnBrokenLinks(t *testing.T) {
	root := t.TempDir()
	page := `<a href="#here" id="here">ok</a><a href="missing/">file</a><a href="#gone">anchor</a>` +
		`<a href="` + repoURL + `/blob/main/nope.go">repo</a>`
	if err := os.MkdirAll(filepath.Join(root, "site"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "site", "index.html"), []byte(page), 0o644); err != nil {
		t.Fatal(err)
	}
	err := check(root, "/x/")
	if err == nil {
		t.Fatal("no error")
	}
	for _, want := range []string{"missing/", "#gone", "nope.go"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("%s not reported: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "#here") {
		t.Errorf("good link reported: %v", err)
	}
}
