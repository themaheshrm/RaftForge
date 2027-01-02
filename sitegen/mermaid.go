package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
)

// mermaid draws a diagram with mermaid-cli, in the site's colours. The tool is
// installed on first use, at the version pinned in package-lock.json.
func mermaid(root, source, id string) (string, error) {
	dir := filepath.Join(root, "sitegen")
	cli := filepath.Join(dir, "node_modules", "@mermaid-js", "mermaid-cli", "src", "cli.js")
	if _, err := os.Stat(cli); err != nil {
		if err := run(dir, "npm", "ci", "--no-audit", "--no-fund"); err != nil {
			return "", err
		}
	}
	tmp, err := os.MkdirTemp("", "mermaid")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)

	config := map[string]any{
		"theme":     "base",
		"flowchart": map[string]any{"htmlLabels": false},
		"themeVariables": map[string]string{
			"background": "#070b16", "fontFamily": "monospace", "fontSize": "14px",
			"primaryColor": "#111a2d", "primaryTextColor": "#e6ebf5", "primaryBorderColor": "#4b5875",
			"secondaryColor": "#111a2d", "tertiaryColor": "#0c1221", "lineColor": "#94a3b8", "textColor": "#e6ebf5",
			"clusterBkg": "#0c1221", "clusterBorder": "#3a4666", "edgeLabelBackground": "#0c1221",
		},
	}
	raw, err := json.Marshal(config)
	if err != nil {
		return "", err
	}
	in, out, conf := filepath.Join(tmp, "in.mmd"), filepath.Join(tmp, "out.svg"), filepath.Join(tmp, "config.json")
	if err := os.WriteFile(in, []byte(source), 0o644); err != nil {
		return "", err
	}
	if err := os.WriteFile(conf, raw, 0o644); err != nil {
		return "", err
	}
	args := []string{cli, "-q", "-i", in, "-o", out, "-c", conf, "-b", "transparent", "-I", id}
	if os.Getenv("CI") != "" {
		// CI runners do not allow Chrome's sandbox; the input is this repository.
		browser := filepath.Join(tmp, "browser.json")
		if err := os.WriteFile(browser, []byte(`{"args":["--no-sandbox"]}`), 0o644); err != nil {
			return "", err
		}
		args = append(args, "-p", browser)
	}
	if err := run(dir, "node", args...); err != nil {
		return "", err
	}
	svg, err := os.ReadFile(out)
	return string(svg), err
}

func run(dir, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s: %w\n%s", name, err, out)
	}
	return nil
}
