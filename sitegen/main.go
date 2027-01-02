// Command sitegen builds the site's docs pages from the repository's Markdown,
// then checks every internal link. It never changes the Markdown.
//
//	cd sitegen && go run . -root ..
package main

import (
	"bytes"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
	"strings"
)

const repoURL = "https://github.com/themaheshrm/RaftForge"

//go:embed page.html 404.html
var templates embed.FS

// Page is one docs page: a Markdown file, or one "## section" of it.
type Page struct {
	Slug    string // "" is the overview
	Nav     string
	Source  string // path in the repository
	Section string // "## Section" heading; empty for the whole file
	Summary string // shown on the overview cards
}

var pages = []Page{
	{Slug: "design", Nav: "Design", Source: "docs/DESIGN.md", Summary: "Figure 2 rule by rule, mapped to code, and the design choices."},
	{Slug: "architecture", Nav: "Architecture", Source: "README.md", Section: "Architecture", Summary: "How a write travels, and what is in each directory."},
	{Slug: "testing", Nav: "Testing", Source: "README.md", Section: "Testing", Summary: "The chaos harness, Porcupine, injected bugs and results."},
	{Slug: "performance", Nav: "Performance", Source: "README.md", Section: "Performance", Summary: "Benchmark method, tables and limitations."},
	{Slug: "incidents", Nav: "Incidents", Source: "README.md", Section: "Bugs I found and how", Summary: "Bugs found along the way, written up as postmortems."},
	{Slug: "reference", Nav: "Reference", Source: "docs/REFERENCE.md", Summary: "Running a cluster, the client API and what each test shows."},
}

func (p Page) dir() string {
	if p.Slug == "" {
		return "docs/"
	}
	return "docs/" + p.Slug + "/"
}

type navItem struct {
	Title, Href, Summary string
	Current              bool
}

type pageData struct {
	Title, Root, Description, EditURL string
	Body                              template.HTML
	Nav                               []navItem
	TOC                               []Heading
	Cards                             []navItem
	Prev, Next                        *navItem
}

func main() {
	root := flag.String("root", "..", "repository root")
	base := flag.String("base", "/RaftForge/", "URL path the site is served under (used by 404.html)")
	flag.Parse()
	if err := build(*root, *base); err != nil {
		fmt.Fprintln(os.Stderr, "sitegen:", err)
		os.Exit(1)
	}
}

func build(root, base string) error {
	root, err := filepath.Abs(root)
	if err != nil {
		return err
	}
	site := filepath.Join(root, "site")
	if err := os.RemoveAll(filepath.Join(site, "docs")); err != nil {
		return err
	}
	tmpl, err := template.ParseFS(templates, "page.html", "404.html")
	if err != nil {
		return err
	}

	all := append([]Page{{Nav: "Overview"}}, pages...)
	var index []Entry
	for i, p := range all {
		up := "../"
		if p.Slug != "" {
			up = "../../"
		}
		data := pageData{Root: up, Title: "Documentation", Description: "RaftForge documentation."}
		if p.Slug == "" {
			for _, c := range pages {
				data.Cards = append(data.Cards, navItem{Title: c.Nav, Href: up + c.dir(), Summary: c.Summary})
			}
		} else {
			doc, err := render(root, p, up)
			if err != nil {
				return fmt.Errorf("%s: %w", p.Slug, err)
			}
			data.Title, data.Body, data.TOC, data.Description = doc.Title, template.HTML(doc.HTML), doc.TOC, p.Summary
			data.EditURL = repoURL + "/edit/main/" + p.Source
			index = append(index, doc.Index...)
		}
		for _, o := range all {
			data.Nav = append(data.Nav, navItem{Title: o.Nav, Href: up + o.dir(), Current: o.Slug == p.Slug})
		}
		if i > 0 {
			data.Prev = &navItem{Title: all[i-1].Nav, Href: up + all[i-1].dir()}
		}
		if i < len(all)-1 {
			data.Next = &navItem{Title: all[i+1].Nav, Href: up + all[i+1].dir()}
		}
		if err := write(tmpl, "page.html", filepath.Join(site, p.dir(), "index.html"), data); err != nil {
			return err
		}
	}

	raw, err := json.Marshal(index)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(site, "docs", "search-index.json"), raw, 0o644); err != nil {
		return err
	}
	if !strings.HasSuffix(base, "/") {
		base += "/"
	}
	if err := write(tmpl, "404.html", filepath.Join(site, "404.html"), map[string]string{"Base": base}); err != nil {
		return err
	}
	return check(root, base)
}

func write(tmpl *template.Template, name, file string, data any) error {
	var out bytes.Buffer
	if err := tmpl.ExecuteTemplate(&out, name, data); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(file), 0o755); err != nil {
		return err
	}
	return os.WriteFile(file, out.Bytes(), 0o644)
}
