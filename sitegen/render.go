package main

import (
	"bytes"
	"errors"
	"fmt"
	"html"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"unicode"

	chromahtml "github.com/alecthomas/chroma/v2/formatters/html"
	"github.com/alecthomas/chroma/v2/lexers"
	"github.com/alecthomas/chroma/v2/styles"
	"github.com/yuin/goldmark"
	"github.com/yuin/goldmark/ast"
	"github.com/yuin/goldmark/extension"
	"github.com/yuin/goldmark/renderer"
	"github.com/yuin/goldmark/text"
	"github.com/yuin/goldmark/util"
)

// Heading is one entry of "On this page".
type Heading struct {
	Level    int
	ID, Text string
}

// Entry is one section in the search index.
type Entry struct {
	Page    string `json:"p"`
	Heading string `json:"h"`
	URL     string `json:"u"`
	Text    string `json:"t"`
}

// Doc is a rendered page body.
type Doc struct {
	Title, HTML string
	TOC         []Heading
	Index       []Entry
}

// section returns the "## name" part of a Markdown file, heading included.
func section(md, name string) (string, error) {
	var out []string
	in, fenced := false, false
	for _, line := range strings.Split(md, "\n") {
		if strings.HasPrefix(line, "```") {
			fenced = !fenced
		}
		if !fenced && strings.HasPrefix(line, "## ") {
			in = strings.TrimSpace(line[3:]) == name
		}
		if in {
			out = append(out, line)
		}
	}
	if len(out) == 0 {
		return "", fmt.Errorf("no section %q", name)
	}
	return strings.Join(out, "\n"), nil
}

// slug follows GitHub's heading anchors, so that links in the Markdown work.
func slug(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		switch {
		case unicode.IsLetter(r), unicode.IsDigit(r), r == '-', r == '_':
			b.WriteRune(r)
		case r == ' ':
			b.WriteByte('-')
		}
	}
	return b.String()
}

// plain is the visible text under a node.
func plain(n ast.Node, src []byte) string {
	var b strings.Builder
	var walk func(ast.Node)
	walk = func(n ast.Node) {
		switch t := n.(type) {
		case *ast.Text:
			b.Write(t.Segment.Value(src))
			if t.SoftLineBreak() || t.HardLineBreak() {
				b.WriteByte(' ')
			}
		case *ast.String:
			b.Write(t.Value)
		case *ast.FencedCodeBlock:
			// A diagram's source is not text anyone searches for.
			if string(t.Language(src)) == "mermaid" {
				return
			}
			for i := 0; i < t.Lines().Len(); i++ {
				line := t.Lines().At(i)
				b.Write(line.Value(src))
			}
		}
		for c := n.FirstChild(); c != nil; c = c.NextSibling() {
			walk(c)
			if c.Type() == ast.TypeBlock || c.Kind().String() == "TableCell" {
				b.WriteByte(' ')
			}
		}
	}
	walk(n)
	return strings.Join(strings.Fields(b.String()), " ")
}

// Sections of the README that have their own page.
var readmePages = map[string]string{
	"architecture": "docs/architecture/", "testing": "docs/testing/",
	"performance": "docs/performance/", "bugs-i-found-and-how": "docs/incidents/",
}

// rewrite turns a link written for GitHub into one that works on the site.
func rewrite(root, source, dest, up string) (string, error) {
	if strings.Contains(dest, "://") || strings.HasPrefix(dest, "mailto:") {
		return dest, nil
	}
	file, frag, _ := strings.Cut(dest, "#")
	if frag != "" {
		frag = "#" + frag
	}
	target := source
	if file != "" {
		target = path.Join(path.Dir(source), file)
	}
	switch {
	case target == "docs/DESIGN.md":
		return up + "docs/design/" + frag, nil
	case target == "docs/REFERENCE.md":
		return up + "docs/reference/" + frag, nil
	case target == "README.md" && readmePages[strings.TrimPrefix(frag, "#")] != "":
		return up + readmePages[strings.TrimPrefix(frag, "#")], nil
	}
	info, err := os.Stat(filepath.Join(root, filepath.FromSlash(target)))
	if err != nil {
		return "", fmt.Errorf("%s links to %q, which does not exist", source, dest)
	}
	kind := "blob"
	if info.IsDir() {
		kind = "tree"
	}
	return repoURL + "/" + kind + "/main/" + target + frag, nil
}

// A code span naming a Go file, alone or as "file.go: function".
var goRef = regexp.MustCompile(`^((?:[\w.-]+/)+[\w.-]+\.go)(?::.*)?$`)

// prepare adds heading ids, rewrites links and links file references.
func prepare(root string, p Page, up string, doc ast.Node, src []byte) (title string, toc []Heading, err error) {
	seen := map[string]int{}
	var refs []*ast.CodeSpan
	err = ast.Walk(doc, func(n ast.Node, entering bool) (ast.WalkStatus, error) {
		if !entering {
			return ast.WalkContinue, nil
		}
		switch t := n.(type) {
		case *ast.Heading:
			name := plain(t, src)
			id := slug(name)
			if c := seen[id]; c > 0 {
				seen[id] = c + 1
				id = fmt.Sprintf("%s-%d", id, c)
			} else {
				seen[id] = 1
			}
			t.SetAttributeString("id", []byte(id))
			switch {
			case title == "":
				title = name
				t.Level = 1
			case t.Level == 2 || t.Level == 3:
				toc = append(toc, Heading{t.Level, id, name})
			}
		case *ast.Link:
			dest, err := rewrite(root, p.Source, string(t.Destination), up)
			if err != nil {
				return ast.WalkStop, err
			}
			t.Destination = []byte(dest)
		case *ast.CodeSpan:
			if t.Parent().Kind() != ast.KindLink && goRef.MatchString(plain(t, src)) {
				refs = append(refs, t)
			}
		}
		return ast.WalkContinue, nil
	})
	if err != nil {
		return "", nil, err
	}
	for _, span := range refs {
		file := goRef.FindStringSubmatch(plain(span, src))[1]
		if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(file))); err != nil {
			return "", nil, fmt.Errorf("%s names %s, which does not exist", p.Source, file)
		}
		link := ast.NewLink()
		link.Destination = []byte(repoURL + "/blob/main/" + file)
		span.Parent().ReplaceChild(span.Parent(), span, link)
		link.AppendChild(link, span)
	}
	if title == "" {
		return "", nil, errors.New("no heading")
	}
	return title, toc, nil
}

// blocks renders fenced code: highlighted, or a diagram drawn to SVG.
type blocks struct {
	root     string
	diagrams int
}

func (b *blocks) RegisterFuncs(r renderer.NodeRendererFuncRegisterer) {
	r.Register(ast.KindFencedCodeBlock, b.fenced)
}

func (b *blocks) fenced(w util.BufWriter, src []byte, n ast.Node, entering bool) (ast.WalkStatus, error) {
	if !entering {
		return ast.WalkContinue, nil
	}
	block := n.(*ast.FencedCodeBlock)
	var code strings.Builder
	for i := 0; i < block.Lines().Len(); i++ {
		line := block.Lines().At(i)
		code.Write(line.Value(src))
	}
	lang := string(block.Language(src))
	if lang == "mermaid" {
		b.diagrams++
		svg, err := mermaid(b.root, code.String(), fmt.Sprintf("diagram-%d", b.diagrams))
		if err != nil {
			return ast.WalkStop, err
		}
		fmt.Fprintf(w, `<figure class="diagram" tabindex="0" role="group" aria-label="Diagram">%s</figure>`, svg)
		return ast.WalkContinue, nil
	}
	label := lang
	if label == "" {
		label = "text"
	}
	lexer := lexers.Get(label)
	if lexer == nil {
		lexer = lexers.Fallback
	}
	tokens, err := lexer.Tokenise(nil, strings.TrimRight(code.String(), "\n"))
	if err != nil {
		return ast.WalkStop, err
	}
	var out bytes.Buffer
	format := chromahtml.New(chromahtml.WithClasses(true), chromahtml.PreventSurroundingPre(true))
	if err := format.Format(&out, styles.Fallback, tokens); err != nil {
		return ast.WalkStop, err
	}
	fmt.Fprintf(w, `<div class="code"><span class="lang">%s</span><button type="button" class="copy" hidden>Copy</button><pre tabindex="0"><code>%s</code></pre></div>`,
		html.EscapeString(label), out.String())
	return ast.WalkContinue, nil
}

var (
	headingTag = regexp.MustCompile(`(?s)<h([23]) id="([^"]+)">(.*?)</h[23]>`)
	tag        = regexp.MustCompile(`<[^>]*>`)
	fix        = regexp.MustCompile(`\s(Fix:\s)`)
)

// incidents renders a numbered list whose items start with a bold title as
// postmortem cards. The words are unchanged.
func incidents(md goldmark.Markdown, list *ast.List, src []byte) (string, error) {
	var out strings.Builder
	out.WriteString(`<div class="postmortems">`)
	n := 0
	for item := list.FirstChild(); item != nil; item = item.NextSibling() {
		n++
		body := item.FirstChild()
		title, ok := body.FirstChild().(*ast.Emphasis)
		if !ok || title.Level != 2 {
			return "", fmt.Errorf("incident %d does not start with a bold title", n)
		}
		body.RemoveChild(body, title)
		var rest bytes.Buffer
		for c := body.FirstChild(); c != nil; c = c.NextSibling() {
			if err := md.Renderer().Render(&rest, src, c); err != nil {
				return "", err
			}
		}
		text := strings.TrimSpace(rest.String())
		if at := fix.FindStringSubmatchIndex(text); at != nil {
			text = text[:at[0]] + `</p><p class="fix">` + text[at[2]:]
		}
		name := plain(title, src)
		fmt.Fprintf(&out, `<article class="card"><h2 id="incident-%d"><span>Incident %02d</span> · %s</h2><p>%s</p></article>`,
			n, n, html.EscapeString(name), text)
	}
	out.WriteString(`</div>`)
	return out.String(), nil
}

func render(root string, p Page, up string) (Doc, error) {
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(p.Source)))
	if err != nil {
		return Doc{}, err
	}
	source := strings.ReplaceAll(string(raw), "\r\n", "\n")
	if p.Section != "" {
		if source, err = section(source, p.Section); err != nil {
			return Doc{}, err
		}
	}
	src := []byte(source)
	md := goldmark.New(
		goldmark.WithExtensions(extension.GFM),
		goldmark.WithRendererOptions(renderer.WithNodeRenderers(util.Prioritized(&blocks{root: root}, 100))),
	)
	tree := md.Parser().Parse(text.NewReader(src))
	title, toc, err := prepare(root, p, up, tree, src)
	if err != nil {
		return Doc{}, err
	}
	doc := Doc{Title: title, TOC: toc}

	// Search entries: the text under each h1, h2 and h3.
	url := p.dir()
	entry := Entry{Page: title, Heading: title, URL: url}
	flush := func() {
		entry.Text = strings.TrimSpace(entry.Text)
		doc.Index = append(doc.Index, entry)
	}
	var out bytes.Buffer
	tables := 0
	for n := tree.FirstChild(); n != nil; n = n.NextSibling() {
		if h, ok := n.(*ast.Heading); ok && h.Level <= 3 {
			if h.Level > 1 {
				flush()
				id, _ := h.AttributeString("id")
				entry = Entry{Page: title, Heading: plain(h, src), URL: url + "#" + string(id.([]byte))}
			}
		} else {
			entry.Text += " " + plain(n, src)
		}
		if list, ok := n.(*ast.List); ok && p.Slug == "incidents" && list.IsOrdered() {
			cards, err := incidents(md, list, src)
			if err != nil {
				return Doc{}, err
			}
			out.WriteString(cards)
			for i, item := 1, list.FirstChild(); item != nil; i, item = i+1, item.NextSibling() {
				name := plain(item.FirstChild(), src)
				anchor := fmt.Sprintf("incident-%d", i)
				head := fmt.Sprintf("Incident %02d", i)
				doc.TOC = append(doc.TOC, Heading{2, anchor, head})
				doc.Index = append(doc.Index, Entry{Page: title, Heading: head, URL: url + "#" + anchor, Text: name})
			}
			continue
		}
		if err := md.Renderer().Render(&out, src, n); err != nil {
			return Doc{}, err
		}
		if n.Kind().String() == "Table" {
			tables++
		}
	}
	flush()

	body := headingTag.ReplaceAllStringFunc(out.String(), func(h string) string {
		m := headingTag.FindStringSubmatch(h)
		name := html.EscapeString(html.UnescapeString(tag.ReplaceAllString(m[3], "")))
		return fmt.Sprintf(`<h%s id="%s">%s <a class="anchor" href="#%s" aria-label="Link to %s">#</a></h%s>`, m[1], m[2], m[3], m[2], name, m[1])
	})
	for i := 1; i <= tables; i++ {
		body = strings.Replace(body, "<table>", fmt.Sprintf(`<div class="table" tabindex="0" role="group" aria-label="Table %d"><table_>`, i), 1)
	}
	body = strings.ReplaceAll(body, "<table_>", "<table>")
	// Command-line flags must not break after their dashes.
	body = strings.ReplaceAll(body, "<code>--", `<code class="flag">--`)
	doc.HTML = strings.ReplaceAll(body, "</table>", "</table></div>")
	return doc, nil
}
