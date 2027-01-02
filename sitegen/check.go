package main

import (
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"

	"golang.org/x/net/html"
)

type htmlFile struct {
	ids   map[string]bool
	links []string
}

func parse(file string) (htmlFile, error) {
	f, err := os.Open(file)
	if err != nil {
		return htmlFile{}, err
	}
	defer f.Close()
	doc, err := html.Parse(f)
	if err != nil {
		return htmlFile{}, err
	}
	out := htmlFile{ids: map[string]bool{}}
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		for _, a := range n.Attr {
			switch {
			case a.Key == "id":
				out.ids[a.Val] = true
			case a.Key == "href" || a.Key == "src":
				out.links = append(out.links, a.Val)
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(doc)
	return out, nil
}

// check follows every internal link in the built site, including links to this
// repository on GitHub. Links to other sites are not checked.
func check(root, base string) error {
	site := filepath.Join(root, "site")
	files := map[string]htmlFile{} // by slash path relative to site/
	err := filepath.WalkDir(site, func(file string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(file, ".html") {
			return err
		}
		parsed, err := parse(file)
		rel, _ := filepath.Rel(site, file)
		files[filepath.ToSlash(rel)] = parsed
		return err
	})
	if err != nil {
		return err
	}

	var broken []error
	for name, file := range files {
		for _, link := range file.links {
			if err := follow(root, base, name, link, files); err != nil {
				broken = append(broken, fmt.Errorf("%s: %q: %w", name, link, err))
			}
		}
	}
	return errors.Join(broken...)
}

func follow(root, base, from, link string, files map[string]htmlFile) error {
	u, err := url.Parse(link)
	if err != nil {
		return err
	}
	if u.Scheme != "" {
		rest, ok := strings.CutPrefix(link, repoURL+"/")
		if !ok {
			return nil
		}
		kind, target, _ := strings.Cut(rest, "/main/")
		if kind != "blob" && kind != "tree" && kind != "edit" {
			return nil
		}
		target, _, _ = strings.Cut(target, "#")
		if _, err := os.Stat(filepath.Join(root, filepath.FromSlash(target))); err != nil {
			return errors.New("no such file in the repository")
		}
		return nil
	}
	target := from
	if u.Path != "" {
		if rest, ok := strings.CutPrefix(u.Path, base); ok {
			target = rest
		} else if strings.HasPrefix(u.Path, "/") {
			return errors.New("absolute path outside the site")
		} else {
			target = path.Join(path.Dir(from), u.Path)
		}
		if target == "" || target == "." || strings.HasSuffix(u.Path, "/") || u.Path == ".." {
			target = path.Join(target, "index.html")
		}
	}
	if _, err := os.Stat(filepath.Join(root, "site", filepath.FromSlash(target))); err != nil {
		return errors.New("no such file")
	}
	if u.Fragment != "" && strings.HasSuffix(target, ".html") && !files[target].ids[u.Fragment] {
		return errors.New("no such anchor")
	}
	return nil
}
