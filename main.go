package main

import (
	"bufio"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/html"
)

// simple concurrent link checker and recursive crawler
// Focus: recursively crawl same-domain pages, check links, honor skip regexes.

type set struct {
	mu sync.Mutex
	m  map[string]struct{}
}

func newSet() *set { return &set{m: make(map[string]struct{})} }
func (s *set) Add(v string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[v]; ok {
		return false
	}
	s.m[v] = struct{}{}
	return true
}
func (s *set) Has(v string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.m[v]
	return ok
}
func (s *set) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.m)
}

type result struct {
	URL     string
	From    string
	Status  int
	Err     error
	Skipped bool
}

type config struct {
	startURL       *url.URL
	recurse        bool
	timeout        time.Duration
	concurrency    int
	skipPatterns   []*regexp.Regexp
	userAgent      string
	maxRetries     int
	retryWait      time.Duration
	followExternal bool // check external links but don't recurse into them
}

func main() {
	var (
		recurse    = flag.Bool("recurse", true, "Recursively crawl same-domain links")
		timeoutStr = flag.String("timeout", "15s", "HTTP timeout (e.g., 5s, 30s)")
		concurrent = flag.Int("concurrency", 10, "Max concurrent HTTP requests")
		skipList   multiFlag
		userAgent  = flag.String("user-agent", "brokentail/0.1", "User-Agent header")
		maxRetries = flag.Int("retries", 1, "Retry attempts for transient failures")
		retryWaitS = flag.String("retry-wait", "500ms", "Wait time between retries")
	)
	flag.Var(&skipList, "skip", "Regex pattern to skip (repeatable)")
	flag.Parse()

	if flag.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "Usage: brokentail [flags] <start-url>")
		flag.PrintDefaults()
		os.Exit(2)
	}

	startRaw := strings.TrimSpace(flag.Arg(0))
	start, err := url.Parse(startRaw)
	if err != nil || start.Scheme == "" || start.Host == "" {
		fmt.Fprintf(os.Stderr, "Invalid start URL: %s\n", startRaw)
		os.Exit(2)
	}

	timeout, err := time.ParseDuration(*timeoutStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Invalid timeout: %v\n", err)
		os.Exit(2)
	}
	retryWait, err := time.ParseDuration(*retryWaitS)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Invalid retry-wait: %v\n", err)
		os.Exit(2)
	}

	cfg := &config{
		startURL:       start,
		recurse:        *recurse,
		timeout:        timeout,
		concurrency:    *concurrent,
		userAgent:      *userAgent,
		skipPatterns:   compileRegexes(skipList),
		maxRetries:     *maxRetries,
		retryWait:      retryWait,
		followExternal: true,
	}

	broken := run(cfg)
	if broken > 0 {
		os.Exit(1)
	}
}

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func compileRegexes(patterns []string) []*regexp.Regexp {
	res := make([]*regexp.Regexp, 0, len(patterns))
	for _, p := range patterns {
		if p == "" {
			continue
		}
		r, err := regexp.Compile(p)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Invalid skip regex '%s': %v\n", p, err)
			os.Exit(2)
		}
		res = append(res, r)
	}
	return res
}

func run(cfg *config) int {
	client := &http.Client{Timeout: cfg.timeout}

	startHost := cfg.startURL.Host

	normalize := func(u *url.URL) string {
		u.Fragment = "" // drop fragment
		// Normalize: default ports
		if (u.Scheme == "http" && u.Port() == "80") || (u.Scheme == "https" && u.Port() == "443") {
			u.Host = u.Hostname()
		}
		return u.String()
	}

	shouldSkip := func(raw string) bool {
		for _, r := range cfg.skipPatterns {
			if r.MatchString(raw) {
				return true
			}
		}
		return false
	}

	isHTTP := func(u *url.URL) bool {
		return u.Scheme == "http" || u.Scheme == "https"
	}

	var (
		visitedPages = newSet() // pages we fetched and (maybe) parsed
		checkedLinks = newSet() // any URL we checked status for
		queue        = make(chan string, 1024)
		wgPages      sync.WaitGroup
		wgChecks     sync.WaitGroup
		sem          = make(chan struct{}, cfg.concurrency)
		muBroken     sync.Mutex
		brokenList   []result
		totalChecked int64
		skippedCount int64
	)

	checkURL := func(raw string, from string) {
		if shouldSkip(raw) {
			atomic.AddInt64(&skippedCount, 1)
			return
		}
		if !checkedLinks.Add(raw) {
			return
		}

		wgChecks.Add(1)
		go func() {
			defer wgChecks.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			status, err := fetchHEADorGET(client, raw, cfg)
			atomic.AddInt64(&totalChecked, 1)

			if err != nil || status >= 400 {
				muBroken.Lock()
				brokenList = append(brokenList, result{URL: raw, From: from, Status: status, Err: err})
				muBroken.Unlock()
				if err != nil {
					fmt.Printf("BROKEN %d %s (from %s): %v\n", status, raw, from, err)
				} else {
					fmt.Printf("BROKEN %d %s (from %s)\n", status, raw, from)
				}
			} else {
				fmt.Printf("OK     %d %s (from %s)\n", status, raw, from)
			}
		}()
	}

	enqueuePage := func(raw string, from string) {
		if shouldSkip(raw) {
			atomic.AddInt64(&skippedCount, 1)
			return
		}
		u, err := url.Parse(raw)
		if err != nil || !isHTTP(u) {
			return
		}
		if u.Host != startHost {
			// external page: only check link, don't enqueue
			if cfg.followExternal {
				checkURL(u.String(), from)
			}
			return
		}
		norm := normalize(u)
		if !visitedPages.Add(norm) {
			return
		}
		queue <- norm
	}

	// seed
	enqueuePage(cfg.startURL.String(), "<root>")

	worker := func() {
		defer wgPages.Done()
		for page := range queue {
			status, body, ct, err := fetchGET(client, page, cfg)
			atomic.AddInt64(&totalChecked, 1)
			if err != nil || status >= 400 {
				muBroken.Lock()
				brokenList = append(brokenList, result{URL: page, From: "<crawl>", Status: status, Err: err})
				muBroken.Unlock()
				if err != nil {
					fmt.Printf("BROKEN %d %s (crawl) : %v\n", status, page, err)
				} else {
					fmt.Printf("BROKEN %d %s (crawl)\n", status, page)
				}
				continue
			}
			fmt.Printf("OK     %d %s (crawl)\n", status, page)

			// Only parse HTML
			if !strings.Contains(strings.ToLower(ct), "text/html") || !cfg.recurse {
				continue
			}
			links := extractLinks(body, page)
			for _, l := range links {
				// Always check link status (unless skipped). For same-domain HTTP(S) links, also enqueue.
				checkURL(l, page)
				if u, err := url.Parse(l); err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host == startHost {
					if cfg.recurse {
						enqueuePage(l, page)
					}
				}
			}
		}
	}

	// Start a few page workers (limited by concurrency but separate from link checks)
	pageWorkers := min(4, max(1, cfg.concurrency/2))
	wgPages.Add(pageWorkers)
	for i := 0; i < pageWorkers; i++ {
		go worker()
	}

	// Close queue when no more enqueues happen. We don't have a perfect way to know; use a monitor goroutine:
	// This simplistic approach waits until the queue appears idle and no new pages are being added for a short period.
	// For our use case and deterministic crawl of finite sites, this is adequate.
	go func() {
		prev := 0
		idleTicks := 0
		for {
			time.Sleep(500 * time.Millisecond)
			cur := len(queue) + visitedPages.Len()
			if cur == prev {
				idleTicks++
				if idleTicks >= 6 { // ~3s idle
					close(queue)
					return
				}
			} else {
				idleTicks = 0
			}
			prev = cur
		}
	}()

	wgPages.Wait()
	wgChecks.Wait()

	fmt.Println()
	fmt.Printf("Checked: %d\n", totalChecked)
	fmt.Printf("Skipped: %d\n", skippedCount)
	fmt.Printf("Broken : %d\n", len(brokenList))
	if len(brokenList) > 0 {
		fmt.Println("Broken links:")
		for _, b := range brokenList {
			status := b.Status
			if status == 0 {
				status = -1
			}
			if b.Err != nil {
				fmt.Printf("- %d %s (from %s): %v\n", status, b.URL, b.From, b.Err)
			} else {
				fmt.Printf("- %d %s (from %s)\n", status, b.URL, b.From)
			}
		}
	}

	return len(brokenList)
}

func fetchHEADorGET(client *http.Client, raw string, cfg *config) (int, error) {
	status, _, _, err := doRequest(client, raw, cfg, true)
	return status, err
}

func fetchGET(client *http.Client, raw string, cfg *config) (int, string, string, error) {
	return doRequest(client, raw, cfg, false)
}

func doRequest(client *http.Client, raw string, cfg *config, headPreferred bool) (int, string, string, error) {
	// Try HEAD first if preferred, fallback to GET on 405 or other issues.
	methods := []string{"GET"}
	if headPreferred {
		methods = []string{"HEAD", "GET"}
	}
	var lastErr error
	for _, m := range methods {
		status, body, ct, err := oneRequest(client, raw, cfg, m)
		if err == nil {
			if m == "HEAD" && status == http.StatusMethodNotAllowed {
				// retry with GET
				continue
			}
			return status, body, ct, nil
		}
		lastErr = err
	}
	return 0, "", "", lastErr
}

func oneRequest(client *http.Client, raw string, cfg *config, method string) (int, string, string, error) {
	retries := cfg.maxRetries
	for attempt := 0; attempt <= retries; attempt++ {
		req, err := http.NewRequest(method, raw, nil)
		if err != nil {
			return 0, "", "", err
		}
		req.Header.Set("User-Agent", cfg.userAgent)
		resp, err := client.Do(req)
		if err != nil {
			if attempt < retries && isTransient(err) {
				time.Sleep(cfg.retryWait)
				continue
			}
			return 0, "", "", err
		}
		defer resp.Body.Close()
		var body string
		if method == "GET" {
			// Limit read to avoid huge documents; 2MB cap
			const limit = 2 << 20
			sb := &strings.Builder{}
			br := bufio.NewReader(http.MaxBytesReader(nil, resp.Body, limit))
			_, _ = io.Copy(sb, br)
			body = sb.String()
		}
		ct := resp.Header.Get("Content-Type")
		return resp.StatusCode, body, ct, nil
	}
	return 0, "", "", errors.New("unreachable")
}

func isTransient(err error) bool {
	s := err.Error()
	return strings.Contains(s, "timeout") || strings.Contains(s, "TLS") || strings.Contains(s, "temporary")
}

func extractLinks(htmlStr string, base string) []string {
	var res []string
	root, err := html.Parse(strings.NewReader(htmlStr))
	if err != nil {
		return res
	}
	baseURL, _ := url.Parse(base)
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.ElementNode {
			name := strings.ToLower(n.Data)
			switch name {
			case "a", "link":
				if href := getAttr(n, "href"); href != "" {
					res = append(res, resolveURL(baseURL, href))
				}
			case "img", "script", "iframe", "source", "video", "audio":
				if src := getAttr(n, "src"); src != "" {
					res = append(res, resolveURL(baseURL, src))
				}
				if srcset := getAttr(n, "srcset"); srcset != "" {
					for _, u := range parseSrcset(srcset) {
						res = append(res, resolveURL(baseURL, u))
					}
				}
			case "form":
				if action := getAttr(n, "action"); action != "" {
					res = append(res, resolveURL(baseURL, action))
				}
			}
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(root)

	// Filter and normalize
	clean := make([]string, 0, len(res))
	seen := make(map[string]struct{})
	for _, r := range res {
		if r == "" {
			continue
		}
		u, err := url.Parse(r)
		if err != nil {
			continue
		}
		if u.Fragment != "" {
			u.Fragment = ""
			r = u.String()
		}
		if _, ok := seen[r]; ok {
			continue
		}
		seen[r] = struct{}{}
		// Only HTTP(S) or relative resolved to HTTP(S)
		if u.Scheme == "http" || u.Scheme == "https" {
			clean = append(clean, r)
		}
	}
	return clean
}

func getAttr(n *html.Node, key string) string {
	for _, a := range n.Attr {
		if strings.EqualFold(a.Key, key) {
			return strings.TrimSpace(a.Val)
		}
	}
	return ""
}

func resolveURL(base *url.URL, ref string) string {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return ""
	}
	// Ignore javascript:, mailto:, tel:, data:
	low := strings.ToLower(ref)
	if strings.HasPrefix(low, "javascript:") || strings.HasPrefix(low, "mailto:") || strings.HasPrefix(low, "tel:") || strings.HasPrefix(low, "data:") {
		return ""
	}
	u, err := url.Parse(ref)
	if err != nil {
		return ""
	}
	if u.IsAbs() {
		return u.String()
	}
	return base.ResolveReference(u).String()
}

func parseSrcset(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		sp := strings.Fields(p)
		if len(sp) > 0 {
			out = append(out, sp[0])
		}
	}
	return out
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}
func max(a, b int) int {
	if a > b {
		return a
	}
	return b
}
