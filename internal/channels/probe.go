package channels

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"local-iptv/internal/config"
)

type probeResult struct {
	ok           bool
	deprioritize bool
	latency      time.Duration
}

// ProbeAllSources checks candidate URLs across curated channels concurrently and sorts
// verified fast-responding sources to the top of each channel.
func (s *Store) ProbeAllSources(ctx context.Context) {
	snapshot := s.List()
	if len(snapshot) == 0 {
		return
	}

	unique := make(map[string]config.StreamSource)
	for _, ch := range snapshot {
		for _, src := range ch.Sources {
			if strings.HasPrefix(src.URL, "http://") || strings.HasPrefix(src.URL, "https://") {
				if _, exists := unique[src.URL]; !exists {
					unique[src.URL] = src
				}
			}
		}
	}
	if len(unique) == 0 {
		return
	}

	slog.Info("probing curated channel sources", "channels", len(snapshot), "unique_urls", len(unique))
	start := time.Now()

	jobs := make(chan config.StreamSource, len(unique))
	for _, src := range unique {
		jobs <- src
	}
	close(jobs)

	var (
		mu      sync.Mutex
		results = make(map[string]probeResult, len(unique))
		wg      sync.WaitGroup
	)

	probeClient := &http.Client{
		Timeout: 6 * time.Second,
	}

	s.mu.RLock()
	ua := s.ua
	excludePatterns := append([]string(nil), s.cfg.ExcludeURLPatterns...)
	deprioritizePrefixes := append([]string(nil), s.cfg.DeprioritizeHostPrefixes...)
	s.mu.RUnlock()

	workers := 10
	if len(unique) < workers {
		workers = len(unique)
	}
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for src := range jobs {
				if ctx.Err() != nil {
					return
				}
				res := probeStreamURL(ctx, probeClient, src, ua, excludePatterns, deprioritizePrefixes)
				mu.Lock()
				results[src.URL] = res
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if ctx.Err() != nil {
		return
	}

	okTotal := 0
	for _, r := range results {
		if r.ok {
			okTotal++
		}
	}

	s.mu.Lock()
	for i := range s.channels {
		ch := &s.channels[i]
		sort.SliceStable(ch.Sources, func(a, b int) bool {
			ra, ha := results[ch.Sources[a].URL]
			rb, hb := results[ch.Sources[b].URL]
			if !ha && !hb {
				return false
			}
			if ra.ok != rb.ok {
				return ra.ok
			}
			if ra.ok && rb.ok {
				if ra.deprioritize != rb.deprioritize {
					return !ra.deprioritize
				}
				return ra.latency < rb.latency
			}
			return false
		})
		s.byID[ch.ID] = *ch
	}
	now := time.Now()
	for rawURL, r := range results {
		if r.ok {
			delete(s.failedUntil, rawURL)
		} else {
			s.failedUntil[rawURL] = now.Add(20 * time.Minute)
		}
	}
	s.mu.Unlock()

	slog.Info("channel source probe complete",
		"verified_ok", okTotal,
		"total_probed", len(results),
		"elapsed", time.Since(start).Round(time.Millisecond),
	)
}

func probeStreamURL(ctx context.Context, client *http.Client, src config.StreamSource, defaultUA string, excludePatterns, deprioritizePrefixes []string) probeResult {
	if matchesAnyPattern(src.URL, excludePatterns) {
		return probeResult{ok: false}
	}

	pCtx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(pCtx, http.MethodGet, src.URL, nil)
	if err != nil {
		return probeResult{ok: false}
	}
	ua := src.UserAgent
	if ua == "" {
		ua = defaultUA
	}
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	if src.Referer != "" {
		req.Header.Set("Referer", src.Referer)
	}
	for k, v := range src.Headers {
		req.Header.Set(k, v)
	}

	t0 := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		return probeResult{ok: false}
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return probeResult{ok: false}
	}

	// Reject sources whose HTTP 302 redirect lands on a blocked ad/trial server.
	finalURL := src.URL
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
		if matchesAnyPattern(finalURL, excludePatterns) {
			return probeResult{ok: false}
		}
	}

	deprioritize := shouldDeprioritizeHost(src.URL, deprioritizePrefixes) ||
		shouldDeprioritizeHost(finalURL, deprioritizePrefixes)

	// Read a small sample to filter out HTML error pages or empty playlists.
	buf := make([]byte, 8192)
	n, readErr := io.ReadAtLeast(resp.Body, buf, 16)
	if n == 0 || (readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF) {
		return probeResult{ok: false}
	}
	sample := buf[:n]
	ct := strings.ToLower(resp.Header.Get("Content-Type"))

	// Reject obvious HTML error / portal pages masquerading as 200 OK.
	trimmed := bytes.TrimSpace(sample)
	lowerSample := strings.ToLower(string(trimmed[:min(len(trimmed), 128)]))
	if strings.Contains(ct, "text/html") || strings.HasPrefix(lowerSample, "<!doctype html") || strings.HasPrefix(lowerSample, "<html") {
		return probeResult{ok: false}
	}

	// For HLS playlists, verify it is a live playlist (no #EXT-X-ENDLIST) and the first media entry actually loads.
	if bytes.Contains(sample, []byte("#EXTM3U")) {
		if bytes.Contains(sample, []byte("#EXT-X-ENDLIST")) {
			return probeResult{ok: false}
		}
		if verifyHLSFirstEntry(pCtx, client, resp.Request.URL, sample, ua, src, 2) {
			return probeResult{ok: true, deprioritize: deprioritize, latency: time.Since(t0)}
		}
		return probeResult{ok: false}
	}

	// Accept direct MPEG-TS (0x47), FLV, or generic video/octet streams.
	if sample[0] == 0x47 ||
		bytes.HasPrefix(sample, []byte("FLV")) ||
		strings.Contains(ct, "video/") ||
		strings.Contains(ct, "octet-stream") {
		return probeResult{ok: true, deprioritize: deprioritize, latency: time.Since(t0)}
	}
	return probeResult{ok: false}
}

func matchesAnyPattern(rawURL string, patterns []string) bool {
	if len(patterns) == 0 || rawURL == "" {
		return false
	}
	lower := strings.ToLower(rawURL)
	for _, p := range patterns {
		p = strings.ToLower(strings.TrimSpace(p))
		if p != "" && strings.Contains(lower, p) {
			return true
		}
	}
	return false
}

func shouldDeprioritizeHost(rawURL string, prefixes []string) bool {
	if len(prefixes) == 0 {
		return false
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	host := strings.ToLower(u.Hostname())
	for _, p := range prefixes {
		p = strings.ToLower(strings.TrimSpace(p))
		if p != "" && (strings.HasPrefix(host, p) || strings.Contains(host, p)) {
			return true
		}
	}
	return false
}

func verifyHLSFirstEntry(ctx context.Context, client *http.Client, baseURL *url.URL, playlist []byte, ua string, src config.StreamSource, depth int) bool {
	if depth <= 0 || baseURL == nil {
		return false
	}
	var firstURI string
	for _, rawLine := range strings.Split(string(playlist), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		firstURI = line
		break
	}
	if firstURI == "" {
		return false
	}
	ref, err := url.Parse(firstURI)
	if err != nil {
		return false
	}
	nextURL := baseURL.ResolveReference(ref).String()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, nextURL, nil)
	if err != nil {
		return false
	}
	if ua != "" {
		req.Header.Set("User-Agent", ua)
	}
	if src.Referer != "" {
		req.Header.Set("Referer", src.Referer)
	}
	for k, v := range src.Headers {
		req.Header.Set(k, v)
	}

	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false
	}
	buf := make([]byte, 4096)
	n, err := io.ReadAtLeast(resp.Body, buf, 16)
	if n == 0 || (err != nil && err != io.EOF && err != io.ErrUnexpectedEOF) {
		return false
	}
	sub := buf[:n]
	if bytes.Contains(sub, []byte("#EXTM3U")) {
		if bytes.Contains(sub, []byte("#EXT-X-ENDLIST")) {
			return false
		}
		return verifyHLSFirstEntry(ctx, client, resp.Request.URL, sub, ua, src, depth-1)
	}
	// Reject HTML error responses disguised as 200 OK.
	subLower := strings.ToLower(string(bytes.TrimSpace(sub[:min(len(sub), 64)])))
	if strings.HasPrefix(subLower, "<!doctype") || strings.HasPrefix(subLower, "<html") {
		return false
	}
	return true
}
