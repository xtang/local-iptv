package channels

import (
	"bufio"
	"io"
	"net"
	"net/url"
	"regexp"
	"strings"

	"local-iptv/internal/config"
)

type Entry struct {
	Name   string
	TvgID  string
	TvgNam string
	Group  string
	Logo   string
	Source config.StreamSource
}

var (
	attrPattern   = regexp.MustCompile(`([a-zA-Z0-9_-]+)="([^"]*)"`)
	cctvUHDPat    = regexp.MustCompile(`(?i)^cctv[\s\-_]*([48])k(?:\b|$|\s)`)
	cctvPattern   = regexp.MustCompile(`(?i)^cctv[\s\-_]*0*([0-9]+\+?)(.*)$`)
	noisePatterns = []*regexp.Regexp{
		regexp.MustCompile(`(?i)\b(4k|8k|uhd|fhd|hd|sd|1080p|720p|50fps|60fps|hevc|h\.?265|h\.?264|ipv4|ipv6|bak|backup)\b`),
		regexp.MustCompile(`(超清|高清|标清|蓝光|原画|备用|线路\d*|测试|画质|流畅)`),
		regexp.MustCompile(`[\[\(（【][^\]\)）】]*[\]\)）】]`),
	}
	nonAlnumZH = regexp.MustCompile(`[\s\-_·•\|/\\.,:;!?\+]+`)
)

// ParseM3U parses an M3U playlist stream into Entries.
func ParseM3U(r io.Reader, ipv4Only bool) ([]Entry, error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var (
		entries    []Entry
		pending    *Entry
		vlcUA      string
		vlcReferer string
	)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		if strings.HasPrefix(line, "#EXTINF:") {
			pending = parseExtInf(line)
			vlcUA = ""
			vlcReferer = ""
			continue
		}

		if strings.HasPrefix(line, "#EXTVLCOPT:") {
			opt := strings.TrimPrefix(line, "#EXTVLCOPT:")
			if strings.HasPrefix(strings.ToLower(opt), "http-user-agent=") {
				vlcUA = strings.TrimSpace(opt[len("http-user-agent="):])
			} else if strings.HasPrefix(strings.ToLower(opt), "http-referrer=") {
				vlcReferer = strings.TrimSpace(opt[len("http-referrer="):])
			}
			continue
		}

		if strings.HasPrefix(line, "#") {
			continue
		}

		if pending == nil {
			continue
		}

		src := parseStreamURL(line, vlcUA, vlcReferer)
		if src.URL == "" {
			pending = nil
			continue
		}
		if ipv4Only && isIPv6URL(src.URL) {
			pending = nil
			continue
		}

		pending.Source = src
		entries = append(entries, *pending)
		pending = nil
		vlcUA = ""
		vlcReferer = ""
	}

	if err := scanner.Err(); err != nil {
		return nil, err
	}
	return entries, nil
}

func parseExtInf(line string) *Entry {
	e := &Entry{}
	// Split at last comma outside quotes to extract display name.
	commaIdx := lastCommaOutsideQuotes(line)
	meta := line
	if commaIdx >= 0 {
		meta = line[:commaIdx]
		e.Name = strings.TrimSpace(line[commaIdx+1:])
	}

	for _, m := range attrPattern.FindAllStringSubmatch(meta, -1) {
		k := strings.ToLower(m[1])
		v := strings.TrimSpace(m[2])
		switch k {
		case "tvg-id":
			e.TvgID = v
		case "tvg-name":
			e.TvgNam = v
		case "group-title":
			e.Group = v
		case "tvg-logo":
			e.Logo = v
		}
	}
	if e.Name == "" {
		e.Name = e.TvgNam
	}
	return e
}

func lastCommaOutsideQuotes(s string) int {
	inQuotes := false
	idx := -1
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '"':
			inQuotes = !inQuotes
		case ',':
			if !inQuotes {
				idx = i
			}
		}
	}
	return idx
}

func parseStreamURL(raw, vlcUA, vlcRef string) config.StreamSource {
	src := config.StreamSource{
		UserAgent: vlcUA,
		Referer:   vlcRef,
	}

	// Support Kodi-style URL|Header1=Val1&Header2=Val2
	u := raw
	var suffix string
	if idx := strings.Index(raw, "|"); idx > 0 {
		u = strings.TrimSpace(raw[:idx])
		suffix = strings.TrimSpace(raw[idx+1:])
	}
	// Strip optional $label suffix used by some Chinese playlists.
	if idx := strings.Index(u, "$"); idx > 0 {
		u = strings.TrimSpace(u[:idx])
	}

	parsed, err := url.Parse(u)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https" && parsed.Scheme != "rtmp" && parsed.Scheme != "rtsp") {
		return config.StreamSource{}
	}
	src.URL = u

	if suffix != "" {
		for _, pair := range strings.Split(suffix, "&") {
			kv := strings.SplitN(pair, "=", 2)
			if len(kv) != 2 {
				continue
			}
			k := strings.TrimSpace(kv[0])
			v, _ := url.QueryUnescape(strings.TrimSpace(kv[1]))
			switch strings.ToLower(k) {
			case "user-agent":
				src.UserAgent = v
			case "referer", "referrer":
				src.Referer = v
			default:
				if src.Headers == nil {
					src.Headers = make(map[string]string)
				}
				src.Headers[k] = v
			}
		}
	}
	return src
}

func isIPv6URL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	return ip != nil && ip.To4() == nil
}

// NormalizeName turns channel names like "CCTV-1 综合 HD" or "CCTV01" into a stable matching key.
func NormalizeName(name string) string {
	s := strings.TrimSpace(name)
	if s == "" {
		return ""
	}
	// Preserve CCTV-4K / CCTV-8K as distinct UHD channels so they never collide with CCTV-4 / CCTV-8.
	if m := cctvUHDPat.FindStringSubmatch(s); m != nil {
		return "cctv" + m[1] + "k"
	}
	for _, re := range noisePatterns {
		s = re.ReplaceAllString(s, " ")
	}
	s = strings.TrimSpace(s)

	// Normalize CCTV channels: "CCTV-01 综合" -> "cctv1", "CCTV-5+ 体育赛事" -> "cctv5+"
	if m := cctvPattern.FindStringSubmatch(s); m != nil {
		num := m[1]
		rest := strings.TrimSpace(m[2])
		// Keep "+" specifically for CCTV5+
		if strings.HasPrefix(rest, "+") && !strings.HasSuffix(num, "+") {
			num += "+"
		}
		return "cctv" + strings.ToLower(num)
	}

	s = nonAlnumZH.ReplaceAllString(s, "")
	return strings.ToLower(s)
}
