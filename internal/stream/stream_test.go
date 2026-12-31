package stream

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
)

type mapLookup map[string]channels.Channel

func (m mapLookup) Get(id string) (channels.Channel, bool) {
	ch, ok := m[id]
	return ch, ok
}

type pipeResponseWriter struct {
	header http.Header
	code   int
	pw     *io.PipeWriter
}

func (p *pipeResponseWriter) Header() http.Header { return p.header }
func (p *pipeResponseWriter) WriteHeader(code int) {
	p.code = code
}
func (p *pipeResponseWriter) Write(b []byte) (int, error) {
	return p.pw.Write(b)
}
func (p *pipeResponseWriter) Flush() {}

func TestStreamHeadAndLiveMPEGTSAndIdleCleanup(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed locally")
	}

	cfg := config.Default().Stream
	cfg.IdleGraceSec = 2
	cfg.StartTimeoutSec = 10

	mgr := NewManager(cfg, nil)
	defer mgr.StopAll()

	lookup := mapLookup{
		"bars": {
			ID:   "bars",
			Name: "Test Bars",
			Sources: []config.StreamSource{
				// First source is intentionally invalid to verify automatic failover to test://bars.
				{URL: "/nonexistent_local_iptv_source.ts"},
				{URL: "test://bars"},
			},
		},
	}

	handler := NewHandler(lookup, mgr)

	// 1. HEAD request must succeed with DLNA headers WITHOUT spawning FFmpeg.
	headRec := httptest.NewRecorder()
	headReq := httptest.NewRequest(http.MethodHead, "http://localhost/stream/bars.ts", nil)
	handler.ServeHTTP(headRec, headReq)

	if headRec.Code != http.StatusOK {
		t.Fatalf("HEAD status = %d, want 200", headRec.Code)
	}
	if ct := headRec.Header().Get("Content-Type"); ct != "video/mp2t" {
		t.Fatalf("HEAD Content-Type = %q, want video/mp2t", ct)
	}
	if tm := headRec.Header()["transferMode.dlna.org"]; len(tm) == 0 || tm[0] != "Streaming" {
		t.Fatalf("HEAD transferMode.dlna.org = %v, want [Streaming]", tm)
	}
	if _, _, _, running := mgr.ActiveInfo(); running {
		t.Fatalf("FFmpeg should NOT start on HEAD request")
	}

	// 2. GET request triggers failover from dead URL -> test://bars and streams valid MPEG-TS (0x47 sync byte).
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pr, pw := io.Pipe()
	rw := &pipeResponseWriter{header: make(http.Header), pw: pw}
	getReq := httptest.NewRequest(http.MethodGet, "http://localhost/stream/bars.ts?sid=1", nil).WithContext(ctx)

	done := make(chan struct{})
	go func() {
		defer close(done)
		handler.ServeHTTP(rw, getReq)
		_ = pw.Close()
	}()

	buf := make([]byte, 16*1024)
	n, err := io.ReadFull(pr, buf)
	cancel()
	_ = pr.Close()
	<-done

	if err != nil {
		t.Fatalf("ReadFull MPEG-TS failed (read %d bytes): %v", n, err)
	}
	if off := findTSSyncOffset(buf); off < 0 {
		t.Fatalf("did not find MPEG-TS 0x47 sync byte in first %d bytes", n)
	}

	// 3. After client disconnects, session should stay briefly alive for reconnect, then cleanly stop after IdleGraceSec.
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		if _, _, _, running := mgr.ActiveInfo(); !running {
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("expected idle stream session to stop automatically after IdleGraceSec")
}

func TestKeyframeReplayStartsAtPAT(t *testing.T) {
	makePacket := func(pid uint16, pusi bool, fill byte) []byte {
		pkt := make([]byte, 188)
		pkt[0] = 0x47
		pkt[1] = byte((pid >> 8) & 0x1F)
		if pusi {
			pkt[1] |= 0x40
		}
		pkt[2] = byte(pid & 0xFF)
		for i := 4; i < 188; i++ {
			pkt[i] = fill
		}
		return pkt
	}

	// Build a synthetic TS stream: 10 video packets + PAT #1 + 400 video packets (~75KB) + PAT #2 + 5 video packets (~1KB).
	var buf []byte
	for i := 0; i < 10; i++ {
		buf = append(buf, makePacket(0x0100, false, 0x11)...)
	}
	pat1Offset := len(buf)
	buf = append(buf, makePacket(0x0000, true, 0xAA)...)
	for i := 0; i < 400; i++ {
		buf = append(buf, makePacket(0x0100, false, 0x22)...)
	}
	buf = append(buf, makePacket(0x0000, true, 0xBB)...)
	for i := 0; i < 5; i++ {
		buf = append(buf, makePacket(0x0100, false, 0x33)...)
	}

	s := &Session{
		ring:      [][]byte{buf},
		ringBytes: len(buf),
	}
	chunks := s.keyframeReplayLocked(1024 * 1024)
	if len(chunks) == 0 {
		t.Fatal("expected non-empty replay chunks")
	}
	first := chunks[0]
	if first[0] != 0x47 || first[1] != 0x40 || first[2] != 0x00 || first[4] != 0xAA {
		t.Fatalf("expected replay to start at PAT #1 (marker 0xAA, >=64KB burst), got header=%x marker=%x", first[:4], first[4])
	}
	total := 0
	for _, c := range chunks {
		total += len(c)
	}
	if want := len(buf) - pat1Offset; total != want {
		t.Fatalf("replay length = %d, want %d", total, want)
	}
}

func TestBuildFFmpegArgsVideoTranscode(t *testing.T) {
	cfg := config.Default().Stream
	src := config.StreamSource{URL: "http://192.0.2.10:4022/rtp/239.0.0.1:8000"}

	// 1. Default passthrough keeps low_delay, -c copy, and no -allowed_extensions.
	passArgs := strings.Join(buildFFmpegArgs(cfg, src, "", false, false), " ")
	if !strings.Contains(passArgs, "-c copy") || !strings.Contains(passArgs, "-flags low_delay") {
		t.Fatalf("unexpected passthrough args: %s", passArgs)
	}
	if strings.Contains(passArgs, "-allowed_extensions") {
		t.Fatalf("passthrough should not enable allowed_extensions: %s", passArgs)
	}

	// 2. Explicit input_format=hls adds -f hls -allowed_extensions ALL only when opted in.
	hlsArgs := strings.Join(buildFFmpegArgs(cfg, src, "hls", true, false), " ")
	if !strings.Contains(hlsArgs, "-f hls -allowed_extensions ALL -i "+src.URL) {
		t.Fatalf("expected explicit hls format args, got: %s", hlsArgs)
	}

	// 3. CPU software video transcode (no VAAPI device configured).
	swArgs := strings.Join(buildFFmpegArgs(cfg, src, "", false, true), " ")
	if !strings.Contains(swArgs, "-c:v libx264") || !strings.Contains(swArgs, "-probesize 4M") || !strings.Contains(swArgs, "-c:a aac") {
		t.Fatalf("unexpected software transcode args: %s", swArgs)
	}
	if strings.Contains(swArgs, "-flags low_delay") || strings.Contains(swArgs, "vaapi") {
		t.Fatalf("software transcode should omit low_delay and vaapi: %s", swArgs)
	}

	// 4. Hardware VAAPI video transcode.
	cfg.VAAPIDevice = "/dev/dri/renderD128"
	hwArgs := strings.Join(buildFFmpegArgs(cfg, src, "", false, true), " ")
	if !strings.Contains(hwArgs, "-hwaccel vaapi -hwaccel_device /dev/dri/renderD128") ||
		!strings.Contains(hwArgs, "scale_vaapi=w=1920:h=1080:format=nv12") ||
		!strings.Contains(hwArgs, "-c:v h264_vaapi") ||
		!strings.Contains(hwArgs, "-c:a aac") {
		t.Fatalf("unexpected VAAPI transcode args: %s", hwArgs)
	}
	if strings.Contains(hwArgs, "-flags low_delay") {
		t.Fatalf("VAAPI transcode should omit input low_delay: %s", hwArgs)
	}
}
