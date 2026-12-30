package stream

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os/exec"
	"sort"
	"strings"

	"local-iptv/internal/config"
)

type FFmpegProcess struct {
	Cmd    *exec.Cmd
	Stdout io.ReadCloser
	Stderr *bytes.Buffer
}

// StartFFmpeg launches ffmpeg to remux (or audio-transcode) a live source into clean MPEG-TS on stdout.
// Notice: -re is intentionally NOT used for live sources, only for the built-in synthetic test://bars generator.
func StartFFmpeg(ctx context.Context, cfg config.StreamConfig, src config.StreamSource, channelTranscodeAudio *bool) (*FFmpegProcess, error) {
	transcodeAudio := cfg.TranscodeAudio
	if channelTranscodeAudio != nil {
		transcodeAudio = *channelTranscodeAudio
	}
	if src.TranscodeAudio != nil {
		transcodeAudio = *src.TranscodeAudio
	}

	args := buildFFmpegArgs(cfg, src, transcodeAudio)
	cmd := exec.CommandContext(ctx, cfg.FFmpegPath, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("ffmpeg stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &limitedBuffer{buf: &stderr, max: 16 * 1024}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start ffmpeg: %w", err)
	}
	return &FFmpegProcess{
		Cmd:    cmd,
		Stdout: stdout,
		Stderr: &stderr,
	}, nil
}

func buildFFmpegArgs(cfg config.StreamConfig, src config.StreamSource, transcodeAudio bool) []string {
	if src.URL == "test://bars" {
		// Synthetic 720p color bars + 440Hz tone for local/DLNA link testing without external sources.
		return []string{
			"-hide_banner",
			"-loglevel", "warning",
			"-re",
			"-f", "lavfi", "-i", "testsrc2=size=1280x720:rate=25",
			"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000",
			"-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
			"-g", "25", "-pix_fmt", "yuv420p",
			"-c:a", "aac", "-ac", "2", "-b:a", "128k",
			"-mpegts_flags", "+resend_headers",
			"-f", "mpegts", "pipe:1",
		}
	}

	args := []string{
		"-hide_banner",
		"-loglevel", "warning",
		"-nostdin",
	}

	lowerURL := strings.ToLower(src.URL)
	if strings.HasPrefix(lowerURL, "http://") || strings.HasPrefix(lowerURL, "https://") {
		ua := src.UserAgent
		if ua == "" {
			ua = cfg.UserAgent
		}
		if ua != "" {
			args = append(args, "-user_agent", ua)
		}

		headers := formatFFmpegHeaders(src)
		if headers != "" {
			args = append(args, "-headers", headers)
		}

		args = append(args,
			"-reconnect", "1",
			"-reconnect_streamed", "1",
			"-reconnect_delay_max", "5",
			"-rw_timeout", "6000000",
		)
	}

	args = append(args,
		"-probesize", "512k",
		"-analyzeduration", "1000000",
		"-fflags", "+nobuffer+genpts+discardcorrupt",
		"-flags", "low_delay",
		"-i", src.URL,
		"-map", "0:v:0?",
		"-map", "0:a:0?",
	)

	if transcodeAudio {
		args = append(args, "-c:v", "copy", "-c:a", "aac", "-ac", "2", "-b:a", "128k")
	} else {
		args = append(args, "-c", "copy")
	}

	args = append(args,
		"-mpegts_flags", "+resend_headers",
		"-f", "mpegts",
		"pipe:1",
	)
	return args
}

func formatFFmpegHeaders(src config.StreamSource) string {
	h := make(map[string]string, len(src.Headers)+1)
	for k, v := range src.Headers {
		if strings.TrimSpace(k) != "" && strings.TrimSpace(v) != "" {
			h[k] = v
		}
	}
	if src.Referer != "" {
		h["Referer"] = src.Referer
	}
	if len(h) == 0 {
		return ""
	}
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteString(": ")
		b.WriteString(h[k])
		b.WriteString("\r\n")
	}
	return b.String()
}

type limitedBuffer struct {
	buf *bytes.Buffer
	max int
}

func (l *limitedBuffer) Write(p []byte) (int, error) {
	if l.buf.Len() < l.max {
		rem := l.max - l.buf.Len()
		if len(p) > rem {
			l.buf.Write(p[:rem])
		} else {
			l.buf.Write(p)
		}
	}
	return len(p), nil
}
