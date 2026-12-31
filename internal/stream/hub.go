package stream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"local-iptv/internal/channels"
	"local-iptv/internal/config"
	"local-iptv/internal/history"
)

const (
	chunkSize         = 32 * 1024
	minReadyBytes     = 8 * 1024
	sourceFailCooloff = 5 * time.Minute
)

// SourceFeedback lets the stream manager notify the channel store about working/broken URLs.
type SourceFeedback interface {
	MarkSourceFailed(rawURL string, cooldown time.Duration)
	MarkSourceHealthy(rawURL string)
}

// WatchRecorder persists completed channel watch sessions.
type WatchRecorder interface {
	RecordWatch(channelID, channelName, sourceURL string, startedAt, endedAt time.Time) error
}

// Manager maintains at most one active channel stream session at a time.
// Decoupling the FFmpeg producer from HTTP consumers allows DLNA renderers to issue
// probe GETs and brief reconnects without restarting FFmpeg, while guaranteeing
// automatic cleanup after IdleGraceSec with no active consumers.
type Manager struct {
	cfg      config.StreamConfig
	feedback SourceFeedback
	recorder WatchRecorder

	mu     sync.Mutex
	active *Session
}

func NewManager(cfg config.StreamConfig, feedback SourceFeedback) *Manager {
	return &Manager{
		cfg:      cfg,
		feedback: feedback,
	}
}

func (m *Manager) SetWatchRecorder(rec WatchRecorder) {
	m.mu.Lock()
	m.recorder = rec
	m.mu.Unlock()
}

// UpdateConfig swaps stream settings for future channel sessions without interrupting active playback.
func (m *Manager) UpdateConfig(cfg config.StreamConfig) {
	m.mu.Lock()
	m.cfg = cfg
	m.mu.Unlock()
}

// StartChannelAsync starts (or replaces) the active stream session immediately without
// blocking for upstream readiness, allowing DLNA SetAVTransportURI to run in parallel.
func (m *Manager) StartChannelAsync(ch channels.Channel) (*Session, error) {
	if len(ch.Sources) == 0 {
		return nil, fmt.Errorf("channel %q has no stream sources", ch.Name)
	}

	// Stop any previous channel immediately so bandwidth and FFmpeg processes are freed.
	m.StopAll()

	m.mu.Lock()
	rec := m.recorder
	cfg := m.cfg
	m.mu.Unlock()

	sess := newSession(cfg, ch, m.feedback, rec, func(s *Session) {
		m.mu.Lock()
		if m.active == s {
			m.active = nil
		}
		m.mu.Unlock()
	})

	m.mu.Lock()
	m.active = sess
	m.mu.Unlock()

	return sess, nil
}

// StartChannel starts (or replaces) the active stream session for ch and waits until
// the first valid MPEG-TS bytes arrive (failing over across backup URLs automatically).
func (m *Manager) StartChannel(ctx context.Context, ch channels.Channel) (*Session, error) {
	sess, err := m.StartChannelAsync(ch)
	if err != nil {
		return nil, err
	}
	if err := sess.WaitReady(ctx); err != nil {
		sess.Stop()
		return nil, err
	}
	return sess, nil
}

// GetOrStart returns the currently active session for ch.ID, or starts it on demand.
func (m *Manager) GetOrStart(ctx context.Context, ch channels.Channel) (*Session, error) {
	m.mu.Lock()
	if m.active != nil && m.active.channel.ID == ch.ID && !m.active.IsClosed() {
		sess := m.active
		m.mu.Unlock()
		if err := sess.WaitReady(ctx); err == nil {
			return sess, nil
		}
	} else {
		m.mu.Unlock()
	}
	return m.StartChannel(ctx, ch)
}

func (m *Manager) ActiveInfo() (channelID, sourceURL string, clients int, running bool) {
	m.mu.Lock()
	sess := m.active
	m.mu.Unlock()
	if sess == nil || sess.IsClosed() {
		return "", "", 0, false
	}
	return sess.Info()
}

func (m *Manager) ActiveWatch() *history.ActiveWatch {
	m.mu.Lock()
	sess := m.active
	m.mu.Unlock()
	if sess == nil || sess.IsClosed() {
		return nil
	}
	return sess.ActiveWatch()
}

func (m *Manager) StopAll() {
	m.mu.Lock()
	sess := m.active
	m.active = nil
	m.mu.Unlock()
	if sess != nil {
		sess.Stop()
	}
}

type subscriber struct {
	ch chan []byte
}

type Session struct {
	cfg      config.StreamConfig
	channel  channels.Channel
	feedback SourceFeedback
	recorder WatchRecorder
	onDone   func(*Session)

	ctx    context.Context
	cancel context.CancelFunc

	readyOnce  sync.Once
	readyCh    chan struct{}
	readyErr   error
	recordOnce sync.Once

	mu             sync.Mutex
	closed         bool
	activeURL      string
	watchStartedAt time.Time
	lastClientAt   time.Time
	ring           [][]byte
	ringBytes      int
	ringMax        int
	subscribers    map[*subscriber]struct{}
	idleTimer      *time.Timer
}

func newSession(cfg config.StreamConfig, ch channels.Channel, feedback SourceFeedback, recorder WatchRecorder, onDone func(*Session)) *Session {
	ctx, cancel := context.WithCancel(context.Background())
	ringMax := cfg.RingBufferKB * 1024
	if ringMax < 256*1024 {
		ringMax = 256 * 1024
	}
	s := &Session{
		cfg:         cfg,
		channel:     ch,
		feedback:    feedback,
		recorder:    recorder,
		onDone:      onDone,
		ctx:         ctx,
		cancel:      cancel,
		readyCh:     make(chan struct{}),
		ringMax:     ringMax,
		subscribers: make(map[*subscriber]struct{}),
	}
	go s.run()
	return s
}

func (s *Session) WaitReady(ctx context.Context) error {
	select {
	case <-s.readyCh:
		return s.readyErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Session) IsClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

func (s *Session) Info() (channelID, sourceURL string, clients int, running bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.channel.ID, s.activeURL, len(s.subscribers), !s.closed
}

func (s *Session) ActiveWatch() *history.ActiveWatch {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.watchStartedAt.IsZero() || len(s.subscribers) == 0 {
		return nil
	}
	return &history.ActiveWatch{
		ChannelID:   s.channel.ID,
		ChannelName: s.channel.Name,
		SourceURL:   s.activeURL,
		StartedAt:   s.watchStartedAt,
		ElapsedSec:  int64(time.Since(s.watchStartedAt).Seconds()),
	}
}

func (s *Session) Stop() {
	s.cancel()
	s.closeWithError(errors.New("stream stopped"))
}

// Subscribe attaches an HTTP consumer and returns a receive channel plus unsubscribe cleanup.
func (s *Session) Subscribe() (<-chan []byte, func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, nil, errors.New("stream session closed")
	}

	if s.idleTimer != nil {
		s.idleTimer.Stop()
		s.idleTimer = nil
	}
	if s.watchStartedAt.IsZero() {
		s.watchStartedAt = time.Now()
	}

	sub := &subscriber{ch: make(chan []byte, 256)}

	// Replay from the latest PAT/keyframe boundary (up to 640KB) so hardware DLNA decoders
	// paint frame #1 immediately without over-buffering old renderers on high-bitrate multicast.
	replay := s.keyframeReplayLocked(640 * 1024)
	for _, c := range replay {
		select {
		case sub.ch <- c:
		default:
		}
	}

	s.subscribers[sub] = struct{}{}

	unsub := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, ok := s.subscribers[sub]; ok {
			delete(s.subscribers, sub)
			close(sub.ch)
			s.lastClientAt = time.Now()
		}
		if len(s.subscribers) == 0 && !s.closed {
			s.resetIdleTimerLocked()
		}
	}
	return sub.ch, unsub, nil
}

func (s *Session) resetIdleTimerLocked() {
	if s.idleTimer != nil {
		s.idleTimer.Stop()
	}
	grace := time.Duration(s.cfg.IdleGraceSec) * time.Second
	if grace <= 0 {
		grace = 12 * time.Second
	}
	s.idleTimer = time.AfterFunc(grace, func() {
		s.mu.Lock()
		shouldStop := len(s.subscribers) == 0 && !s.closed
		s.mu.Unlock()
		if shouldStop {
			slog.Info("stopping idle stream session", "channel", s.channel.ID)
			s.Stop()
		}
	})
}

func (s *Session) run() {
	defer func() {
		s.closeWithError(errors.New("stream ended"))
		if s.onDone != nil {
			s.onDone(s)
		}
	}()

	var lastErr error
	for idx, src := range s.channel.Sources {
		if s.ctx.Err() != nil {
			return
		}
		slog.Info("starting ffmpeg upstream", "channel", s.channel.ID, "attempt", idx+1, "total", len(s.channel.Sources), "url", src.URL)

		gotStream, err := s.runSingleSource(src)
		if s.ctx.Err() != nil {
			return
		}

		lastErr = err
		if !gotStream {
			slog.Warn("upstream source failed before producing video", "channel", s.channel.ID, "url", src.URL, "err", err)
			if s.feedback != nil {
				s.feedback.MarkSourceFailed(src.URL, sourceFailCooloff)
			}
			continue
		}

		slog.Warn("upstream source ended mid-stream, trying next source if available", "channel", s.channel.ID, "url", src.URL, "err", err)
		if s.feedback != nil {
			s.feedback.MarkSourceFailed(src.URL, 1*time.Minute)
		}
	}

	if lastErr == nil {
		lastErr = errors.New("all upstream sources failed")
	}
	s.markReady(fmt.Errorf("channel %s: %w", s.channel.Name, lastErr))
}

func (s *Session) runSingleSource(src config.StreamSource) (bool, error) {
	procCtx, procCancel := context.WithCancel(s.ctx)
	defer procCancel()

	proc, err := StartFFmpeg(procCtx, s.cfg, src, s.channel.InputFormat, s.channel.TranscodeAudio, s.channel.TranscodeVideo)
	if err != nil {
		return false, err
	}

	startTimeout := time.Duration(s.cfg.StartTimeoutSec) * time.Second
	if startTimeout <= 0 {
		startTimeout = 8 * time.Second
	}

	// Allow up to 30s between stdout bursts so long-segment HLS sources (e.g. 8-10s segments
	// behind a CDN playlist cache) are not falsely killed while waiting for the next segment.
	const stallTimeout = 30 * time.Second

	var (
		readyReached bool
		totalBytes   int
		timedOut     bool
		stalled      bool
		stallTimer   *time.Timer
		mu           sync.Mutex
	)

	timer := time.AfterFunc(startTimeout, func() {
		mu.Lock()
		if !readyReached {
			timedOut = true
			procCancel()
		}
		mu.Unlock()
	})
	defer func() {
		timer.Stop()
		mu.Lock()
		if stallTimer != nil {
			stallTimer.Stop()
		}
		mu.Unlock()
	}()

	buf := make([]byte, chunkSize)
	for {
		n, readErr := proc.Stdout.Read(buf)
		if n > 0 {
			chunk := make([]byte, n)
			copy(chunk, buf[:n])
			totalBytes += n

			if !readyReached && totalBytes >= minReadyBytes {
				mu.Lock()
				readyReached = true
				stallTimer = time.AfterFunc(stallTimeout, func() {
					mu.Lock()
					stalled = true
					procCancel()
					mu.Unlock()
				})
				mu.Unlock()
				timer.Stop()

				s.mu.Lock()
				s.activeURL = src.URL
				if len(s.subscribers) == 0 && !s.closed {
					s.resetIdleTimerLocked()
				}
				s.mu.Unlock()
				if s.feedback != nil {
					s.feedback.MarkSourceHealthy(src.URL)
				}
				s.markReady(nil)
			} else if readyReached {
				mu.Lock()
				if stallTimer != nil {
					stallTimer.Reset(stallTimeout)
				}
				mu.Unlock()
			}
			s.broadcast(chunk)
		}

		if readErr != nil {
			waitErr := proc.Cmd.Wait()
			mu.Lock()
			wasTimeout := timedOut
			wasStalled := stalled
			wasReady := readyReached
			if stallTimer != nil {
				stallTimer.Stop()
			}
			mu.Unlock()

			if wasTimeout {
				return false, fmt.Errorf("startup timeout after %s (stderr: %s)", startTimeout, summarizeStderr(proc.Stderr.String()))
			}
			if wasStalled {
				return true, fmt.Errorf("upstream stalled for %s with no video data", stallTimeout)
			}
			if readErr == io.EOF && waitErr == nil {
				return wasReady, errors.New("upstream EOF")
			}
			if waitErr != nil {
				return wasReady, fmt.Errorf("%v (stderr: %s)", waitErr, summarizeStderr(proc.Stderr.String()))
			}
			return wasReady, readErr
		}
	}
}

func (s *Session) broadcast(chunk []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}

	s.ring = append(s.ring, chunk)
	s.ringBytes += len(chunk)
	for s.ringBytes > s.ringMax && len(s.ring) > 1 {
		s.ringBytes -= len(s.ring[0])
		s.ring = s.ring[1:]
	}

	for sub := range s.subscribers {
		select {
		case sub.ch <- chunk:
		default:
			// Drop oldest chunk for slow client to prevent blocking the live broadcast.
			select {
			case <-sub.ch:
			default:
			}
			select {
			case sub.ch <- chunk:
			default:
			}
		}
	}
}

// keyframeReplayLocked extracts a contiguous MPEG-TS burst from the ring buffer starting at
// the most recent PAT (PID 0x0000, emitted right before keyframes via -mpegts_flags +resend_headers)
// that has enough follow-up video bytes to instantaneously prime the DLNA hardware decoder.
func (s *Session) keyframeReplayLocked(maxBytes int) [][]byte {
	if len(s.ring) == 0 {
		return nil
	}
	bytesAccum := 0
	startIdx := len(s.ring)
	for i := len(s.ring) - 1; i >= 0; i-- {
		bytesAccum += len(s.ring[i])
		startIdx = i
		if bytesAccum >= maxBytes {
			break
		}
	}

	// Flatten the recent window so we can scan 188-byte MPEG-TS packets seamlessly across chunk boundaries.
	window := make([]byte, 0, bytesAccum)
	for i := startIdx; i < len(s.ring); i++ {
		window = append(window, s.ring[i]...)
	}

	syncOff := findTSSyncOffset(window)
	if syncOff < 0 {
		return append([][]byte(nil), s.ring[startIdx:]...)
	}

	// Find all PAT (PID 0x0000, PUSI=1) packet offsets in this aligned TS window.
	var patOffsets []int
	for off := syncOff; off+188 <= len(window); off += 188 {
		if window[off] != 0x47 {
			// Resync if a corrupt byte ever slipped in.
			next := findTSSyncOffset(window[off:])
			if next < 0 {
				break
			}
			off += next - 188
			continue
		}
		pusi := (window[off+1] & 0x40) != 0
		pid := (uint16(window[off+1]&0x1F) << 8) | uint16(window[off+2])
		if pusi && pid == 0x0000 {
			patOffsets = append(patOffsets, off)
		}
	}

	cut := syncOff
	if len(patOffsets) > 0 {
		// Prefer the newest PAT that has >= 64KB of video following it so the decoder gets a full GOP burst.
		const minBurstAfterPAT = 64 * 1024
		chosen := patOffsets[len(patOffsets)-1]
		for i := len(patOffsets) - 1; i >= 0; i-- {
			if len(window)-patOffsets[i] >= minBurstAfterPAT {
				chosen = patOffsets[i]
				break
			}
		}
		cut = chosen
	}

	burst := window[cut:]
	out := make([][]byte, 0, (len(burst)+chunkSize-1)/chunkSize)
	for off := 0; off < len(burst); off += chunkSize {
		end := off + chunkSize
		if end > len(burst) {
			end = len(burst)
		}
		out = append(out, burst[off:end])
	}
	return out
}

func findTSSyncOffset(b []byte) int {
	for i := 0; i < len(b); i++ {
		if b[i] != 0x47 {
			continue
		}
		if i+188 < len(b) && b[i+188] == 0x47 {
			return i
		}
		if i+188 >= len(b) {
			return i
		}
	}
	return -1
}

func (s *Session) markReady(err error) {
	s.readyOnce.Do(func() {
		s.readyErr = err
		close(s.readyCh)
	})
}

func (s *Session) closeWithError(err error) {
	s.markReady(err)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	if s.idleTimer != nil {
		s.idleTimer.Stop()
		s.idleTimer = nil
	}
	hadClients := len(s.subscribers) > 0
	startedAt := s.watchStartedAt
	endedAt := time.Now()
	if !hadClients && !s.lastClientAt.IsZero() {
		// Exclude idle grace period after TV disconnected.
		endedAt = s.lastClientAt
	}
	srcURL := s.activeURL
	for sub := range s.subscribers {
		close(sub.ch)
		delete(s.subscribers, sub)
	}
	s.mu.Unlock()

	if s.recorder != nil && !startedAt.IsZero() {
		s.recordOnce.Do(func() {
			if recErr := s.recorder.RecordWatch(s.channel.ID, s.channel.Name, srcURL, startedAt, endedAt); recErr != nil {
				slog.Warn("failed to record watch history", "channel", s.channel.ID, "err", recErr)
			}
		})
	}
}

func summarizeStderr(s string) string {
	s = trimSpaceLines(s)
	if len(s) > 240 {
		return s[len(s)-240:]
	}
	return s
}

func trimSpaceLines(s string) string {
	out := make([]byte, 0, len(s))
	lastSpace := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\r' || c == '\n' || c == '\t' || c == ' ' {
			if !lastSpace {
				out = append(out, ' ')
				lastSpace = true
			}
		} else {
			out = append(out, c)
			lastSpace = false
		}
	}
	return string(out)
}
