package main

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestParseMulticastTarget(t *testing.T) {
	addr, err := parseMulticastTarget("239.0.0.1:8000")
	if err != nil {
		t.Fatalf("expected valid multicast addr, got err: %v", err)
	}
	if addr.IP.String() != "239.0.0.1" || addr.Port != 8000 {
		t.Fatalf("unexpected addr: %+v", addr)
	}

	for _, bad := range []string{"127.0.0.1:8001", "192.168.1.1:80", "239.0.0.1:0", "notanip:8001", "[::1]:8001"} {
		if _, err := parseMulticastTarget(bad); err == nil {
			t.Errorf("expected error for non-multicast/invalid target %q", bad)
		}
	}
}

func TestStripRTPHeader(t *testing.T) {
	ts := make([]byte, 188)
	ts[0] = 0x47
	ts[1] = 0x40
	ts[2] = 0x00

	// Standard 12-byte RTP v2 MP2T packet (first byte 0x80, PT=33=0x21).
	rtp := make([]byte, 12+len(ts))
	rtp[0] = 0x80
	rtp[1] = 0x21
	binary.BigEndian.PutUint16(rtp[2:4], 12345)
	copy(rtp[12:], ts)

	got, seq, isRTP := stripRTPHeader(rtp)
	if !isRTP || seq != 12345 || !bytes.Equal(got, ts) {
		t.Fatalf("unexpected RTP strip result: isRTP=%v seq=%d len=%d", isRTP, seq, len(got))
	}

	// RTP with extension header (X=1, 1 word = 4 bytes) and 2 bytes of padding (P=1).
	ext := make([]byte, 12+8+len(ts)+2)
	ext[0] = 0x80 | 0x20 | 0x10 // V=2, P=1, X=1
	ext[1] = 0x21
	binary.BigEndian.PutUint16(ext[2:4], 77)
	binary.BigEndian.PutUint16(ext[14:16], 1) // 1x32-bit extension word
	copy(ext[20:], ts)
	ext[len(ext)-1] = 2 // padLen=2

	got, seq, isRTP = stripRTPHeader(ext)
	if !isRTP || seq != 77 || !bytes.Equal(got, ts) {
		t.Fatalf("unexpected extended RTP strip result: isRTP=%v seq=%d len=%d", isRTP, seq, len(got))
	}

	// Raw MPEG-TS packet without RTP wrapper passes through untouched.
	got, _, isRTP = stripRTPHeader(ts)
	if isRTP || !bytes.Equal(got, ts) {
		t.Fatalf("expected raw TS passthrough, got isRTP=%v len=%d", isRTP, len(got))
	}
}
