package dlna

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"
)

const (
	ssdpMulticastAddr = "239.255.255.250:1900"
	avTransportST     = "urn:schemas-upnp-org:service:AVTransport:1"
	mediaRendererST   = "urn:schemas-upnp-org:device:MediaRenderer:1"
)

type SSDPResult struct {
	Location string
	USN      string
	Server   string
	ST       string
}

// DiscoverRenderers runs SSDP M-SEARCH across the requested interface (or all physical LAN interfaces)
// and resolves device description XMLs for every renderer exposing AVTransport.
func DiscoverRenderers(ctx context.Context, ifaceName string, timeout time.Duration) ([]Device, error) {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}

	rawResults, err := searchSSDP(ctx, ifaceName, timeout)
	if err != nil {
		return nil, err
	}

	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		devices []Device
	)
	for _, res := range rawResults {
		res := res
		wg.Add(1)
		go func() {
			defer wg.Done()
			fetchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			dev, err := FetchDevice(fetchCtx, res.Location)
			if err != nil {
				slog.Debug("skipping non-AVTransport or unreachable SSDP device", "location", res.Location, "err", err)
				return
			}
			mu.Lock()
			devices = append(devices, dev)
			mu.Unlock()
		}()
	}
	wg.Wait()
	return devices, nil
}

func searchSSDP(ctx context.Context, ifaceName string, timeout time.Duration) ([]SSDPResult, error) {
	bindIPs, err := resolveBindIPs(ifaceName)
	if err != nil {
		return nil, err
	}
	if len(bindIPs) == 0 {
		bindIPs = []net.IP{net.IPv4zero}
	}

	var (
		mu      sync.Mutex
		seen    = make(map[string]SSDPResult)
		wg      sync.WaitGroup
		lastErr error
	)

	for _, ip := range bindIPs {
		ip := ip
		wg.Add(1)
		go func() {
			defer wg.Done()
			results, err := searchSSDPOnIP(ctx, ip, timeout)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				lastErr = err
				return
			}
			for _, r := range results {
				if _, ok := seen[r.Location]; !ok {
					seen[r.Location] = r
				}
			}
		}()
	}
	wg.Wait()

	out := make([]SSDPResult, 0, len(seen))
	for _, r := range seen {
		out = append(out, r)
	}
	if len(out) == 0 && lastErr != nil {
		return nil, lastErr
	}
	return out, nil
}

func searchSSDPOnIP(ctx context.Context, localIP net.IP, timeout time.Duration) ([]SSDPResult, error) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: localIP, Port: 0})
	if err != nil {
		return nil, fmt.Errorf("listen udp on %s: %w", localIP, err)
	}
	defer conn.Close()

	dst, err := net.ResolveUDPAddr("udp4", ssdpMulticastAddr)
	if err != nil {
		return nil, err
	}

	mx := int(timeout.Seconds())
	if mx < 1 {
		mx = 1
	}
	if mx > 5 {
		mx = 5
	}

	sendProbes := func() error {
		for _, st := range []string{avTransportST, mediaRendererST} {
			payload := fmt.Sprintf(
				"M-SEARCH * HTTP/1.1\r\nHOST: %s\r\nMAN: \"ssdp:discover\"\r\nMX: %d\r\nST: %s\r\n\r\n",
				ssdpMulticastAddr, mx, st,
			)
			if _, err := conn.WriteToUDP([]byte(payload), dst); err != nil {
				return err
			}
		}
		return nil
	}

	if err := sendProbes(); err != nil {
		return nil, fmt.Errorf("send ssdp m-search on %s: %w", localIP, err)
	}

	// Re-send once after 400ms to guard against UDP multicast loss on Wi-Fi.
	go func() {
		select {
		case <-time.After(400 * time.Millisecond):
			_ = sendProbes()
		case <-ctx.Done():
		}
	}()

	deadline := time.Now().Add(timeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	_ = conn.SetReadDeadline(deadline)

	seen := make(map[string]SSDPResult)
	buf := make([]byte, 8192)
	for {
		n, _, err := conn.ReadFromUDP(buf)
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				break
			}
			if ctx.Err() != nil {
				break
			}
			break
		}
		res, ok := parseSSDPResponse(buf[:n])
		if ok && res.Location != "" {
			seen[res.Location] = res
		}
	}

	out := make([]SSDPResult, 0, len(seen))
	for _, r := range seen {
		out = append(out, r)
	}
	return out, nil
}

func parseSSDPResponse(raw []byte) (SSDPResult, bool) {
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	if !scanner.Scan() {
		return SSDPResult{}, false
	}
	firstLine := strings.TrimSpace(scanner.Text())
	if !strings.HasPrefix(strings.ToUpper(firstLine), "HTTP/1.") {
		return SSDPResult{}, false
	}

	var res SSDPResult
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			break
		}
		idx := strings.IndexByte(line, ':')
		if idx <= 0 {
			continue
		}
		k := strings.ToLower(strings.TrimSpace(line[:idx]))
		v := strings.TrimSpace(line[idx+1:])
		switch k {
		case "location":
			res.Location = v
		case "usn":
			res.USN = v
		case "server":
			res.Server = v
		case "st":
			res.ST = v
		}
	}
	return res, res.Location != ""
}

func resolveBindIPs(ifaceName string) ([]net.IP, error) {
	if ifaceName != "" {
		iface, err := net.InterfaceByName(ifaceName)
		if err != nil {
			return nil, fmt.Errorf("interface %q: %w", ifaceName, err)
		}
		ips := ipv4AddrsOf(iface)
		if len(ips) == 0 {
			return nil, fmt.Errorf("interface %q has no IPv4 address", ifaceName)
		}
		return ips, nil
	}

	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}

	var ips []net.IP
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 || iface.Flags&net.FlagMulticast == 0 {
			continue
		}
		if isVirtualInterface(iface.Name) {
			continue
		}
		ips = append(ips, ipv4AddrsOf(&iface)...)
	}
	return ips, nil
}

func ipv4AddrsOf(iface *net.Interface) []net.IP {
	addrs, err := iface.Addrs()
	if err != nil {
		return nil
	}
	var out []net.IP
	for _, a := range addrs {
		ipNet, ok := a.(*net.IPNet)
		if !ok {
			continue
		}
		if ip4 := ipNet.IP.To4(); ip4 != nil && !ip4.IsLoopback() {
			out = append(out, ip4)
		}
	}
	return out
}

func isVirtualInterface(name string) bool {
	lower := strings.ToLower(name)
	prefixes := []string{"docker", "br-", "veth", "tailscale", "utun", "tun", "tap", "wg", "virbr", "vmnet", "lo", "awdl", "llw", "anpi", "bridge"}
	for _, p := range prefixes {
		if strings.HasPrefix(lower, p) {
			return true
		}
	}
	return false
}
