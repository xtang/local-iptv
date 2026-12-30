package dlna

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type Device struct {
	FriendlyName string `json:"friendly_name"`
	Manufacturer string `json:"manufacturer,omitempty"`
	ModelName    string `json:"model_name,omitempty"`
	UDN          string `json:"udn,omitempty"`
	Location     string `json:"location"`
	ControlURL   string `json:"control_url"`
	ServiceType  string `json:"service_type"`
	HostIP       string `json:"host_ip"`
}

type xmlRoot struct {
	URLBase string    `xml:"URLBase"`
	Device  xmlDevice `xml:"device"`
}

type xmlDevice struct {
	FriendlyName string       `xml:"friendlyName"`
	Manufacturer string       `xml:"manufacturer"`
	ModelName    string       `xml:"modelName"`
	UDN          string       `xml:"UDN"`
	Services     []xmlService `xml:"serviceList>service"`
	Devices      []xmlDevice  `xml:"deviceList>device"`
}

type xmlService struct {
	ServiceType string `xml:"serviceType"`
	ControlURL  string `xml:"controlURL"`
}

// FetchDevice downloads and parses a UPnP device description XML and extracts AVTransport info.
func FetchDevice(ctx context.Context, location string) (Device, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, location, nil)
	if err != nil {
		return Device{}, err
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return Device{}, fmt.Errorf("fetch device xml %s: %w", location, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Device{}, fmt.Errorf("fetch device xml %s: http %d", location, resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return Device{}, err
	}
	return ParseDeviceXML(location, body)
}

func ParseDeviceXML(location string, raw []byte) (Device, error) {
	var root xmlRoot
	if err := xml.Unmarshal(raw, &root); err != nil {
		return Device{}, fmt.Errorf("parse device xml: %w", err)
	}

	baseStr := strings.TrimSpace(root.URLBase)
	if baseStr == "" {
		baseStr = location
	}
	baseURL, err := url.Parse(baseStr)
	if err != nil {
		return Device{}, fmt.Errorf("parse base url %q: %w", baseStr, err)
	}

	dev, svc, ok := findAVTransport(&root.Device)
	if !ok {
		return Device{}, fmt.Errorf("device %q does not expose AVTransport service", root.Device.FriendlyName)
	}

	ctrlRef, err := url.Parse(strings.TrimSpace(svc.ControlURL))
	if err != nil {
		return Device{}, fmt.Errorf("parse controlURL %q: %w", svc.ControlURL, err)
	}
	resolvedCtrl := baseURL.ResolveReference(ctrlRef).String()

	locURL, _ := url.Parse(location)
	hostIP := ""
	if locURL != nil {
		hostIP = locURL.Hostname()
	}

	return Device{
		FriendlyName: strings.TrimSpace(dev.FriendlyName),
		Manufacturer: strings.TrimSpace(dev.Manufacturer),
		ModelName:    strings.TrimSpace(dev.ModelName),
		UDN:          strings.TrimSpace(dev.UDN),
		Location:     location,
		ControlURL:   resolvedCtrl,
		ServiceType:  strings.TrimSpace(svc.ServiceType),
		HostIP:       hostIP,
	}, nil
}

func findAVTransport(d *xmlDevice) (*xmlDevice, *xmlService, bool) {
	for i := range d.Services {
		if strings.HasPrefix(strings.TrimSpace(d.Services[i].ServiceType), "urn:schemas-upnp-org:service:AVTransport:") {
			return d, &d.Services[i], true
		}
	}
	for i := range d.Devices {
		if subDev, svc, ok := findAVTransport(&d.Devices[i]); ok {
			return subDev, svc, true
		}
	}
	return nil, nil, false
}

// LocalIPForTarget determines the local IPv4 address used to reach targetHost on the LAN.
func LocalIPForTarget(targetHost string) (string, error) {
	conn, err := net.Dial("udp4", net.JoinHostPort(targetHost, "1900"))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok || addr.IP == nil {
		return "", fmt.Errorf("unexpected local addr %v", conn.LocalAddr())
	}
	return addr.IP.String(), nil
}
