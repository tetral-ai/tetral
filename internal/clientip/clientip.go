package clientip

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

const Setting = "TETRAL_TRUSTED_PROXIES"

type Rule struct {
	trusted []netip.Prefix
}

func Parse(setting string) (Rule, error) {
	var rule Rule
	for _, part := range strings.Split(setting, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if network, err := netip.ParsePrefix(part); err == nil {
			rule.trusted = append(rule.trusted, netip.PrefixFrom(network.Addr().Unmap(), network.Bits()).Masked())
			continue
		}
		address, err := netip.ParseAddr(part)
		if err != nil {
			return Rule{}, fmt.Errorf("%s holds %q, which is neither an address nor a network", Setting, part)
		}
		address = address.Unmap()
		rule.trusted = append(rule.trusted, netip.PrefixFrom(address, address.BitLen()))
	}
	return rule, nil
}

func (r Rule) Of(request *http.Request) netip.Addr {
	peer := peerOf(request.RemoteAddr)
	if !r.trusts(peer) {
		return peer
	}
	nearest := peer
	forwarded := strings.Split(strings.Join(request.Header.Values("X-Forwarded-For"), ","), ",")
	for index := len(forwarded) - 1; index >= 0; index-- {
		candidate, err := netip.ParseAddr(strings.TrimSpace(forwarded[index]))
		if err != nil {
			return nearest
		}
		candidate = candidate.WithZone("").Unmap()
		if !r.trusts(candidate) {
			return candidate
		}
		nearest = candidate
	}
	return nearest
}

func Key(address netip.Addr) string {
	if !address.IsValid() {
		return "unknown"
	}
	if address.Is4() {
		return address.String()
	}
	network, err := address.Prefix(64)
	if err != nil {
		return address.String()
	}
	return network.String()
}

func (r Rule) trusts(address netip.Addr) bool {
	if !address.IsValid() {
		return false
	}
	for _, network := range r.trusted {
		if network.Contains(address) {
			return true
		}
	}
	return false
}

func peerOf(remote string) netip.Addr {
	host, _, err := net.SplitHostPort(remote)
	if err != nil {
		host = remote
	}
	address, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}
	}
	return address.WithZone("").Unmap()
}
