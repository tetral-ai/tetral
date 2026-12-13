package workload

import (
	"net"
	"strconv"
)

func ListenTCP(listen func(network string, address string) (net.Listener, error), address string) (net.Listener, error) {
	if !wellFormedListenAddress(address) {
		return nil, NewConfigError("the listen address is not a host and a decimal port")
	}
	if listen == nil {
		listen = net.Listen
	}
	return listen("tcp", address)
}

func wellFormedListenAddress(address string) bool {
	host, port, err := net.SplitHostPort(address)
	if err != nil || port == "" {
		return false
	}
	for _, digit := range port {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	if number, err := strconv.Atoi(port); err != nil || number > 65535 {
		return false
	}
	if host == "" || net.ParseIP(host) != nil {
		return true
	}
	if len(host) > 253 {
		return false
	}
	for _, char := range host {
		if (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') && (char < '0' || char > '9') && char != '-' && char != '.' {
			return false
		}
	}
	return true
}
