package client

import (
	"fmt"
	"strconv"
	"strings"
)

// ParseCluster parses "1=host:port,2=host:port,...".
func ParseCluster(s string) (map[uint64]string, error) {
	out := map[uint64]string{}
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(part, "=")
		n, err := strconv.ParseUint(id, 10, 64)
		if !ok || err != nil || n == 0 || addr == "" || out[n] != "" {
			return nil, fmt.Errorf("bad cluster member %q", part)
		}
		out[n] = addr
	}
	return out, nil
}
