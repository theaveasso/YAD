package main

import (
	"fmt"
	"strconv"
	"strings"
)

func nodeIDFromHostname(hostname string) (int, error) {
	dash := strings.LastIndex(hostname, "-")
	if dash < 0 {
		return 0, fmt.Errorf("hostname %q has no -<number> at the end", hostname)
	}

	id, err := strconv.Atoi(hostname[dash+1:])
	if err != nil || id < 0 {
		return 0, fmt.Errorf("hostname %q does not end in a node number", hostname)
	}
	return id, nil
}
