package main

import (
	"context"
	"net"
	"strings"
	"sync"
	"time"
)

// senderNames holds the name of each address that sent a post, once it is
// looked up (RECEIVER_TRACK_POSTS). Docker answers a reverse lookup of a
// container's address with "<container>.<network>.", so a post from a subject
// node names the node's container.
var senderNames sync.Map // address -> name, "" until the lookup ends

// lookUpSender starts the lookup of addr's name, once for each address, while
// the sender still runs: a container that is gone has no name.
func lookUpSender(addr string) {
	if _, seen := senderNames.LoadOrStore(addr, ""); seen {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		name := addr
		if names, err := net.DefaultResolver.LookupAddr(ctx, addr); err == nil && len(names) > 0 {
			name, _, _ = strings.Cut(strings.TrimSuffix(names[0], "."), ".")
		}
		senderNames.Store(addr, name)
	}()
}

// senderName answers addr's name, or addr while the name is not known.
func senderName(addr string) string {
	if v, ok := senderNames.Load(addr); ok && v.(string) != "" {
		return v.(string)
	}
	return addr
}

// postSender answers the address of a request's sender, without its port.
func postSender(remoteAddr string) string {
	if host, _, err := net.SplitHostPort(remoteAddr); err == nil {
		return host
	}
	return remoteAddr
}
