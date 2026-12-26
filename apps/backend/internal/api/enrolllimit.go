package api

import (
	"maps"
	"net/netip"
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// The rate of the enroll route for one address: so many at once, then one each interval (spec L2-M5-B12 D12).
// Tokens cannot be guessed; this keeps one looping host from filling the log and the issuer's queue. Behind
// Docker Desktop all peers may be one address, so it is generous.
const (
	enrollBurst        = 20
	enrollInterval     = 3 * time.Second
	enrollMaxAddresses = 1024
)

// addressLimiter is a rate per peer address over a bounded number of addresses.
type addressLimiter struct {
	now func() time.Time

	mu      sync.Mutex
	buckets map[netip.Addr]*rate.Limiter
}

func newAddressLimiter() *addressLimiter {
	return &addressLimiter{now: time.Now, buckets: map[netip.Addr]*rate.Limiter{}}
}

// allow takes one place of addr. A full table first drops the addresses that used nothing lately; if every
// one is busy, a new address is refused.
func (l *addressLimiter) allow(addr netip.Addr) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	bucket, ok := l.buckets[addr]
	if !ok {
		if len(l.buckets) >= enrollMaxAddresses {
			maps.DeleteFunc(l.buckets, func(_ netip.Addr, b *rate.Limiter) bool { return b.TokensAt(now) >= enrollBurst })
		}
		if len(l.buckets) >= enrollMaxAddresses {
			return false
		}
		bucket = rate.NewLimiter(rate.Every(enrollInterval), enrollBurst)
		l.buckets[addr] = bucket
	}
	return bucket.AllowN(now, 1)
}

// peerAddress is the address of a request's connection without its port, an IPv4 one always as IPv4. Headers
// that claim another address are ignored.
func peerAddress(remoteAddr string) netip.Addr {
	peer, err := netip.ParseAddrPort(remoteAddr)
	if err != nil {
		return netip.Addr{}
	}
	return peer.Addr().Unmap()
}
