package adminapi

import (
	"time"

	"google.golang.org/grpc/resolver"
)

// A healthy gRPC channel need not ask DNS again. Request a refresh even
// without a disconnect so a new Core replica can receive calls after scale-out.
// The built-in resolver owns DNS lookups, rate limiting and error backoff.
type refreshingDNS struct {
	resolver.Builder
	interval time.Duration
}

func (b refreshingDNS) Build(target resolver.Target, cc resolver.ClientConn, opts resolver.BuildOptions) (resolver.Resolver, error) {
	r, err := b.Builder.Build(target, cc, opts)
	if err != nil {
		return nil, err
	}
	watch := &coreDNS{Resolver: r, stop: make(chan struct{}), done: make(chan struct{})}
	go watch.refresh(b.interval)
	return watch, nil
}

type coreDNS struct {
	resolver.Resolver
	stop, done chan struct{}
}

func (r *coreDNS) refresh(interval time.Duration) {
	defer close(r.done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-r.stop:
			return
		case <-ticker.C:
			r.ResolveNow(resolver.ResolveNowOptions{})
		}
	}
}

func (r *coreDNS) Close() {
	close(r.stop)
	<-r.done
	r.Resolver.Close()
}
