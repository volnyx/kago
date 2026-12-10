package kago

import (
	"context"
	"errors"
	"net"
	"sync"
	"syscall"
)

// partitioner is a Config.Dial that can cut one client off from chosen broker
// addresses: open connections are closed and new dials are refused, as a
// network partition between this client and those brokers would.
type partitioner struct {
	mu    sync.Mutex
	cut   map[string]bool
	conns map[string][]net.Conn
	d     net.Dialer
}

func newPartitioner() *partitioner {
	return &partitioner{cut: map[string]bool{}, conns: map[string][]net.Conn{}}
}

func (p *partitioner) Dial(ctx context.Context, network, addr string) (net.Conn, error) {
	p.mu.Lock()
	if p.cut[addr] {
		p.mu.Unlock()
		return nil, &net.OpError{Op: "dial", Net: network, Err: syscall.ECONNREFUSED}
	}
	p.mu.Unlock()
	c, err := p.d.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cut[addr] {
		c.Close()
		return nil, errors.New("partitioned")
	}
	p.conns[addr] = append(p.conns[addr], c)
	return c, nil
}

// Cut partitions the client from addr; Heal undoes it.
func (p *partitioner) Cut(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cut[addr] = true
	for _, c := range p.conns[addr] {
		c.Close()
	}
	p.conns[addr] = nil
}

func (p *partitioner) Heal(addr string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.cut, addr)
}
