package p2p

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p"
	kaddht "github.com/libp2p/go-libp2p-kad-dht"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	mdns "github.com/libp2p/go-libp2p/p2p/discovery/mdns"
	routingdiscovery "github.com/libp2p/go-libp2p/p2p/discovery/routing"
	ma "github.com/multiformats/go-multiaddr"
)

type Node struct {
	Host   host.Host
	DHT    *kaddht.IpfsDHT
	Pubsub *pubsub.PubSub
	Topic  *pubsub.Topic
}

func NewNode(ctx context.Context, listen string) (*Node, error) {
	opts := []libp2p.Option{}

	if listen != "" {
		addr, err := ma.NewMultiaddr(listen)
		if err != nil {
			return nil, err
		}
		opts = append(opts, libp2p.ListenAddrs(addr))
	} else {
		ipv4, _ := ma.NewMultiaddr("/ip4/0.0.0.0/tcp/9000")
		ipv6, _ := ma.NewMultiaddr("/ip6/::/tcp/9000")
		opts = append(opts, libp2p.ListenAddrs(ipv4, ipv6))
	}

	h, err := libp2p.New(opts...)
	if err != nil {
		return nil, err
	}
	log.Printf("host id: %s", h.ID().String())
	for _, a := range h.Addrs() {
		log.Printf("listening on: %s/p2p/%s", a, h.ID().String())
	}

	dht, err := kaddht.New(ctx, h)
	if err != nil {
		return nil, err
	}
	if err := dht.Bootstrap(ctx); err != nil {
		log.Printf("dht bootstrap err: %v", err)
	}
	node := &Node{Host: h, DHT: dht}
	if err := node.setupMDNS(ctx, "rand-beacon-mdns"); err != nil {
		log.Printf("mDNS setup failed: %v", err)
	}
	return node, nil
}

func (n *Node) ConnectToPeers(ctx context.Context, commaAddrs string) error {
	for _, s := range strings.Split(commaAddrs, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		maddr, err := ma.NewMultiaddr(s)
		if err != nil {
			log.Printf("parse bootstrap addr err: %v", err)
			continue
		}
		info, err := peer.AddrInfoFromP2pAddr(maddr)
		if err != nil {
			log.Printf("addrinfo err: %v", err)
			continue
		}
		if err := n.Host.Connect(ctx, *info); err != nil {
			log.Printf("connect %s err: %v", s, err)
		} else {
			log.Printf("connected to %s", s)
		}
	}
	return nil
}

func (n *Node) SetupPubSub(ctx context.Context, topicName string) error {
	ps, err := pubsub.NewGossipSub(ctx, n.Host)
	if err != nil {
		return err
	}
	n.Pubsub = ps
	t, err := ps.Join(topicName)
	if err != nil {
		return err
	}
	n.Topic = t
	return nil
}

func (n *Node) AdvertiseAndFindPeers(ctx context.Context, rendezvous string) {
	rd := routingdiscovery.NewRoutingDiscovery(n.DHT)
	_, err := rd.Advertise(ctx, rendezvous)
	if err != nil {
		log.Printf("advertise error: %v", err)
	}
	go func() {
		for {
			peerCh, err := rd.FindPeers(ctx, rendezvous)
			if err != nil {
				log.Printf("find peers error: %v", err)
				time.Sleep(10 * time.Second)
				continue
			}
			for p := range peerCh {
				if p.ID == n.Host.ID() {
					continue
				}
				if err := n.Host.Connect(ctx, p); err == nil {
					log.Printf("DHT discovered and connected to %s", p.ID)
				}
			}
			time.Sleep(20 * time.Second)
		}
	}()
}

func (n *Node) PublishJSON(ctx context.Context, v interface{}) error {
	if n.Topic == nil {
		return fmt.Errorf("topic not initialized")
	}
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctxPub, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return n.Topic.Publish(ctxPub, b)
}

func (n *Node) ID() peer.ID {
	return n.Host.ID()
}

func (n *Node) Close() error {
	if n.Topic != nil {
		_ = n.Topic.Close()
	}
	if n.DHT != nil {
		_ = n.DHT.Close()
	}
	if n.Host != nil {
		_ = n.Host.Close()
	}
	return nil
}

// ===================== mDNS Discovery =====================
type mdnsNotifee struct{ node *Node }

func (n *mdnsNotifee) HandlePeerFound(pi peer.AddrInfo) {
	if pi.ID == n.node.Host.ID() {
		return
	}
	if err := n.node.Host.Connect(context.Background(), pi); err == nil {
		log.Printf("mDNS discovered and connected to %s", pi.ID)
	} else {
		log.Printf("Failed to connect to peer %s: %v", pi.ID, err)
	}
}

func (n *Node) setupMDNS(ctx context.Context, serviceTag string) error {
	notifee := &mdnsNotifee{node: n}
	service := mdns.NewMdnsService(n.Host, serviceTag, notifee)
	if err := service.Start(); err != nil {
		return err
	}
	return nil
}
