package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"rand-beacon/pkg/algorithms"
	"rand-beacon/pkg/p2p"
	"strings"
	"sync"
	"time"
)

func chooseAlgoInteractive(defaultAlgo string) string {
	reader := bufio.NewReader(os.Stdin)
	fmt.Println("Choose algorithm:")
	algs := algorithms.Registered()
	for i, a := range algs {
		fmt.Printf(" %d) %s - %s\n", i+1, a.Name, a.Desc)
	}
	fmt.Printf("Enter number or name (default: %s): ", defaultAlgo)
	line, _ := reader.ReadString('\n')
	line = strings.TrimSpace(line)
	if line == "" {
		return defaultAlgo
	}
	for i, a := range algs {
		if fmt.Sprintf("%d", i+1) == line {
			return a.Name
		}
	}
	return line
}

func main() {
	listen := flag.String("listen", "", "multiaddr to listen on (leave empty for dual-stack 0.0.0.0/::)")
	bootstrap := flag.String("bootstrap", "", "comma-separated bootstrap peers (optional)")
	algo := flag.String("algo", "", "algorithm to run (if empty you will be prompted)")
	runSeconds := flag.Int("run-seconds", 24*3600, "how long algorithm runs (seconds); default 24h")
	flag.Parse()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	chosen := *algo
	if chosen == "" {
		chosen = chooseAlgoInteractive("zero-padding-merge")
	}
	if !algorithms.Exists(chosen) {
		log.Fatalf("unknown algorithm: %s. Available: %v", chosen, algorithms.RegisteredNames())
	}
	log.Printf("selected algorithm: %s", chosen)

	p2pNode, err := p2p.NewNode(ctx, *listen)
	if err != nil {
		log.Fatalf("p2p.NewNode err: %v", err)
	}
	if *bootstrap != "" {
		_ = p2pNode.ConnectToPeers(ctx, *bootstrap)
	}
	if err := p2pNode.SetupPubSub(ctx, "rand-beacon-v1"); err != nil {
		log.Fatalf("pubsub setup: %v", err)
	}
	p2pNode.AdvertiseAndFindPeers(ctx, "rand-beacon-room")

	sub, err := p2pNode.Pubsub.Subscribe("rand-beacon-v1")
	if err != nil {
		log.Fatalf("pubsub subscribe error: %v", err)
	}
	go func() {
		for {
			msg, err := sub.Next(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("subscription error: %v", err)
				continue
			}
			log.Printf("[PUBSUB] %s", string(msg.Data))
		}
	}()

	algoImpl := algorithms.Get(chosen)
	wg := &sync.WaitGroup{}
	wg.Add(1)
	go func() {
		defer wg.Done()
		runCtx, runCancel := context.WithTimeout(ctx, time.Duration(*runSeconds)*time.Second)
		defer runCancel()
		options := algorithms.RunOptions{
			Context:    runCtx,
			NodeID:     p2pNode.ID().String(),
			PublishFn:  func(ctx context.Context, v interface{}) error { return p2pNode.PublishJSON(ctx, v) },
			HashAlg:    algorithms.DefaultHashForName(algoImpl.DefaultHash),
			RunSeconds: *runSeconds,
		}
		if err := algoImpl.Run(options); err != nil {
			log.Printf("algorithm %s exited with error: %v", algoImpl.Name, err)
		}
	}()

	go func() {
		in := bufio.NewReader(os.Stdin)
		for {
			fmt.Print("> ")
			line, _ := in.ReadString('\n')
			line = strings.TrimSpace(line)
			switch line {
			case "peers":
				for _, p := range p2pNode.Host.Network().Peers() {
					log.Printf("peer: %s", p.String())
				}
			case "id":
				log.Printf("id: %s", p2pNode.ID().String())
			case "quit", "exit":
				cancel()
				return
			case "":
			default:
				log.Printf("unknown cmd: %s", line)
			}
		}
	}()
	wg.Wait()
	_ = p2pNode.Close()
	log.Println("exited cleanly")
}
