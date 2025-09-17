package algorithms

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"log"
	"time"

	"golang.org/x/crypto/blake2b"
	"golang.org/x/crypto/sha3"
)

type PublishFn func(ctx context.Context, v interface{}) error

type RunOptions struct {
	Context    context.Context
	NodeID     string
	PublishFn  PublishFn
	HashAlg    func([]byte) ([]byte, error)
	RunSeconds int
}

type Algorithm struct {
	Name        string
	Desc        string
	DefaultHash string
	Run         func(opts RunOptions) error
}

var registry = map[string]Algorithm{}

func Register(a Algorithm) {
	registry[a.Name] = a
}

func Registered() []Algorithm {
	out := make([]Algorithm, 0, len(registry))
	for _, a := range registry {
		out = append(out, a)
	}
	return out
}

func RegisteredNames() []string {
	out := make([]string, 0, len(registry))
	for k := range registry {
		out = append(out, k)
	}
	return out
}

func Exists(name string) bool {
	_, ok := registry[name]
	return ok
}

func Get(name string) Algorithm {
	return registry[name]
}

func DefaultHashForName(name string) func([]byte) ([]byte, error) {
	switch name {
	case "sha256":
		return func(b []byte) ([]byte, error) {
			h := sha256.Sum256(b)
			return h[:], nil
		}
	case "sha3":
		return func(b []byte) ([]byte, error) {
			h := sha3.Sum256(b)
			return h[:], nil
		}
	case "blake2b":
		return func(b []byte) ([]byte, error) {
			h := blake2b.Sum256(b)
			return h[:], nil
		}
	default:
		return func(b []byte) ([]byte, error) {
			h := sha256.Sum256(b)
			return h[:], nil
		}
	}
}

func newRandomHex(nbytes int) (string, error) {
	b := make([]byte, nbytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func zeroPaddingMerge(opts RunOptions) error {
	hashFn := opts.HashAlg
	if hashFn == nil {
		hashFn = DefaultHashForName("sha256")
	}
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var merged []byte
	start := time.Now()
	for {
		select {
		case <-opts.Context.Done():
			return nil
		case <-ticker.C:
			valHex, err := newRandomHex(8)
			if err != nil {
				return err
			}
			hv, err := hashFn([]byte(valHex))
			if err != nil {
				return err
			}
			if merged == nil {
				merged = hv
			} else {
				concat := append(merged, hv...)
				nh, err := hashFn(concat)
				if err != nil {
					return err
				}
				merged = nh
			}
			// Print locally
			log.Printf("[zero-padding] value=%s hash=%s merged=%s", valHex, hex.EncodeToString(hv), hex.EncodeToString(merged))
			_ = opts.PublishFn(opts.Context, map[string]string{
				"node_id": opts.NodeID,
				"value":   valHex,
				"hash":    hex.EncodeToString(hv),
				"merged":  hex.EncodeToString(merged),
			})
			if opts.RunSeconds > 0 && int(time.Since(start).Seconds()) >= opts.RunSeconds {
				return nil
			}
		}
	}
}

func merkleTreeAlgo(opts RunOptions) error {
	hashFn := opts.HashAlg
	if hashFn == nil {
		hashFn = DefaultHashForName("sha256")
	}
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	var leaves [][]byte
	start := time.Now()
	for {
		select {
		case <-opts.Context.Done():
			return nil
		case <-ticker.C:
			valHex, err := newRandomHex(8)
			if err != nil {
				return err
			}
			hv, err := hashFn([]byte(valHex))
			if err != nil {
				return err
			}
			leaves = append(leaves, hv)
			root := merkleRoot(leaves, hashFn)
			log.Printf("[merkle-tree] value=%s hash=%s root=%s", valHex, hex.EncodeToString(hv), hex.EncodeToString(root))
			_ = opts.PublishFn(opts.Context, map[string]string{
				"node_id": opts.NodeID,
				"value":   valHex,
				"hash":    hex.EncodeToString(hv),
				"root":    hex.EncodeToString(root),
			})
			if opts.RunSeconds > 0 && int(time.Since(start).Seconds()) >= opts.RunSeconds {
				return nil
			}
		}
	}
}

func merkleRoot(leaves [][]byte, hasher func([]byte) ([]byte, error)) []byte {
	if len(leaves) == 0 {
		return nil
	}
	current := make([][]byte, len(leaves))
	copy(current, leaves)
	for len(current) > 1 {
		var next [][]byte
		for i := 0; i < len(current); i += 2 {
			left := current[i]
			var right []byte
			if i+1 < len(current) {
				right = current[i+1]
			} else {
				right = current[i]
			}
			concat := append(left, right...)
			h, _ := hasher(concat)
			next = append(next, h)
		}
		current = next
	}
	return current[0]
}

func init() {
	Register(Algorithm{
		Name:        "zero-padding-merge",
		Desc:        "Sequentially merge hashes: merged = H(merged||newHash). Ideal for linear accumulator.",
		DefaultHash: "sha256",
		Run:         zeroPaddingMerge,
	})
	Register(Algorithm{
		Name:        "merkle-tree",
		Desc:        "Build a Merkle tree from generated leaves and publish the root every insertion.",
		DefaultHash: "sha256",
		Run:         merkleTreeAlgo,
	})
}
