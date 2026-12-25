// Package localport picks TCP ports for clusters that tests and the fault
// tool run on this machine.
package localport

import (
	"fmt"
	"math/rand/v2"
	"net"
	"sync/atomic"
)

// Asking the system for port 0 returns one that the next outgoing connection
// may take before the node listens on it. Linux gives those 32768 and up,
// macOS and Windows 49152 and up, so ports below that stay free. Counting up
// from a random one keeps this process from handing out the same port twice
// and makes a clash with another process unlikely.
const first, count = 20000, 12000

var next atomic.Uint32

func init() { next.Store(rand.Uint32N(count)) }

// Free returns a port on 127.0.0.1 that nothing listens on.
func Free() (int, error) {
	var err error
	for range 100 {
		port := first + int(next.Add(1)%count)
		var ln net.Listener
		if ln, err = net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port)); err == nil {
			return port, ln.Close()
		}
	}
	return 0, err
}
