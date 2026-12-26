// Command kairosflux-a2a serves a loopback-only, read-only adapter to a Kair v2 server.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/ChronoBrew/KairosFlux/a2a"
	"github.com/ChronoBrew/KairosFlux/internal/researchdata"
	"github.com/ChronoBrew/KairosFlux/skills/quant"
)

func main() {
	port := flag.Int("port", 18080, "local HTTP port")
	addr := flag.String("addr", "127.0.0.1:8080", "KairosFlux Kair v2 address")
	flag.Parse()
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		log.Fatal(err)
	}
	base := "http://" + ln.Addr().String()
	store := researchdata.NewV2Store(*addr, 3*time.Second)
	defer store.Close()
	h, err := a2a.NewHandler(base, "KairosFlux", "Read-only research evidence", quant.FactorEvidence(store))
	if err != nil {
		log.Fatal(err)
	}
	// Local-only: do not let a browser use DNS rebinding to read the service.
	local := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != ln.Addr().String() || r.Header.Get("Origin") != "" {
			http.Error(w, "local clients only", http.StatusForbidden)
			return
		}
		h.ServeHTTP(w, r)
	})
	srv := http.Server{Handler: http.TimeoutHandler(local, 15*time.Second, "request timeout"), ReadTimeout: 5 * time.Second, WriteTimeout: 20 * time.Second, IdleTimeout: 30 * time.Second}
	log.Printf("Agent Card: %s%s", base, a2a.CardPath)
	if err := srv.Serve(ln); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
