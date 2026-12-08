package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	interval := flag.Duration("reconcile-interval", 5*time.Second, "reconciliation loop interval")
	flag.Parse()

	log.Printf("rudis-operator starting (reconcile-interval=%s)", *interval)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			// In-cluster reconciliation hook: list Rudis CRs, sync StatefulSet/Services,
			// inspect `INFO replication`, and apply controller.PlanTopology().
		case sig := <-sigCh:
			log.Printf("rudis-operator shutting down on signal %v", sig)
			return
		}
	}
}
