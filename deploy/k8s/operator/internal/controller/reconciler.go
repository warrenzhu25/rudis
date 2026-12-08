// Package controller implements a minimalist Kubernetes operator for Rudis,
// adapted from Dragonfly Operator's single-CRD primary/replica reconciliation
// model using standard Redis/Rudis commands (`INFO replication`, `REPLICAOF`,
// `BGSAVE`) and Rudis CLI flags (`--kafka-port`, `--s3-snapshot-uri`, `--maxmemory`).
package controller

import (
	"bufio"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// RudisSpec mirrors the `rudis.io/v1alpha1` CRD spec.
type RudisSpec struct {
	Image          string `json:"image,omitempty"`
	Replicas       int32  `json:"replicas,omitempty"`
	Threads        int32  `json:"threads,omitempty"`
	MaxMemory      string `json:"maxmemory,omitempty"`
	KafkaPort      int32  `json:"kafkaPort,omitempty"`
	S3SnapshotURI  string `json:"s3SnapshotUri,omitempty"`
	S3Endpoint     string `json:"s3Endpoint,omitempty"`
	S3SecretName   string `json:"s3SecretName,omitempty"`
	SeccompProfile string `json:"seccompProfile,omitempty"`
}

// BuildRudisArgs translates a Rudis CR spec into Rudis container CLI flags
// (replacing Dragonfly-specific flags like --alsologtostderr / --proactor_threads).
func BuildRudisArgs(spec RudisSpec) []string {
	args := []string{
		"--port", "6379",
		"--aof", "true",
		"--aof-dir", "/var/lib/rudis",
		"--protected-mode", "no",
		"--metrics-port", "9121",
		"--metrics-bind", "0.0.0.0",
	}
	if spec.Threads > 0 {
		args = append(args, "--threads", strconv.Itoa(int(spec.Threads)))
	}
	if spec.MaxMemory != "" {
		args = append(args, "--maxmemory", spec.MaxMemory)
	}
	if spec.KafkaPort > 0 {
		args = append(args, "--kafka-port", strconv.Itoa(int(spec.KafkaPort)))
	}
	if spec.S3SnapshotURI != "" {
		args = append(args, "--s3-snapshot-uri", spec.S3SnapshotURI)
	}
	return args
}

// PodTopology represents one running Rudis pod's observed replication state.
type PodTopology struct {
	Name       string
	IP         string
	Ready      bool
	Role       string // "master" or "slave"
	MasterHost string
	ReplOffset int64
}

// FailoverPlan describes the RESP commands to reconcile primary/replica roles.
type FailoverPlan struct {
	MasterPod string
	Promote   string            // Pod name to run `REPLICAOF NO ONE`
	Replicate map[string]string // Pod name -> master IP (`REPLICAOF <ip> 6379`)
}

// PlanTopology implements Dragonfly Operator's primary-election & replica-wiring
// algorithm using standard Redis/Rudis replication offsets:
//   - If a ready master already exists, keep it and point all other ready pods to it.
//   - If no ready master exists, promote the ready replica with the highest `slave_repl_offset`
//     (breaking ties by pod name) via `REPLICAOF NO ONE`, then point remaining pods to it.
func PlanTopology(pods []PodTopology) FailoverPlan {
	plan := FailoverPlan{Replicate: make(map[string]string)}
	var ready []PodTopology
	for _, p := range pods {
		if p.Ready && p.IP != "" {
			ready = append(ready, p)
		}
	}
	if len(ready) == 0 {
		return plan
	}

	var master *PodTopology
	for i := range ready {
		if ready[i].Role == "master" {
			master = &ready[i]
			break
		}
	}
	if master == nil {
		// Elect the ready pod with the highest replication offset.
		best := &ready[0]
		for i := 1; i < len(ready); i++ {
			if ready[i].ReplOffset > best.ReplOffset ||
				(ready[i].ReplOffset == best.ReplOffset && ready[i].Name < best.Name) {
				best = &ready[i]
			}
		}
		master = best
		plan.Promote = master.Name
	}

	plan.MasterPod = master.Name
	for _, p := range ready {
		if p.Name == master.Name {
			continue
		}
		if p.Role != "slave" || p.MasterHost != master.IP {
			plan.Replicate[p.Name] = master.IP
		}
	}
	return plan
}

// SendRESP sends a single RESP array command to a Rudis pod and returns the raw reply.
func SendRESP(addr string, timeout time.Duration, args ...string) (string, error) {
	conn, err := net.DialTimeout("tcp", addr, timeout)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(timeout))

	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := conn.Write([]byte(sb.String())); err != nil {
		return "", err
	}
	r := bufio.NewReader(conn)
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	if strings.HasPrefix(line, "$") {
		n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
		if err != nil || n < 0 {
			return line, nil
		}
		buf := make([]byte, n+2)
		if _, err := r.Read(buf); err != nil {
			return "", err
		}
		return string(buf[:n]), nil
	}
	return strings.TrimSpace(line), nil
}

// ParseInfoReplication parses `role`, `master_host`, and `slave_repl_offset` from `INFO replication`.
func ParseInfoReplication(info string) (role, masterHost string, replOffset int64) {
	for _, line := range strings.Split(info, "\n") {
		line = strings.TrimSpace(line)
		if v, ok := strings.CutPrefix(line, "role:"); ok {
			role = v
		} else if v, ok := strings.CutPrefix(line, "master_host:"); ok {
			masterHost = v
		} else if v, ok := strings.CutPrefix(line, "slave_repl_offset:"); ok {
			replOffset, _ = strconv.ParseInt(v, 10, 64)
		} else if v, ok := strings.CutPrefix(line, "master_repl_offset:"); ok && replOffset == 0 {
			replOffset, _ = strconv.ParseInt(v, 10, 64)
		}
	}
	return role, masterHost, replOffset
}
