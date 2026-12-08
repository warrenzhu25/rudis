package controller

import (
	"reflect"
	"testing"
)

func TestBuildRudisArgs(t *testing.T) {
	args := BuildRudisArgs(RudisSpec{
		Threads:       4,
		MaxMemory:     "2gb",
		KafkaPort:     9092,
		S3SnapshotURI: "s3://rudis-backups/prod",
	})
	want := []string{
		"--port", "6379",
		"--aof", "true",
		"--aof-dir", "/var/lib/rudis",
		"--protected-mode", "no",
		"--metrics-port", "9121",
		"--metrics-bind", "0.0.0.0",
		"--threads", "4",
		"--maxmemory", "2gb",
		"--kafka-port", "9092",
		"--s3-snapshot-uri", "s3://rudis-backups/prod",
	}
	if !reflect.DeepEqual(args, want) {
		t.Fatalf("BuildRudisArgs() = %v, want %v", args, want)
	}
}

func TestPlanTopologyFailoverElectsHighestOffset(t *testing.T) {
	pods := []PodTopology{
		{Name: "rudis-0", IP: "10.0.0.1", Ready: false, Role: "master"},
		{Name: "rudis-1", IP: "10.0.0.2", Ready: true, Role: "slave", MasterHost: "10.0.0.1", ReplOffset: 100},
		{Name: "rudis-2", IP: "10.0.0.3", Ready: true, Role: "slave", MasterHost: "10.0.0.1", ReplOffset: 250},
	}
	plan := PlanTopology(pods)
	if plan.MasterPod != "rudis-2" || plan.Promote != "rudis-2" {
		t.Fatalf("expected rudis-2 promoted, got master=%s promote=%s", plan.MasterPod, plan.Promote)
	}
	if plan.Replicate["rudis-1"] != "10.0.0.3" {
		t.Fatalf("expected rudis-1 to replicate 10.0.0.3, got %v", plan.Replicate)
	}
}

func TestParseInfoReplication(t *testing.T) {
	info := "# Replication\r\nrole:slave\r\nmaster_host:10.0.0.1\r\nslave_repl_offset:4242\r\n"
	role, host, off := ParseInfoReplication(info)
	if role != "slave" || host != "10.0.0.1" || off != 4242 {
		t.Fatalf("unexpected parsed info: role=%s host=%s off=%d", role, host, off)
	}
}
