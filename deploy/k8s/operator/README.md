# Rudis Kubernetes Operator

A minimalist Kubernetes Operator for **Rudis**, modeled on the single-CRD ergonomics of the Dragonfly Operator (`kind: Rudis`), adapted to Rudis's standard Redis/Valkey replication protocol, Kafka wire-protocol gateway, `io_uring` seccomp profile, and S3 snapshot/chunk storage.

## Key Adaptations vs. Dragonfly Operator

| Area | Dragonfly Operator | Rudis Operator |
|---|---|---|
| CRD | `dragonflydb.io/v1alpha1` `Dragonfly` | `rudis.io/v1alpha1` `Rudis` (`rd`) |
| Container Flags | `--alsologtostderr`, `--proactor_threads`, `--admin_port` | `--port 6379`, `--threads`, `--maxmemory`, `--kafka-port`, `--s3-snapshot-uri` |
| Replication & Failover | Dragonfly `REPLICAOF` + `DFLYCLUSTER` | Standard `INFO replication`, `REPLICAOF <master> 6379`, `REPLICAOF NO ONE` (highest-offset election) |
| Snapshots & Tiering | `DFLY LOAD` / S3 | `--s3-snapshot-uri s3://...` (RDB auto-restore/upload + cold Kafka/Stream chunk archival) |
| Linux `io_uring` | Default seccomp | `seccompProfile: Unconfined` or `deploy/seccomp/rudis-io-uring.json` |

## Quickstart

```bash
kubectl create namespace rudis-system
kubectl apply -f config/crd/rudis.io_rudises.yaml
kubectl apply -f config/rbac/operator.yaml
kubectl apply -f config/samples/rudis_v1alpha1_rudis.yaml
kubectl get rd
```

## Running Controller Unit Tests

```bash
go test ./...
```
