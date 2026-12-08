package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/warrenzhu25/rudis/deploy/k8s/operator/internal/controller"
	"github.com/warrenzhu25/rudis/deploy/k8s/operator/internal/k8s"
)

type rudisList struct {
	Items []rudisResource `json:"items"`
}

type rudisResource struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Spec controller.RudisSpec `json:"spec"`
}

type podList struct {
	Items []struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
		Status struct {
			PodIP      string `json:"podIP"`
			Conditions []struct {
				Type   string `json:"type"`
				Status string `json:"status"`
			} `json:"conditions"`
		} `json:"status"`
	} `json:"items"`
}

func main() {
	interval := flag.Duration("reconcile-interval", 5*time.Second, "reconciliation loop interval")
	namespace := flag.String("namespace", "default", "target namespace to watch")
	flag.Parse()

	log.Printf("rudis-operator starting (namespace=%s, reconcile-interval=%s)", *namespace, *interval)
	client, err := k8s.NewInClusterClient()
	if err != nil {
		log.Printf("in-cluster client unavailable (%v); running in dry-run standby", err)
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	ticker := time.NewTicker(*interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			if client != nil {
				reconcileNamespace(client, *namespace)
			}
		case sig := <-sigCh:
			log.Printf("rudis-operator shutting down on signal %v", sig)
			return
		}
	}
}

func reconcileNamespace(client *k8s.Client, ns string) {
	var list rudisList
	status, err := client.DoJSON(
		http.MethodGet,
		fmt.Sprintf("/apis/rudis.io/v1alpha1/namespaces/%s/rudises", ns),
		nil,
		&list,
	)
	if err != nil || status != http.StatusOK {
		log.Printf("list Rudis CRs failed: status=%d err=%v", status, err)
		return
	}
	for _, cr := range list.Items {
		reconcileOne(client, cr)
	}
}

func reconcileOne(client *k8s.Client, cr rudisResource) {
	ns := cr.Metadata.Namespace
	if ns == "" {
		ns = "default"
	}
	name := cr.Metadata.Name
	replicas := cr.Spec.Replicas
	if replicas <= 0 {
		replicas = 1
	}
	image := cr.Spec.Image
	if image == "" {
		image = "ghcr.io/warrenzhu25/rudis:latest"
	}

	// 1. Ensure StatefulSet exists with Rudis CLI flags (including --kafka-port & --s3-snapshot-uri).
	stsPath := fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets/%s", ns, name)
	code, err := client.DoJSON(http.MethodGet, stsPath, nil, nil)
	if err == nil && code == http.StatusNotFound {
		sts := buildStatefulSet(ns, name, image, replicas, cr.Spec)
		_, _ = client.DoJSON(
			http.MethodPost,
			fmt.Sprintf("/apis/apps/v1/namespaces/%s/statefulsets", ns),
			sts,
			nil,
		)
		log.Printf("created StatefulSet %s/%s (replicas=%d)", ns, name, replicas)
	}

	// 2. Discover pods & inspect live `INFO replication` via RESP.
	var pods podList
	podPath := fmt.Sprintf("/api/v1/namespaces/%s/pods?labelSelector=app=%s", ns, name)
	if status, err := client.DoJSON(http.MethodGet, podPath, nil, &pods); err != nil || status != http.StatusOK {
		return
	}

	var topo []controller.PodTopology
	for _, p := range pods.Items {
		ready := false
		for _, c := range p.Status.Conditions {
			if c.Type == "Ready" && c.Status == "True" {
				ready = true
				break
			}
		}
		pt := controller.PodTopology{Name: p.Metadata.Name, IP: p.Status.PodIP, Ready: ready}
		if ready && p.Status.PodIP != "" {
			if info, err := controller.SendRESP(p.Status.PodIP+":6379", 2*time.Second, "INFO", "replication"); err == nil {
				pt.Role, pt.MasterHost, pt.ReplOffset = controller.ParseInfoReplication(info)
			}
		}
		topo = append(topo, pt)
	}

	// 3. Apply Dragonfly-style primary election & replica wiring (`REPLICAOF`).
	plan := controller.PlanTopology(topo)
	if plan.Promote != "" {
		for _, p := range topo {
			if p.Name == plan.Promote {
				if _, err := controller.SendRESP(p.IP+":6379", 2*time.Second, "REPLICAOF", "NO", "ONE"); err == nil {
					log.Printf("promoted %s/%s to master", ns, p.Name)
				}
			}
		}
	}
	for podName, masterIP := range plan.Replicate {
		for _, p := range topo {
			if p.Name == podName {
				if _, err := controller.SendRESP(p.IP+":6379", 2*time.Second, "REPLICAOF", masterIP, "6379"); err == nil {
					log.Printf("configured %s/%s -> REPLICAOF %s 6379", ns, podName, masterIP)
				}
			}
		}
	}

	// 4. Patch pod role labels (`role=master|replica`) so the primary Service routes cleanly.
	for _, p := range topo {
		role := "replica"
		if p.Name == plan.MasterPod {
			role = "master"
		}
		patch := map[string]any{"metadata": map[string]any{"labels": map[string]string{"role": role}}}
		_, _ = client.DoJSON(http.MethodPatch, fmt.Sprintf("/api/v1/namespaces/%s/pods/%s", ns, p.Name), patch, nil)
	}
}

func buildStatefulSet(ns, name, image string, replicas int32, spec controller.RudisSpec) map[string]any {
	ports := []map[string]any{
		{"name": "redis", "containerPort": 6379},
		{"name": "metrics", "containerPort": 9121},
	}
	if spec.KafkaPort > 0 {
		ports = append(ports, map[string]any{"name": "kafka", "containerPort": spec.KafkaPort})
	}
	seccomp := spec.SeccompProfile
	if seccomp == "" {
		seccomp = "Unconfined"
	}
	return map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "StatefulSet",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"serviceName": name,
			"replicas":    replicas,
			"selector":    map[string]any{"matchLabels": map[string]string{"app": name}},
			"template": map[string]any{
				"metadata": map[string]any{"labels": map[string]string{"app": name}},
				"spec": map[string]any{
					"securityContext": map[string]any{
						"seccompProfile": map[string]any{"type": seccomp},
					},
					"containers": []map[string]any{
						{
							"name":  "rudis",
							"image": image,
							"args":  controller.BuildRudisArgs(spec),
							"ports": ports,
						},
					},
				},
			},
		},
	}
}
