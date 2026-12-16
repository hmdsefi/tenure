// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

// listPeriod is how often the pods are listed. A client behind a load balancer learns of a new
// or a leaving pod about as fast.
const listPeriod = 250 * time.Millisecond

// A pod is a benchsvc pod to probe.
type pod struct{ name, addr string }

// A podList holds the pods of the latest list.
type podList struct{ pods atomic.Pointer[[]pod] }

// ready returns the pods that were ready and not being deleted at the latest list.
func (l *podList) ready() []pod { return *l.pods.Load() }

// watchPods lists the benchsvc pods of POD_NAMESPACE every listPeriod until ctx ends. The first
// list has been made when it returns.
func watchPods(ctx context.Context) (*podList, error) {
	namespace := os.Getenv("POD_NAMESPACE")
	if namespace == "" {
		return nil, fmt.Errorf("POD_NAMESPACE is not set")
	}
	rc, err := rest.InClusterConfig()
	if err != nil {
		return nil, err
	}
	client, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, err
	}
	l := new(podList)
	if err := l.refresh(ctx, client, namespace); err != nil {
		return nil, err
	}
	go func() {
		t := time.NewTicker(listPeriod)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if err := l.refresh(ctx, client, namespace); err != nil && ctx.Err() == nil {
					_, _ = fmt.Fprintln(os.Stderr, "prober: list pods:", err) // keep the last list
				}
			}
		}
	}()
	return l, nil
}

// refresh lists the pods once, from the API server's cache.
func (l *podList) refresh(ctx context.Context, client kubernetes.Interface, namespace string) error {
	list, err := client.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: "app=benchsvc", ResourceVersion: "0"})
	if err != nil {
		return err
	}
	pods := readyPods(list.Items)
	l.pods.Store(&pods)
	return nil
}

// readyPods returns the pods a Service would send requests to.
func readyPods(items []corev1.Pod) []pod {
	var pods []pod
	for _, p := range items {
		if p.DeletionTimestamp != nil || p.Status.PodIP == "" {
			continue
		}
		for _, c := range p.Status.Conditions {
			if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
				pods = append(pods, pod{name: p.Name, addr: p.Status.PodIP + ":8080"})
			}
		}
	}
	return pods
}
