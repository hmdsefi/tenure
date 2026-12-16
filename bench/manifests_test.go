// Copyright 2026 Hamed Yousefi
// SPDX-License-Identifier: MPL-2.0

package bench

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/client-go/kubernetes/scheme"
)

// TestE3Placeholders checks that bench/e3/run.sh fills in every placeholder of the manifests it
// applies, and no other.
func TestE3Placeholders(t *testing.T) {
	checkPlaceholders(t, "e3/run.sh", "e3/manifests/*.yaml")
}

// checkPlaceholders checks that the names like __IMAGE__ in script are those in the files.
func checkPlaceholders(t *testing.T, script string, files ...string) {
	t.Helper()
	placeholder := regexp.MustCompile(`__[A-Z_]+__`)
	names := func(path string) map[string]bool {
		b, err := os.ReadFile(path) //nolint:gosec // G304: a file of this module
		if err != nil {
			t.Fatal(err)
		}
		found := make(map[string]bool)
		for line := range strings.Lines(string(b)) {
			if strings.HasPrefix(strings.TrimSpace(line), "#") {
				continue
			}
			for _, n := range placeholder.FindAllString(line, -1) {
				found[n] = true
			}
		}
		return found
	}
	filled := names(script)
	var paths []string
	for _, pattern := range files {
		matches, err := filepath.Glob(pattern)
		if err != nil || len(matches) == 0 {
			t.Fatalf("no file matches %s: %v", pattern, err)
		}
		paths = append(paths, matches...)
	}
	used := make(map[string]bool)
	for _, p := range paths {
		for n := range names(p) {
			used[n] = true
			if !filled[n] {
				t.Errorf("%s has %s, which %s does not fill in", p, n, script)
			}
		}
	}
	for n := range filled {
		if !used[n] {
			t.Errorf("%s fills in %s, which no file has", script, n)
		}
	}
}

// TestTemporalPlaceholders is TestE3Placeholders for bench/temporal/run.sh.
func TestTemporalPlaceholders(t *testing.T) {
	checkPlaceholders(t, "temporal/run.sh", "temporal/manifests/*.yaml", "temporal/manifests/base/*.yaml")
}

// TestTemporalRBAC checks that the Temporal hosts on Kubernetes Leases get exactly the permissions
// the k8s module documents.
func TestTemporalRBAC(t *testing.T) {
	want, err := os.ReadFile("../k8s/rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile("temporal/manifests/base/rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Error("temporal/manifests/base/rbac.yaml differs from k8s/rbac.yaml: copy it again")
	}
}

// TestTemporalOverlays checks that the four configurations of E4 render to the same objects but
// for the three membership settings.
func TestTemporalOverlays(t *testing.T) {
	kubectl, err := exec.LookPath("kubectl")
	if err != nil {
		t.Skipf("no kubectl: %v", err)
	}
	render := func(dir string) []string {
		out, err := exec.Command(kubectl, "kustomize", "temporal/manifests/"+dir).CombinedOutput() //nolint:gosec // G204: kubectl with this test's arguments
		if err != nil {
			t.Fatalf("kubectl kustomize %s: %v\n%s", dir, err, out)
		}
		return strings.Split(string(out), "\n")
	}
	base := render("base")
	for overlay, want := range map[string][]string{
		"ringpop":               {"ringpop", `""`, `""`},
		"tenure-k8s":            {"tenure", "kubernetes", "rendezvous"},
		"tenure-gossip":         {"tenure", "gossip", "rendezvous"},
		"tenure-k8s-ringcompat": {"tenure", "kubernetes", "ringcompat"},
	} {
		got := render("overlays/" + overlay)
		if len(got) != len(base) {
			t.Errorf("%s renders to %d lines, the base to %d", overlay, len(got), len(base))
			continue
		}
		values := make(map[string]string)
		for i, l := range got {
			key, value, _ := strings.Cut(strings.TrimSpace(l), ": ")
			if key == "MEMBERSHIP_PROVIDER" || key == "TENURE_KIND" || key == "TENURE_PLACEMENT" {
				values[key] = value
			} else if l != base[i] {
				t.Errorf("%s differs from the base in %q", overlay, l)
			}
		}
		for i, key := range []string{"MEMBERSHIP_PROVIDER", "TENURE_KIND", "TENURE_PLACEMENT"} {
			if values[key] != want[i] {
				t.Errorf("%s sets %s to %s, want %s", overlay, key, values[key], want[i])
			}
		}
	}
}

// TestTemporalManifests renders the manifests of a crash run, as bench/temporal/run.sh does, and
// decodes them strictly into the Kubernetes types: kustomize drops the quotes around a placeholder,
// and a number or a boolean is no value of an environment variable.
func TestTemporalManifests(t *testing.T) {
	for _, tool := range []string{"bash", "kubectl"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("no %s: %v", tool, err)
		}
	}
	strict := serializer.NewCodecFactory(scheme.Scheme, serializer.EnableStrict).UniversalDeserializer()
	for configuration, image := range map[string]string{"ringpop": "temporal-bench:ringpop", "tenure-k8s": "temporal-bench:tenure"} {
		dir := t.TempDir()
		if out, err := exec.Command("bash", "temporal/run.sh", "render", "crash", configuration, dir).CombinedOutput(); err != nil { //nolint:gosec // G204: a script of this module
			t.Fatalf("run.sh render: %v\n%s", err, out)
		}
		deployments := make(map[string]*appsv1.Deployment)
		for file, want := range map[string]int{"temporal.yaml": 15, "driver.yaml": 5, "namespace.yaml": 1, "load.yaml": 1} {
			b, err := os.ReadFile(filepath.Join(dir, file)) //nolint:gosec // G304: a file run.sh wrote
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(b), "__") {
				t.Errorf("%s still has a placeholder", file)
			}
			n := 0
			for _, doc := range strings.Split(string(b), "\n---\n") {
				obj, _, err := strict.Decode([]byte(doc), nil, nil)
				if err != nil {
					t.Errorf("%s, object %d: %v", file, n+1, err)
				}
				if d, ok := obj.(*appsv1.Deployment); ok {
					deployments[d.Name] = d
				}
				n++
			}
			if n != want {
				t.Errorf("%s has %d objects, want %d", file, n, want)
			}
		}
		history := deployments["temporal-history"]
		if history == nil || *history.Spec.Replicas != 3 || history.Spec.Template.Spec.Containers[0].Image != image {
			t.Fatalf("%s: the history service is %+v", configuration, history)
		}
		env := func(name string) map[string]string {
			values := make(map[string]string)
			for _, e := range deployments[name].Spec.Template.Spec.Containers[0].Env {
				values[e.Name] = e.Value
			}
			return values
		}
		if h, f := env("temporal-history"), env("temporal-frontend"); h["NUM_HISTORY_SHARDS"] != "512" || h["BENCH_CRASH"] != "true" || f["BENCH_CRASH"] != "false" {
			t.Errorf("%s: the history hosts get %v and the frontend %v", configuration, h, f)
		}
	}
}
