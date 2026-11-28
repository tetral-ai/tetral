package helm_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"testing"

	"gopkg.in/yaml.v3"
)

type directSecret struct {
	Resource       string
	Files          []string
	Watched        string
	AllowedCallers []string
}

func directTLSSecret(t *testing.T, configMap map[string]any, file string) directSecret {
	t.Helper()
	var document map[string]any
	if err := yaml.Unmarshal([]byte(fmt.Sprint(transportAt(t, configMap, "data", file))), &document); err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	resources := transportList(t, document["resources"])
	if len(resources) != 1 {
		t.Fatalf("%s holds %d resources; want one", file, len(resources))
	}
	resource := transportMap(t, resources[0])
	secret := directSecret{Resource: fmt.Sprint(resource["name"])}
	var context map[string]any
	if certificate, ok := resource["tls_certificate"]; ok {
		context = transportMap(t, certificate)
		secret.Files = []string{fmt.Sprint(transportAt(t, context, "certificate_chain", "filename")), fmt.Sprint(transportAt(t, context, "private_key", "filename"))}
	} else {
		context = transportMap(t, resource["validation_context"])
		secret.Files = []string{fmt.Sprint(transportAt(t, context, "trusted_ca", "filename"))}
		for _, name := range transportList(t, context["match_typed_subject_alt_names"]) {
			name := transportMap(t, name)
			secret.AllowedCallers = append(secret.AllowedCallers, fmt.Sprintf("%v %v", name["san_type"], transportAt(t, name, "matcher", "exact")))
		}
	}
	secret.Watched = fmt.Sprint(transportAt(t, context, "watched_directory", "path"))
	return secret
}

func sdsSource(t *testing.T, config any) string {
	t.Helper()
	source := transportMap(t, transportAt(t, config, "sds_config", "path_config_source"))
	return fmt.Sprintf("%v watched %v", source["path"], transportAt(t, source, "watched_directory", "path"))
}

func sidecarStats(t *testing.T, runtime map[string]any) []string {
	t.Helper()
	var config map[string]any
	if err := json.Unmarshal([]byte(fmt.Sprint(transportAt(t, runtime, "spec", "template", "metadata", "annotations", "proxy.istio.io/config"))), &config); err != nil {
		t.Fatal(err)
	}
	return transportStrings(t, transportAt(t, config, "proxyStatsMatcher", "inclusionPrefixes"))
}

func TestHardenedRuntimeDirectListenerAdmitsOnlyJobRunnerAndNamesTheSDSResourcesTheStartReads(t *testing.T) {
	root := engineRoot(t)
	raw, err := os.ReadFile(filepath.Join(root, "services/agent-runtime/routing-proxy.json"))
	if err != nil {
		t.Fatal(err)
	}
	var read struct {
		DirectTLSSDSResources []string `json:"direct_tls_sds_resources"`
	}
	if err := json.Unmarshal(raw, &read); err != nil {
		t.Fatal(err)
	}
	objects := uniqueObjects(t, renderChart(t, requireHelm(t), filepath.Join(root, "deploy/helm/tetral"), "transport.profile=hardened", "routing.trustDomain=transport.example"))
	filter, ok := objects["networking.istio.io/v1alpha3|EnvoyFilter|tetral-agent-runtime|tetral-runtime-direct-tls"]
	if !ok {
		t.Fatal("the hardened render holds no EnvoyFilter tetral-runtime-direct-tls")
	}
	sds, ok := objects["v1|ConfigMap|tetral-agent-runtime|tetral-runtime-direct-sds"]
	if !ok {
		t.Fatal("the hardened render holds no ConfigMap tetral-runtime-direct-sds")
	}

	var listeners, clusters []map[string]any
	for _, patch := range transportList(t, transportAt(t, filter, "spec", "configPatches")) {
		patch := transportMap(t, patch)
		value := transportMap(t, transportAt(t, patch, "patch", "value"))
		switch fmt.Sprint(patch["applyTo"]) {
		case "LISTENER":
			listeners = append(listeners, value)
		case "CLUSTER":
			clusters = append(clusters, value)
		}
	}
	if len(listeners) != 1 || len(clusters) != 1 {
		t.Fatalf("the filter adds %d listeners and %d clusters; want one of each", len(listeners), len(clusters))
	}
	listener, cluster := listeners[0], clusters[0]
	chains := transportList(t, listener["filter_chains"])
	if len(chains) != 1 {
		t.Fatalf("the direct listener has %d filter chains; want one", len(chains))
	}
	chain := transportMap(t, chains[0])
	tls := transportMap(t, transportAt(t, chain, "transport_socket", "typed_config"))
	common := transportMap(t, tls["common_tls_context"])
	certificates := transportList(t, common["tls_certificate_sds_secret_configs"])
	if len(certificates) != 1 {
		t.Fatalf("the direct listener names %d certificates; want one", len(certificates))
	}
	var proxies []string
	for _, network := range transportList(t, chain["filters"]) {
		network := transportMap(t, network)
		proxies = append(proxies, fmt.Sprintf("%v to %v", network["name"], transportAt(t, network, "typed_config", "cluster")))
	}
	var endpoints []string
	for _, group := range transportList(t, transportAt(t, cluster, "load_assignment", "endpoints")) {
		for _, endpoint := range transportList(t, transportMap(t, group)["lb_endpoints"]) {
			address := transportMap(t, transportAt(t, endpoint, "endpoint", "address", "socket_address"))
			endpoints = append(endpoints, fmt.Sprintf("%v:%v", address["address"], address["port_value"]))
		}
	}
	leafConfig := transportMap(t, certificates[0])
	validationConfig := transportMap(t, common["validation_context_sds_secret_config"])
	got := map[string]any{
		"listen":               fmt.Sprintf("%v:%v", transportAt(t, listener, "address", "socket_address", "address"), transportAt(t, listener, "address", "socket_address", "port_value")),
		"client certificate":   tls["require_client_certificate"],
		"minimum TLS":          transportAt(t, common, "tls_params", "tls_minimum_protocol_version"),
		"network filters":      proxies,
		"cluster":              fmt.Sprintf("%v %v", cluster["name"], endpoints),
		"listener SDS names":   []string{fmt.Sprint(leafConfig["name"]), fmt.Sprint(validationConfig["name"])},
		"listener SDS sources": []string{sdsSource(t, leafConfig), sdsSource(t, validationConfig)},
		"leaf resource":        directTLSSecret(t, sds, "leaf.yaml"),
		"validation resource":  directTLSSecret(t, sds, "validation.yaml"),
		"sidecar stats":        sidecarStats(t, objects["apps/v1|Deployment|tetral-agent-runtime|agent-runtime"]),
	}
	directory := "/var/run/tetral/runtime-direct"
	want := map[string]any{
		"listen":               "0.0.0.0:19443",
		"client certificate":   true,
		"minimum TLS":          "TLSv1_3",
		"network filters":      []string{"envoy.filters.network.tcp_proxy to tetral.runtime.loopback"},
		"cluster":              "tetral.runtime.loopback [127.0.0.1:9090]",
		"listener SDS names":   read.DirectTLSSDSResources,
		"listener SDS sources": []string{path.Join(directory, "sds/leaf.yaml") + " watched " + path.Join(directory, "sds"), path.Join(directory, "sds/validation.yaml") + " watched " + path.Join(directory, "sds")},
		"leaf resource": directSecret{
			Resource: read.DirectTLSSDSResources[0],
			Files:    []string{path.Join(directory, "leaf/tls.crt"), path.Join(directory, "leaf/tls.key")},
			Watched:  path.Join(directory, "leaf"),
		},
		"validation resource": directSecret{
			Resource:       read.DirectTLSSDSResources[1],
			Files:          []string{path.Join(directory, "trust/ca.crt")},
			Watched:        path.Join(directory, "trust"),
			AllowedCallers: []string{"URI spiffe://transport.example/ns/tetral-system/sa/job-runner"},
		},
		"sidecar stats": []string{"sds." + read.DirectTLSSDSResources[0] + ".", "sds." + read.DirectTLSSDSResources[1] + "."},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the hardened direct listener renders\n%#v\nwant\n%#v", got, want)
	}
}
