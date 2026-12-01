package testinfra

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

const EnvNATSFixture = "TETRAL_TEST_NATS_CONFIG"

type NATSRole struct {
	UserPath     string    `json:"user_path"`
	PasswordPath string    `json:"password_path"`
	TLS          NATSFiles `json:"tls"`
}

type NATSFiles struct {
	CAPath   string `json:"ca_path,omitempty"`
	CertPath string `json:"cert_path,omitempty"`
	KeyPath  string `json:"key_path,omitempty"`
}

type NATSFixture struct {
	Servers    []string `json:"servers"`
	Publisher  NATSRole `json:"publisher"`
	Subscriber NATSRole `json:"subscriber"`
	Container  string   `json:"container"`
	Image      string   `json:"image"`
}

func LoadNATSFixture() (NATSFixture, error) {
	name := os.Getenv(EnvNATSFixture)
	if name == "" {
		return NATSFixture{}, errors.New("NATS fixture is required; run the Affected or Full dependency profile")
	}
	return loadNATSFixture(name)
}

func loadNATSFixture(name string) (NATSFixture, error) {
	var fixture NATSFixture

	//nolint:gosec
	data, err := os.ReadFile(name)
	if err != nil {
		return fixture, errors.New("NATS fixture descriptor is unavailable")
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		return fixture, errors.New("NATS fixture descriptor is invalid")
	}
	if len(fixture.Servers) == 0 || fixture.Container == "" || fixture.Image == "" {
		return fixture, errors.New("NATS fixture identity is incomplete")
	}
	for _, server := range fixture.Servers {
		parsed, err := url.Parse(server)
		if err != nil || parsed.User != nil || parsed.Hostname() == "" || (parsed.Scheme != "nats" && parsed.Scheme != "tls") {
			return fixture, errors.New("NATS fixture address is invalid")
		}
	}
	for _, role := range []NATSRole{fixture.Publisher, fixture.Subscriber} {
		if role.UserPath == "" || role.PasswordPath == "" {
			return fixture, errors.New("NATS fixture role is incomplete")
		}
	}
	return fixture, nil
}

func NewNATSFixture(ctx context.Context, root string) (NATSFixture, func(context.Context) error, error) {
	manager := &dependencyManager{root: root}
	if err := manager.startNATS(ctx); err != nil {
		return NATSFixture{}, nil, errors.Join(err, manager.stopBounded())
	}
	var descriptor string
	for _, variable := range manager.environment {
		if path, ok := strings.CutPrefix(variable, EnvNATSFixture+"="); ok {
			descriptor = path
		}
	}
	fixture, err := loadNATSFixture(descriptor)
	if err != nil {
		return NATSFixture{}, nil, errors.Join(err, manager.stopBounded())
	}
	return fixture, manager.stop, nil
}

const natsImage = "docker.io/nats:2.15.0-alpine@sha256:ac8f88a6494bffc2c2a5289a0ca61cb28a9145c11ba5677cf24265d07f46d8d4"

type NATSPolicy struct {
	PublisherPermissions  map[string]any
	SubscriberPermissions map[string]any
	MaxPayload            int
	ClientTLS             map[string]any
	RouteTLS              map[string]any
}

func NATSBrokerPolicy() NATSPolicy {
	previews, deny := []any{"preview.v1.>"}, map[string]any{"deny": []any{">"}}
	return NATSPolicy{
		PublisherPermissions:  map[string]any{"publish": previews, "subscribe": deny},
		SubscriberPermissions: map[string]any{"publish": deny, "subscribe": previews},
		MaxPayload:            1 << 20,
		ClientTLS:             map[string]any{"verify": true, "handshake_first": true, "min_version": "1.2"},
		RouteTLS:              map[string]any{"verify": true, "min_version": "1.2"},
	}
}

func (p NATSPolicy) AuthorizationBlock(publisherUser, publisherPassword, subscriberUser, subscriberPassword string) (string, error) {
	return natsConfigValue(map[string]any{"users": []any{
		map[string]any{"user": publisherUser, "password": publisherPassword, "permissions": p.PublisherPermissions},
		map[string]any{"user": subscriberUser, "password": subscriberPassword, "permissions": p.SubscriberPermissions},
	}})
}

func (p NATSPolicy) ClientTLSBlock(files NATSFiles) (string, error) {
	return natsTLSBlock(p.ClientTLS, files)
}

func (p NATSPolicy) RouteTLSBlock(files NATSFiles) (string, error) {
	return natsTLSBlock(p.RouteTLS, files)
}

func natsTLSBlock(options map[string]any, files NATSFiles) (string, error) {
	block := make(map[string]any, len(options)+3)
	maps.Copy(block, options)
	block["ca_file"], block["cert_file"], block["key_file"] = files.CAPath, files.CertPath, files.KeyPath
	return natsConfigValue(block)
}

func natsConfigValue(value any) (string, error) {
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return "", err
	}
	return strings.TrimSpace(encoded.String()), nil
}

func (m *dependencyManager) startNATS(ctx context.Context) error {
	if err := dockerAvailable(ctx); err != nil {
		return err
	}
	if err := cleanupOrphanedDependencyContainers(ctx); err != nil {
		return err
	}
	if err := m.ensureRunID(); err != nil {
		return err
	}

	directory, err := os.MkdirTemp("", "tetral-test-nats-")
	if err != nil {
		return err
	}
	m.directories = append(m.directories, directory)
	m.directoryDependencies = append(m.directoryDependencies, "nats")
	credentials := make([]string, 4)
	for i := range credentials {
		credentials[i], err = randomIdentity(24)
		if err != nil {
			return err
		}
	}
	fixture := NATSFixture{Image: natsImage, Publisher: NATSRole{UserPath: filepath.Join(directory, "publisher.user"), PasswordPath: filepath.Join(directory, "publisher.password")}, Subscriber: NATSRole{UserPath: filepath.Join(directory, "subscriber.user"), PasswordPath: filepath.Join(directory, "subscriber.password")}}
	for i, path := range []string{fixture.Publisher.UserPath, fixture.Publisher.PasswordPath, fixture.Subscriber.UserPath, fixture.Subscriber.PasswordPath} {
		if err := os.WriteFile(path, []byte(credentials[i]), 0600); err != nil {
			return err
		}
	}

	policy := NATSBrokerPolicy()
	authorization, err := policy.AuthorizationBlock(credentials[0], credentials[1], credentials[2], credentials[3])
	if err != nil {
		return err
	}
	configuration := fmt.Sprintf("port: 4222\nhttp: 8222\njetstream: false\nmax_payload: %d\nauthorization: %s\n", policy.MaxPayload, authorization)
	if err := os.WriteFile(filepath.Join(directory, "nats.conf"), []byte(configuration), 0600); err != nil {
		return err
	}
	name, err := dependencyContainerName("nats")
	if err != nil {
		return err
	}
	var port string
	err = m.publishContainer(ctx, "nats", name, natsImage, []int{4222, 8222}, func(bindings map[int]int) []string {
		arguments := append([]string{"run", "-d", "--name", name}, dependencyContainerLabels("nats", m.runID)...)
		return append(arguments, "-p", "127.0.0.1:"+strconv.Itoa(bindings[4222])+":4222", "-p", "127.0.0.1:"+strconv.Itoa(bindings[8222])+":8222", "-v", directory+":/fixture:ro", natsImage, "-c", "/fixture/nats.conf")
	}, func(bindings map[int]int) error {
		published, err := dockerPort(ctx, name, "4222/tcp")
		if err != nil {
			return err
		}
		if published != strconv.Itoa(bindings[4222]) {
			return errors.New("NATS published binding differs from reserved endpoint")
		}
		port = published
		return nil
	})
	if err != nil {
		return fmt.Errorf("start NATS dependency: %w", err)
	}
	fixture.Container = name
	fixture.Servers = []string{"nats://127.0.0.1:" + port}
	ready, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	for {
		if err := verifyNATSReady(fixture.Servers[0], credentials); err == nil {
			break
		}
		select {
		case <-ready.Done():
			return errors.New("NATS dependency did not become ready")
		case <-time.After(100 * time.Millisecond):
		}
	}
	data, err := json.Marshal(fixture)
	if err != nil {
		return err
	}
	path := filepath.Join(directory, "fixture.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		return err
	}
	m.environment = append(withoutEnvironmentVariable(m.environment, EnvNATSFixture), EnvNATSFixture+"="+path)
	identity, err := dockerImageDigest(ctx, natsImage)
	if err != nil {
		return err
	}
	version, err := dockerOutput(ctx, "exec", name, "nats-server", "--version")
	if err != nil {
		return err
	}
	m.evidence = append(m.evidence, DependencyEvidence{Name: "nats", Source: "runner-container", Identity: identity, Version: version, RunID: m.runID})
	return nil
}

func verifyNATSReady(server string, credentials []string) error {
	consumer, err := nats.Connect(server, nats.UserInfo(credentials[2], credentials[3]), nats.NoReconnect(), nats.Timeout(time.Second))
	if err != nil {
		return err
	}
	defer consumer.Close()
	sub, err := consumer.SubscribeSync("preview.v1.readiness.probe")
	if err != nil {
		return err
	}
	if err := consumer.FlushTimeout(time.Second); err != nil {
		return err
	}
	producer, err := nats.Connect(server, nats.UserInfo(credentials[0], credentials[1]), nats.NoReconnect(), nats.Timeout(time.Second))
	if err != nil {
		return err
	}
	defer producer.Close()
	if err := producer.Publish("preview.v1.readiness.probe", []byte("ready")); err != nil {
		return err
	}
	if err := producer.FlushTimeout(time.Second); err != nil {
		return err
	}
	message, err := sub.NextMsg(time.Second)
	if err != nil {
		return err
	}
	if string(message.Data) != "ready" {
		return errors.New("NATS readiness payload changed")
	}
	return nil
}
