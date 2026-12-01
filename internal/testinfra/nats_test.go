package testinfra

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestNATSRolePermissionsThroughActualBroker(t *testing.T) {
	fixture, err := LoadNATSFixture()
	if err != nil {
		t.Fatal(err)
	}
	connect := func(role NATSRole) (*nats.Conn, chan error) {
		user, err := os.ReadFile(role.UserPath)
		if err != nil {
			t.Fatal("read NATS role user")
		}
		password, err := os.ReadFile(role.PasswordPath)
		if err != nil {
			t.Fatal("read NATS role password")
		}
		denied := make(chan error, 4)
		connection, err := nats.Connect(fixture.Servers[0], nats.UserInfo(string(user), string(password)), nats.NoReconnect(), nats.Timeout(time.Second), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			select {
			case denied <- err:
			default:
			}
		}))
		if err != nil {
			t.Fatal("connect NATS authorized role")
		}
		t.Cleanup(connection.Close)
		return connection, denied
	}
	producer, publishErrors := connect(fixture.Publisher)
	consumer, subscribeErrors := connect(fixture.Subscriber)
	sub, err := consumer.SubscribeSync("preview.v1.acl.test")
	if err != nil {
		t.Fatal(err)
	}
	if err := consumer.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	check := func(marker string) {
		if err := producer.Publish("preview.v1.acl.test", []byte(marker)); err != nil {
			t.Fatal(err)
		}
		if err := producer.FlushTimeout(time.Second); err != nil {
			t.Fatal(err)
		}
		message, err := sub.NextMsg(time.Second)
		if err != nil || string(message.Data) != marker {
			t.Fatal("authorized positive control did not arrive in order")
		}
	}
	check("before")
	if _, err := producer.SubscribeSync("preview.v1.acl.test"); err != nil {
		t.Fatal(err)
	}
	if err := producer.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	awaitDenied := func(ch <-chan error) {
		select {
		case err := <-ch:
			if !errors.Is(err, nats.ErrPermissionViolation) {
				t.Fatal("broker rejection was not a subject permission denial")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("broker did not reject unauthorized operation")
		}
	}
	awaitDenied(publishErrors)
	if err := consumer.Publish("preview.v1.acl.test", []byte("unauthorized")); err != nil {
		t.Fatal(err)
	}
	if err := consumer.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	awaitDenied(subscribeErrors)
	check("after")
}

func TestNATSBrokerPolicyBlocksKeepWildcardsAndFixtureFiles(t *testing.T) {
	policy := NATSBrokerPolicy()
	authorization, err := policy.AuthorizationBlock("publisher-user", "publisher-password", "subscriber-user", "subscriber-password")
	if err != nil {
		t.Fatal(err)
	}

	if !strings.Contains(authorization, `"preview.v1.>"`) {
		t.Fatalf("authorization does not keep subject wildcards literal: %s", authorization)
	}
	var granted struct {
		Users []struct {
			User, Password string
			Permissions    map[string]any
		}
	}
	if err := json.Unmarshal([]byte(authorization), &granted); err != nil || len(granted.Users) != 2 ||
		granted.Users[0].User != "publisher-user" || granted.Users[0].Password != "publisher-password" || !reflect.DeepEqual(granted.Users[0].Permissions, policy.PublisherPermissions) ||
		granted.Users[1].User != "subscriber-user" || granted.Users[1].Password != "subscriber-password" || !reflect.DeepEqual(granted.Users[1].Permissions, policy.SubscriberPermissions) {
		t.Fatalf("fixture credentials lost their release role: %s", authorization)
	}
	route, err := policy.RouteTLSBlock(NATSFiles{CAPath: "/fixture/ca.crt", CertPath: "/fixture/route.crt", KeyPath: "/fixture/route.key"})
	if err != nil {
		t.Fatal(err)
	}
	var routeTLS map[string]any
	if err := json.Unmarshal([]byte(route), &routeTLS); err != nil || routeTLS["verify"] != true || routeTLS["cert_file"] != "/fixture/route.crt" || routeTLS["key_file"] != "/fixture/route.key" || routeTLS["ca_file"] != "/fixture/ca.crt" {
		t.Fatalf("route TLS lost release options or fixture files: %s", route)
	}
}
