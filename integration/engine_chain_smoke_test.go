package integration

import (
	"testing"
	"time"
)

func TestEngineChainSmoke(t *testing.T) {
	c := newEngineChain(t)
	c.init()
	key := c.createWorkspace("smoke")
	c.start()
	agent := c.createAgent(key, "smoke-agent")
	session := c.createSession(key, agent)
	c.sendMessage(key, session, "hello")
	c.eventually("the message accepted by runtime-1", 60*time.Second, func() (bool, string) {
		var status, runtime string
		err := c.admin.QueryRow(`SELECT i.status, coalesce(b.runtime_id,'') FROM session_runtime_inbox i LEFT JOIN session_runtime_bindings b ON b.session_id=i.session_id WHERE i.session_id=$1`, session).Scan(&status, &runtime)
		return err == nil && status == "accepted" && runtime == "runtime-1", status + " " + runtime + " " + errString(err)
	})
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
