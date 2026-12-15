package integration

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestAThreadThatLeftMemoryAfterItsIdleTimeIsReadAgainForItsNextMessageByTheSameRuntimeProcessAndUnderNoRecovery(t *testing.T) {
	besideOtherTests(t)
	v := newConversation(t, threadLeavesMemoryAfterASecond, memoryIsSweptFiveTimesASecond)
	c := v.c
	session := c.createSession(v.key, v.agent)
	process := c.pid("runtime-1")
	v.provider.answers("first", "the first words", "the first reply")
	c.sendMessage(v.key, session, "the first words")
	v.provider.reached("first", "finished", 30*time.Second)
	c.awaitIdle(v.key, session, 1)
	loads := c.contextLoads()
	if loads != 1 {
		t.Fatalf("the thread was read %d times for its first turn; want once", loads)
	}

	c.awaitNoThreadInMemory()
	stands := func(when string) {
		t.Helper()
		if now := c.pid("runtime-1"); now != process || !processAlive(process) {
			t.Fatalf("%s the Runtime's process is %d, alive=%t; want the process %d that ran the first turn, still alive", when, now, processAlive(process), process)
		}
		if registered := c.count(`SELECT count(*) FROM runtime_processes`); registered != 1 {
			t.Fatalf("%s %d Runtime processes have registered; want the one", when, registered)
		}
	}
	stands("with its thread out of memory")
	if rests := c.threadRests(session); !strings.HasPrefix(rests, "idle stop=end_turn run=false") || !strings.HasSuffix(rests, "recovery=false") {
		t.Fatalf("out of memory the thread rests as %q; want idle after its turn and under no recovery", rests)
	}

	v.provider.answers("second", "the next words", "the second reply")
	c.sendMessage(v.key, session, "the next words")
	asked := v.provider.reached("second", "finished", 30*time.Second).asked(t)
	if want := []string{"user: the first words", "assistant: the first reply", "user: the next words"}; !reflect.DeepEqual(asked.history, want) {
		t.Fatalf("read again, the thread asked the model with %q; want %q", asked.history, want)
	}
	c.awaitTranscript(v.key, session, 30*time.Second, append(append([]string{"session.thread_created"}, answered("the first words", "the first reply")...), answered("the next words", "the second reply")...)...)
	if loaded := c.contextLoads(); loaded != loads+1 {
		t.Fatalf("the thread was read %d times for its next message; want once, since it had left memory", loaded-loads)
	}
	stands("after the next turn")
	if rests := c.threadRests(session); !strings.HasSuffix(rests, "recovery=false") {
		t.Fatalf("after the next turn the thread rests as %q; want no recovery", rests)
	}
}
