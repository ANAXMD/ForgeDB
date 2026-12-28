package kv

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestPutAndGet(t *testing.T) {
	sm := NewStateMachine()

	put := Command{
		ClientID:  1,
		RequestID: 1,
		Op:        OpPut,
		Key:       "name",
		Value:     "ForgeDB",
	}
	got, err := sm.Apply(put)
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if got.Value != "ForgeDB" || !got.Found {
		t.Fatalf("Put result = %+v, want ForgeDB and Found=true", got)
	}

	get, err := sm.Apply(Command{
		ClientID:  1,
		RequestID: 2,
		Op:        OpGet,
		Key:       "name",
	})
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if get.Value != "ForgeDB" || !get.Found {
		t.Fatalf("Get result = %+v, want ForgeDB and Found=true", get)
	}
}

func TestGetMissingKey(t *testing.T) {
	sm := NewStateMachine()

	got, err := sm.Apply(Command{
		ClientID:  1,
		RequestID: 1,
		Op:        OpGet,
		Key:       "missing",
	})
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Found || got.Value != "" {
		t.Fatalf("Get result = %+v, want empty value and Found=false", got)
	}
}

func TestPutOverwritesExistingValue(t *testing.T) {
	sm := NewStateMachine()

	for i, value := range []string{"first", "second"} {
		_, err := sm.Apply(Command{
			ClientID:  1,
			RequestID: uint64(i + 1),
			Op:        OpPut,
			Key:       "key",
			Value:     value,
		})
		if err != nil {
			t.Fatalf("Put %q failed: %v", value, err)
		}
	}

	got, err := sm.Apply(Command{
		ClientID:  1,
		RequestID: 3,
		Op:        OpGet,
		Key:       "key",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Value != "second" || !got.Found {
		t.Fatalf("Get result = %+v, want second", got)
	}
}

func TestEmptyValueIsValid(t *testing.T) {
	sm := NewStateMachine()

	_, err := sm.Apply(Command{
		ClientID:  1,
		RequestID: 1,
		Op:        OpPut,
		Key:       "key",
		Value:     "",
	})
	if err != nil {
		t.Fatalf("Put empty value failed: %v", err)
	}

	got, err := sm.Apply(Command{
		ClientID:  1,
		RequestID: 2,
		Op:        OpGet,
		Key:       "key",
	})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Found || got.Value != "" {
		t.Fatalf("Get result = %+v, want Found=true with empty value", got)
	}
}

func TestMarshalUnmarshalCommand(t *testing.T) {
	want := Command{
		ClientID:  1,
		RequestID: 42,
		Op:        OpPut,
		Key:       "language",
		Value:     "Go",
	}

	data, err := MarshalCommand(want)
	if err != nil {
		t.Fatalf("MarshalCommand failed: %v", err)
	}

	got, err := UnmarshalCommand(data)
	if err != nil {
		t.Fatalf("UnmarshalCommand failed: %v", err)
	}
	if got != want {
		t.Fatalf("round trip = %+v, want %+v", got, want)
	}
}

func TestCommandSizeLimit(t *testing.T) {
	cmd := Command{
		ClientID:  1,
		RequestID: 1,
		Op:        OpPut,
		Key:       "k",
		Value:     "x",
	}

	oneByte, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	valueBytes := MaxCommandSize - (len(oneByte) - len(cmd.Value))
	cmd.Value = strings.Repeat("x", valueBytes)

	data, err := MarshalCommand(cmd)
	if err != nil {
		t.Fatalf("MarshalCommand at exact limit: %v", err)
	}
	if len(data) != MaxCommandSize {
		t.Fatalf("encoded size = %d, want %d", len(data), MaxCommandSize)
	}
	if got, err := UnmarshalCommand(data); err != nil || got != cmd {
		t.Fatalf("UnmarshalCommand at exact limit = (%+v, %v), want command and nil", got, err)
	}
	oversizedEncoded := append(append([]byte(nil), data...), ' ')
	if _, err := UnmarshalCommand(oversizedEncoded); !errors.Is(err, ErrCommandTooLarge) {
		t.Fatalf("UnmarshalCommand one byte over limit = %v, want ErrCommandTooLarge", err)
	}

	cmd.Value += "x"
	if data, err := MarshalCommand(cmd); !errors.Is(err, ErrCommandTooLarge) || data != nil {
		t.Fatalf("MarshalCommand over limit = (%d bytes, %v), want (nil, ErrCommandTooLarge)", len(data), err)
	}
}

func TestUnmarshalRejectsOversizedInputBeforeDecoding(t *testing.T) {
	data := []byte(strings.Repeat(" ", MaxCommandSize+1))
	if _, err := UnmarshalCommand(data); !errors.Is(err, ErrCommandTooLarge) {
		t.Fatalf("UnmarshalCommand error = %v, want ErrCommandTooLarge", err)
	}
}

func TestUnmarshalRejectsMalformedCommands(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{"invalid JSON", `{"request_id":`},
		{"unknown field", `{"request_id":1,"op":"get","key":"x","extra":true}`},
		{"trailing JSON", `{"request_id":1,"op":"get","key":"x"} {}`},
		{"zero request ID", `{"request_id":0,"op":"get","key":"x"}`},
		{"empty key", `{"request_id":1,"op":"get","key":""}`},
		{"unknown operation", `{"request_id":1,"op":"delete","key":"x"}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := UnmarshalCommand([]byte(tt.data))
			if err == nil {
				t.Fatal("expected command to be rejected")
			}
		})
	}
}

func TestApplyRejectsInvalidCommandWithoutMutation(t *testing.T) {
	sm := NewStateMachine()

	_, err := sm.Apply(Command{
		ClientID:  1,
		RequestID: 0,
		Op:        OpPut,
		Key:       "key",
		Value:     "bad",
	})
	if !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("error = %v, want ErrInvalidCommand", err)
	}

	got, err := sm.Apply(Command{
		ClientID:  1,
		RequestID: 1,
		Op:        OpGet,
		Key:       "key",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Found {
		t.Fatalf("invalid Put changed state: %+v", got)
	}
}

func TestStateMachinesAreIndependent(t *testing.T) {
	first := NewStateMachine()
	second := NewStateMachine()

	_, err := first.Apply(Command{
		ClientID:  1,
		RequestID: 1,
		Op:        OpPut,
		Key:       "key",
		Value:     "first",
	})
	if err != nil {
		t.Fatal(err)
	}

	got, err := second.Apply(Command{
		ClientID:  1,
		RequestID: 1,
		Op:        OpGet,
		Key:       "key",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Found {
		t.Fatalf("second state machine unexpectedly contains first's data: %+v", got)
	}
}

// A retry of a client's latest request returns the original result and does not
// execute again, even after other clients changed the key in between.
func TestDuplicatePutDoesNotApplyTwice(t *testing.T) {
	sm := NewStateMachine()
	first := Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "key", Value: "first"}

	original, err := sm.Apply(first)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sm.Apply(Command{ClientID: 2, RequestID: 1, Op: OpPut, Key: "key", Value: "second"}); err != nil {
		t.Fatal(err)
	}

	retry, err := sm.Apply(first)
	if err != nil {
		t.Fatalf("retry failed: %v", err)
	}
	if retry != original {
		t.Fatalf("retry result = %+v, want original %+v", retry, original)
	}

	current, err := sm.Apply(Command{ClientID: 3, RequestID: 1, Op: OpGet, Key: "key"})
	if err != nil {
		t.Fatal(err)
	}
	if current.Value != "second" || !current.Found {
		t.Fatalf("retry reapplied the Put: current value = %+v", current)
	}
}

func TestDuplicateGetReturnsOriginalResult(t *testing.T) {
	sm := NewStateMachine()
	get := Command{ClientID: 1, RequestID: 1, Op: OpGet, Key: "key"}

	first, err := sm.Apply(get)
	if err != nil {
		t.Fatal(err)
	}
	if first.Found {
		t.Fatalf("initial Get = %+v, want missing key", first)
	}

	if _, err := sm.Apply(Command{ClientID: 2, RequestID: 1, Op: OpPut, Key: "key", Value: "later"}); err != nil {
		t.Fatal(err)
	}

	retry, err := sm.Apply(get)
	if err != nil {
		t.Fatal(err)
	}
	if retry != first {
		t.Fatalf("retry result = %+v, want original %+v", retry, first)
	}
}

func mustApply(t *testing.T, sm *StateMachine, cmd Command) Result {
	t.Helper()
	r, err := sm.Apply(cmd)
	if err != nil {
		t.Fatalf("Apply(%+v): %v", cmd, err)
	}
	return r
}

func valueOf(t *testing.T, sm *StateMachine, client, request uint64, key string) Result {
	t.Helper()
	return mustApply(t, sm, Command{ClientID: client, RequestID: request, Op: OpGet, Key: key})
}

func TestRetryOfLatestRequestIsRepeatable(t *testing.T) {
	sm := NewStateMachine()
	put := Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "k", Value: "v"}
	want := mustApply(t, sm, put)
	for i := 0; i < 5; i++ {
		if got := mustApply(t, sm, put); got != want {
			t.Fatalf("retry %d = %+v, want %+v", i, got, want)
		}
	}
}

func TestOlderRequestIDIsStaleAndChangesNothing(t *testing.T) {
	sm := NewStateMachine()
	old := Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "k", Value: "old"}
	latest := Command{ClientID: 1, RequestID: 2, Op: OpPut, Key: "k", Value: "new"}
	mustApply(t, sm, old)
	want := mustApply(t, sm, latest)

	// The same command as before, and a different command with an older ID: both
	// stale (not "conflict": the ID is not the latest one).
	for _, cmd := range []Command{
		old,
		{ClientID: 1, RequestID: 1, Op: OpPut, Key: "k", Value: "something else"},
	} {
		if r, err := sm.Apply(cmd); !errors.Is(err, ErrStaleRequest) || r != (Result{}) {
			t.Fatalf("Apply(%+v) = (%+v, %v), want ErrStaleRequest", cmd, r, err)
		}
	}

	if got := valueOf(t, sm, 2, 1, "k"); got.Value != "new" {
		t.Fatalf("a stale request changed the state: %+v", got)
	}
	if got := mustApply(t, sm, latest); got != want {
		t.Fatalf("latest record was disturbed by stale requests: %+v, want %+v", got, want)
	}
}

func TestNewerRequestIDReplacesRetainedRecord(t *testing.T) {
	sm := NewStateMachine()
	mustApply(t, sm, Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "k", Value: "a"})
	second := Command{ClientID: 1, RequestID: 2, Op: OpPut, Key: "k", Value: "b"}
	mustApply(t, sm, second)

	// Request 1's record is gone: only request 2 is retained.
	if _, err := sm.Apply(Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "k", Value: "a"}); !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("request 1 after request 2: err = %v, want ErrStaleRequest", err)
	}
	mustApply(t, sm, second) // request 2 is still a valid retry

	// IDs only have to increase; gaps are fine.
	if got := mustApply(t, sm, Command{ClientID: 1, RequestID: 9, Op: OpGet, Key: "k"}); got.Value != "b" {
		t.Fatalf("Get after a gap = %+v", got)
	}
	if _, err := sm.Apply(second); !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("request 2 after request 9: err = %v, want ErrStaleRequest", err)
	}
}

// Failed, conflicting and stale commands must not advance or alter the client's
// latest request.
func TestRejectedCommandsDoNotAdvanceLatestRequest(t *testing.T) {
	sm := NewStateMachine()
	first := Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "k", Value: "v"}
	want := mustApply(t, sm, first)

	for name, bad := range map[string]Command{
		"empty key":    {ClientID: 1, RequestID: 5, Op: OpPut, Key: "", Value: "x"},
		"unknown op":   {ClientID: 1, RequestID: 6, Op: Op("delete"), Key: "k"},
		"zero request": {ClientID: 1, RequestID: 0, Op: OpGet, Key: "k"},
		"conflict":     {ClientID: 1, RequestID: 1, Op: OpPut, Key: "k", Value: "other"},
	} {
		if _, err := sm.Apply(bad); err == nil {
			t.Fatalf("%s: expected an error", name)
		}
	}

	// Request 2 is still the next valid ID, and request 1 is still retained.
	if got := mustApply(t, sm, first); got != want {
		t.Fatalf("retained record changed: %+v, want %+v", got, want)
	}
	if got := valueOf(t, sm, 1, 2, "k"); got.Value != "v" {
		t.Fatalf("Get = %+v", got)
	}
}

func TestClientsAreIndependent(t *testing.T) {
	sm := NewStateMachine()
	mustApply(t, sm, Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "a", Value: "1"})
	mustApply(t, sm, Command{ClientID: 1, RequestID: 2, Op: OpPut, Key: "a", Value: "2"})

	// Client 2 starts at request 1 although client 1 is at 2: not stale.
	c2 := Command{ClientID: 2, RequestID: 1, Op: OpPut, Key: "b", Value: "x"}
	want := mustApply(t, sm, c2)

	// A stale request from client 1 does not disturb client 2, and vice versa.
	if _, err := sm.Apply(Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "a", Value: "1"}); !errors.Is(err, ErrStaleRequest) {
		t.Fatalf("err = %v, want ErrStaleRequest", err)
	}
	if got := mustApply(t, sm, c2); got != want {
		t.Fatalf("client 2's record was disturbed: %+v", got)
	}
	mustApply(t, sm, Command{ClientID: 2, RequestID: 2, Op: OpGet, Key: "b"})
	if got := mustApply(t, sm, Command{ClientID: 1, RequestID: 2, Op: OpPut, Key: "a", Value: "2"}); got.Value != "2" {
		t.Fatalf("client 1's latest request lost: %+v", got)
	}
}

// The deduplication state is one record per client however many requests it has
// made: memory does not grow with the request count.
func TestRetainsOneRecordPerClient(t *testing.T) {
	sm := NewStateMachine()
	for i := uint64(1); i <= 1000; i++ {
		for client := uint64(1); client <= 3; client++ {
			mustApply(t, sm, Command{ClientID: client, RequestID: i, Op: OpPut, Key: "k", Value: "v"})
		}
	}
	if len(sm.clients) != 3 {
		t.Fatalf("retained %d records for 3 clients", len(sm.clients))
	}
	for client, rec := range sm.clients {
		if rec.command.RequestID != 1000 {
			t.Fatalf("client %d retains request %d, want 1000", client, rec.command.RequestID)
		}
	}
}

// Replay: applying the committed log in order is deterministic, including when a
// client's retry was committed more than once, and the log goes through the same
// encoding as a Raft entry.
func replayLog() []Command {
	return []Command{
		{ClientID: 1, RequestID: 1, Op: OpPut, Key: "a", Value: "1"},
		{ClientID: 2, RequestID: 1, Op: OpPut, Key: "a", Value: "2"},
		{ClientID: 1, RequestID: 1, Op: OpPut, Key: "a", Value: "1"}, // retry committed again
		{ClientID: 1, RequestID: 2, Op: OpGet, Key: "a"},
		{ClientID: 2, RequestID: 1, Op: OpPut, Key: "a", Value: "2"}, // retry
		{ClientID: 2, RequestID: 2, Op: OpPut, Key: "b", Value: "3"},
		{ClientID: 1, RequestID: 2, Op: OpGet, Key: "a"}, // retry
		{ClientID: 1, RequestID: 3, Op: OpGet, Key: "b"},
	}
}

type outcome struct {
	res Result
	err error
}

func applyLog(t *testing.T, sm *StateMachine, log []Command) []outcome {
	t.Helper()
	var out []outcome
	for _, c := range log {
		data, err := MarshalCommand(c)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := UnmarshalCommand(data)
		if err != nil {
			t.Fatal(err)
		}
		r, err := sm.Apply(decoded)
		out = append(out, outcome{r, err})
	}
	return out
}

func TestReplayIsDeterministicAndDeduplicates(t *testing.T) {
	log := replayLog()
	a, b := NewStateMachine(), NewStateMachine()
	outA, outB := applyLog(t, a, log), applyLog(t, b, log)
	for i := range log {
		if outA[i] != outB[i] {
			t.Fatalf("entry %d: replicas disagree: %+v vs %+v", i, outA[i], outB[i])
		}
		if outA[i].err != nil {
			t.Fatalf("entry %d: unexpected error %v", i, outA[i].err)
		}
	}
	// Each committed retry returned its original result.
	if outA[2] != outA[0] || outA[4] != outA[1] || outA[6] != outA[3] {
		t.Fatalf("retries did not return the original results: %+v", outA)
	}
	// Client 1's request 2 (a Get) saw client 2's Put, executed once.
	if got := outA[3].res; got.Value != "2" || !got.Found {
		t.Fatalf("Get = %+v, want value 2", got)
	}
	if !equalMachines(a, b) {
		t.Fatal("replicas ended in different states")
	}
}

// A replica that applies the log incrementally, and a node that rebuilds from the
// start of the log (new leader, restart), reach the same state.
func TestReplayFromScratchMatchesIncrementalApply(t *testing.T) {
	log := replayLog()
	for cut := 0; cut <= len(log); cut++ {
		incremental := NewStateMachine()
		applyLog(t, incremental, log[:cut])
		applyLog(t, incremental, log[cut:])

		scratch := NewStateMachine()
		applyLog(t, scratch, log)
		if !equalMachines(incremental, scratch) {
			t.Fatalf("cut %d: states differ", cut)
		}
	}
}

// Replaying the whole log into a machine that already applied it is not
// idempotent for entries that are no longer a client's latest: they are stale and
// change nothing. The latest entry of each client still returns its cached result.
func TestReplayIntoAppliedMachineChangesNothing(t *testing.T) {
	log := replayLog()
	sm := NewStateMachine()
	applyLog(t, sm, log)
	before := snapshotOf(sm)

	again := applyLog(t, sm, log)
	for i, o := range again {
		if o.err != nil && !errors.Is(o.err, ErrStaleRequest) {
			t.Fatalf("entry %d: unexpected error %v", i, o.err)
		}
	}
	if !equalSnapshots(before, snapshotOf(sm)) {
		t.Fatal("replaying into an applied machine changed its state")
	}
}

type snapshot struct {
	values  map[string]string
	clients map[uint64]completedRequest
}

func snapshotOf(sm *StateMachine) snapshot {
	s := snapshot{values: map[string]string{}, clients: map[uint64]completedRequest{}}
	for k, v := range sm.values {
		s.values[k] = v
	}
	for k, v := range sm.clients {
		s.clients[k] = v
	}
	return s
}

func equalSnapshots(a, b snapshot) bool {
	if len(a.values) != len(b.values) || len(a.clients) != len(b.clients) {
		return false
	}
	for k, v := range a.values {
		if b.values[k] != v {
			return false
		}
	}
	for k, v := range a.clients {
		if b.clients[k] != v {
			return false
		}
	}
	return true
}

func equalMachines(a, b *StateMachine) bool { return equalSnapshots(snapshotOf(a), snapshotOf(b)) }

func TestRequestIDsAreScopedToClient(t *testing.T) {
	sm := NewStateMachine()

	for _, cmd := range []Command{
		{ClientID: 1, RequestID: 1, Op: OpPut, Key: "one", Value: "first"},
		{ClientID: 2, RequestID: 1, Op: OpPut, Key: "two", Value: "second"},
	} {
		if _, err := sm.Apply(cmd); err != nil {
			t.Fatalf("Apply(%+v): %v", cmd, err)
		}
	}
}

func TestReusingRequestIDForDifferentCommandIsRejected(t *testing.T) {
	sm := NewStateMachine()
	first := Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "key", Value: "first"}
	if _, err := sm.Apply(first); err != nil {
		t.Fatal(err)
	}

	conflict := Command{ClientID: 1, RequestID: 1, Op: OpPut, Key: "key", Value: "different"}
	if _, err := sm.Apply(conflict); !errors.Is(err, ErrRequestIDConflict) {
		t.Fatalf("error = %v, want ErrRequestIDConflict", err)
	}
}
