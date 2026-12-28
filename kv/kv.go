package kv

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

type Op string

const (
	OpPut Op = "put"
	OpGet Op = "get"
)

const MaxCommandSize = 1 << 20 // 1 MiB of encoded JSON.

var (
	ErrInvalidCommand    = errors.New("kv: invalid command")
	ErrUnknownOp         = errors.New("kv: unknown operation")
	ErrRequestIDConflict = errors.New("kv: request ID reused with different command")
	ErrStaleRequest      = errors.New("kv: stale request ID")
	ErrCommandTooLarge   = errors.New("kv: command too large")
)

// Command is one operation submitted through Raft.
//
// Client contract: a client uses strictly increasing request IDs and has at most
// one unresolved request at a time. It may retry its latest request with the
// identical command, any number of times, until it gets a result; it must not
// send a newer request before then.
type Command struct {
	ClientID  uint64 `json:"client_id"`
	RequestID uint64 `json:"request_id"`
	Op        Op     `json:"op"`
	Key       string `json:"key"`
	Value     string `json:"value,omitempty"`
}

// Result is the deterministic result of applying a command.
type Result struct {
	Value string
	Found bool
}

type completedRequest struct {
	command Command
	result  Result
}

// StateMachine is deterministic when Apply is called serially in committed
// Raft log order.
//
// It retains exactly one completed request per client: the latest one, with its
// result, however many requests the client has made. This is a count of retained
// records, not a byte bound: actual memory depends on the in-memory
// representation of that command and result (Go strings, map overhead), the
// number of distinct clients is not bounded, and MaxCommandSize applies only to
// the encoded form where commands pass through MarshalCommand and
// UnmarshalCommand.
type StateMachine struct {
	values  map[string]string
	clients map[uint64]completedRequest // latest completed request per client
}

func NewStateMachine() *StateMachine {
	return &StateMachine{
		values:  make(map[string]string),
		clients: make(map[uint64]completedRequest),
	}
}

// MarshalCommand encodes a command for storage in a Raft log entry.
func MarshalCommand(cmd Command) ([]byte, error) {
	if err := validateCommand(cmd); err != nil {
		return nil, err
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	if len(data) > MaxCommandSize {
		return nil, ErrCommandTooLarge
	}
	return data, nil
}

// UnmarshalCommand decodes and validates a Raft log command.
func UnmarshalCommand(data []byte) (Command, error) {
	if len(data) > MaxCommandSize {
		return Command{}, ErrCommandTooLarge
	}

	var cmd Command

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&cmd); err != nil {
		return Command{}, fmt.Errorf("%w: %v", ErrInvalidCommand, err)
	}

	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		return Command{}, ErrInvalidCommand
	}

	if err := validateCommand(cmd); err != nil {
		return Command{}, err
	}
	return cmd, nil
}

// Apply applies one committed command, deduplicated per client against that
// client's latest completed request:
//
//   - same request ID, identical command: the original result is returned and
//     the operation is not executed again;
//   - same request ID, different command: ErrRequestIDConflict;
//   - older request ID: ErrStaleRequest;
//   - newer request ID: the operation is executed and replaces the retained
//     record.
//
// Only a successfully executed command changes state or advances the client's
// latest request ID; invalid, conflicting and stale commands leave the state
// machine untouched. The outcome depends only on the state and the command, so
// replaying the same log in order gives the same results everywhere.
func (sm *StateMachine) Apply(cmd Command) (Result, error) {
	if sm == nil {
		return Result{}, ErrInvalidCommand
	}
	if err := validateCommand(cmd); err != nil {
		return Result{}, err
	}

	if latest, exists := sm.clients[cmd.ClientID]; exists {
		switch {
		case cmd.RequestID == latest.command.RequestID:
			if latest.command != cmd {
				return Result{}, ErrRequestIDConflict
			}
			return latest.result, nil
		case cmd.RequestID < latest.command.RequestID:
			return Result{}, ErrStaleRequest
		}
	}

	var result Result
	switch cmd.Op {
	case OpPut:
		sm.values[cmd.Key] = cmd.Value
		result = Result{Value: cmd.Value, Found: true}

	case OpGet:
		value, found := sm.values[cmd.Key]
		result = Result{Value: value, Found: found}

	default:
		return Result{}, ErrUnknownOp
	}

	sm.clients[cmd.ClientID] = completedRequest{
		command: cmd,
		result:  result,
	}

	return result, nil
}

func validateCommand(cmd Command) error {
	if cmd.ClientID == 0 || cmd.RequestID == 0 || cmd.Key == "" {
		return ErrInvalidCommand
	}
	if cmd.Op != OpPut && cmd.Op != OpGet {
		return ErrUnknownOp
	}
	return nil
}
