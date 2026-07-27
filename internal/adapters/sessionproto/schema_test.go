package sessionproto

import (
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestSchemaCoverage(t *testing.T) {
	tests := []struct {
		name     string
		message  protoreflect.MessageDescriptor
		oneof    string
		variants map[string]protoreflect.FieldNumber
	}{
		{name: "client envelope", message: File_internal_adapters_sessionproto_session_proto.Messages().ByName("ClientEnvelope"), oneof: "body", variants: map[string]protoreflect.FieldNumber{"hello": 10, "apply_command": 11, "write_pty": 12, "resize_pty": 13, "ping": 14, "disconnect": 15}},
		{name: "server envelope", message: File_internal_adapters_sessionproto_session_proto.Messages().ByName("ServerEnvelope"), oneof: "body", variants: map[string]protoreflect.FieldNumber{"welcome": 10, "error": 11, "command_result": 12, "snapshot_begin": 13, "snapshot_chunk": 14, "snapshot_end": 15, "pty_status": 16, "replay_begin": 17, "pty_output": 18, "replay_end": 19, "pty_exited": 20, "runtime_state": 21, "sync_complete": 22, "pong": 23, "busy": 24}},
		{name: "commands", message: File_internal_adapters_sessionproto_session_proto.Messages().ByName("ApplyCommand"), oneof: "command", variants: map[string]protoreflect.FieldNumber{"create_monitor": 10, "create_screen": 11, "activate_screen": 12, "remove_screen": 13, "remove_monitor": 14, "set_output_binding_hint": 15, "create_leaf": 16, "split_leaf": 17, "resize_split": 18, "set_focused_leaf": 19, "close_leaf": 20, "move_subtree": 21}},
		{name: "move destination", message: File_internal_adapters_sessionproto_session_proto.Messages().ByName("MoveSubtree"), oneof: "destination", variants: map[string]protoreflect.FieldNumber{"relative": 2, "empty_screen": 3}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.message == nil {
				t.Fatal("message is missing")
			}
			oneof := test.message.Oneofs().ByName(protoreflect.Name(test.oneof))
			if oneof == nil {
				t.Fatalf("oneof %q is missing", test.oneof)
			}
			if oneof.Fields().Len() != len(test.variants) {
				t.Fatalf("oneof variant count = %d, want %d", oneof.Fields().Len(), len(test.variants))
			}
			for variant, wantNumber := range test.variants {
				field := oneof.Fields().ByName(protoreflect.Name(variant))
				if field == nil {
					t.Errorf("oneof variant %q is missing", variant)
					continue
				}
				if got := field.Number(); got != wantNumber {
					t.Errorf("oneof variant %q field number = %d, want %d", variant, got, wantNumber)
				}
			}
		})
	}
}

func TestEnvelopeMetadataFieldNumbers(t *testing.T) {
	tests := []struct {
		message string
		field   string
		want    protoreflect.FieldNumber
	}{
		{message: "ClientEnvelope", field: "request_id", want: 1},
		{message: "ServerEnvelope", field: "response_to", want: 1},
		{message: "ServerEnvelope", field: "event_sequence", want: 2},
	}
	for _, test := range tests {
		t.Run(test.message+"/"+test.field, func(t *testing.T) {
			message := File_internal_adapters_sessionproto_session_proto.Messages().ByName(protoreflect.Name(test.message))
			if message == nil {
				t.Fatalf("message %q is missing", test.message)
			}
			field := message.Fields().ByName(protoreflect.Name(test.field))
			if field == nil {
				t.Fatalf("field %q is missing", test.field)
			}
			if got := field.Number(); got != test.want {
				t.Fatalf("field %q number = %d, want %d", test.field, got, test.want)
			}
		})
	}
}

func TestRuntimeStateFieldNumbers(t *testing.T) {
	tests := []struct {
		name     string
		want     protoreflect.FieldNumber
		wantKind protoreflect.Kind
	}{
		{name: "state", want: 1, wantKind: protoreflect.EnumKind},
		{name: "error_code", want: 2, wantKind: protoreflect.EnumKind},
		{name: "retry_after_millis", want: 3, wantKind: protoreflect.Uint64Kind},
		{name: "persistence_error_code", want: 4, wantKind: protoreflect.StringKind},
	}
	message := File_internal_adapters_sessionproto_session_proto.Messages().ByName("RuntimeState")
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			field := message.Fields().ByName(protoreflect.Name(test.name))
			if field == nil {
				t.Fatalf("field %q is missing", test.name)
			}
			if got := field.Number(); got != test.want {
				t.Fatalf("field %q number = %d, want %d", test.name, got, test.want)
			}
			if got := field.Kind(); got != test.wantKind {
				t.Fatalf("field %q kind = %s, want %s", test.name, got, test.wantKind)
			}
		})
	}
}

func TestRuntimeErrorCodeDescriptor(t *testing.T) {
	enum := File_internal_adapters_sessionproto_session_proto.Enums().ByName("RuntimeErrorCode")
	tests := []struct {
		name      string
		number    protoreflect.EnumNumber
		protoName string
	}{
		{name: "pty unavailable", number: 1, protoName: "PTY_UNAVAILABLE"},
		{name: "pty not found", number: 2, protoName: "PTY_NOT_FOUND"},
		{name: "runtime invariant", number: 3, protoName: "RUNTIME_INVARIANT"},
		{name: "runtime overflow", number: 4, protoName: "RUNTIME_OVERFLOW"},
		{name: "runtime recovery required", number: 5, protoName: "RUNTIME_RECOVERY_REQUIRED"},
		{name: "protocol violation", number: 6, protoName: "PROTOCOL_VIOLATION"},
		{name: "client busy", number: 7, protoName: "CLIENT_BUSY"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if enum == nil {
				t.Fatal("RuntimeErrorCode enum is missing")
			}
			value := enum.Values().ByNumber(test.number)
			if value == nil {
				t.Fatalf("RuntimeErrorCode value %d is missing", test.number)
			}
			if got := string(value.Name()); got != test.protoName {
				t.Fatalf("RuntimeErrorCode value %d name = %q, want %q", test.number, got, test.protoName)
			}
		})
	}
}
