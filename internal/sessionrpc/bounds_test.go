package sessionrpc

import (
	"testing"
)

func TestTransportFusesPinScopedMessageCapacity(t *testing.T) {
	if MaxInboundGRPCMessageBytes != 64*1024 || MaxOutboundGRPCMessageBytes != 64*1024 {
		t.Fatalf(
			"shared gRPC fuses = (%d, %d); want 64 KiB in both directions",
			MaxInboundGRPCMessageBytes,
			MaxOutboundGRPCMessageBytes,
		)
	}
	if MaxRuntimeCommandGRPCMessageBytes != 4*1024*1024 {
		t.Fatalf("runtime command gRPC fuse = %d; want 4 MiB", MaxRuntimeCommandGRPCMessageBytes)
	}
	if MaxQueueLeaseGRPCMessageBytes != 4*1024*1024 {
		t.Fatalf("queue Lease gRPC fuse = %d; want 4 MiB", MaxQueueLeaseGRPCMessageBytes)
	}
	if MaxAttachmentGRPCMessageBytes != 32*1024*1024 {
		t.Fatalf("RuntimeAPI gRPC fuse = %d; want 32 MiB", MaxAttachmentGRPCMessageBytes)
	}
	if MaxAgentControllerGRPCMessageBytes != 64*1024*1024 {
		t.Fatalf("RuntimeAPI API gRPC fuse = %d; want 64 MiB", MaxAgentControllerGRPCMessageBytes)
	}
	if MaxRuntimeCommandGRPCMessageBytes <= 2*1024*1024 {
		t.Fatalf("runtime command gRPC fuse = %d; must leave protobuf headroom above the 2 MiB payload fuse", MaxRuntimeCommandGRPCMessageBytes)
	}
}

func TestTransportBoundsFileThatLacksOrAddsABoundIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		data string
	}{
		{name: "a bound left out", data: `{"MaxRuntimeCommandGRPCMessageBytes": 4194304, "MaxAttachmentGRPCMessageBytes": 33554432, "MaxAgentControllerGRPCMessageBytes": 67108864, "InternalClientKeepaliveTimeMs": 30000}`},
		{name: "an unknown bound", data: `{"MaxRuntimeCommandGRPCMessageBytes": 4194304, "MaxAttachmentGRPCMessageBytes": 33554432, "MaxAgentControllerGRPCMessageBytes": 67108864, "InternalClientKeepaliveTimeMs": 30000, "InternalClientKeepaliveTimeoutMs": 10000, "MaxOtherGRPCMessageBytes": 1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("the file was accepted")
				}
			}()
			decodeTransportBounds([]byte(tc.data))
		})
	}
}
