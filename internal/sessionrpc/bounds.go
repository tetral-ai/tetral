package sessionrpc

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"time"
)

const (
	MaxInboundGRPCMessageBytes    = 64 * 1024
	MaxOutboundGRPCMessageBytes   = 64 * 1024
	MaxQueueLeaseGRPCMessageBytes = 4 * 1024 * 1024
	MaxTaskResultGRPCMessageBytes = 4 * 1024 * 1024
)

//go:embed transport-bounds.json
var transportBoundsJSON []byte

type transportBounds struct {
	MaxRuntimeCommandGRPCMessageBytes  int
	MaxAttachmentGRPCMessageBytes      int
	MaxAgentControllerGRPCMessageBytes int
	InternalClientKeepaliveTimeMs      int
	InternalClientKeepaliveTimeoutMs   int
}

var sharedBounds = decodeTransportBounds(transportBoundsJSON)

var (
	MaxRuntimeCommandGRPCMessageBytes  = sharedBounds.MaxRuntimeCommandGRPCMessageBytes
	MaxAttachmentGRPCMessageBytes      = sharedBounds.MaxAttachmentGRPCMessageBytes
	MaxAgentControllerGRPCMessageBytes = sharedBounds.MaxAgentControllerGRPCMessageBytes
	InternalClientKeepaliveTime        = time.Duration(sharedBounds.InternalClientKeepaliveTimeMs) * time.Millisecond
	InternalClientKeepaliveTimeout     = time.Duration(sharedBounds.InternalClientKeepaliveTimeoutMs) * time.Millisecond
)

func decodeTransportBounds(data []byte) transportBounds {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var bounds transportBounds
	if err := decoder.Decode(&bounds); err != nil {
		panic("transport-bounds.json does not decode into the shared transport bounds: " + err.Error())
	}
	for _, value := range []int{bounds.MaxRuntimeCommandGRPCMessageBytes, bounds.MaxAttachmentGRPCMessageBytes, bounds.MaxAgentControllerGRPCMessageBytes, bounds.InternalClientKeepaliveTimeMs, bounds.InternalClientKeepaliveTimeoutMs} {
		if value <= 0 {
			panic("transport-bounds.json leaves a shared transport bound unset or not positive")
		}
	}
	return bounds
}
