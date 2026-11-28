package sessionrpc

const (
	MaxInboundGRPCMessageBytes        = 64 * 1024
	MaxOutboundGRPCMessageBytes       = 64 * 1024
	MaxRuntimeCommandGRPCMessageBytes = 4 * 1024 * 1024
	MaxQueueLeaseGRPCMessageBytes     = 4 * 1024 * 1024
	MaxTaskResultGRPCMessageBytes     = 4 * 1024 * 1024
	MaxAttachmentGRPCMessageBytes     = 32 * 1024 * 1024
	MaxBridgeAPIGRPCMessageBytes      = 64 * 1024 * 1024
)
