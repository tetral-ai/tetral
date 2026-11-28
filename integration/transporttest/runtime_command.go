package transporttest

import (
	"fmt"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/tetral-ai/tetral/internal/sessionrpc"
)

func RuntimeCommandsTheSenderSends(commands ...proto.Message) error {
	for _, command := range commands {
		if command == nil || reflect.ValueOf(command).IsNil() {
			continue
		}
		if size := proto.Size(command); size > sessionrpc.MaxRuntimeCommandGRPCMessageBytes {
			return fmt.Errorf("holds %d bytes; Job Runner's sender refuses a command above %d, so no Runtime accepts it", size, sessionrpc.MaxRuntimeCommandGRPCMessageBytes)
		}
	}
	return nil
}
