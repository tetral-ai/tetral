package runtimeinput

import "slices"

const (
	KindMachineMessage = "machine_message"
	KindDriveSync      = "drive_sync"

	MaxDeliveryTries = 10
	MaxEventRefs     = 512
)

type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

func NonStartingKinds() []string {
	return []string{KindMachineMessage, KindDriveSync}
}

func IsNonStarting(inputKind string) bool {
	return slices.Contains(NonStartingKinds(), inputKind)
}

const TaskNotificationPrefix = "task_notification:"

func TaskNotificationID(taskID string) string {
	if taskID == "" {
		return ""
	}
	return TaskNotificationPrefix + taskID
}
