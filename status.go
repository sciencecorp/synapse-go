package synapse

import (
	"fmt"

	pb "github.com/sciencecorp/synapse-go/synapsepb"
)

// DeviceError reports that the device answered a call with a status other
// than kOk. Transport failures are returned as gRPC status errors instead.
type DeviceError struct {
	Code    pb.StatusCode
	Message string
}

func (e *DeviceError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("device returned %s", e.Code)
	}
	return fmt.Sprintf("device returned %s: %s", e.Code, e.Message)
}

func checkStatus(status *pb.Status) (*pb.Status, error) {
	if status.GetCode() != pb.StatusCode_kOk {
		return status, &DeviceError{Code: status.GetCode(), Message: status.GetMessage()}
	}
	return status, nil
}
