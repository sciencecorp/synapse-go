package synapse

import (
	"fmt"
	"strconv"
	"strings"
)

// DecodeSynapseVersion turns DeviceInfo.synapse_version into "major.minor.patch".
//
// The major version is in bits 31-24, the minor in bits 23-16 and the patch in
// bits 15-0.
func DecodeSynapseVersion(v uint32) string {
	return fmt.Sprintf("%d.%d.%d", v>>24&0xff, v>>16&0xff, v&0xffff)
}

// EncodeSynapseVersion is the inverse of DecodeSynapseVersion.
func EncodeSynapseVersion(version string) (uint32, error) {
	parts := strings.Split(version, ".")
	if len(parts) != 3 {
		return 0, fmt.Errorf("synapse: version %q is not major.minor.patch", version)
	}
	limits := [3]uint64{0xff, 0xff, 0xffff}
	var n [3]uint32
	for i, part := range parts {
		value, err := strconv.ParseUint(part, 10, 32)
		if err != nil || value > limits[i] {
			return 0, fmt.Errorf("synapse: version %q is not major.minor.patch", version)
		}
		n[i] = uint32(value)
	}
	return n[0]<<24 | n[1]<<16 | n[2], nil
}

// DecodeFirmwareVersion turns DeviceInfo.firmware_version into a string such
// as "2.5.0".
//
// The top byte names the device generation (1 or 2), followed by one byte each
// of major, minor and patch. Older firmware put a git hash in this field;
// a value without a known generation byte is returned as that hash, in hex.
func DecodeFirmwareVersion(v uint32) string {
	if generation := v >> 24 & 0xff; generation != 1 && generation != 2 {
		return fmt.Sprintf("%x", v)
	}
	return fmt.Sprintf("%d.%d.%d", v>>16&0xff, v>>8&0xff, v&0xff)
}

// APIOutdated reports whether a device with the given DeviceInfo.synapse_version
// runs an older Synapse API than this module was generated from. A device that
// reports no version (0), as the simulator does, is not flagged.
func APIOutdated(deviceVersion uint32) bool {
	client, err := EncodeSynapseVersion(APIVersion)
	if err != nil {
		return false
	}
	return deviceVersion > 0 && deviceVersion < client
}
