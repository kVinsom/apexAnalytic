package ops

import (
	"encoding/json"
	"strings"
	"time"
)

type AlertReceipt struct {
	Received time.Time         `json:"received"`
	StartsAt time.Time         `json:"starts_at"`
	Status   string            `json:"status"`
	Alert    string            `json:"alert"`
	Severity string            `json:"severity"`
	Labels   map[string]string `json:"labels"`
}

func HasFiringReceipt(history, name, instance string, after time.Time) bool {
	for line := range strings.SplitSeq(history, "\n") {
		var receipt AlertReceipt
		if json.Unmarshal([]byte(line), &receipt) == nil &&
			receipt.Alert == name && receipt.Labels["instance"] == instance &&
			receipt.Status == "firing" && !receipt.Received.Before(after) &&
			!receipt.StartsAt.Before(after) && !receipt.StartsAt.After(receipt.Received) {
			return true
		}
	}
	return false
}
