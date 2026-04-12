package models

import (
	"errors"
	"time"
)

// ErrMessageNotFound is returned when a message at a requested offset does not exist.
var ErrMessageNotFound = errors.New("message not found")

// Message is a single record stored in a broker partition log.
// Payload is raw bytes; callers use Attributes["content-type"] to interpret it.
type Message struct {
	MessageID string `json:"message_id"`
	QueueName string `json:"queue_name"`
	Partition int    `json:"partition"`
	// Offset is the monotonically increasing position of this message within its partition.
	Offset      int64             `json:"offset"`
	Key         string            `json:"key"`          // optional routing key; used to pin a message to a partition
	Payload     []byte            `json:"payload"`      // arbitrary bytes; base64-encoded in JSON responses
	Attributes  map[string]string `json:"attributes"`   // producer-supplied key-value metadata
	PublishedAt time.Time         `json:"published_at"` // wall-clock time the broker appended the record
	// DeliveryAttempts is incremented each time the message is delivered to a consumer
	// without a subsequent ACK. Once it exceeds the queue's max-delivery limit the message
	// is routed to the DLQ.
	DeliveryAttempts int `json:"delivery_attempts"`
}
