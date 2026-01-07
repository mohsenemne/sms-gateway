package store

type MessageStatus string
type MessageLane int

const (
	LaneExpress MessageLane = 0
	LaneNormal  MessageLane = 1

	StatusCreated   MessageStatus = "CREATED"
	StatusQueued    MessageStatus = "QUEUED"
	StatusSending   MessageStatus = "SENDING"
	StatusSent      MessageStatus = "SENT"
	StatusDelivered MessageStatus = "DELIVERED"
	StatusFailed    MessageStatus = "FAILED"
)
