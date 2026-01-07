package store

type InsufficientBalanceError struct {
	message string
}

func (e *InsufficientBalanceError) Error() string {
	return e.message
}
