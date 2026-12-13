package auth

type AuthenticationError struct {
	Message string
}

func (e *AuthenticationError) Error() string { return e.Message }

type ValidationError struct {
	Message string
}

func (e *ValidationError) Error() string { return e.Message }

type NotFoundError struct {
	Message string
}

func (e *NotFoundError) Error() string { return e.Message }

type GeneratorError struct {
	Reason string
}

func (e *GeneratorError) Error() string {
	return "auth: API key generator failed: " + e.Reason
}

type LimitError struct {
	Message           string
	RetryAfterSeconds int
}

func (e *LimitError) Error() string { return e.Message }
