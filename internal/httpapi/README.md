# internal/httpapi

## Internal errors

`writeInternalError` (`errors.go`) answers `500 api_error` and records its cause
without deriving the public error type from it: an error that names a request
fault can be wrapped inside a failure of Engine's own.
