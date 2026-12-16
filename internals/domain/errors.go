package domain

import "errors"

var (
	ErrNotFound            = errors.New("resource not found")
	ErrUnauthorized        = errors.New("authentication required")
	ErrForbidden           = errors.New("insufficient permissions")
	ErrConflict            = errors.New("resource conflict")
	ErrSoldOut             = errors.New("requested seats are no longer available")
	ErrInvalidBookingState = errors.New("booking cannot be modified in its current state")
	ErrBookingExpired      = errors.New("booking hold has expired")
	ErrEventAlreadyStarted = errors.New("event has already been started or ended")
	ErrDuplicateRequest    = errors.New("duplicate idompotent request in progress")
	ErrInvalidInput        = errors.New("invalid request payload")
)
