package worker

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/theakinwande/relay/internal/jobs"
)

type Handler func(ctx context.Context, job jobs.Job) error

type Registry struct {
	handlers map[string]Handler
}

func NewRegistry() *Registry {
	return &Registry{handlers: make(map[string]Handler)}
}

func (r *Registry) Register(taskName string, handler Handler) error {
	taskName = strings.TrimSpace(taskName)
	if taskName == "" {
		return errors.New("task name is required")
	}
	if handler == nil {
		return fmt.Errorf("handler for task %q is nil", taskName)
	}
	if _, exists := r.handlers[taskName]; exists {
		return fmt.Errorf("handler for task %q is already registered", taskName)
	}
	r.handlers[taskName] = handler
	return nil
}

func (r *Registry) Get(taskName string) (Handler, bool) {
	handler, ok := r.handlers[taskName]
	return handler, ok
}
