package a2a

import (
	"context"
	"encoding/json"
	"errors"
)

var ErrBusy = errors.New("a2a: HTTP status 429")

// Limit bounds in-flight invocations of a skill, including any waiting on
// internal gates. Copies share the same budget. Excess calls never enter Run.
func Limit(skill Skill, maxInFlight int) (Skill, error) {
	run := skill.Run
	if run == nil || maxInFlight < 1 {
		return Skill{}, errors.New("a2a: invalid skill limit")
	}
	slots := make(chan struct{}, maxInFlight)
	skill.Run = func(ctx context.Context, input json.RawMessage) (any, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
			return run(ctx, input)
		default:
			return nil, ErrBusy
		}
	}
	return skill, nil
}
