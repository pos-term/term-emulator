//go:build !linux

package gpio

import "errors"

func Open(chip string, pins [3]int) (Lines, error) {
	return nil, errors.New("GPIO chips require Linux; use -gpio-chip console")
}
