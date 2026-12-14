package gpio

import "github.com/warthog618/go-gpiocdev"

func Open(chip string, pins [3]int) (Lines, error) {
	return gpiocdev.RequestLines(chip, pins[:], gpiocdev.AsInput, gpiocdev.WithPullUp, gpiocdev.AsActiveLow)
}
