package session

import "errors"

type Axis uint8

const (
	AxisHorizontal Axis = iota
	AxisVertical
)

type SplitRatio uint16

const (
	minSplitRatio uint16 = 1
	maxSplitRatio uint16 = 9999
)

var ErrInvalidSplitRatio = errors.New("invalid split ratio")

func NewSplitRatio(value uint16) (SplitRatio, error) {
	if value < minSplitRatio || value > maxSplitRatio {
		return 0, ErrInvalidSplitRatio
	}
	return SplitRatio(value), nil
}

func (r SplitRatio) TenThousandths() uint16 { return uint16(r) }
