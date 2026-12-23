package main

import (
	"bytes"
	"encoding/binary"
	"math"
)

// What Telegram's own apps say of a sound or a video beside its bytes, read from
// them: Telegram shows a voice note, or a video's shape and length, only by it.

// opusSeconds reads an Ogg stream whose first logical stream is Opus, what Telegram
// records as a voice note, and answers how long it lasts, in whole seconds rounded
// up. ok is false for any other bytes. Opus counts its granules at 48 kHz whatever
// rate it was made from, and the first of them are the decoder's pre-skip, not
// sound.
func opusSeconds(data []byte) (seconds int, ok bool) {
	head, _, ok := oggPage(data)
	if !ok || len(head.body) < 12 || !bytes.HasPrefix(head.body, []byte("OpusHead")) {
		return 0, false
	}
	preSkip := int64(binary.LittleEndian.Uint16(head.body[10:12]))
	var last int64
	for rest := data; ; {
		page, next, ok := oggPage(rest)
		if !ok {
			break
		}
		// -1 marks a page on which no packet ends
		if page.serial == head.serial && page.granule >= 0 {
			last = page.granule
		}
		rest = next
	}
	samples := last - preSkip
	if samples <= 0 {
		return 0, true
	}
	return int((samples + 47_999) / 48_000), true
}

type oggPageOf struct {
	granule int64
	serial  uint32
	body    []byte
}

// oggPage reads the whole page data starts with, and answers what follows it;
// ok is false where no whole page starts.
func oggPage(data []byte) (page oggPageOf, rest []byte, ok bool) {
	if len(data) < 27 || string(data[:4]) != "OggS" || data[4] != 0 {
		return page, nil, false
	}
	start := 27 + int(data[26])
	if len(data) < start {
		return page, nil, false
	}
	end := start
	for _, lacing := range data[27:start] {
		end += int(lacing)
	}
	if len(data) < end {
		return page, nil, false
	}
	return oggPageOf{
		granule: int64(binary.LittleEndian.Uint64(data[6:14])),
		serial:  binary.LittleEndian.Uint32(data[14:18]),
		body:    data[start:end],
	}, data[end:], true
}

// videoShape is a video's width and height as it is shown, and its length in
// seconds.
type videoShape struct {
	width, height int
	seconds       float64
}

// mp4Shape reads an MP4 file's (or a QuickTime one's) shape out of its headers,
// zero for what it does not say.
func mp4Shape(data []byte) (shape videoShape) {
	mp4Boxes(data, func(kind string, body []byte) {
		if kind != "moov" {
			return
		}
		mp4Boxes(body, func(kind string, body []byte) {
			switch kind {
			case "mvhd":
				var scale, units uint64
				if len(body) >= 32 && body[0] == 1 {
					scale, units = uint64(binary.BigEndian.Uint32(body[20:])), binary.BigEndian.Uint64(body[24:])
				} else if len(body) >= 20 && body[0] == 0 {
					scale, units = uint64(binary.BigEndian.Uint32(body[12:])), uint64(binary.BigEndian.Uint32(body[16:]))
				}
				if scale > 0 && units != math.MaxUint32 {
					shape.seconds = float64(units) / float64(scale)
				}
			case "trak":
				mp4Boxes(body, func(kind string, body []byte) {
					if kind != "tkhd" || len(body) < 84 {
						return
					}
					tail := body[len(body)-44:] // the matrix, then the width and the height, in 16.16
					across, down := int(binary.BigEndian.Uint32(tail[36:])>>16), int(binary.BigEndian.Uint32(tail[40:])>>16)
					if across == 0 || down == 0 {
						return // a sound's track
					}
					if binary.BigEndian.Uint32(tail) == 0 && binary.BigEndian.Uint32(tail[4:]) != 0 { // turned a quarter
						across, down = down, across
					}
					shape.width, shape.height = across, down
				})
			}
		})
	})
	return shape
}

// mp4Boxes walks the boxes data holds, each by its kind and what is in it, up to
// the first that is not whole.
func mp4Boxes(data []byte, visit func(kind string, body []byte)) {
	for len(data) >= 8 {
		size, head := uint64(binary.BigEndian.Uint32(data)), uint64(8)
		if size == 1 && len(data) >= 16 {
			size, head = binary.BigEndian.Uint64(data[8:]), 16
		} else if size == 0 {
			size = uint64(len(data))
		}
		if size < head || size > uint64(len(data)) {
			return
		}
		visit(string(data[4:8]), data[head:size])
		data = data[size:]
	}
}
