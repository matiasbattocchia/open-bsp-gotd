package main

import (
	"strconv"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// userAddress is a person's address: their user id. A chat's is the mapping
// package's, whose spelling a direct chat's shares.
func userAddress(id int64) string {
	return strconv.FormatInt(id, 10)
}

func groupAddress(id int64) string {
	return mapping.ChatAddress(mapping.Chat, id)
}

func channelAddress(id int64) string {
	return mapping.ChatAddress(mapping.Channel, id)
}
