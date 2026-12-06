package events

import (
	"encoding/binary"
	"fmt"
)

const (
	CCSDSPrimaryHeaderSize = 6
	CCSDSMaxPayloadSize    = 1 << 16
)

// SequenceFlags describes whether a CCSDS packet is standalone or part of a
// segmented user-data stream.
type SequenceFlags uint8

const (
	CCSDSContinuation SequenceFlags = 0
	CCSDSFirstSegment SequenceFlags = 1
	CCSDSLastSegment  SequenceFlags = 2
	CCSDSStandalone   SequenceFlags = 3
)

// CCSDSHeader is the standardized 48-bit primary header.
type CCSDSHeader struct {
	Version         uint8
	Type            bool
	SecondaryHeader bool
	APID            uint16
	SequenceFlags   SequenceFlags
	SequenceCount   uint16
	PacketLength    uint16
}

// CCSDSPacket contains a decoded primary header and its user-data field.
type CCSDSPacket struct {
	Header  CCSDSHeader
	Payload []byte
}

// Validate checks all fields that are representable by the CCSDS primary header.
func (h CCSDSHeader) Validate() error {
	if h.Version != 0 {
		return fmt.Errorf("CCSDS version must be 0, got %d", h.Version)
	}
	if h.APID > 0x07FF {
		return fmt.Errorf("CCSDS APID must be 0..2047, got %d", h.APID)
	}
	if h.SequenceFlags > CCSDSStandalone {
		return fmt.Errorf("CCSDS sequence flags must be 0..3, got %d", h.SequenceFlags)
	}
	if h.SequenceCount > 0x3FFF {
		return fmt.Errorf("CCSDS sequence count must be 0..16383, got %d", h.SequenceCount)
	}
	return nil
}

// EncodeCCSDS encodes a standalone or segmented CCSDS packet.
func EncodeCCSDS(h CCSDSHeader, payload []byte) ([]byte, error) {
	if len(payload) == 0 {
		return nil, fmt.Errorf("CCSDS payload must contain at least 1 byte")
	}
	if len(payload) > CCSDSMaxPayloadSize {
		return nil, fmt.Errorf("CCSDS payload too large: %d bytes (maximum %d)", len(payload), CCSDSMaxPayloadSize)
	}
	h.PacketLength = uint16(len(payload) - 1)
	if err := h.Validate(); err != nil {
		return nil, err
	}
	packet := make([]byte, CCSDSPrimaryHeaderSize+len(payload))
	first := uint16(h.Version&0x07) << 13
	if h.Type {
		first |= 1 << 12
	}
	if h.SecondaryHeader {
		first |= 1 << 11
	}
	first |= h.APID & 0x07FF
	binary.BigEndian.PutUint16(packet[0:2], first)
	second := uint16(h.SequenceFlags&0x03)<<14 | h.SequenceCount&0x3FFF
	binary.BigEndian.PutUint16(packet[2:4], second)
	binary.BigEndian.PutUint16(packet[4:6], h.PacketLength)
	copy(packet[6:], payload)
	return packet, nil
}

// DecodeCCSDS validates and decodes a 6-byte primary header plus user data.
func DecodeCCSDS(packet []byte) (CCSDSPacket, error) {
	if len(packet) < CCSDSPrimaryHeaderSize {
		return CCSDSPacket{}, fmt.Errorf("CCSDS packet too short: got %d bytes, need at least %d", len(packet), CCSDSPrimaryHeaderSize)
	}
	first := binary.BigEndian.Uint16(packet[0:2])
	second := binary.BigEndian.Uint16(packet[2:4])
	h := CCSDSHeader{
		Version:         uint8(first >> 13),
		Type:            first&(1<<12) != 0,
		SecondaryHeader: first&(1<<11) != 0,
		APID:            first & 0x07FF,
		SequenceFlags:   SequenceFlags(second >> 14),
		SequenceCount:   second & 0x3FFF,
		PacketLength:    binary.BigEndian.Uint16(packet[4:6]),
	}
	if err := h.Validate(); err != nil {
		return CCSDSPacket{}, err
	}
	payloadLen := int(h.PacketLength) + 1
	if len(packet)-CCSDSPrimaryHeaderSize != payloadLen {
		return CCSDSPacket{}, fmt.Errorf("CCSDS payload length mismatch: header=%d actual=%d", payloadLen, len(packet)-CCSDSPrimaryHeaderSize)
	}
	payload := append([]byte(nil), packet[CCSDSPrimaryHeaderSize:]...)
	return CCSDSPacket{Header: h, Payload: payload}, nil
}
