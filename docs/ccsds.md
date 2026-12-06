# CCSDS primary headers

`internal/events/ccsds.go` provides standards-shaped CCSDS packet-primary-header
encoding and decoding. The implementation supports packet version, packet type,
secondary-header flag, APID, sequence flags/count, and packet data length.

```go
packet, err := events.EncodeCCSDS(events.CCSDSHeader{
	APID: 42,
	SequenceFlags: events.CCSDSStandalone,
	SequenceCount: 7,
}, payload)

decoded, err := events.DecodeCCSDS(packet)
```

Malformed headers, unsupported versions, out-of-range fields, truncated packets,
payload-length mismatches, and trailing bytes are rejected. CCSDS payload bytes
are opaque: callers choose and validate the payload format (for example JSON,
binary StreamForge event, or an application-specific telecommand frame).
