package events

import (
	"bytes"
	"testing"
)

func TestCCSDSRoundTrip(t *testing.T) {
	h := CCSDSHeader{
		Type: true, SecondaryHeader: true, APID: 42,
		SequenceFlags: CCSDSStandalone, SequenceCount: 123,
	}
	payload := []byte("telemetry")
	packet, err := EncodeCCSDS(h, payload)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeCCSDS(packet)
	if err != nil {
		t.Fatal(err)
	}
	if got.Header.APID != 42 || got.Header.SequenceFlags != CCSDSStandalone ||
		got.Header.SequenceCount != 123 || !bytes.Equal(got.Payload, payload) {
		t.Fatalf("decoded packet: %+v", got)
	}
}

func TestCCSDSRejectsMalformedPackets(t *testing.T) {
	valid, _ := EncodeCCSDS(CCSDSHeader{APID: 1, SequenceFlags: CCSDSStandalone, SequenceCount: 1}, []byte("x"))
	cases := [][]byte{
		nil,
		valid[:5],
		append(valid, 0),
		append([]byte{0x38}, valid[1:]...), // wrong CCSDS version
	}
	for i, packet := range cases {
		if _, err := DecodeCCSDS(packet); err == nil {
			t.Errorf("case %d accepted malformed CCSDS packet", i)
		}
	}
	for _, h := range []CCSDSHeader{
		{Version: 1},
		{APID: 2048},
		{SequenceFlags: 4},
		{SequenceCount: 16384},
	} {
		if _, err := EncodeCCSDS(h, []byte("x")); err == nil {
			t.Errorf("invalid header accepted: %+v", h)
		}
	}
	if _, err := EncodeCCSDS(CCSDSHeader{}, nil); err == nil {
		t.Fatal("empty payload accepted")
	}
}

func TestCCSDSEveryTruncationFails(t *testing.T) {
	packet, _ := EncodeCCSDS(CCSDSHeader{APID: 7, SequenceFlags: CCSDSStandalone}, []byte("payload"))
	for i := 0; i < len(packet); i++ {
		if _, err := DecodeCCSDS(packet[:i]); err == nil {
			t.Fatalf("prefix %d/%d decoded successfully", i, len(packet))
		}
	}
}
