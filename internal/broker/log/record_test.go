package log

import (
	"errors"
	"testing"
)

func TestEncodeDecodeRoundtrip(t *testing.T) {
	tests := []struct {
		name    string
		record  Record
	}{
		{
			name:   "non-empty payload",
			record: Record{Offset: 42, Payload: []byte("hello, broker")},
		},
		{
			name:   "empty payload",
			record: Record{Offset: 0, Payload: []byte{}},
		},
		{
			name:   "large offset",
			record: Record{Offset: 1<<32 + 7, Payload: []byte{0xDE, 0xAD, 0xBE, 0xEF}},
		},
		{
			name:   "binary payload",
			record: Record{Offset: 99, Payload: []byte{0x00, 0xFF, 0x7F, 0x80}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := EncodeRecord(tc.record)
			if err != nil {
				t.Fatalf("EncodeRecord error: %v", err)
			}

			got, consumed, err := DecodeRecord(encoded)
			if err != nil {
				t.Fatalf("DecodeRecord error: %v", err)
			}
			if consumed != len(encoded) {
				t.Errorf("consumed %d bytes, want %d", consumed, len(encoded))
			}
			if got.Offset != tc.record.Offset {
				t.Errorf("offset: got %d, want %d", got.Offset, tc.record.Offset)
			}
			if string(got.Payload) != string(tc.record.Payload) {
				t.Errorf("payload: got %v, want %v", got.Payload, tc.record.Payload)
			}
		})
	}
}

func TestDecodeCorruptCRC(t *testing.T) {
	r := Record{Offset: 1, Payload: []byte("data")}
	buf, err := EncodeRecord(r)
	if err != nil {
		t.Fatalf("EncodeRecord: %v", err)
	}

	// Flip a byte in the payload area to corrupt the CRC.
	buf[16] ^= 0xFF

	_, _, err = DecodeRecord(buf)
	if !errors.Is(err, ErrCorruptRecord) {
		t.Errorf("expected ErrCorruptRecord, got %v", err)
	}
}

func TestDecodeInsufficientData(t *testing.T) {
	tests := []struct {
		name  string
		input []byte
	}{
		{"empty slice", []byte{}},
		{"header only", []byte{0x44, 0x4D, 0x51, 0x31}},
		{"truncated mid-payload", func() []byte {
			r := Record{Offset: 5, Payload: []byte("truncated")}
			buf, _ := EncodeRecord(r)
			return buf[:len(buf)-2] // drop last 2 bytes
		}()},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := DecodeRecord(tc.input)
			if !errors.Is(err, ErrInsufficientData) {
				t.Errorf("expected ErrInsufficientData, got %v", err)
			}
		})
	}
}
