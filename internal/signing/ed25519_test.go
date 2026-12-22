package signing

import "testing"

func TestSignVerifyRoundTrip(t *testing.T) {
	pair := Generate()
	if len(pair.Public) == 0 || len(pair.Private) == 0 {
		t.Fatalf("Generate returned empty key material: pub=%d priv=%d",
			len(pair.Public), len(pair.Private))
	}
	payload := []byte("hello bundle")
	sig := Sign(payload, pair.Private)
	if len(sig) == 0 {
		t.Fatal("Sign returned empty signature on valid key")
	}
	if !Verify(payload, sig, pair.Public) {
		t.Fatal("Verify failed for valid signature")
	}
	if Verify([]byte("hello rundle"), sig, pair.Public) {
		t.Fatal("Verify accepted tampered payload")
	}
	tampered := append([]byte(nil), sig...)
	tampered[0] ^= 0x01
	if Verify(payload, tampered, pair.Public) {
		t.Fatal("Verify accepted tampered signature")
	}
	wrong := Generate().Public
	if Verify(payload, sig, wrong) {
		t.Fatal("Verify accepted wrong public key")
	}
}

func TestSignMalformedKey(t *testing.T) {
	if got := Sign([]byte("x"), []byte("short")); got != nil {
		t.Fatalf("Sign with short key should return nil, got %d bytes", len(got))
	}
}

func TestVerifyMalformedInputs(t *testing.T) {
	pair := Generate()
	payload := []byte("data")
	sig := Sign(payload, pair.Private)
	if Verify(payload, sig, []byte("short")) {
		t.Fatal("Verify with short public key must fail")
	}
	if Verify(payload, []byte("short"), pair.Public) {
		t.Fatal("Verify with short signature must fail")
	}
}
