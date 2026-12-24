package bank

import (
	"errors"
	"testing"
)

func TestOnlyPaymentsHonourTheKey(t *testing.T) {
	b := New()
	first, _ := b.Pay(Request{Key: "r/pay", Cents: 100})
	second, err := b.Pay(Request{Key: "r/pay", Cents: 100})
	if err != nil || first.Repeated || !second.Repeated || first.Receipt != second.Receipt {
		t.Fatalf("%+v %+v %v", first, second, err)
	}
	if _, err := b.Pay(Request{Key: "r/pay", Cents: 101}); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("another amount under the same key: %v", err)
	}
	one, two := b.Letter(Request{Key: "r/mail"}), b.Letter(Request{Key: "r/mail"})
	if one.Receipt == two.Receipt {
		t.Fatal("two letters are one")
	}
}
