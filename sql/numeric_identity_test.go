package sql

import (
	"bytes"
	"math"
	"testing"
)

func TestNumericHashIdentityMatchesExactEquality(t *testing.T) {
	values := []Value{
		NewNullValue(), {Type: ColUnsigned, Null: true}, {Type: ColDecimal, Null: true},
		NewIntValue(0), NewUnsignedValue(0), NewRealValue(0), NewRealValue(math.Copysign(0, -1)),
		NewIntValue(1), NewUnsignedValue(1), NewRealValue(1),
		NewIntValue(-1), NewRealValue(-1), NewRealValue(0.5), NewRealValue(-0.5),
		NewRealValue(0.1), NewRealValue(math.SmallestNonzeroFloat64),
		NewIntValue(9007199254740993), NewRealValue(9007199254740992),
		NewIntValue(math.MinInt64), NewIntValue(math.MaxInt64), NewUnsignedValue(math.MaxInt64),
		NewUnsignedValue(1 << 63), NewRealValue(9223372036854775808.0),
		NewUnsignedValue(math.MaxUint64), NewRealValue(18446744073709551616.0),
		NewRealValue(1e30), NewRealValue(-1e30),
	}
	for _, text := range []string{
		"0.000", "1.00", "-1.00", "0.5", "0.5000", "-0.500",
		"0.1", "0.10", "0.1000000000000000055511151231257827021181583404541015625",
		"9007199254740993", "-9223372036854775808", "9223372036854775807",
		"9223372036854775808", "18446744073709551615", "18446744073709551616",
		"1000000000000000000000000000000", "-1000000000000000000000000000000",
	} {
		v, err := NewDecimalValue(text)
		if err != nil {
			t.Fatal(err)
		}
		values = append(values, v)
	}
	for _, a := range values {
		for _, b := range values {
			want := ValueCompare(a, b) == 0
			for _, encode := range []func([]byte, Value) []byte{appendValueIdentity, appendEqualityKey} {
				if got := bytes.Equal(encode(nil, a), encode(nil, b)); got != want {
					t.Fatalf("a=%#v b=%#v: matching keys=%v, numeric equality=%v", a, b, got, want)
				}
			}
		}
	}
	// Composite keys must retain component boundaries and numeric precision.
	a := appendValueIdentity(nil, NewIntValue(1))
	a = appendValueIdentity(a, NewRealValue(0.5))
	b := appendValueIdentity(nil, NewRealValue(1))
	half, err := NewDecimalValue("0.5")
	if err != nil {
		t.Fatal(err)
	}
	b = appendValueIdentity(b, half)
	if !bytes.Equal(a, b) {
		t.Fatal("equal numeric tuples have different identities")
	}
}
