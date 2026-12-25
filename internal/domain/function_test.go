package domain

import "testing"

// Two records of a name are of one function only when their generations and
// their creation times are the same. A record without a generation, of a
// function created before functions had one, is told apart by its creation
// time alone. The mark of a delete under way changes nothing of it.
func TestTheIncarnationOfAFunction(t *testing.T) {
	deleted := int64(9)
	pay := func(createdAtMS int64, generation string) Function {
		return Function{Tenant: "t_abc123", Namespace: "ns1", Name: "pay", CreatedAtMS: createdAtMS, Generation: generation}
	}
	marked := pay(5, "g1")
	marked.DeletedAtMS = &deleted
	for name, tt := range map[string]struct {
		a, b Function
		same bool
	}{
		"the same record":                        {pay(5, "g1"), pay(5, "g1"), true},
		"the record marked deleted":              {pay(5, "g1"), marked, true},
		"created again in the same millisecond":  {pay(5, "g1"), pay(5, "g2"), false},
		"created again later":                    {pay(5, "g1"), pay(6, "g1"), false},
		"both created before generations":        {pay(5, ""), pay(5, ""), true},
		"created again before generations":       {pay(5, ""), pay(6, ""), false},
		"created again once generations came in": {pay(5, ""), pay(5, "g2"), false},
	} {
		t.Run(name, func(t *testing.T) {
			if same := tt.a.Incarnation() == tt.b.Incarnation(); same != tt.same {
				t.Fatalf("%+v and %+v are one function: %v, want %v", tt.a, tt.b, same, tt.same)
			}
		})
	}
}
