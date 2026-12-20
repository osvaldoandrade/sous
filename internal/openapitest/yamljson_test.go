package openapitest

import "testing"

func TestYAMLToJSONKeepsTheOrderAndReadsKeysAsStrings(t *testing.T) {
	got, err := YAMLToJSON([]byte("b: 1\na:\n  '200': {x: [true, null, 1.5]}\n  201: y\nanchor: &v {k: v}\nalias: *v\n"))
	if err != nil {
		t.Fatal(err)
	}
	want := `{
  "b": 1,
  "a": {
    "200": {
      "x": [
        true,
        null,
        1.5
      ]
    },
    "201": "y"
  },
  "anchor": {
    "k": "v"
  },
  "alias": {
    "k": "v"
  }
}
`
	if string(got) != want {
		t.Errorf("got\n%s\nwant\n%s", got, want)
	}
}

func TestYAMLToJSONRefusesWhatJSONCannotSay(t *testing.T) {
	for _, src := range []string{"base: &b {x: 1}\nother:\n  <<: *b\n", "? [a, b]\n: 1\n"} {
		if _, err := YAMLToJSON([]byte(src)); err == nil {
			t.Errorf("%q converted without an error", src)
		}
	}
}
