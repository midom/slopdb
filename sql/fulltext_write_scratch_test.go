package sql

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestFulltextWriteTokensMatchQueryAnalyzer(t *testing.T) {
	texts := []string{
		"HELLO can't ''' earth_world TWO   tabs\tEND",
		"İSTANBUL Café CAFÉ Straße Σίσυφος ﬃ",
		"one\xff\x80 two\x00 three",
		strings.Repeat("é̄aß HELLO ", 8192),
		strings.Repeat("ASCII ", 12000),
	}
	for _, normalization := range []string{"fold", "lower", "none"} {
		for _, tokenizer := range []string{"unicode", "whitespace"} {
			t.Run(normalization+"/"+tokenizer, func(t *testing.T) {
				config, err := cloneFullTextConfig(&FullTextConfig{Normalization: normalization, Tokenizer: tokenizer})
				if err != nil {
					t.Fatal(err)
				}
				scratch := fulltextWriteBuffers.Get().(*fulltextWriteScratch)
				defer scratch.release()
				for _, text := range texts {
					want, err := config.analysis.words(text, 8<<20)
					if err != nil {
						t.Fatal(err)
					}
					var got []string
					err = scratch.words(config.analysis, text, 8<<20, func(word []byte) error {
						got = append(got, string(word))
						return nil
					})
					if err != nil || !reflect.DeepEqual(got, want) {
						for i := 0; i < min(len(got), len(want)); i++ {
							if got[i] != want[i] {
								t.Fatalf("token %d = %q, want %q", i, got[i], want[i])
							}
						}
						t.Fatalf("got %d tokens, want %d (%v)", len(got), len(want), err)
					}
				}
			})
		}
	}
}

func BenchmarkFulltextWriteTokenScan(b *testing.B) {
	for _, text := range []struct{ name, data string }{
		{"ASCII", strings.Repeat("A document with repeated English terms. ", 2048)},
		{"Unicode", strings.Repeat("CAFÉ Straße Ελληνικά and Unicode terms. ", 2048)},
	} {
		b.Run(text.name, func(b *testing.B) {
			config, err := cloneFullTextConfig(&FullTextConfig{})
			if err != nil {
				b.Fatal(err)
			}
			for _, reuse := range []bool{false, true} {
				b.Run(fmt.Sprintf("reuse=%t", reuse), func(b *testing.B) {
					b.SetBytes(int64(len(text.data)))
					b.ReportAllocs()
					if reuse {
						scratch := fulltextWriteBuffers.Get().(*fulltextWriteScratch)
						defer scratch.release()
						for b.Loop() {
							if err := scratch.words(config.analysis, text.data, 8<<20, func([]byte) error { return nil }); err != nil {
								b.Fatal(err)
							}
						}
					} else {
						for b.Loop() {
							if _, err := config.analysis.words(text.data, 8<<20); err != nil {
								b.Fatal(err)
							}
						}
					}
				})
			}
		})
	}
}
