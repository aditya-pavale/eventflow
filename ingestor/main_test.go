package main

import "testing"

func TestParseData(t *testing.T) {
	e, ok := parseData(`data: {"wiki":"enwiki","type":"edit","user":"A","bot":true,"title":"X","timestamp":100,"length":{"old":10,"new":25}}`)
	if !ok || e.Wiki != "enwiki" || e.Type != "edit" || !e.Bot || e.Ts != 100 || e.Delta != 15 {
		t.Fatalf("got %+v ok=%v", e, ok)
	}
}

func TestParseDataRejects(t *testing.T) {
	for _, l := range []string{
		"event: message",
		`id: [{"topic":"x"}]`,
		"data: not json",
		`data: {"type":"edit"}`, // no wiki
		"",
	} {
		if _, ok := parseData(l); ok {
			t.Errorf("accepted %q", l)
		}
	}
}

func TestParseDataNewPage(t *testing.T) { // new pages have no "old" length
	e, ok := parseData(`data: {"wiki":"dewiki","type":"new","length":{"new":300}}`)
	if !ok || e.Delta != 300 {
		t.Fatalf("got %+v ok=%v", e, ok)
	}
}
