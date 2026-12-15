// Ingestor: Wikimedia recent-changes SSE (or synthetic load) -> Kafka.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const sseURL = "https://stream.wikimedia.org/v2/stream/recentchange"

var produced, failed, received atomic.Int64

type change struct {
	Wiki   string `json:"wiki"`
	Type   string `json:"type"`
	User   string `json:"user"`
	Bot    bool   `json:"bot"`
	Title  string `json:"title"`
	Ts     int64  `json:"timestamp"`
	Length struct {
		Old int `json:"old"`
		New int `json:"new"`
	} `json:"length"`
}

type event struct {
	Wiki  string `json:"wiki"`
	Type  string `json:"type"`
	User  string `json:"user"`
	Bot   bool   `json:"bot"`
	Title string `json:"title"`
	Ts    int64  `json:"ts"`
	Delta int    `json:"delta"`
}

func main() {
	brokers := flag.String("brokers", "localhost:9092", "kafka brokers")
	topic := flag.String("topic", "wiki.changes", "topic")
	synth := flag.Int("synthetic-rate", 0, "if >0, emit N synthetic events/s instead of reading Wikimedia (load testing)")
	metrics := flag.String("metrics", "127.0.0.1:9101", "metrics listen addr")
	flag.Parse()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(*brokers),
		kgo.DefaultProduceTopic(*topic),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerLinger(20*time.Millisecond),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()

	go func() {
		http.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
			fmt.Fprintf(w, "ingestor_received_total %d\ningestor_produced_total %d\ningestor_failed_total %d\n",
				received.Load(), produced.Load(), failed.Load())
		})
		log.Println(http.ListenAndServe(*metrics, nil))
	}()
	go func() {
		var last int64
		for range time.Tick(5 * time.Second) {
			p := produced.Load()
			log.Printf("produced=%d rate=%.0f/s failed=%d", p, float64(p-last)/5, failed.Load())
			last = p
		}
	}()

	send := func(e event) {
		b, _ := json.Marshal(e)
		received.Add(1)
		cl.Produce(context.Background(), &kgo.Record{Key: []byte(e.Wiki), Value: b}, func(_ *kgo.Record, err error) {
			if err != nil {
				failed.Add(1)
			} else {
				produced.Add(1)
			}
		})
	}

	if *synth > 0 {
		runSynthetic(*synth, send)
		return
	}
	lastID := ""
	for {
		if err := readSSE(send, &lastID); err != nil {
			log.Printf("sse error: %v; reconnecting in 3s", err)
		}
		time.Sleep(3 * time.Second)
	}
}

// readSSE streams events; lastID is the SSE id of the last event seen, sent back as
// Last-Event-ID on reconnect so the server resumes instead of skipping events.
func readSSE(send func(event), lastID *string) error {
	req, _ := http.NewRequest("GET", sseURL, nil)
	req.Header.Set("User-Agent", "eventflow-portfolio/1.0")
	req.Header.Set("Accept", "text/event-stream")
	if *lastID != "" {
		req.Header.Set("Last-Event-ID", *lastID)
	}
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "id: ") {
			*lastID = line[4:]
			continue
		}
		if e, ok := parseData(line); ok {
			send(e)
		}
	}
	return sc.Err()
}

// parseData turns one SSE "data: {...}" line into an event; ok=false for anything else.
func parseData(line string) (event, bool) {
	if !strings.HasPrefix(line, "data: ") {
		return event{}, false
	}
	var c change
	if json.Unmarshal([]byte(line[6:]), &c) != nil || c.Wiki == "" {
		return event{}, false
	}
	return event{c.Wiki, c.Type, c.User, c.Bot, c.Title, c.Ts, c.Length.New - c.Length.Old}, true
}

func runSynthetic(rate int, send func(event)) {
	wikis := []string{"enwiki", "dewiki", "frwiki", "jawiki", "ruwiki", "eswiki", "commonswiki", "wikidatawiki"}
	types := []string{"edit", "new", "log", "categorize"}
	tick := time.Millisecond * 10
	per := rate / 100
	if per < 1 {
		per = 1
	}
	for range time.Tick(tick) {
		for i := 0; i < per; i++ {
			send(event{wikis[rand.Intn(len(wikis))], types[rand.Intn(len(types))],
				fmt.Sprintf("u%d", rand.Intn(5000)), rand.Intn(4) == 0, "T", time.Now().Unix(), rand.Intn(2000) - 500})
		}
	}
}
