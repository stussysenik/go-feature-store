package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/anomalyco/go-feature-store/pkg/codec"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "feature store address")
	flag.Parse()

	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	buf := make([]byte, 8192)
	ep := make([]byte, 1024)

	args := flag.Args()
	if len(args) == 0 {
		printUsage()
		return
	}

	switch args[0] {
	case "event":
		if len(args) < 5 {
			fmt.Fprintf(os.Stderr, "usage: fscli event <user_id> <action> <value> [ts_ns]\n")
			os.Exit(1)
		}
		userID := args[1]
		action := args[2]
		value, err := strconv.ParseFloat(args[3], 64)
		if err != nil {
			log.Fatalf("parse value: %v", err)
		}
		ts := time.Now().UnixNano()
		if len(args) >= 5 {
			ts, err = strconv.ParseInt(args[4], 10, 64)
			if err != nil {
				log.Fatalf("parse ts: %v", err)
			}
		}
		sendEvent(conn, buf, ep, userID, action, value, ts)

	case "batch":
		if len(args) < 2 {
			fmt.Fprintf(os.Stderr, "usage: fscli batch <events_json_or_args...>\n")
			os.Exit(1)
		}
		events := []codec.Event{}
		now := time.Now().UnixNano()
		for i := 1; i+3 < len(args); i += 4 {
			userID := args[i]
			action := args[i+1]
			value, err := strconv.ParseFloat(args[i+2], 64)
			if err != nil {
				log.Fatalf("parse value: %v", err)
			}
			ts := now + int64(i)
			if i+4 < len(args) {
				ts, err = strconv.ParseInt(args[i+3], 10, 64)
				if err == nil {
					i++
				}
			}
			events = append(events, codec.Event{UserID: userID, Action: action, Value: value, TS: ts})
		}
		sendBatchEvents(conn, buf, ep, events)

	case "query":
		if len(args) < 3 {
			fmt.Fprintf(os.Stderr, "usage: fscli query <user_id> <window:0|1|2>\n")
			os.Exit(1)
		}
		userID := args[1]
		window, _ := strconv.ParseUint(args[2], 10, 8)
		queryAndPrint(conn, buf, ep, userID, uint8(window))

	case "bquery":
		if len(args) < 4 {
			fmt.Fprintf(os.Stderr, "usage: fscli bquery <user1>:<win> <user2>:<win> ...\n")
			os.Exit(1)
		}
		queries := []codec.Query{}
		for _, a := range args[1:] {
			parts := strings.SplitN(a, ":", 2)
			uid := parts[0]
			win := uint8(0)
			if len(parts) == 2 {
				w, _ := strconv.ParseUint(parts[1], 10, 8)
				win = uint8(w)
			}
			queries = append(queries, codec.Query{UserID: uid, Window: win})
		}
		batchQueryAndPrint(conn, buf, ep, queries)

	default:
		printUsage()
	}
}

func sendEvent(conn net.Conn, buf, ep []byte, userID, action string, value float64, ts int64) {
	e := codec.Event{UserID: userID, Action: action, Value: value, TS: ts}
	n := codec.EncodeEvent(ep, e)
	if err := codec.WriteFrame(conn, buf, codec.TypeEvent, ep[:n]); err != nil {
		log.Fatalf("send: %v", err)
	}
	readAck(conn, buf)
	fmt.Printf("ingested: %s %s %.2f @ %d\n", userID, action, value, ts)
}

func sendBatchEvents(conn net.Conn, buf, ep []byte, events []codec.Event) {
	n := codec.EncodeBatchEvents(ep, events)
	if err := codec.WriteFrame(conn, buf, codec.TypeBatchEvent, ep[:n]); err != nil {
		log.Fatalf("send batch: %v", err)
	}
	readAck(conn, buf)
	fmt.Printf("batched %d events\n", len(events))
}

func queryAndPrint(conn net.Conn, buf, ep []byte, userID string, window uint8) {
	q := codec.Query{UserID: userID, Window: window}
	n := codec.EncodeQuery(ep, q)
	if err := codec.WriteFrame(conn, buf, codec.TypeQuery, ep[:n]); err != nil {
		log.Fatalf("query: %v", err)
	}
	frameType, resp, err := codec.ReadFrame(conn, buf)
	if err != nil {
		log.Fatalf("read response: %v", err)
	}
	if frameType == codec.TypeError {
		code, msg, _, _ := codec.DecodeError(resp)
		fmt.Printf("error [%d]: %s\n", code, msg)
		return
	}
	if frameType != codec.TypeResponse {
		fmt.Printf("unexpected frame type 0x%02x\n", frameType)
		return
	}
	fv, _, err := codec.DecodeResponse(resp)
	if err != nil {
		log.Fatalf("decode response: %v", err)
	}
	printFV(fv)
}

func batchQueryAndPrint(conn net.Conn, buf, ep []byte, queries []codec.Query) {
	n := codec.EncodeBatchQuery(ep, queries)
	if err := codec.WriteFrame(conn, buf, codec.TypeBatchQuery, ep[:n]); err != nil {
		log.Fatalf("batch query: %v", err)
	}
	frameType, resp, err := codec.ReadFrame(conn, buf)
	if err != nil {
		log.Fatalf("read response: %v", err)
	}
	if frameType == codec.TypeError {
		code, msg, _, _ := codec.DecodeError(resp)
		fmt.Printf("error [%d]: %s\n", code, msg)
		return
	}
	if frameType != codec.TypeBatchResponse {
		fmt.Printf("unexpected frame type 0x%02x\n", frameType)
		return
	}
	fvs, err := codec.DecodeBatchResponses(resp)
	if err != nil {
		log.Fatalf("decode batch responses: %v", err)
	}
	for _, fv := range fvs {
		printFV(fv)
	}
}

func readAck(conn net.Conn, buf []byte) {
	frameType, _, err := codec.ReadFrame(conn, buf)
	if err != nil {
		log.Fatalf("read ack: %v", err)
	}
	if frameType != codec.TypeAck {
		log.Fatalf("expected ACK, got 0x%02x", frameType)
	}
}

func printFV(fv codec.FeatureVector) {
	windowStr := "default"
	fmt.Printf("%-16s sum10m=%-12.4f count1h=%-8d lastTS=%-20d empty=%v\n",
		fv.UserID, fv.SumValue10m, fv.CountActions1h, fv.LastEventTS, fv.IsEmpty)
	_ = windowStr
}

func printUsage() {
	fmt.Fprintf(os.Stderr, `fscli — Feature Store CLI client

Usage:
  fscli event <user_id> <action> <value> [ts_ns]
    Ingest a single event. ts_ns defaults to now.

  fscli batch <user1> <action1> <value1> [ts1] <user2> <action2> <value2> [ts2] ...
    Ingest multiple events in one batch frame.

  fscli query <user_id> <window:0|1|2>
    Query feature vector for a user. Window: 0=default, 1=10m, 2=1h

  fscli bquery <user1:win> <user2:win> ...
    Batch query multiple users. Example: fscli bquery alice:0 bob:1

Flags:
  --addr  Feature store address (default 127.0.0.1:9090)
`)
}
