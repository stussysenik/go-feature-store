package server

import (
	"io"
	"log"
	"net"
	"sync"

	"github.com/anomalyco/go-feature-store/pkg/codec"
	"github.com/anomalyco/go-feature-store/pkg/pool"
	"github.com/anomalyco/go-feature-store/pkg/shard"
)

type Server struct {
	addr   string
	router *shard.Router
	ln     net.Listener
	wg     sync.WaitGroup
	done   chan struct{}
}

func New(addr string, router *shard.Router) *Server {
	return &Server{
		addr:   addr,
		router: router,
		done:   make(chan struct{}),
	}
}

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.ln = ln
	s.wg.Add(1)
	go s.acceptLoop()
	return nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			select {
			case <-s.done:
				return
			default:
				log.Printf("accept error: %v", err)
				continue
			}
		}
		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

func (s *Server) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer conn.Close()

	fb := pool.GetFrameBuf()
	defer pool.PutFrameBuf(fb)

	eb := pool.GetEncodeBuf()
	defer pool.PutEncodeBuf(eb)

	for {
		frameType, payload, err := codec.ReadFrame(conn, *fb)
		if err != nil {
			if err != io.EOF {
				log.Printf("read frame: %v", err)
			}
			return
		}

		switch frameType {
		case codec.TypeEvent:
			e, _, err := codec.DecodeEvent(payload)
			if err != nil {
				s.writeError(conn, *fb, *eb, codec.ErrCodeInvalidFrame, "decode event: "+err.Error())
				continue
			}
			e.UserID = string([]byte(e.UserID))
			e.Action = string([]byte(e.Action))
			s.router.Ingest(e)
			s.writeAck(conn, *fb, *eb)

		case codec.TypeBatchEvent:
			events, err := codec.DecodeBatchEvents(payload)
			if err != nil {
				s.writeError(conn, *fb, *eb, codec.ErrCodeInvalidFrame, "decode batch: "+err.Error())
				continue
			}
			for i := range events {
				events[i].UserID = string([]byte(events[i].UserID))
				events[i].Action = string([]byte(events[i].Action))
				s.router.Ingest(events[i])
			}
			s.writeAck(conn, *fb, *eb)

		case codec.TypeQuery:
			q, _, err := codec.DecodeQuery(payload)
			if err != nil {
				s.writeError(conn, *fb, *eb, codec.ErrCodeInvalidFrame, "decode query: "+err.Error())
				continue
			}
			fv := s.router.Query(q.UserID, q.Window)
			s.writeResponse(conn, *fb, *eb, fv)

		case codec.TypeBatchQuery:
			queries, err := codec.DecodeBatchQuery(payload)
			if err != nil {
				s.writeError(conn, *fb, *eb, codec.ErrCodeInvalidFrame, "decode batch query: "+err.Error())
				continue
			}
			fvs := s.router.QueryBatch(queries)
			s.writeBatchResponse(conn, *fb, *eb, fvs)

		default:
			s.writeError(conn, *fb, *eb, codec.ErrCodeUnknown, "unknown frame type")
		}
	}
}

func (s *Server) writeAck(conn net.Conn, fb, eb []byte) {
	n := codec.EncodeAck(eb)
	if err := codec.WriteFrame(conn, fb, codec.TypeAck, eb[:n]); err != nil {
		log.Printf("write ack: %v", err)
	}
}

func (s *Server) writeResponse(conn net.Conn, fb, eb []byte, fv *codec.FeatureVector) {
	n := codec.EncodeResponse(eb, *fv)
	if err := codec.WriteFrame(conn, fb, codec.TypeResponse, eb[:n]); err != nil {
		log.Printf("write response: %v", err)
	}
}

func (s *Server) writeError(conn net.Conn, fb, eb []byte, code uint8, msg string) {
	n := codec.EncodeError(eb, code, msg)
	if err := codec.WriteFrame(conn, fb, codec.TypeError, eb[:n]); err != nil {
		log.Printf("write error: %v", err)
	}
}

func (s *Server) writeBatchResponse(conn net.Conn, fb, eb []byte, fvs []codec.FeatureVector) {
	n := codec.EncodeBatchResponses(eb, fvs)
	if err := codec.WriteFrame(conn, fb, codec.TypeBatchResponse, eb[:n]); err != nil {
		log.Printf("write batch response: %v", err)
	}
}

func (s *Server) Stop() {
	close(s.done)
	s.ln.Close()
	s.wg.Wait()
}

func (s *Server) Addr() net.Addr {
	return s.ln.Addr()
}
