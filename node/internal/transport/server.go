package transport

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"

	"mifado/internal/node"

	"github.com/gin-gonic/gin"
)

type Server struct {
	node       *node.Node
	router     *gin.Engine
	clientURLs map[int]string
}

func NewServer(node *node.Node, clientURLs map[int]string) *Server {
	r := gin.New()
	r.Use(gin.Recovery())
	s := &Server{
		node:       node,
		router:     r,
		clientURLs: clientURLs,
	}
	s.registerRoutes()
	s.registerQuery(r)
	return s
}

func (s *Server) registerRoutes() {
	raftGroup := s.router.Group("/raft")
	{
		raftGroup.POST("/request_vote", func(c *gin.Context) {
			var args node.RequestVoteArgs
			if err := c.ShouldBindJSON(&args); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, s.node.HandleRequestVote(args))
		})

		raftGroup.POST("/append_entries", func(c *gin.Context) {
			var args node.AppendEntriesArgs
			if err := c.ShouldBindJSON(&args); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			c.JSON(http.StatusOK, s.node.HandleAppendEntries(args))
		})
	}

	s.router.GET("/status", func(c *gin.Context) {
		c.JSON(http.StatusOK, s.node.HandleStatus())
	})

	s.router.POST("/entries", func(c *gin.Context) {
		var request node.AddEntryRequest
		if err := c.ShouldBindJSON(&request); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}

		result, err := s.node.Propose(c.Request.Context(), request.Command)
		if err != nil {
			switch {
			case errors.Is(err, node.ErrNotLeader):
				c.JSON(http.StatusConflict, gin.H{"error": "not_leader"})
			case errors.Is(err, context.DeadlineExceeded):
				c.JSON(http.StatusGatewayTimeout, gin.H{"error": "commit_wait_timeout"})
			case errors.Is(err, context.Canceled):
				c.JSON(499, gin.H{"error": "request_canceled"})
			default:
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
			}
			return
		}

		c.JSON(http.StatusOK, result)
	})

	s.router.GET("/log", func(c *gin.Context) {
		c.JSON(http.StatusOK, s.node.GetLog())
	})
}

func (s *Server) clientRouter() *gin.Engine {
	r := gin.New()
	r.Use(gin.Recovery())
	s.registerQuery(r)
	return r
}

func (s *Server) Start(addr, clientAddr string) error {
	if clientAddr != "" {
		if err := listen(clientAddr, s.clientRouter()); err != nil {
			return err
		}
	}
	return listen(addr, s.router)
}

func listen(addr string, router *gin.Engine) error {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	go func() {
		if err := router.RunListener(listener); err != nil {
			log.Fatalf("HTTP server on %s: %v", addr, err)
		}
	}()
	return nil
}
