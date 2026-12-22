package transport

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"mifado/internal/node"

	"github.com/gin-gonic/gin"
)

const applyTimeout = 5 * time.Second

func (s *Server) registerQuery(r *gin.Engine) {
	r.GET("/query", s.getQuery)
	r.POST("/query", s.postQuery)
}

func validationError(c *gin.Context, loc []string, kind, message string) {
	c.JSON(http.StatusUnprocessableEntity, gin.H{"detail": []gin.H{
		{"loc": loc, "type": kind, "msg": message},
	}})
}

func (s *Server) redirect(c *gin.Context, leaderID int) {
	base := s.clientURLs[leaderID]
	if leaderID == 0 || base == "" {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "leader_unknown"})
		return
	}
	c.Header("Location", base+c.Request.URL.RequestURI())
	c.Status(http.StatusTemporaryRedirect)
}

func (s *Server) getQuery(c *gin.Context) {
	key := c.Query("key")
	if key == "" {
		validationError(c, []string{"query", "key"}, "string_too_short", "Non-empty key required")
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), applyTimeout)
	defer cancel()
	if id, ready := s.node.LeaderForRead(ctx); !ready {
		s.redirect(c, id)
		return
	}
	value, ok := s.node.Get(key)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "not_found"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"key": key, "value": value})
}

func (s *Server) postQuery(c *gin.Context) {
	body, err := io.ReadAll(c.Request.Body)
	var fields map[string]json.RawMessage
	if err != nil || json.Unmarshal(body, &fields) != nil || fields == nil {
		validationError(c, []string{"body"}, "json_invalid", "Expected a JSON object")
		return
	}
	var key *string
	if json.Unmarshal(fields["key"], &key) != nil || key == nil {
		validationError(c, []string{"body", "key"}, "string_type", "String key required")
		return
	}
	value, ok := fields["value"]
	if !ok {
		validationError(c, []string{"body", "value"}, "missing", "Field required")
		return
	}

	ctx, cancel := context.WithTimeout(c.Request.Context(), applyTimeout)
	defer cancel()
	index, err := s.node.Put(ctx, *key, value)
	switch {
	case err == nil:
		c.JSON(http.StatusOK, gin.H{"leader_log_index": index})
	case errors.Is(err, node.ErrNotLeader):
		id, leader := s.node.Leader()
		if leader {
			id = 0
		}
		s.redirect(c, id)
	case errors.Is(err, node.ErrEntryLost):
		c.JSON(http.StatusConflict, gin.H{"error": "entry_lost"})
	default:
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "apply_timeout"})
	}
}
