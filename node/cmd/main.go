package main

import (
	"log"
	"os"
	"strconv"

	"mifado/internal/config"
	"mifado/internal/node"
	"mifado/internal/transport"
)

func main() {
	nodeId := -1
	if nodeIdEnv := os.Getenv("NODE_ID"); nodeIdEnv != "" {
		if parsed, err := strconv.Atoi(nodeIdEnv); err == nil {
			nodeId = parsed
		}
	}

	if nodeId == -1 {
		log.Fatalf("node id isn't set")
	}

	iniPath := "cluster_ini.txt"

	cfg, err := config.LoadConfig(nodeId, iniPath)
	if err != nil {
		log.Fatalf("configuration error: %v", err)
	}
	log.Printf("starting Node %d with address %s", cfg.NodeId, cfg.BindAddr)

	n, err := node.NewNode(cfg.NodeId, cfg.Peers)
	if err != nil {
		log.Fatalf("node initialization error: %v", err)
	}

	server := transport.NewServer(n, cfg.ClientURLs)
	if err := server.Start(cfg.BindAddr, cfg.ClientBindAddr); err != nil {
		log.Fatalf("server error: %v", err)
	}

	n.Start()
}
