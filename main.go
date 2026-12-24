package main

import (
	"context"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/wavelog/wavelog_worker/internal/api"
	"github.com/wavelog/wavelog_worker/internal/auth"
	"github.com/wavelog/wavelog_worker/internal/cluster"
	"github.com/wavelog/wavelog_worker/internal/config"
	"github.com/wavelog/wavelog_worker/internal/registry"
	"github.com/wavelog/wavelog_worker/internal/sub"
	"github.com/wavelog/wavelog_worker/internal/ws"
)

var version = "dev"

func main() {
	cfgPath := flag.String("config", "config.yaml", "path to config file")
	flag.Parse()

	if _, err := os.Stat(*cfgPath); err != nil {
		log.Printf("config: %s not found, using WORKER_* environment variables only", *cfgPath)
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("config: %v", err)
	}
	if len(cfg.WorkerSecret) < 32 {
		log.Fatalf("config: worker_secret (or WORKER_SECRET) must be at least 32 characters")
	}
	if cfg.TopicTTL > 0 {
		registry.DefaultTTL = cfg.TopicTTL
		log.Printf("config: topic TTL set to %s", cfg.TopicTTL)
	}

	subMgr := sub.NewManager()
	started := time.Now()
	self := cluster.NewSelf(version, started, subMgr.Stats)
	log.Printf("cluster: node name=%s id=%s", self.Name, self.ID)

	var reg registry.Registry
	var pub cluster.Publisher
	var rp *cluster.RedisPublisher
	if cfg.RedisURL != "" {
		var err error
		rp, err = cluster.NewRedisPublisher(cfg.RedisURL, subMgr, self)
		if err != nil {
			log.Fatalf("cluster: invalid redis_url: %v", err)
		}
		// Log address and DB only, the URL may contain a password.
		opts := rp.Client().Options()
		log.Printf("cluster: redis pub/sub configured (%s db=%d)", opts.Addr, opts.DB)
		reg = cluster.NewRedisRegistry(rp.Client(), rp.Context())
		pub = rp
	} else {
		reg = registry.New()
		pub = cluster.NewNoopPublisher(subMgr, self)
	}

	// Reserve the live-status topic ourselves so the Debug page can subscribe to
	// it without any PHP round-trip.
	go reg.Register(ws.StatusTopic, registry.TopicMeta{RequireToken: true})

	authBr := auth.NewBridge(reg, cfg.WorkerSecret)
	wsHdlr := ws.NewHandler(authBr, subMgr, reg, pub, version, started)

	apiSvr := api.NewServer(subMgr, pub, reg, cfg.WorkerSecret, version, started)

	wsMux := http.NewServeMux()
	wsMux.Handle("/ws", wsHdlr)

	wsServer := &http.Server{
		Addr:    net.JoinHostPort(cfg.WSBind, strconv.Itoa(cfg.WSPort)),
		Handler: wsMux,
	}
	internalMux := http.NewServeMux()
	internalMux.Handle("/", apiSvr.Handler())
	internalMux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		if rp != nil && !rp.Ready() {
			http.Error(w, "redis not connected", http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("ok"))
	})

	internalServer := &http.Server{
		Addr:    net.JoinHostPort(cfg.InternalBind, strconv.Itoa(cfg.InternalPort)),
		Handler: internalMux,
	}

	log.Printf("welcome to the wavelog worker (version %s)", version)

	go func() {
		log.Printf("ws server listening on %s", wsServer.Addr)
		if err := wsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("ws server: %v", err)
		}
	}()
	go func() {
		log.Printf("internal server listening on %s", internalServer.Addr)
		if err := internalServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("internal server: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("shutting down...")

	ctx10, cancel10 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel10()
	wsServer.Shutdown(ctx10)

	ctx5, cancel5 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel5()
	internalServer.Shutdown(ctx5)

	if rp != nil {
		rp.Close()
	}

	log.Println("stopped")
}
