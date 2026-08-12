package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/suye-17/rc_xunanye/internal/httpapi"
	"github.com/suye-17/rc_xunanye/internal/notification"
)

func main() {
	databasePath := flag.String("db", "notifications.db", "SQLite database path")
	address := flag.String("listen", ":8080", "HTTP listen address")
	flag.Parse()

	store, err := notification.Open(*databasePath)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()
	if err := store.Migrate(context.Background()); err != nil {
		log.Fatal(err)
	}

	dispatcher := notification.NewDispatcher(store, http.DefaultClient, notification.DefaultDispatcherConfig())
	go runWorker(context.Background(), dispatcher)
	log.Fatal(http.ListenAndServe(*address, httpapi.NewHandler(store)))
}

func runWorker(ctx context.Context, dispatcher *notification.Dispatcher) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		if err := dispatcher.RunOnce(ctx, time.Now().UTC()); err != nil {
			log.Printf("dispatch notification: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
