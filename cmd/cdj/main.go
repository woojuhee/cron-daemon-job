package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	_ "time/tzdata"

	"github.com/woojuhee/cron-daemon-job/internal/alertadapter"
	"github.com/woojuhee/cron-daemon-job/internal/operator"
)

func main() {
	mode := "operator"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()

	var err error
	switch mode {
	case "operator":
		err = operator.Run(ctx)
	case "alert-adapter":
		err = alertadapter.Run(ctx)
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		log.Fatal(err)
	}
}

func usage() { fmt.Fprintln(os.Stderr, "usage: cdj [operator|alert-adapter]") }
