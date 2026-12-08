package main

import (
	"fmt"
	"log"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		log.Fatal("uso: grpc-comm node [opções] | grpc-comm client [opções] <comando>")
	}

	var err error
	switch os.Args[1] {
	case "node":
		err = nodeCLI(os.Args[2:])
	case "client":
		err = clientCLI(os.Args[2:])
	default:
		err = fmt.Errorf("comando desconhecido: %q", os.Args[1])
	}
	if err != nil {
		log.Fatal(err)
	}
}
