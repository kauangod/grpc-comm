package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

/*type nodeServer struct {
	UnimplementedClusterServer
}

func (s *nodeServer) Status(ctx context.Context, status *StatusRequest) (*StatusResponse, error) {
	return &StatusResponse{Role: "follower", Term: 0, CommitIndex: 0}, nil
}*/

func nodeCLI(args []string) error {
	flags := flag.NewFlagSet("node", flag.ContinueOnError)
	id := flags.String("id", "n1", "identificador do nó")
	port := flags.String("port", "7001", "porta local do nó")
	data_dir := flags.String("data", "data", "diretório de dados deste nó")
	peer_list := flags.String("peers", "", "lista id=endereco dos quatro nós")

	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("o subcomando node recebe apenas opções")
	}
	if *data_dir == "" {
		*data_dir = "data/" + *id
	}
	return runNode(*id, *port, *data_dir, *peer_list)
}

func runNode(id, port, data_dir, peer_list string) error {
	address := net.JoinHostPort("127.0.0.1", port)
	addresses, err := parsePeers(peer_list)
	if err != nil {
		return err
	}
	if addresses[id] != address {
		return fmt.Errorf("o endereço de %q em -peers deve ser %s", id, address)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()

	state, err := Open(data_dir)
	if err != nil {
		return err
	}
	peers := make(map[string]ClusterClient, len(addresses)-1)

	for peer, target := range addresses {
		if peer == id {
			continue
		}
		conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		peers[peer] = NewClusterClient(conn)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	service := NewNode(id, peers, state)
	server := grpc.NewServer()
	RegisterClusterServer(server, service)

	done := make(chan struct{})

	go func() {
		defer close(done)
		service.Run(ctx)
	}()
	go func() {
		<-ctx.Done()
		server.Stop()
	}()

	log.Printf("nó %s ouvindo em %s", id, address)
	err = server.Serve(listener)
	if err != nil {
		return err
	}
	return err
}
func parsePeers(raw string) (map[string]string, error) {
	addresses := make(map[string]string, 4)
	used := make(map[string]bool, 4)
	for _, pair := range strings.Split(raw, ",") {
		id, address, ok := strings.Cut(pair, "=")
		if !ok || addresses[id] != "" || used[address] {
			return nil, fmt.Errorf("entrada inválida ou duplicada em -peers: %q", pair)
		}
		host, port, err := net.SplitHostPort(address)
		number, portErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host != "127.0.0.1" || portErr != nil || number == 0 || strconv.FormatUint(number, 10) != port {
			return nil, fmt.Errorf("use 127.0.0.1:porta em -peers: %q", address)
		}
		addresses[id] = address
		used[address] = true
	}
	for _, id := range []string{"n1", "n2", "n3", "n4"} {
		if _, ok := addresses[id]; !ok || len(addresses) != 4 {
			return nil, fmt.Errorf("-peers precisa conter exatamente n1, n2, n3 e n4")
		}
	}
	return addresses, nil
}
