package main

import (
	"context"
	"flag"
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func clientCLI(args []string) error {
	flags := flag.NewFlagSet("client", flag.ContinueOnError)
	node := flags.String("node", "n1", "nó local de n1 a n4, equivale a 127.0.0.1:700X")
	timeout := flags.Duration("timeout", 3*time.Second, "prazo máximo para a RPC")
	if err := flags.Parse(args); err != nil {
		return err
	}
	target, err := resolveTarget(*node)
	if err != nil {
		return err
	}
	return runClient(target, *timeout, flags.Args())
}

func resolveTarget(node string) (string, error) {
	switch node {
	case "n1", "n2", "n3", "n4":
		return "127.0.0.1:700" + strings.TrimPrefix(node, "n"), nil
	}
	return "", fmt.Errorf("-node deve ser n1, n2, n3 ou n4; ou informe -addr")
}

func runClient(address string, timeout time.Duration, args []string) error {
	if timeout <= 0 {
		return fmt.Errorf("-timeout deve ser positivo")
	}
	if len(args) < 1 {
		return fmt.Errorf("uso: client [flags] status | SET chave valor | ADD chave valor | GET chave")
	}

	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := NewClusterClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	op := args[0]

	switch op {
	case "status":
		if len(args) != 1 {
			return fmt.Errorf("status não recebe argumentos")
		}
		reply, err := client.Status(ctx, &StatusRequest{})
		if err != nil {
			return err
		}
		fmt.Printf("id=%s role=%s term=%d commit=%d leader=%s\n",
			reply.Id, reply.Role, reply.Term, reply.CommitIndex, reply.LeaderId)
		return nil
	case "SET", "ADD":
		if len(args) != 3 || args[1] == "" {
			return fmt.Errorf("uso: %s chave valor", op)
		}
		value, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return fmt.Errorf("valor inteiro inválido: %w", err)
		}
		req := &CommandRequest{Key: args[1], Value: value}
		var reply *CommandResponse
		if op == "SET" {
			reply, err = client.Set(ctx, req)
		} else {
			reply, err = client.Add(ctx, req)
		}
		if err != nil {
			return err
		}
		fmt.Printf("op=%s leader=%s commit=%d\n", op, reply.LeaderId, reply.CommitIndex)
		if reply.CommitIndex == 0 {
			return fmt.Errorf("comando sem confirmação do líder")
		}
		return nil
	case "GET":
		if len(args) != 2 || args[1] == "" {
			return fmt.Errorf("uso: GET chave")
		}
		reply, err := client.Get(ctx, &ReadRequest{Key: args[1]})
		if err != nil {
			return err
		}
		fmt.Printf("key=%s value=%d found=%t commit=%d\n",
			args[1], reply.Value, reply.Found, reply.CommitIndex)
		return nil
	default:
		return fmt.Errorf("comando desconhecido: %q", op)
	}
}

/*func printStatus(address string) error {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	client := NewClusterClient(conn)
	status, err := client.Status(ctx, &StatusRequest{})
	if err != nil {
		return err
	}
	fmt.Printf("role=%s term=%d commitIndex=%d\n", status.GetRole(), status.GetTerm(), status.GetCommitIndex())
	return nil
}*/
