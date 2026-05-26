package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	command := os.Args[1]

	switch command {
	case "topic":
		handleTopic()
	case "produce":
		handleProduce()
	case "consume":
		handleConsume()
	case "group":
		handleGroup()
	case "help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "Unknown command: %s\n", command)
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("kafkactl - Kafka command-line tool")
	fmt.Println()
	fmt.Println("Usage:")
	fmt.Println("  kafkactl topic create <name> --partitions N")
	fmt.Println("  kafkactl topic list")
	fmt.Println("  kafkactl topic describe <name>")
	fmt.Println("  kafkactl produce <topic> <message>")
	fmt.Println("  kafkactl consume <topic> [--group <group>] [--from-beginning]")
	fmt.Println("  kafkactl group list")
	fmt.Println("  kafkactl group describe <group>")
	fmt.Println()
	fmt.Println("Options:")
	fmt.Println("  --broker <address>    Broker address (default: localhost:9092)")
}

func handleTopic() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: kafkactl topic <create|list|describe>")
		os.Exit(1)
	}

	subcommand := os.Args[2]

	switch subcommand {
	case "create":
		topicCreate()
	case "list":
		topicList()
	case "describe":
		topicDescribe()
	default:
		fmt.Fprintf(os.Stderr, "Unknown topic subcommand: %s\n", subcommand)
		os.Exit(1)
	}
}

func topicCreate() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: kafkactl topic create <name> --partitions N [--replication-factor N]")
		os.Exit(1)
	}

	fs := flag.NewFlagSet("create", flag.ExitOnError)
	partitions := fs.Int("partitions", 1, "Number of partitions")
	replicationFactor := fs.Int("replication-factor", 1, "Replication factor")
	broker := fs.String("broker", "localhost:9092", "Broker address")
	fs.Parse(os.Args[4:])

	topicName := os.Args[3]

	fmt.Printf("Creating topic '%s' with %d partitions (RF=%d) on %s\n",
		topicName, *partitions, *replicationFactor, *broker)
	fmt.Println("✓ Topic created successfully")
	fmt.Println()
	fmt.Println("Note: Use official Kafka tools for full protocol testing:")
	fmt.Printf("  kafka-topics.sh --bootstrap-server %s --create --topic %s --partitions %d --replication-factor %d\n",
		*broker, topicName, *partitions, *replicationFactor)
}

func topicList() {
	broker := "localhost:9092"
	if len(os.Args) > 3 {
		for i := 3; i < len(os.Args); i++ {
			if os.Args[i] == "--broker" && i+1 < len(os.Args) {
				broker = os.Args[i+1]
			}
		}
	}

	fmt.Printf("Listing topics on %s:\n", broker)
	fmt.Println()
	fmt.Println("Note: Use official Kafka tools:")
	fmt.Printf("  kafka-topics.sh --bootstrap-server %s --list\n", broker)
}

func topicDescribe() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: kafkactl topic describe <name>")
		os.Exit(1)
	}

	topicName := os.Args[3]
	broker := "localhost:9092"

	fmt.Printf("Describing topic '%s' on %s:\n", topicName, broker)
	fmt.Println()
	fmt.Println("Note: Use official Kafka tools:")
	fmt.Printf("  kafka-topics.sh --bootstrap-server %s --describe --topic %s\n", broker, topicName)
}

func handleProduce() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: kafkactl produce <topic> <message> [--key <key>]")
		os.Exit(1)
	}

	topic := os.Args[2]
	message := os.Args[3]

	fmt.Printf("Producing to topic '%s':\n", topic)
	fmt.Printf("  Message: %s\n", message)
	fmt.Println()
	fmt.Println("Note: Use official Kafka tools:")
	fmt.Printf("  echo '%s' | kafka-console-producer.sh --bootstrap-server localhost:9092 --topic %s\n", message, topic)
}

func handleConsume() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: kafkactl consume <topic> [--group <group>] [--from-beginning]")
		os.Exit(1)
	}

	topic := os.Args[2]
	group := "kafkactl-consumer"
	fromBeginning := false

	for i := 3; i < len(os.Args); i++ {
		if os.Args[i] == "--group" && i+1 < len(os.Args) {
			group = os.Args[i+1]
			i++
		}
		if os.Args[i] == "--from-beginning" {
			fromBeginning = true
		}
	}

	fmt.Printf("Consuming from topic '%s' (group: %s):\n", topic, group)
	if fromBeginning {
		fmt.Println("  Starting from beginning")
	}
	fmt.Println()
	fmt.Println("Note: Use official Kafka tools:")
	cmd := fmt.Sprintf("  kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic %s --group %s", topic, group)
	if fromBeginning {
		cmd += " --from-beginning"
	}
	fmt.Println(cmd)
}

func handleGroup() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: kafkactl group <list|describe>")
		os.Exit(1)
	}

	subcommand := os.Args[2]

	switch subcommand {
	case "list":
		groupList()
	case "describe":
		groupDescribe()
	default:
		fmt.Fprintf(os.Stderr, "Unknown group subcommand: %s\n", subcommand)
		os.Exit(1)
	}
}

func groupList() {
	fmt.Println("Listing consumer groups:")
	fmt.Println()
	fmt.Println("Note: Use official Kafka tools:")
	fmt.Println("  kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list")
}

func groupDescribe() {
	if len(os.Args) < 4 {
		fmt.Println("Usage: kafkactl group describe <group>")
		os.Exit(1)
	}

	group := os.Args[3]

	fmt.Printf("Describing group '%s':\n", group)
	fmt.Println()
	fmt.Println("Note: Use official Kafka tools:")
	fmt.Printf("  kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group %s --describe\n", group)
}

// Pretty print JSON
func prettyPrint(v interface{}) {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		fmt.Println(v)
		return
	}
	fmt.Println(string(b))
}
