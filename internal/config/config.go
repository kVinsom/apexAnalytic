package config

import (
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
	"time"
)

type Agent struct {
	Token     string    `json:"token"`
	Site      string    `json:"site"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
	LogTypes  []string  `json:"log_types,omitempty"`
	Datasets  []string  `json:"datasets,omitempty"`
}
type Config struct {
	Instance                                                 string
	ConsumerTopics                                           []string
	Brokers                                                  []string
	Agents                                                   []Agent
	ESURL, ESKey, Listen, Admin, Topic, Critical, DLQ, Group string
}

func Load(role string) (Config, error) {
	c := Config{Brokers: strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","), ESURL: env("ES_URL", "http://localhost:9200"), ESKey: os.Getenv("ES_API_KEY"), Listen: env("LISTEN", ":8080"), Admin: env("ADMIN_LISTEN", "127.0.0.1:9090"), Topic: "apex.events.v1", Critical: "apex.audit.v1", DLQ: "apex.dlq.v1", Group: env("KAFKA_GROUP", "apex-indexer-v1")}
	c.ConsumerTopics = strings.Split(env("KAFKA_TOPICS", c.Topic+","+c.Critical), ",")
	c.Instance = env("INSTANCE_ID", "")
	for _, topic := range c.ConsumerTopics {
		if topic != c.Topic && topic != c.Critical {
			return c, errors.New("unsupported consumer topic")
		}
	}
	if role == "receiver" {
		if err := json.Unmarshal([]byte(os.Getenv("AGENTS_JSON")), &c.Agents); err != nil {
			return c, errors.New("AGENTS_JSON must contain agent credentials")
		}
		if len(c.Agents) == 0 || len(c.Agents) > 64 {
			return c, errors.New("require 1..64 agents")
		}
		tokens := map[string]bool{}
		for _, a := range c.Agents {
			if len(a.Token) < 24 || a.Site == "" || len(a.Site) > 128 || tokens[a.Token] {
				return c, errors.New("unique token, bounded site and >=24 byte token required")
			}
			for _, kind := range a.LogTypes {
				switch kind {
				case "access", "application", "frontend", "infrastructure", "security", "audit":
				default:
					return c, errors.New("invalid agent log scope")
				}
			}
			if len(a.Datasets) > 32 {
				return c, errors.New("agent dataset scope exceeds 32 entries")
			}
			for _, dataset := range a.Datasets {
				if dataset == "" || len(dataset) > 64 {
					return c, errors.New("invalid agent dataset scope")
				}
			}
			tokens[a.Token] = true
		}
	}
	for _, broker := range c.Brokers {
		if _, _, err := net.SplitHostPort(broker); err != nil {
			return c, errors.New("Kafka brokers require host:port")
		}
	}
	u, err := url.Parse(c.ESURL)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return c, errors.New("invalid ES URL")
	}
	if c.Brokers[0] == "" || (!strings.HasPrefix(c.ESURL, "http://") && !strings.HasPrefix(c.ESURL, "https://")) {
		return c, errors.New("invalid dependency address")
	}
	return c, nil
}
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
