// Package client is the Go KV client: leader discovery through NOT_LEADER
// hints, retries with jittered exponential backoff, per-attempt timeouts,
// and exactly-once writes through a server-side session.
package client
