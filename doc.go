// Package srv coordinates startup, readiness, and graceful shutdown for Go services.
// Register shared resources before the endpoints that depend on them. An App starts
// components in registration order and shuts them down in reverse stage order.
package srv
