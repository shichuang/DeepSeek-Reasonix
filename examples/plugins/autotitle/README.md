# Autotitle — Reasonix SDK Plugin

A minimal example plugin demonstrating the Reasonix SDK. Watches the event
stream and suggests session titles based on the first assistant response of
each turn.

## How it works

1. Connects to a Reasonix SDK server via Unix socket (`--socket`)
2. Subscribes to the event stream (`GET /events` SSE)
3. Collects the first ~200 characters of assistant text per turn
4. Extracts a short title from the first sentence
5. Logs the suggested title

## Usage

```bash
# Terminal 1: Start Reasonix in SDK mode
reasonix sdk --socket /tmp/reasonix.sock

# Terminal 2: Run the autotitle plugin
go run . --socket /tmp/reasonix.sock
```

## Building

```bash
go build -o reasonix-autotitle .
./reasonix-autotitle --socket /tmp/reasonix.sock
```

## SDK API surface used

- `reasonixsdk.Dial(ctx, socketPath)` — connect to Reasonix
- `client.Health.Check(ctx)` — verify connectivity
- `client.Events.Subscribe(ctx)` — long-lived SSE event stream
- Event types: `TurnStarted`, `Text`, `Message`, `TurnDone`
