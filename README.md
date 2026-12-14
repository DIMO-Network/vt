# vt

## Overview

The DIMO vt is being developed to deliver real-time vehicle notifications via webhooks. It aims to provide scalable and flexible event handling using Kafka.

## How To

Most actions are done via make commands. use `make help` to see all available commands.

```bash
make help
Specify a subcommand:
  build                build the binary
  run                  run the binary
  clean                clean the binary
  install              install the binary
  tidy                 tidy the go mod
  test                 run tests
  lint                 run linter
  docker               build docker image
  tools-golangci-lint  install golangci-lint
  add-migration        Generate migration file specify name with name=your_migration_name
  generate             run all file generation for the project
  generate-swagger     generate swagger documentation
  generate-go          run go generate
  ...
```

To create a db:

`$ docker compose up -d`

Add a migrations:
`$ make add-migration name=<migration_name>`

Migrate DB to latest:
`$ go run cmd/vt/main.go -migrate="only"`

To regenerate models:
`$ make generate-sqlboiler`

# Running locally

- in your postgres: `create database vt with owner dimo;` make sure you have user `dimo` setup in your local db.
- check to see if kafka is installed locally `brew services list`
- install kafka with brew services
- list all topics: `/opt/homebrew/opt/kafka/bin/kafka-topics --list --bootstrap-server localhost:9092`
- Create a topic:
- `/opt/homebrew/opt/kafka/bin/kafka-topics --create --topic topics.signals --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1`
- Make sure to check .env to have the correct KAFKA_BROKERS and DEVICE_SIGNALS_TOPIC name

## API Documentation

The vt provides webhook functionality for real-time vehicle telemetry notifications. Webhooks can be triggered by vehicle signals (like speed) or events (like harsh braking).

### Authentication and access

A webhook belongs to a DID. To call the API, sign in at dauth as that DID, naming vt's public URL (`PUBLIC_URL`) as the audience, with scope `read` to list and `write` to change anything. Present the identity token under the DPoP scheme, with a proof for each request:

```
Authorization: DPoP <identity token>
DPoP: <proof for this method and URL, from the key the token is bound to>
```

A bearer token, a token signed in for another service, and a data token from dauth's `/exchange` are all refused.

What a webhook is sent is decided by the org host (`ORG_HOST_URL`), the same authority dauth asks before issuing a data token. vt asks it, as its own DID (`VT_DID`), what the webhook's owner may read of the vehicle:

| Data | Abilities the owner needs |
| --- | --- |
| A signal | Those listed for it by `GET /v1/webhooks/signals`: `telemetry:read`, `location:precise` or `location:approximate` |
| An event | `telemetry:read` and `location:precise` |

- **Subscribing** a vehicle needs a grant that covers the webhook's data now; otherwise the request is refused with 403.
- **Each delivery** needs a grant that covers the reading's own timestamp. A reading from outside the grant's window is skipped. If the owner has no grant over the vehicle at all (never had one, or it was revoked), the vehicle is unsubscribed from the webhook.
- An answer from the org host is reused for `GRANT_CACHE_TTL` (default 1m), so a revoked grant can keep delivering for that long.
- If the org host or dauth cannot be reached, nothing is delivered and nothing is unsubscribed; the reading is retried.

Vehicles are named by DID, exactly as the telemetry names them in the CloudEvent `subject`.

Webhooks registered under a developer licence, before owners were DIDs, are kept in the database under an owner of the form `legacy:0x…`. No one can sign in as that owner, so they are not listed and do not fire.

### Webhook Registration

To register a webhook, make a POST request to `/v1/webhooks` with the following payload:

```json
{
  "service": "signals",
  "metricName": "vss.speed",
  "condition": "value > 55",
  "coolDownPeriod": 30,
  "description": "Alert when vehicle speed exceeds 55 mph",
  "displayName": "Speed Alert",
  "targetURL": "https://example.com/webhook",
  "status": "enabled",
  "verificationToken": "your-verification-token"
}
```

#### Required Fields

- `service`: The subsystem producing the metric:
  - `"signals"` — metricName uses schema prefix, e.g. `"vss.speed"`
  - `"events"` — metricName is the full event name, e.g. `"behavior.harshBraking"`
- `metricName`: The signal/event name to monitor (e.g., `"vss.speed"`, `"behavior.harshBraking"`)
- `condition`: A CEL expression that determines when the webhook fires
- `coolDownPeriod`: Minimum seconds between successive webhook calls
- `targetURL`: HTTPS endpoint that will receive webhook notifications. It must be reachable on the public internet: URLs whose host is, or resolves to, a loopback, private (RFC 1918), carrier-grade NAT, link-local (including `169.254.169.254`), unique-local IPv6 or other reserved address are rejected with `400`, as are URLs with credentials (`user:pass@`). The same rule is enforced on every delivery at connect time, so a hostname later re-pointed at an internal address fails delivery. Deliveries follow at most 3 redirects and never from `https` to `http`.
- `verificationToken`: Token your endpoint must return during verification

#### Optional Fields

- `description`: Human-friendly explanation of the webhook's purpose
- `displayName`: User-friendly name for the webhook (must be unique per developer) if not provided, it will be set the to the Id of the webhook.
- `status`: Initial webhook state ("enabled" or "disabled", defaults to enabled)

### CEL Conditions

CEL (Common Expression Language) conditions determine when webhooks fire. The API validates conditions during webhook creation and provides different variables based on the service type.

#### Signal Conditions (signals)

For signal webhooks, these variables are available in CEL expressions:

- `value`: Generic value field will either be a number or a string depending on the signal definition
- `source`: Signal source identifier
- `previousValue`: Previous signal value as a number or a string depending on the signal definition
- `previousSource`: Previous signal source

For location-type signals, additional variables are available:

- `value.latitude`: Current latitude coordinate
- `value.longitude`: Current longitude coordinate
- `value.hdop`: Current Horizontal Dilution of Precision
- `previousValue.latitude`: Previous latitude coordinate
- `previousValue.longitude`: Previous longitude coordinate
- `previousValue.hdop`: Previous Horizontal Dilution of Precision

**Examples:**

```javascript
// Simple threshold
"value > 55";

// Range check
"value >= 10.0 && value <= 50.0";

// Change detection
"valueNumber != previousValueNumber";

// Combine conditions
"valueNumber > 20 && valueNumber != previousValue";

// String conditions
"valueString == 'active'";

// String contains check
"valueString.contains('emergency')";

// Location-based conditions
"value.latitude > 40.0 && value.longitude < -70.0";

// GPS accuracy check
"value.hdop < 5.0";
```

#### Geographic Distance Function

The `geoDistance` function is available for location-based conditions and calculates the distance in kilometers between two geographic coordinates using the Haversine formula.

**Syntax:**

```javascript
geoDistance(lat1, lon1, lat2, lon2);
```

**Parameters:**

- `lat1`: First location's latitude (decimal degrees)
- `lon1`: First location's longitude (decimal degrees)
- `lat2`: Second location's latitude (decimal degrees)
- `lon2`: Second location's longitude (decimal degrees)

**Returns:** Distance in kilometers as a floating-point number

**Examples:**

```javascript
// Check if vehicle is within 10km of a specific location
"geoDistance(value.latitude, value.longitude, 40.7128, -74.0060) < 10.0";

// Detect significant movement from previous location
"geoDistance(value.latitude, value.longitude, previousValue.latitude, previousValue.longitude) > 5.0";

// Geofencing with accuracy check
"geoDistance(value.latitude, value.longitude, 37.7749, -122.4194) <= 1.0 && value.hdop < 5.0";

// Distance range check (between 50km and 100km from a point)
"geoDistance(value.latitude, value.longitude, 51.5074, -0.1278) >= 50.0 && geoDistance(value.latitude, value.longitude, 51.5074, -0.1278) <= 100.0";
```

#### Event Conditions (events)

For event webhooks, these variables are available:

- `name`: Event name
- `source`: Event source identifier
- `durationNs`: Event duration in nanoseconds
- `metadata`: Event metadata as string
- `previousName`: Previous event name
- `previousSource`: Previous event source
- `previousDurationNs`: Previous event duration
- `previousMetadata`: Previous event metadata

**Examples:**

```javascript
// Specific event type
"name == 'HarshBraking'";

// Duration threshold
"durationNs > 1000000000";

// Metadata contains
"metadata.contains('emergency')";

// Complex conditions
"name == 'HarshBraking' && source == '0x1234567890abcdef1234567890abcdef12345678' && durationNs > 500";
```

#### CEL Expression Guidelines

1. **Return Boolean**: All conditions must evaluate to true/false
2. **Validation**: Conditions are validated when creating/updating webhooks
3. **Performance**: Simple conditions perform better than complex ones
4. **Cross-Type Comparisons**: Numeric comparisons work across int/float types

### Display Name Behavior

Display names provide user-friendly identification for webhooks and have specific behavior:

#### Uniqueness

- Display names must be unique per owner
- The uniqueness constraint is case-insensitive

#### Automatic Assignment

- If no display name is provided, the webhook ID is used as the display name
- This ensures every webhook has a display name

### Available Signals

To get a list of available signals for the `metricName` field, make a GET request to `/v1/webhooks/signals`. This returns signal definitions including:

- Signal name (for use in metricName)
- Description of what the signal represents
- Unit of measurement
- Data type (determines which CEL variables to use)

### Webhook Verification

Before accepting a webhook registration, the API verifies your endpoint:

1. Sends a POST request to your targetURL with `{"verification": "test"}`
2. Expects a 200 response containing your verification token
3. Registration fails if verification doesn't succeed within 10 seconds

### Updating a Webhook

`PUT /v1/webhooks/{webhookId}` changes only the fields you send (`condition`, `coolDownPeriod`, `targetURL`, `status`, `description`, `displayName`). A webhook can only be read, updated, deleted or (un)subscribed by its owner; anyone else gets `404`.

Changing `targetURL` requires `verificationToken`. The new URL must pass the same URL rules and the same verification as registration before the change is saved; if it does not, the request fails with `400` and the webhook keeps its current URL. Sending the current `targetURL` unchanged, or not sending it, needs no token.

```json
{
  "targetURL": "https://example.com/new-webhook",
  "verificationToken": "your-verification-token"
}
```

### Webhook Payload

When a webhook is triggered, a [CloudEvent](github.com/DIMO-Network/cloudevent?tab=readme-ov-file#example-cloudevent-json) is sent to the targetURL.
The subject of the vehicle is the [DID](https://github.com/DIMO-Network/cloudevent?tab=readme-ov-file#decentralized-identifier-did-formats) of the vehicle that triggered the webhook.

Example of a signal webhook payload:

```json
{
  "id": "16392596-22da-4599-a865-b176948069fb", // UUID of the specific payload of the webhook
  "source": "vt",
  "producer": "1fab16e0-3a51-4118-bc3a-6b6d2fecfe13", // UUID of the webhook
  "specversion": "1.0", // Version of the spec always 1.0
  "subject": "did:dimo:7f3c9a51d2e84b06", // DID of the vehicle
  "time": "2025-08-13T10:15:07.630545Z", // Timestamp of the cloudevent was created
  "type": "dimo.trigger", // Type of the cloudevent always dimo.trigger when sent from a webhook
  "datacontenttype": "application/json", // Content type of the data always application/json
  "dataversion": "signals/v1.0", // Versioning for the data field in the payload.
  "data": {
    "service": "signals", // Service that sent the signal
    "metricName": "vss.speed", // Name of the signal/event
    "webhookId": "1fab16e0-3a51-4118-bc3a-6b6d2fecfe13", // UUID of the webhook
    "webhookName": "Speed Alert", // Display    Name of the webhook
    "assetDID": "did:dimo:7f3c9a51d2e84b06", // DID of the vehicle
    "condition": "valueNumber \u003e 20", // Condition that was used to trigger the webhook escaped for json
    "signal": {
      "name": "speed", // Name of the signal
      "unit": "km/h", // Unit of the signal
      "timestamp": "2025-08-13T10:15:04.610342Z", // Timestamp of the signal was captured
      "source": "0xF26421509Efe92861a587482100c6d728aBf1CD0", // 0xAddress of the connection that produced the signal
      "producer": "did:dimo:5b1e0c77a9f24d13", // DID of the device that produced the signal
      "valueType": "float64", // data type of the value field either float64 or string
      "value": 25 // Value of the signal
    }
  }
}
```
