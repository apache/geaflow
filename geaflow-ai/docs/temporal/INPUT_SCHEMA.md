# Event input schema and validation

`TemporalJsonCodec` enforces the strict JSON boundary for normalized events. CLI input uses UTF-8 JSONL, with one complete JSON object per line and no blank lines, comments, or surrounding array brackets. The supported event schema version is `2`.

## Event fields

| Field | Type | Contract |
| --- | --- | --- |
| `schemaVersion` | Integer | Required; must be exactly `2` |
| `id` | String | Required nonblank event ID, checked globally across all keys and scopes |
| `operation` | String | Required; `ASSERT`, `CORRECT`, or `RETRACT` (case-sensitive) |
| `subject` | Object | Required `id` and `label`; `label` may be `null` only for `RETRACT` |
| `predicate` | String | Required nonblank predicate |
| `scope` | String | Required nonblank scope; forms part of `FactKey` |
| `factId` | String | Required nonblank fact-object ID |
| `value` | Object or null | Required; fact value object for `ASSERT` and `CORRECT`, or `null` for `RETRACT` |
| `validFrom` | String | Required valid-interval start timestamp |
| `validTo` | String or null | Required field; end timestamp strictly after `validFrom`, or `null` for an open-ended interval |
| `recordedAt` | String | Required system-knowledge timestamp |
| `evidence` | Array | Required nonempty array; each element contains `id`, `source`, and `content` |
| `target` | String or null | Required nonnull version ID for `CORRECT` and `RETRACT`; omitted or `null` for `ASSERT` |
| `payloadHash` | String | Optional; when provided, must match the computed canonical SHA-256 hash |

All timestamps must be ISO-8601 UTC strings ending in `Z`, preserving nanosecond precision (for example, `2024-01-01T00:00:00.000000001Z`). Numeric epoch values and offset strings such as `+00:00` are rejected at this boundary. Open interval ends are represented as JSON `null` rather than a string or `Long.MAX_VALUE`.

The parser rejects unknown fields, duplicate JSON object keys, and malformed or trailing JSON content. All required string fields must be nonblank, and numeric or boolean literals are never coerced into strings. Event normalization applies Unicode NFC and deterministic evidence ordering, while candidate retrieval uses its own separate lowercase and whitespace normalization.

## Values and provenance

A literal fact uses the following `value` structure:

```json
{"kind":"LITERAL","value":"Beijing"}
```

An entity relationship references another entity and specifies its label:

```json
{"kind":"ENTITY_REF","value":"acme","label":"organization"}
```

Each `Evidence` element embeds its originating `Source`. The evidence `id`, source `id`, source `name`, and `content` fields must all be nonblank strings:

```json
{
  "id": "evidence-1",
  "source": {"id": "registry", "name": "City Registry"},
  "content": "The original record places Alice in Beijing."
}
```

A `Source` carries no numeric priority score. While candidate retrieval surfaces relevant text, supporting provenance always enters through the explicit event evidence path.

## Complete assertion

The JSON object below is formatted across multiple lines for readability; in a JSONL input file, serialize each event on a single line.

```json
{
  "schemaVersion": 2,
  "id": "city-01-assert",
  "operation": "ASSERT",
  "subject": {"id": "alice", "label": "person"},
  "predicate": "city",
  "scope": "profile",
  "factId": "fact-beijing",
  "value": {"kind": "LITERAL", "value": "Beijing"},
  "validFrom": "2024-01-01T00:00:00Z",
  "validTo": "2024-02-01T00:00:00Z",
  "recordedAt": "2024-03-01T00:00:00Z",
  "evidence": [{
    "id": "city-evidence-1",
    "source": {"id": "registry", "name": "City Registry"},
    "content": "The original record places Alice in Beijing."
  }],
  "target": null
}
```

The complete [city fixture](../../src/main/resources/temporal/example-events.jsonl) demonstrates evidence merging, partial correction, conflict coexistence, and partial retraction using actual version target IDs.

## Complete relationship assertion

The synthetic [relationship.jsonl](examples/relationship.jsonl) fixture stores the following event on a single line. It establishes `FactKey(alice,worksAt,profile)` with an entity reference, where `acme` represents a target entity ID rather than a literal string. All persons, organizations, and evidence items in this example are fictional.

```json
{
  "schemaVersion": 2,
  "id": "employment-01",
  "operation": "ASSERT",
  "subject": {"id": "alice", "label": "person"},
  "predicate": "worksAt",
  "scope": "profile",
  "factId": "employment",
  "value": {"kind": "ENTITY_REF", "value": "acme", "label": "organization"},
  "validFrom": "2024-01-01T00:00:00Z",
  "validTo": null,
  "recordedAt": "2024-03-01T00:00:00Z",
  "evidence": [{
    "id": "employment-evidence-1",
    "source": {"id": "synthetic-registry", "name": "Synthetic Employment Registry"},
    "content": "Fictional example: Alice works at Acme."
  }],
  "target": null
}
```

Execute this fixture using the commands in [EXAMPLES](EXAMPLES.md#relationship-and-target-retry). The documentation gate verifies that this JSON block matches `relationship.jsonl` and asserts the resulting entity reference.

## Targeted operations

For `CORRECT`, provide the replacement fact `value` alongside the returned target version ID. For `RETRACT`, provide `value: null` along with the key fields, `factId`, valid interval, `recordedAt` timestamp, nonempty `evidence`, and `target` version ID; `subject.label` remains a required JSON key but may be set to `null`.

Resolve target version IDs against the state at the event's canonical system-time position, which may include versions produced by earlier events within the same batch. A valid target must belong to the same `FactKey`, be `ACTIVE` at that system-time position, and overlap the operation's valid interval. Because out-of-order late insertions can invalidate downstream target chains, the complete proposed timeline is validated prior to commit. Missing targets are never inferred automatically. Treat version IDs as opaque identifiers; legacy fragment-number IDs must be replayed and rebound to `v2` hashes.

## Validation errors

| Code | Meaning |
| --- | --- |
| `REJECT_INPUT` | Malformed JSON, invalid field/type/timestamp/value, unknown CLI option, or invalid argument |
| `REJECT_SCHEMA_VERSION` | Unsupported event `schemaVersion` |
| `REJECT_REFERENCE_INTEGRITY` | Inconsistent entity, evidence, source, graph, or relation reference |
| `REJECT_TARGET_REQUIRED` | `CORRECT` or `RETRACT` is missing an explicit `target` version ID |
| `REJECT_TARGET_NOT_FOUND` | Specified `target` does not exist under the event's `FactKey` |
| `REJECT_TARGET_INACTIVE` | Specified `target` is not `ACTIVE` at the event's canonical position |
| `REJECT_TARGET_NO_OVERLAP` | Operation's valid interval does not overlap the target version's valid interval |
| `REJECT_EVENT_ID_REUSE` | An already accepted event ID was resubmitted with different canonical content |

In Java, validation errors throw `TemporalValidationException` exposing `getCode()`. In the CLI, validation errors exit with status `2` and print a JSON error payload to `stderr` (adding the input file path and one-based line number for JSONL line failures). Runtime or I/O errors exit with status `3` and report `REJECT_EXECUTION`. When running UDGA commands, `stderr` may also include runtime log output.

See [SEMANTICS.md](SEMANTICS.md) for batch atomicity rules and [API.md](API.md) for persistence formats. Note that event `schemaVersion: 2` and checkpoint-envelope `schemaVersion: 1` apply to different artifacts.
