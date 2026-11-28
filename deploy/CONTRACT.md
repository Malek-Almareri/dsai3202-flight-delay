# Endpoint contract: flight arrival delay (`flight-delay-gbt`)

**What it does:** for each scheduled flight, returns the probability that it arrives 15 or more minutes late, and a flag (1 = flagged as likely late). It is meant to be called about two hours before the scheduled departure.

**What it accepts: computed features, not raw flight records.** The 14 fields below must be computed by the caller. Section "Computing the features" says how. A ready example is `deploy/sample-request.json` (5 real flights from July 2022).

## Request

`POST <scoring URI>` with headers `Authorization: Bearer <endpoint key>` and `Content-Type: application/json`.
Body: `{"data": [ {row}, ... ]}` with 1 to 1,000 rows. An optional `"id"` in a row (text or number) is returned unchanged in `ids`, so answers can be matched to rows.

| Field | Type | Allowed values | Meaning |
|---|---|---|---|
| `carrier` | text | 1 to 12 characters | Operating airline code, for example `WN` |
| `origin` | text | 1 to 12 characters | Origin airport code, for example `JFK` |
| `dest` | text | 1 to 12 characters | Destination airport code |
| `route` | text | 1 to 12 characters | `origin-dest`, for example `JFK-LAX` |
| `dep_hour` | whole number | 0 to 23 | Scheduled departure hour (local clock) |
| `arr_hour` | whole number | 0 to 23 | Scheduled arrival hour (local clock) |
| `day_of_week` | whole number | 1 to 7 | 1 = Monday to 7 = Sunday |
| `origin_sched_flights_hour` | whole number | 0 to 500 | Flights scheduled to leave the same origin in the same hour that day |
| `distance` | number | 1 to 6000 | Miles |
| `sched_elapsed_min` | number | 1 to 1000 | Scheduled gate-to-gate minutes |
| `is_weekend` | true or false (or 1, 0) | | Saturday or Sunday |
| `origin_delay_rate_7d` | number or `null` | 0 to 1 | Share of recent flights from this origin that arrived 15+ minutes late |
| `carrier_delay_rate_7d` | number or `null` | 0 to 1 | Same, for this carrier |
| `route_delay_rate_7d` | number or `null` | 0 to 1 | Same, for this route |

The three rates may be `null` when there is no usable history. A carrier, airport or route that the model never saw in training is accepted and treated as missing; the answer is then less reliable.

Example row:
```json
{"id": "2022-07-01|WN|1234|DEN|PHX|8", "carrier": "WN", "origin": "DEN", "dest": "PHX", "route": "DEN-PHX", "dep_hour": 8,
 "arr_hour": 10, "day_of_week": 5, "origin_sched_flights_hour": 42, "distance": 602.0, "sched_elapsed_min": 105.0,
 "is_weekend": false, "origin_delay_rate_7d": 0.21, "carrier_delay_rate_7d": 0.26, "route_delay_rate_7d": null}
```

## Response (HTTP 200)

```json
{"model": "flight-delay-gbt:1", "threshold": 0.163604, "n": 1, "ids": ["..."],
 "probabilities": [0.2871], "predictions": [1]}
```
`probabilities` are rounded to 6 decimals. `predictions[i]` is 1 when `probabilities[i] >= threshold`. The threshold is the one that gave the best F1 on the validation month; it flags about half of all flights, so use the probability for ranking and the flag for a simple alert. `model` names the exact registered version that answered.

## Errors

Bad input never crashes the service. It returns **HTTP 400** with a JSON body that says what is wrong and lists the expected fields:
```json
{"error": "row 0: dep_hour must be a whole number from 0 to 23, got 27", "expected_columns": ["carrier", "..."]}
```
| Situation | Status | `error` says |
|---|---|---|
| Empty body | 400 | empty body |
| Body is not JSON | 400 | body is not valid JSON |
| No list under `data`, or an empty list | 400 | send an object with a list under the key 'data' / 'data' is empty |
| More than 1,000 rows | 400 | too many rows |
| A field is missing, has the wrong type, or is out of range (first 10 problems listed) | 400 | row N: the field and the allowed values |
| Missing or wrong key | 401 | (Azure's own message) |

## Computing the features

Schedule features come from the published schedule: `carrier`, `origin`, `dest`, `route = origin + "-" + dest`, `dep_hour = floor(CRSDepTime / 100)` and `arr_hour = floor(CRSArrTime / 100)` (HHMM times, taken modulo 24), `day_of_week` (Monday = 1), `distance`, `sched_elapsed_min`, `is_weekend = day_of_week >= 6`.

`origin_sched_flights_hour`: count the flights scheduled from the same origin, on the same date, in the same departure hour. All scheduled flights count, cancelled ones included, because the schedule is known in advance.

History rates (`*_delay_rate_7d`): for the same origin (or carrier, or route), take the **completed** flights on the 7 calendar days **before** the flight date (never the flight's own day). The rate is the share that arrived 15 or more minutes late. It is `null` if there are fewer than 30 such flights (origin, carrier) or fewer than 10 (route).

The reference implementation is `tools/build_features.py` (batch, over a whole table) and its definitions are in `FEATURES.md`. The service does **not** look history up; a caller needs access to recent flight outcomes to compute the rates. This is a stated limitation. An online feature store would remove it.

## Limits

* Trained on January to April 2022 flights only; a different season or year may behave differently.
* No weather, no same-day delay history, clock times are local with no time zones.
* At most 1,000 rows per request.
