"""Tiny HTTP client shared by the checks. Uses only the standard library."""
import json, os, subprocess, time, urllib.error, urllib.request


def endpoint_details(name):
    uri = subprocess.run(["az", "ml", "online-endpoint", "show", "-n", name, "--query", "scoring_uri", "-o", "tsv"],
                         capture_output=True, text=True, check=True).stdout.strip()
    key = subprocess.run(["az", "ml", "online-endpoint", "get-credentials", "-n", name, "--query", "primaryKey", "-o", "tsv"],
                         capture_output=True, text=True, check=True).stdout.strip()
    return uri, key


def resolve(args):
    """--url/--key win; otherwise read them from the endpoint named by --endpoint or $EP. The key is never printed or saved."""
    if args.url:
        return args.url, args.key or ""
    name = args.endpoint or os.environ.get("EP")
    if not name:
        raise SystemExit("give --url (and --key), or set --endpoint / $EP")
    return endpoint_details(name)


def post(url, key, body, raw=False, timeout=60):
    """Returns (status, parsed JSON or text, seconds). Never raises on an HTTP error status."""
    data = body if raw else json.dumps(body).encode()
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    req = urllib.request.Request(url, data=data, headers=headers)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as f:
            status, text = f.status, f.read().decode()
    except urllib.error.HTTPError as e:
        status, text = e.code, e.read().decode()
    except Exception as e:                       # network problem: report it as status 0
        return 0, str(e), time.perf_counter() - t0
    secs = time.perf_counter() - t0
    try:
        return status, json.loads(text), secs
    except ValueError:
        return status, text, secs
