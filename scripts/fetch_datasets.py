#!/usr/bin/env python3
"""Download the public datasets used for the README's measurements.

    python scripts/fetch_datasets.py OUT_DIR

Nothing here runs as part of the tests. Files already in OUT_DIR are kept.
Every file's SHA-256 is printed so a run can be compared with the recorded
one in docs/results/datasets.txt.

Sources:
* Numenta Anomaly Benchmark (NAB), the 47 "real" series, pinned to one
  commit of github.com/numenta/NAB.
* UCI "Individual household electric power consumption" (Hebrail & Berard,
  2012), CC BY 4.0.
* NOAA Integrated Surface Database, LaGuardia Airport hourly observations
  for 2023 (station 725030-14732), US Government public domain.
"""

from __future__ import annotations

import hashlib
import io
import sys
import time
import urllib.error
import urllib.request
import zipfile
from pathlib import Path
from urllib.parse import urlsplit

USER_AGENT = "chronodb/0.1.0"
ALLOWED_HOSTS = {
    "raw.githubusercontent.com",
    "archive.ics.uci.edu",
    "noaa-global-hourly-pds.s3.amazonaws.com",
}
TIMEOUT_SECONDS = 60
MAX_BYTES = 64 * 1024 * 1024
MAX_UNZIPPED_BYTES = 256 * 1024 * 1024
ATTEMPTS = 4

NAB_COMMIT = "ea702d75cc2258d9d7dd35ca8e5e2539d71f3140"
NAB_FILES = """
realAWSCloudwatch/ec2_cpu_utilization_24ae8d.csv realAWSCloudwatch/ec2_cpu_utilization_53ea38.csv
realAWSCloudwatch/ec2_cpu_utilization_5f5533.csv realAWSCloudwatch/ec2_cpu_utilization_77c1ca.csv
realAWSCloudwatch/ec2_cpu_utilization_825cc2.csv realAWSCloudwatch/ec2_cpu_utilization_ac20cd.csv
realAWSCloudwatch/ec2_cpu_utilization_c6585a.csv realAWSCloudwatch/ec2_cpu_utilization_fe7f93.csv
realAWSCloudwatch/ec2_disk_write_bytes_1ef3de.csv realAWSCloudwatch/ec2_disk_write_bytes_c0d644.csv
realAWSCloudwatch/ec2_network_in_257a54.csv realAWSCloudwatch/ec2_network_in_5abac7.csv
realAWSCloudwatch/elb_request_count_8c0756.csv realAWSCloudwatch/grok_asg_anomaly.csv
realAWSCloudwatch/iio_us-east-1_i-a2eb1cd9_NetworkIn.csv
realAWSCloudwatch/rds_cpu_utilization_cc0c53.csv realAWSCloudwatch/rds_cpu_utilization_e47b3b.csv
realAdExchange/exchange-2_cpc_results.csv realAdExchange/exchange-2_cpm_results.csv
realAdExchange/exchange-3_cpc_results.csv realAdExchange/exchange-3_cpm_results.csv
realAdExchange/exchange-4_cpc_results.csv realAdExchange/exchange-4_cpm_results.csv
realKnownCause/ambient_temperature_system_failure.csv
realKnownCause/cpu_utilization_asg_misconfiguration.csv
realKnownCause/ec2_request_latency_system_failure.csv
realKnownCause/machine_temperature_system_failure.csv realKnownCause/nyc_taxi.csv
realKnownCause/rogue_agent_key_hold.csv realKnownCause/rogue_agent_key_updown.csv
realTraffic/TravelTime_387.csv realTraffic/TravelTime_451.csv realTraffic/occupancy_6005.csv
realTraffic/occupancy_t4013.csv realTraffic/speed_6005.csv realTraffic/speed_7578.csv
realTraffic/speed_t4013.csv
realTweets/Twitter_volume_AAPL.csv realTweets/Twitter_volume_AMZN.csv
realTweets/Twitter_volume_CRM.csv realTweets/Twitter_volume_CVS.csv
realTweets/Twitter_volume_FB.csv realTweets/Twitter_volume_GOOG.csv
realTweets/Twitter_volume_IBM.csv realTweets/Twitter_volume_KO.csv
realTweets/Twitter_volume_PFE.csv realTweets/Twitter_volume_UPS.csv
""".split()
UCI_URL = (
    "https://archive.ics.uci.edu/static/public/235/"
    "individual+household+electric+power+consumption.zip"
)
UCI_MEMBER = "household_power_consumption.txt"
NOAA_URL = "https://noaa-global-hourly-pds.s3.amazonaws.com/2023/72503014732.csv"


def fetch(url: str) -> bytes:
    """GET one https URL from an allowed host, with a size cap and retries."""
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.hostname not in ALLOWED_HOSTS:
        raise SystemExit(f"refusing to fetch {url}: not an allowed https host")
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    delay = 2.0
    for attempt in range(1, ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                if urlsplit(response.geturl()).hostname not in ALLOWED_HOSTS:
                    raise SystemExit(f"{url} redirected to a host that is not allowed")
                data = response.read(MAX_BYTES + 1)
                if len(data) > MAX_BYTES:
                    raise SystemExit(f"{url} is larger than the {MAX_BYTES}-byte limit")
                return data
        except urllib.error.HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == ATTEMPTS:
                raise SystemExit(f"{url}: HTTP {exc.code}") from None
            retry_after = exc.headers.get("Retry-After", "")
            wait = min(float(retry_after), 60.0) if retry_after.isdigit() else delay
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            if attempt == ATTEMPTS:
                raise SystemExit(f"{url}: {exc}") from None
            wait = delay
        print(f"  retrying {url} in {wait:.0f} s", file=sys.stderr)
        time.sleep(wait)
        delay *= 2
    raise SystemExit(f"{url}: gave up")


def save(path: Path, url: str, unzip_member: str | None = None) -> None:
    if not path.exists():
        data = fetch(url)
        if unzip_member is not None:
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                info = archive.getinfo(unzip_member)
                if info.file_size > MAX_UNZIPPED_BYTES:
                    raise SystemExit(f"{unzip_member} unpacks to more than the size limit")
                data = archive.read(info)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".part")
        tmp.write_bytes(data)
        tmp.replace(path)
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    print(f"{digest.hexdigest()}  {path.stat().st_size:>10}  {path.name}")


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print(__doc__.strip().splitlines()[2].strip(), file=sys.stderr)
        return 2
    out = Path(argv[1])
    for name in NAB_FILES:
        save(
            out / "nab" / name,
            f"https://raw.githubusercontent.com/numenta/NAB/{NAB_COMMIT}/data/{name}",
        )
    save(out / "uci" / UCI_MEMBER, UCI_URL, unzip_member=UCI_MEMBER)
    save(out / "noaa" / "72503014732-2023.csv", NOAA_URL)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
