"""List the years available for a PVDAQ system in the OEDI parquet data lake.

Usage: python pvdaq_years.py 1199
"""
import argparse
import re
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

BUCKET_URL = "https://oedi-data-lake.s3.amazonaws.com/"
NS = {"s3": "http://s3.amazonaws.com/doc/2006-03-01/"}


def list_s3(prefix):
    """Return all 'folder' prefixes and object keys directly under prefix."""
    entries, token = [], None
    while True:
        params = {"list-type": "2", "prefix": prefix, "delimiter": "/"}
        if token:
            params["continuation-token"] = token
        url = BUCKET_URL + "?" + urllib.parse.urlencode(params)
        with urllib.request.urlopen(url, timeout=30) as resp:
            root = ET.fromstring(resp.read())
        entries += [e.text for e in root.findall("s3:CommonPrefixes/s3:Prefix", NS)]
        entries += [e.text for e in root.findall("s3:Contents/s3:Key", NS)]
        if root.findtext("s3:IsTruncated", namespaces=NS) == "true":
            token = root.findtext("s3:NextContinuationToken", namespaces=NS)
        else:
            return entries


def extract_year(relative_name):
    # Prefer an explicit Hive-style partition like "year=2023"
    m = re.search(r"year=(\d{4})", relative_name)
    if m:
        return int(m.group(1))
    # Fall back to any standalone 4-digit number that looks like a year
    m = re.search(r"(?<!\d)((?:19|20)\d{2})(?!\d)", relative_name)
    return int(m.group(1)) if m else None


def main():
    parser = argparse.ArgumentParser(description="List available years for a PVDAQ system")
    parser.add_argument("system_id", type=int, help="PVDAQ system ID, e.g. 1199")
    args = parser.parse_args()

    prefix = f"pvdaq/parquet/pvdata/system_id={args.system_id}/"
    entries = list_s3(prefix)

    if not entries:
        sys.exit(f"Nothing found under {prefix}")

    years = set()
    unmatched = []
    for entry in entries:
        year = extract_year(entry[len(prefix):])
        if year:
            years.add(year)
        else:
            unmatched.append(entry)

    if years:
        print(f"System {args.system_id}: " + ", ".join(str(y) for y in sorted(years)))
    for entry in unmatched:
        print(f"(no year found in: {entry})")


if __name__ == "__main__":
    main()