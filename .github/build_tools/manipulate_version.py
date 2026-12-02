"""
Replace whatever version is in src/VERSION.txt
with a version that is larger than whatever is already published
on test.pypi.org or pypi.org in the same major.minor release line.
This facilitates continuous release.

Only the release line of src/VERSION.txt is considered, so that the
maintenance branch for an older runtime (e.g. 16.4.x) keeps releasing
patch versions in its own line, while main releases e.g. 18.0.x.
"""

import json
from urllib.request import urlopen

from packaging.version import InvalidVersion, Version, parse

version_file_path = "src/VERSION.txt"


def main():
    local_v = get_local_version()
    version = next_version(local_v, get_published_versions())

    with open(version_file_path, "w") as f:
        f.write(version)
    print(f"Version {local_v} in {version_file_path} becomes {version}")


def next_version(local_v: Version, published: list[Version]) -> str:
    """Return the local version, unless a version in the same major.minor line
    is already published. Then return the next patch version after it."""
    same_line = [
        v
        for v in published
        if (v.major, v.minor) == (local_v.major, local_v.minor) and not v.is_prerelease
    ]
    latest = max(same_line, default=None)
    if latest is None or local_v > latest:
        return local_v.base_version
    return f"{latest.major}.{latest.minor}.{latest.micro + 1}"


def get_local_version() -> Version:
    with open(version_file_path) as f:
        # clean up the version
        v = parse(f.read().strip())
        return parse(v.base_version)  # remove any suffices


def get_published_versions() -> list[Version]:
    versions = []
    for host in ["test.pypi.org", "pypi.org"]:
        versions.extend(get_versions(host))
    return versions


def get_versions(host: str) -> list[Version]:
    # A failure to read a host gives no versions. A version that then
    # already exists is rejected by the upload, it is never overwritten.
    try:
        releases = json.load(urlopen(f"https://{host}/pypi/spetlr/json"))["releases"]
    except Exception as e:
        print(f"WARNING: unable to read the published versions on {host}: {e}")
        return []

    versions = []
    for release in releases:
        try:
            versions.append(parse(release))
        except InvalidVersion:
            pass
    return versions


if __name__ == "__main__":
    main()
