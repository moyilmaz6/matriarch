"""Release automation on the GitHub REST API. Usage: release.py pr | tag"""

import base64
import datetime
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request

API = "https://api.github.com"
BRANCH = "release"
BASE = "main"
HEADER = "# Changelog"
TAG_RE = re.compile(r"^v(\d+)\.(\d+)\.(\d+)$")
SUBJECT_RE = re.compile(r"^(\w+)(?:\(([^)]*)\))?(!)?: (.+)$")
RELEASE_RE = re.compile(r"^release: v(\d+\.\d+\.\d+)")
SECTIONS = [("breaking", "Breaking changes"), ("feat", "Features"), ("fix", "Fixes")]


class NotFound(Exception):
    pass


def repo():
    return os.environ["GITHUB_REPOSITORY"]


def call(method, path, body=None, params=None):
    url = path if path.startswith("https://") else API + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method)
    request.add_header("Authorization", "Bearer " + os.environ["GITHUB_TOKEN"])
    request.add_header("Accept", "application/vnd.github+json")
    request.add_header("X-GitHub-Api-Version", "2022-11-28")
    try:
        with urllib.request.urlopen(request) as response:
            raw = response.read()
            return (json.loads(raw) if raw else None), response.headers
    except urllib.error.HTTPError as error:
        if error.code == 404:
            raise NotFound(path)
        raise SystemExit(f"{method} {path}: {error.code} {error.read().decode()}")


def head_sha():
    """The commit the workflow runs on, else the head of main."""
    return os.environ.get("GITHUB_SHA") or get(f"/repos/{repo()}/commits/{BASE}")["sha"]


def get(path, params=None):
    return call("GET", path, params=params)[0]


def pages(path, params=None):
    params = dict(params or {}, per_page=100)
    page = 1
    while True:
        items = get(path, dict(params, page=page))
        if isinstance(items, dict):
            items = items.get("commits", [])
        if not items:
            return
        yield from items
        if len(items) < 100:
            return
        page += 1


def last_tag():
    best = None
    for tag in pages(f"/repos/{repo()}/tags"):
        match = TAG_RE.match(tag["name"])
        if match:
            version = tuple(int(part) for part in match.groups())
            if best is None or version > best[0]:
                best = (version, tag["name"], tag["commit"]["sha"])
    return best or ((0, 0, 0), "v0.0.0", None)


def commits_since(sha, head):
    if sha is None:
        return list(pages(f"/repos/{repo()}/commits", {"sha": head}))[::-1]
    return list(pages(f"/repos/{repo()}/compare/{sha}...{head}"))


def classify(commit):
    message = commit["commit"]["message"]
    subject = message.splitlines()[0]
    if RELEASE_RE.match(subject):
        return None
    match = SUBJECT_RE.match(subject)
    breaking = bool(re.search(r"^BREAKING[ -]CHANGE:", message, re.M))
    kind, scope, text = None, None, subject
    if match:
        kind, scope, bang, text = match.group(1), match.group(2), match.group(3), match.group(4)
        breaking = breaking or bool(bang)
    if breaking:
        section = "breaking"
    elif kind in ("feat", "fix"):
        section = kind
    else:
        return None
    entry = f"{scope}: {text}" if scope else text
    return section, f"- {entry} ({commit['sha'][:7]})"


def bump(version, kinds):
    major, minor, patch = version
    if "breaking" in kinds:
        return (major, minor + 1, 0) if major == 0 else (major + 1, 0, 0)
    if "feat" in kinds:
        return (major, minor + 1, 0)
    return (major, minor, patch + 1)


def render(version, entries):
    lines = [f"## v{version} ({datetime.date.today().isoformat()})", ""]
    for key, title in SECTIONS:
        if entries.get(key):
            lines += [f"### {title}", ""] + entries[key] + [""]
    return "\n".join(lines)


def read_file(path, ref):
    data = get(f"/repos/{repo()}/contents/{path}", {"ref": ref})
    return base64.b64decode(data["content"]).decode(), data["sha"]


def insert(changelog, section):
    body = changelog[len(HEADER):].lstrip("\n") if changelog.startswith(HEADER) else changelog
    return f"{HEADER}\n\n{section}\n{body}".rstrip("\n") + "\n"


def section_of(changelog, version):
    match = re.search(rf"^## v{re.escape(version)} .*?(?=^## v|\Z)", changelog, re.M | re.S)
    return match.group(0).strip() if match else ""


def pr():
    head = head_sha()
    version, name, tag_sha = last_tag()
    if tag_sha == head:
        print(f"{name} is already at {head}")
        return
    entries = {}
    for commit in commits_since(tag_sha, head):
        classified = classify(commit)
        if classified:
            entries.setdefault(classified[0], []).append(classified[1])
    if not entries:
        print("no feat, fix or breaking commits since " + name)
        return
    new = ".".join(str(part) for part in bump(version, entries))
    changelog, file_sha = read_file("CHANGELOG.md", head)
    updated = insert(changelog, render(new, entries))

    ref = f"/repos/{repo()}/git/refs"
    try:
        call("PATCH", f"{ref}/heads/{BRANCH}", {"sha": head, "force": True})
    except SystemExit:
        call("POST", ref, {"ref": f"refs/heads/{BRANCH}", "sha": head})
    call("PUT", f"/repos/{repo()}/contents/CHANGELOG.md", {
        "message": f"release: v{new}",
        "content": base64.b64encode(updated.encode()).decode(),
        "sha": file_sha,
        "branch": BRANCH,
    })

    title = f"release: v{new}"
    body = f"Merging this tags v{new} and publishes the image and the chart.\n\n{section_of(updated, new)}"
    owner = repo().split("/")[0]
    open_prs = get(f"/repos/{repo()}/pulls", {"state": "open", "head": f"{owner}:{BRANCH}", "base": BASE})
    if open_prs:
        call("PATCH", f"/repos/{repo()}/pulls/{open_prs[0]['number']}", {"title": title, "body": body})
    else:
        call("POST", f"/repos/{repo()}/pulls", {"title": title, "body": body, "head": BRANCH, "base": BASE})
    print(title)


def output(**values):
    path = os.environ.get("GITHUB_OUTPUT")
    if path:
        with open(path, "a") as out:
            for key, value in values.items():
                out.write(f"{key}={value}\n")


def tag():
    head = head_sha()
    merged = [
        p for p in get(f"/repos/{repo()}/commits/{head}/pulls") or []
        if p.get("merged_at") and p.get("merge_commit_sha") == head and p["head"]["ref"] == BRANCH and p["base"]["ref"] == BASE
    ]
    match = RELEASE_RE.match(merged[0]["title"]) if merged else None
    if not match:
        output(released="false")
        print(f"{head} is not the merge of a release pull request")
        return
    version = match.group(1)
    name = f"v{version}"
    try:
        existing = get(f"/repos/{repo()}/git/ref/tags/{name}")
        if existing["object"]["sha"] != head:
            raise SystemExit(f"{name} exists at another commit")
    except NotFound:
        call("POST", f"/repos/{repo()}/git/refs", {"ref": f"refs/tags/{name}", "sha": head})
    changelog, _ = read_file("CHANGELOG.md", head)
    notes = section_of(changelog, version)
    try:
        get(f"/repos/{repo()}/releases/tags/{name}")
    except NotFound:
        call("POST", f"/repos/{repo()}/releases", {"tag_name": name, "name": name, "body": notes})
    output(released="true", version=version)
    print(version)


def main():
    commands = {"pr": pr, "tag": tag}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        raise SystemExit("usage: release.py pr | tag")
    commands[sys.argv[1]]()


if __name__ == "__main__":
    main()
