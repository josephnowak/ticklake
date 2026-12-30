# /// script
# requires-python = ">=3.11"
# dependencies = ["mistune==3.4.0", "beautifulsoup4==4.15.0", "pygments==2.19.2"]
# ///
"""Build the offline documentation bundle after cargo doc. See website/README.md."""

import ast
import copy
import html
import json
import re
from pathlib import Path
from urllib.parse import urljoin

import mistune
from bs4 import BeautifulSoup
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import get_lexer_by_name
from pygments.util import ClassNotFound

site = Path(__file__).resolve().parent
root = site.parent
docs = root / "docs"
repo = "https://github.com/josephnowak/ticklake/blob/main/"
pages = []
api = {"python": [], "rust": []}


def read(path):
    return path.read_text(encoding="utf-8-sig")


def markdown(name):
    body = read(docs / (name + ".md"))
    images = iter(range(1, 10))

    def diagram(match):
        file = f"{name}{next(images)}.svg"
        assert (site / file).exists()
        labels = {
            "guide-python1.svg": "Application paths to storage, nodes and subscribers",
            "how-it-works1.svg": "Producer receipt, durable publication and Iceberg promotion",
            "how-it-works2.svg": "Scheduler and three series owners sharing a bucket",
            "how-it-works3.svg": "Read sequence combining live rows with stored files",
            "parallel-workloads1.svg": "Two workers staging files for one publisher",
            "sql1.svg": "Statement ticket and Arrow batch delivery through Flight SQL",
        }
        return f"![{labels[file]}]({file})"

    return re.sub(r"```mermaid\n(.*?)```", diagram, body, flags=re.S)


def sections(name):
    parts = re.split(r"^## (?:\d+\. )?(.+)\n", markdown(name), flags=re.M)
    return list(zip(parts[1::2], parts[2::2], strict=True))


class Renderer(mistune.HTMLRenderer):
    def link(self, text, url, title=None):
        path, _, fragment = url.partition("#")
        number = re.match(r"\d+", fragment)
        if path == "../benchmarks/matrixwrite/RESULTS.md":
            return super().link(text, "benchmarks.html#matrixwrite", title)
        if path == "../benchmarks/rust-indexes/RESULTS.md":
            return super().link(text, "benchmarks.html#rust-indexes", title)
        if path == "gateway.md":
            return super().link(text, "#guide-13/send-a-point-over-http", title)
        if path == "benchmarks.html":
            return super().link(text, path, title)
        if path in ("README.md", "parallel-workloads.md", "quickstart.md", "sql.md"):
            url = (
                "#"
                + {
                    "README.md": "start",
                    "parallel-workloads.md": "parallel",
                    "quickstart.md": "quickstart",
                    "sql.md": "flight" if "flight" in fragment else "sql",
                }[path]
            )
        elif path in ("guide-python.md", "guide-rust.md", "how-it-works.md") and number:
            url = "#" + ("system-" if path.startswith("how") else "guide-") + number[0]
        elif not path and number:
            url = "#system-" + number[0]
        elif url == "#serve-arrow-flight-sql":
            url = "#flight"
        elif not path and fragment:
            url = "#" + self.page + "/" + fragment
        else:
            url = urljoin(repo + "docs/", url)
        return super().link(text, url, title)

    def block_code(self, code, info=None):
        lang = (info or "text").split()[0].split(",")[0]
        try:
            content = highlight(
                code, get_lexer_by_name(lang), HtmlFormatter(nowrap=True)
            )
        except ClassNotFound:
            content = html.escape(code)
        return f'<pre data-lang="{html.escape(lang)}"><code>{content}</code></pre>'


renderer = Renderer()
render = mistune.create_markdown(renderer=renderer, plugins=["table", "strikethrough"])


def page(key, group, title, body="", rust=None):
    renderer.page = key
    pages.append(
        dict(
            key=key,
            group=group,
            title=title,
            python=render(body),
            rust=render(rust) if rust else None,
        )
    )


page("start", "Getting started", "Ticklake documentation")
python = sections("guide-python")
rust = sections("guide-rust")
system = sections("how-it-works")
sql = sections("sql")
example = read(root / "crates/ticklake/README.md").split("```toml", 1)[1]
manifest, code = example.split("```\n\n```rust\n", 1)
program = (
    code.split("    // Live rows")[0]
    + """    let rows = table.scan().collect().await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    Ok(())
}
"""
)
program = program.replace("use std::time::Duration;\n", "").replace(
    "Lake, Start, TableSpec", "Lake, TableSpec"
)
page(
    "quickstart",
    "Getting started",
    "First local lake",
    markdown("quickstart").split(" / Python quickstart")[1],
    "Write two trades to a temporary lake and check the row count without starting a node. "
    "Run `cargo new market-demo` and enter its directory. Add these dependencies to Cargo.toml.\n\n"
    "```toml"
    + manifest
    + "```\n\nReplace src/main.rs with this program and run `cargo run`. "
    "A successful run exits silently. Use this program as the starting point for the Rust recipes. "
    "Insert snippets before `Ok(())`.\n\n```rust\n" + program + "```",
)
names = [
    "System overview",
    "Installation",
    "Connect and run nodes",
    "Tables and schemas",
    "Bulk ingestion",
    "Live producers",
    "Reads and snapshots",
    "Subscriptions",
    "Matrices and windows",
    "Bars",
    "Order books",
    "Joins and corporate actions",
    "Gateway and metrics",
    "Multi-machine setup",
    "Errors",
]
for i, (name, (_, py), (_, rs)) in enumerate(zip(names, python, rust, strict=False), 1):
    if i == 1:
        rs = py.strip().split("\n\n", 1)[0] + "\n\n" + rs
    group = (
        "Getting started"
        if i <= 2
        else "Storage and streaming"
        if i <= 8
        else "Analytics"
        if i <= 12
        else "Serving and operations"
    )
    if i == 13:
        for key, (title, body) in zip(["sql", "flight"], sql, strict=True):

            def variant(lang, body=body):
                return re.sub(r"```" + lang + r"\n.*?```", "", body, flags=re.S)

            page(key, "SQL and Arrow Flight", title, variant("rust"), variant("python"))
        http = markdown("gateway").split("\n", 1)[1]
        py += http
        rs += http
    page(f"guide-{i}", group, name, py, rs)
    if i == 5:
        page(
            "parallel",
            group,
            "Parallel workloads",
            markdown("parallel-workloads").split(" / Parallel workloads")[1],
            rust[4][1] + "\n\n### Distribute a pinned read\n" + rust[6][1],
        )
page("api", "API reference", "API explorer")
page("guide-16", "API reference", "Python call index", python[15][1])
for i, (title, body) in enumerate(system, 1):
    if i == 3:
        title = "Roadmap and limitations"
    if i == 24:
        body = (
            body.split("**Speed.**")[0]
            + """
### Replay a failure

From the repository root, run one history under virtual time. Substitute the seed and simulated minutes from the failure log. Keep both fixed and use the same code revision to reproduce the run.

```bash
cargo run --locked -p ticklake-sim -- cluster --first 42 --seeds 1 --minutes 5
```

Use `leases` or `commits` in place of `cluster` to isolate those protocols. See [benchmarks and methodology](benchmarks.html) for performance measurements.
"""
        )
    page(
        f"system-{i}",
        "Architecture" if i <= 18 else "Operations reference",
        title,
        body,
    )


def of_lake(item, tree):
    """`read = _of_table(Lake.read)`, as the method that it makes."""
    if not (
        isinstance(item, ast.Assign)
        and ast.unparse(item.value).startswith("_of_table(")
    ):
        return item
    lake = next(
        c for c in tree.body if isinstance(c, ast.ClassDef) and c.name == "Lake"
    )
    name = item.value.args[0].attr
    method = copy.deepcopy(next(f for f in lake.body if getattr(f, "name", "") == name))
    del method.args.args[1]
    return method


def python_items(tree, prefix, module=None):
    module = module or tree
    for item in tree.body:
        item = of_lake(item, module)
        if not isinstance(item, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        if item.name.startswith("_") and item.name not in (
            "__iter__",
            "__next__",
            "__getitem__",
        ):
            continue
        name = prefix + item.name
        signature = name
        if isinstance(item, ast.ClassDef):
            python_items(item, name + ".", module)
            fields = [ast.unparse(f) for f in item.body if isinstance(f, ast.AnnAssign)]
            if fields:
                signature += "(\n    " + ",\n    ".join(fields) + "\n)"
            item_init = next(
                (f for f in item.body if getattr(f, "name", "") == "__init__"), None
            )
            if item_init and item.name in ("SessionCalendar", "Bars"):
                signature += (
                    "(" + ast.unparse(item_init.args).removeprefix("self, ") + ")"
                )
        else:
            args = re.sub(r"^(?:self|cls)(?:, |$)", "", ast.unparse(item.args))
            if not any(ast.unparse(d) == "property" for d in item.decorator_list):
                signature += "(" + args + ")"
            if item.returns:
                signature += " -> " + ast.unparse(item.returns)
        api["python"].append([name, signature, ast.get_docstring(item) or ""])


for file in ["__init__", "finance", "_expressions", "_partitions"]:
    source = root / f"crates/ticklake-py/python/ticklake/{file}.py"
    tree = ast.parse(read(source))
    if file == "__init__":
        exports = next(
            ast.literal_eval(n.value)
            for n in tree.body
            if isinstance(n, ast.Assign) and ast.unparse(n.targets[0]) == "__all__"
        )
    if file.startswith("_") and file != "__init__":
        tree.body = [node for node in tree.body if getattr(node, "name", "") in exports]
    python_items(tree, "ticklake." if file != "finance" else "ticklake.finance.")


for row in python[14][1].splitlines():
    if row.startswith("| `"):
        _, types, meaning, action, _ = row.split("|")
        for error in re.findall(r"`(\w+)`", types):
            api["python"].append(
                [
                    "ticklake." + error,
                    f"class {error}(TicklakeError)",
                    meaning.strip() + ". " + action.strip(),
                ]
            )
api["python"].append(
    [
        "ticklake.TicklakeError",
        "class TicklakeError(Exception)",
        "Base exception for Ticklake errors.",
    ]
)


def rust_items(crate):
    folder = root / "target/doc" / crate.replace("::", "/")
    # Use the crate's public index to exclude stale files and private modules.
    index = BeautifulSoup(read(folder / "index.html"), "html.parser")
    for href in sorted({a["href"] for a in index.select("a[href]")}):
        if re.fullmatch(r"\w+/index.html", href) and (folder / href).exists():
            rust_items(crate + "::" + href.split("/")[0])
        if not re.fullmatch(r"(struct|enum|trait|fn|type|constant)\.\w+\.html", href):
            continue
        item = BeautifulSoup(read(folder / href), "html.parser")
        decl = item.select_one(".item-decl")
        if not decl:
            continue
        name = crate + "::" + href.split(".")[1]
        doc = item.select_one(
            "#main-content > .docblock, #main-content > details.top-doc > .docblock"
        )
        notes = [doc.get_text()] if doc else []
        for field in item.select(".structfield[id], .variant[id]"):
            explanation = field.find_next_sibling()
            if explanation and "docblock" in explanation.get("class", []):
                notes.append(field["id"].split(".")[1] + " — " + explanation.get_text())
        api["rust"].append([name, decl.get_text(), "\n".join(notes)])
        for method in item.select(
            '#implementations-list section[id^="method."], section[id^="tymethod."], .methods section[id^="method."]'
        ):
            sig = method.select_one(".code-header")
            if sig:
                doc = (
                    method.parent.find_next_sibling(class_="docblock")
                    if method.parent.name == "summary"
                    else None
                )
                api["rust"].append(
                    [
                        name + "::" + method["id"].split(".")[1],
                        sig.get_text(),
                        doc.get_text() if doc else "",
                    ]
                )


for suffix in [
    "",
    "_node",
    "_table",
    "_finance",
    "_sql",
    "_gateway",
    "_core",
    "_control",
    "_store",
    "_s3",
    "_iceberg",
    "_sim",
    "_conformance",
]:
    rust_items("ticklake" + suffix)
for items in api.values():
    items.sort(key=lambda i: i[0].lower())
(site / "docs-data.js").write_text(
    "const documentation = "
    + json.dumps(dict(pages=pages, api=api), ensure_ascii=False, separators=(",", ":"))
    + ";\n",
    encoding="utf-8",
)
